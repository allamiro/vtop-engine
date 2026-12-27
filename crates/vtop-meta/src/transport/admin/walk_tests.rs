//! Random metadata tiers against the loop of
//! [`AdminClient::round_trip_indexed`] (#727).
//!
//! That loop decides, answer by answer, whom to ask next, whom to ask again
//! and when to stop. Its faults were in orders of events that no single test
//! had: a leader elected after it was asked first, two voters slow to redirect,
//! a leader listed twice. So here the tiers are drawn: the layout, who is asked
//! first, and what each voter does and how long it takes.
//!
//! The client is the real one with its default pace; only
//! [`AdminClient::attempt`], the connection, is replaced. The clock is virtual,
//! so every time below is exact and a request of 40 s takes none.
//!
//! What is held, for each case:
//!
//! 1. The request ends within [`longest`]. Not for bootstrap and membership
//!    changes, which wait for their answer.
//! 2. A voter that leads from a time T on serves the request within
//!    [`Case::found_within`] of T, or of the time by which all have been asked.
//!    Fair exceptions:
//!    - Every first answer is in before that. Then nobody is asked again, and
//!      the caller, who hears that nobody leads, asks anew. Unless the latest
//!      redirect until then named that leader: then it is asked, and serves
//!      the request.
//!    - A voter that hung, was down, or lost the connection earlier in the same
//!      request is not asked again, so none of those is drawn as the leader.
//! 3. A read or a proposal that ends unserved has reached every voter, or it
//!    could not say that none of them serves it.
//! 4. No voter gets a second copy while it still has one, and none that did
//!    anything but redirect gets one under the same entry. Every copy is the
//!    same bytes, so the same request id, which metadata applies once. A
//!    membership change reaches no second voter, unless the first redirected or
//!    was not reached, and no entry gets it twice.
//!
//! What this does not cover: a lease request's age and a refusal of a proposal,
//! which have tests of their own; wrong or stale addresses; and any pace but the
//! default.

use super::*;
use std::fmt::Write as _;
use std::time::Duration;
use tokio::time::Instant;

const CASES: u64 = 4_000;
/// Any other number draws other cases, and one of those may be flagged with
/// nothing wrong: [`Case::found_within`] is an estimate. Seed 2 has such a case
/// among its first 40,000, number 19,915, served 0.2 s after it.
const SEED: u64 = 727;

/// The default pace's wait before the next voter is asked.
const S: Duration = Duration::from_secs(1);

/// Timers fire on whole milliseconds, each step up to one late.
const ROUNDING: Duration = Duration::from_millis(100);

/// The longest a request takes that has `entries` candidates: the bound stated
/// in [`AdminClient::round_trip_indexed`].
pub(super) fn longest(entries: usize, one_is_listed_twice: bool) -> Duration {
    let answers = if one_is_listed_twice { 4 } else { 2 };
    S * (entries as u32 - 1) + ANSWER_DEADLINE * answers
}

/// SplitMix64: small, and the same everywhere.
struct Draw(u64);

impl Draw {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^ (mixed >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    /// How long a voter takes: often no time, else around the client's patience
    /// or well beyond it, but never so long that it is given up.
    fn delay(&mut self) -> Duration {
        Duration::from_millis(match self.below(4) {
            0 | 1 => 0,
            2 => self.below(3_000),
            _ => self.below(9_000),
        })
    }

    fn names(&mut self, voters: u64) -> Names {
        match self.below(5) {
            0 | 1 => Names::TheLeader,
            2 => Names::Nobody,
            3 => Names::Node(1 + self.below(voters)),
            _ => Names::Node(voters + 7),
        }
    }
}

/// Whom a voter that does not lead names: the leader of that moment if there is
/// one, nobody, or this node, which can be wrong, itself, or unknown to the
/// client.
#[derive(Clone, Copy, Debug)]
enum Names {
    TheLeader,
    Nobody,
    Node(u64),
}

#[derive(Clone, Copy, Debug)]
enum Does {
    Redirects {
        after: Duration,
        names: Names,
    },
    /// Redirects like the others before `from`, and serves after it.
    Leads {
        from: Duration,
        serves_after: Duration,
        redirects_after: Duration,
        names: Names,
    },
    Hangs,
    RefusesTheConnection,
    BreaksTheConnection {
        after: Duration,
    },
    SaysItsCoreStopped {
        after: Duration,
    },
}

/// What became of one copy of the request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Served,
    Redirected,
    Silent,
    NotReached,
    Broken,
    Failed,
}

#[derive(Clone, Debug)]
struct Copied {
    at: Duration,
    /// When the client stops waiting for it.
    over: Duration,
    entry: usize,
    voter: u64,
    fate: Fate,
    /// Whom its redirect names.
    named: Option<u64>,
    request: VtpmFrame,
}

#[derive(Clone, Debug)]
struct Case {
    number: u64,
    kind: u16,
    /// The client's candidates: the node id it knows, and which voter is there.
    entries: Vec<(Option<u64>, u64)>,
    start: usize,
    /// What voter 1, 2, ... does.
    voters: Vec<Does>,
}

/// The leader's answer to a request of this `kind`.
fn served(kind: u16) -> VtpmFrame {
    if kind != KIND_ADMIN_READ_RANGE_LEASE_REQ {
        return VtpmFrame {
            kind: KIND_ADMIN_STATUS_RESP,
            payload: Vec::new(),
        };
    }
    let view = AdminReadRangeLeaseResponse {
        found: true,
        range_generation: 0,
        fencing_epoch: 7,
        lease: None,
        read_at_applied_index: 1,
    };
    VtpmFrame {
        kind: KIND_ADMIN_READ_RANGE_LEASE_RESP,
        payload: view.encode(),
    }
}

impl Case {
    fn draw(number: u64) -> Self {
        let mut draw = Draw(SEED.wrapping_mul(1 << 32).wrapping_add(number));
        let count = if draw.below(2) == 0 { 3 } else { 5 };
        // Voter 0 does not exist: then nobody leads.
        let leader = draw.below(count + 1);
        let voters = (1..=count)
            .map(|voter| {
                let (after, names) = (draw.delay(), draw.names(count));
                if voter == leader {
                    let from = match draw.below(3) {
                        0 => 0,
                        _ => draw.below(12_000),
                    };
                    return Does::Leads {
                        from: Duration::from_millis(from),
                        serves_after: after,
                        redirects_after: draw.delay(),
                        names,
                    };
                }
                match draw.below(9) {
                    0 | 1 => Does::Hangs,
                    2 => Does::RefusesTheConnection,
                    3 => Does::BreaksTheConnection { after },
                    4 => Does::SaysItsCoreStopped { after },
                    _ => Does::Redirects { after, names },
                }
            })
            .collect();
        let mut entries: Vec<_> = (1..=count).map(|voter| (Some(voter), voter)).collect();
        if draw.below(2) == 0 {
            // The configured endpoint, whose id the client does not know.
            entries.insert(0, (None, 1 + draw.below(count)));
        }
        Self {
            number,
            kind: match draw.below(10) {
                0 => KIND_ADMIN_ADD_LEARNER_REQ,
                1..=5 => KIND_ADMIN_STATUS_REQ,
                _ => KIND_ADMIN_PROPOSE_REQ,
            },
            start: draw.below(entries.len() as u64) as usize,
            entries,
            voters,
        }
    }

    fn one_is_listed_twice(&self) -> bool {
        self.entries.len() > self.voters.len()
    }

    /// The voter that leads at some time, and from when on.
    fn leader(&self) -> Option<(u64, Duration)> {
        (1..)
            .zip(&self.voters)
            .find_map(|(voter, does)| match does {
                Does::Leads { from, .. } => Some((voter, *from)),
                _ => None,
            })
    }

    /// How long after a voter won its election the client has its answer. Twice
    /// the longest pause before voters are asked again, with the wait for each
    /// that may be asked before it: once for the round that just missed it, and
    /// once for the next. Then what the leader itself takes: for its last
    /// redirect, and to serve. An estimate and not a bound: see [`SEED`].
    fn found_within(&self) -> Duration {
        let mut others = S * 3 / 2;
        let mut leader = Duration::ZERO;
        for does in &self.voters {
            match does {
                Does::Redirects { after, .. } => others += S.min(*after),
                Does::Leads {
                    serves_after,
                    redirects_after,
                    ..
                } => leader = *serves_after + *redirects_after,
                _ => {}
            }
        }
        others * 2 + leader
    }

    /// What `voter` does with a request that comes at `now`.
    fn treat(&self, voter: u64, now: Duration) -> (Fate, Duration, Option<u64>) {
        let leads = self.leader().filter(|(_, from)| now >= *from);
        let named = |names| match names {
            Names::TheLeader => leads.map(|(leader, _)| leader),
            Names::Nobody => None,
            Names::Node(node) => Some(node),
        };
        match self.voters[voter as usize - 1] {
            Does::Leads { serves_after, .. } if leads.is_some() => {
                (Fate::Served, serves_after, None)
            }
            Does::Redirects { after, names }
            | Does::Leads {
                redirects_after: after,
                names,
                ..
            } => (Fate::Redirected, after, named(names)),
            Does::Hangs => (Fate::Silent, ANSWER_DEADLINE, None),
            Does::RefusesTheConnection => (Fate::NotReached, Duration::ZERO, None),
            Does::BreaksTheConnection { after } => (Fate::Broken, after, None),
            Does::SaysItsCoreStopped { after } => (Fate::Failed, after, None),
        }
    }

    fn client(self: &Arc<Self>, copies: &Arc<Mutex<Vec<Copied>>>, began: Instant) -> AdminClient {
        let candidates = self
            .entries
            .iter()
            .map(|(node_id, voter)| AdminCandidate {
                node_id: node_id.map(MetaNodeId),
                endpoint: SocketAddr::from(([10, 0, 0, *voter as u8], 9_200)),
                host: None,
                server_name: String::new(),
                plaintext: true,
            })
            .collect();
        let mut client = AdminClient::plaintext(candidates).unwrap();
        client.voters.lock().unwrap().served(self.start, began);
        client.answers = Some(self.answers(copies, began));
        client
    }

    /// The voters of this case, for [`AdminClient::answers`].
    fn answers(self: &Arc<Self>, copies: &Arc<Mutex<Vec<Copied>>>, began: Instant) -> Answers {
        let (case, copies) = (Arc::clone(self), Arc::clone(copies));
        Box::new(move |entry: usize, request: &VtpmFrame| {
            let served = served(request.kind);
            let (voter, at) = (case.entries[entry].1, began.elapsed());
            let (fate, after, named) = case.treat(voter, at);
            copies.lock().unwrap().push(Copied {
                at,
                over: at + after,
                entry,
                voter,
                fate,
                named,
                request: request.clone(),
            });
            Box::pin(async move {
                if !after.is_zero() {
                    tokio::time::sleep(after).await;
                }
                let error = |message: &str, not_leader| {
                    let error = AdminError {
                        message: message.to_owned(),
                        not_leader,
                    };
                    Ok(VtpmFrame {
                        kind: KIND_ADMIN_ERROR,
                        payload: error.encode().unwrap(),
                    })
                };
                let hint = NotLeaderHint {
                    leader: named.map(MetaNodeId),
                };
                match fate {
                    Fate::Served => Ok(served),
                    Fate::Redirected => error("not the metadata leader", Some(hint)),
                    Fate::Failed => error("raft stopped", None),
                    Fate::Silent => std::future::pending().await,
                    Fate::NotReached => Err(NoFrame {
                        sent: false,
                        error: TransportError::Io(std::io::ErrorKind::ConnectionRefused.into()),
                    }),
                    Fate::Broken => Err(NoFrame {
                        sent: true,
                        error: TransportError::Closed,
                    }),
                }
            })
        })
    }

    /// Run the case. What is wrong with what the client did, if anything.
    async fn run(self) -> Result<bool, String> {
        let case = Arc::new(self);
        let mut jitter = Draw(case.number);
        voters::DRAWN.set(Some(Box::new(move || jitter.next())));
        let copies = Arc::new(Mutex::new(Vec::new()));
        let began = Instant::now();
        let client = case.client(&copies, began);
        let request = VtpmFrame {
            kind: case.kind,
            payload: case.number.to_be_bytes().to_vec(),
        };
        let longest = longest(case.entries.len(), case.one_is_listed_twice()) + ROUNDING;
        let answer =
            tokio::time::timeout(longest, client.round_trip_indexed(request.clone())).await;
        let took = began.elapsed();
        drop(client);
        let copies: Vec<Copied> = std::mem::take(&mut *copies.lock().unwrap());
        let served = matches!(&answer, Ok(Ok((_, frame))) if frame.kind == KIND_ADMIN_STATUS_RESP);
        let ended = answer.is_ok();
        let faults = case.faults(&copies, &request, served, ended, took);
        if faults.is_empty() {
            return Ok(served);
        }
        let mut told = format!("{faults}\n  {case:?}\n  served: {served}, after {took:?}\n");
        for copy in &copies {
            let _ = writeln!(
                told,
                "  {:>8.3} s  entry {} (voter {}): {:?} at {:.3} s",
                copy.at.as_secs_f64(),
                copy.entry,
                copy.voter,
                copy.fate,
                copy.over.as_secs_f64()
            );
        }
        Err(told)
    }

    /// Whether the latest redirect to a voter, up to `over`, names `leader`
    /// when that one leads and has no copy pending. `over` is when the last
    /// first answer is in; a voter asked again that answers at that very moment
    /// may come before or after it, and nothing is held then.
    fn names(&self, leader: u64, over: Duration, copies: &[Copied]) -> bool {
        let voters = 1..=self.voters.len() as u64;
        let named = |copy: &&Copied| {
            let named = copy.named.filter(|named| voters.contains(named));
            copy.over <= over && named.is_some_and(|named| named != copy.voter)
        };
        let Some(latest) = copies.iter().filter(named).map(|copy| copy.over).max() else {
            return false;
        };
        let asked_again = |(index, copy): (usize, &Copied)| {
            copy.over == over && copies[..index].iter().any(|it| it.entry == copy.entry)
        };
        if copies.iter().enumerate().any(asked_again) {
            return false;
        }
        self.leader().is_some_and(|(_, from)| latest >= from)
            && copies
                .iter()
                .filter(|copy| copy.over == latest && named(copy))
                .all(|copy| copy.named == Some(leader))
            && copies
                .iter()
                .filter(|copy| copy.voter == leader && copy.at < latest)
                .all(|copy| copy.over < latest)
    }

    fn faults(
        &self,
        copies: &[Copied],
        request: &VtpmFrame,
        served: bool,
        ended: bool,
        took: Duration,
    ) -> String {
        let mut faults = Vec::new();
        let once = self.kind == KIND_ADMIN_ADD_LEARNER_REQ;
        if !ended && !once {
            faults.push("it does not end in time".to_owned());
        }
        if copies.iter().any(|copy| copy.request != *request) {
            faults.push("a copy is not the request".to_owned());
        }
        if ended && !served && !once {
            for voter in 1..=self.voters.len() as u64 {
                if copies.iter().all(|copy| copy.voter != voter) {
                    faults.push(format!("it gives up without asking voter {voter}"));
                }
            }
        }
        for (index, copy) in copies.iter().enumerate() {
            for earlier in copies[..index].iter().filter(|it| it.voter == copy.voter) {
                if copy.at < earlier.over {
                    faults.push(format!("voter {} has two copies at once", copy.voter));
                }
                if earlier.entry == copy.entry && earlier.fate != Fate::Redirected {
                    faults.push(format!(
                        "voter {} gets another after {:?}",
                        copy.voter, earlier.fate
                    ));
                }
            }
            let may_have_it = !matches!(copy.fate, Fate::Redirected | Fate::NotReached);
            if once && may_have_it && index + 1 < copies.len() {
                faults.push("a membership change goes to another voter".to_owned());
            }
            if once && copies[..index].iter().any(|it| it.entry == copy.entry) {
                faults.push("a membership change goes to one entry twice".to_owned());
            }
        }
        if let Some((leader, from)) = self.leader().filter(|_| !once) {
            let all_asked = S * (self.entries.len() as u32 - 1);
            let by = from.max(all_asked) + self.found_within() + ROUNDING;
            let first_answers_over = (0..self.entries.len())
                .filter_map(|entry| copies.iter().find(|copy| copy.entry == entry))
                .map(|first| first.over)
                .max();
            if !served && first_answers_over.is_some_and(|over| self.names(leader, over, copies)) {
                faults.push(format!("voter {leader} leads and was named last"));
            }
            let waited = first_answers_over.is_some_and(|over| over > by);
            if waited && !(served && took <= by) {
                faults.push(format!(
                    "voter {leader} leads from {from:?} on and has not served by {by:?}"
                ));
            }
        }
        faults.join("; ")
    }
}

#[tokio::test(start_paused = true)]
async fn random_tiers_are_served_or_given_up_in_time() {
    let mut served = 0;
    let mut faults = Vec::new();
    for number in 0..CASES {
        match Case::draw(number).run().await {
            Ok(true) => served += 1,
            Ok(false) => {}
            Err(told) => faults.push(format!("case {number}: {told}")),
        }
    }
    voters::DRAWN.set(None);
    assert!(
        faults.is_empty(),
        "{} of {CASES} cases (seed {SEED}) went wrong, the first of them:\n{}",
        faults.len(),
        faults[..faults.len().min(3)].join("\n")
    );
    // Or the cases drawn say little.
    assert!(
        served > CASES / 3 && served < CASES * 9 / 10,
        "{served} of {CASES} were served"
    );
}

const REDIRECTS: Does = Does::Redirects {
    after: Duration::ZERO,
    names: Names::Nobody,
};

const STOPPED: Does = Does::SaysItsCoreStopped {
    after: Duration::ZERO,
};

/// Redirects until `from` and serves after it.
fn elected(from: Duration) -> Does {
    Does::Leads {
        from,
        serves_after: Duration::ZERO,
        redirects_after: Duration::ZERO,
        names: Names::Nobody,
    }
}

/// Three voters, asked in this order, of which the last only redirects.
fn three_voters(first: Does, second: Does) -> Arc<Case> {
    Arc::new(Case {
        number: 0,
        kind: KIND_ADMIN_READ_RANGE_LEASE_REQ,
        entries: (1..=3).map(|voter| (Some(voter), voter)).collect(),
        start: 0,
        voters: vec![first, second, REDIRECTS],
    })
}

/// What the client's next request finds: how soon it asks a voter again, and
/// whether it has to wait before it asks at all.
fn next_request(client: &AdminClient) -> (Duration, bool) {
    let voters = client.voters.lock().unwrap();
    (
        voters.ask_again_after(0),
        voters.begin(Instant::now()).is_err(),
    )
}

/// A lease read, or a look at it, that is cancelled after `patience`.
async fn read_or_look(client: &AdminClient, looks: bool, patience: Duration) -> bool {
    let (topic, range) = (uuid::Uuid::from_u128(7), uuid::Uuid::from_u128(8));
    let read = async {
        if looks {
            client.look_at_range_lease(topic, range).await
        } else {
            client.read_range_lease(topic, range).await
        }
    };
    matches!(tokio::time::timeout(patience, read).await, Ok(Ok(_)))
}

/// The looks of a node between two rounds must not make the client of its next
/// round slower (#727): not when each voter says that it does not lead, and not
/// when a voter hangs and the caller gives up.
#[tokio::test(start_paused = true)]
async fn a_look_that_nobody_serves_leaves_the_next_request_as_it_was() {
    // Every voter answers; a read of the same kind is followed by a pause.
    for (first, pauses) in [(STOPPED, true), (Does::Hangs, false)] {
        let client = three_voters(first, REDIRECTS).client(&Arc::default(), Instant::now());
        for _ in 0..3 {
            assert!(!read_or_look(&client, true, S * 3 / 2).await);
            assert_eq!(next_request(&client), (S, false), "{first:?}: a look");
            let (topic, range) = (uuid::Uuid::from_u128(7), uuid::Uuid::from_u128(8));
            let look = client.look_at_range_transitions(topic, range, 7, 1);
            let served = tokio::time::timeout(S * 3 / 2, look).await;
            assert!(!matches!(served, Ok(Ok(_))));
            assert_eq!(next_request(&client), (S, false), "{first:?}: a grant");
        }
        assert!(!read_or_look(&client, false, S * 3 / 2).await);
        assert_eq!(next_request(&client), (S * 2, pauses), "{first:?}: a read");
        assert!(!read_or_look(&client, true, S * 3 / 2).await);
        assert_eq!(next_request(&client).0, S * 2, "{first:?}: a look after it");
    }
}

/// A look that is served ends what the reads before it counted, as a read does.
#[tokio::test(start_paused = true)]
async fn a_look_that_is_served_ends_the_counts() {
    for looks in [true, false] {
        let copies = Arc::default();
        let mut client = three_voters(STOPPED, REDIRECTS).client(&copies, Instant::now());
        assert!(!read_or_look(&client, false, S).await);
        assert_eq!(next_request(&client), (S * 2, true));
        let leads = three_voters(STOPPED, elected(Duration::ZERO));
        client.answers = Some(leads.answers(&copies, Instant::now()));
        assert!(read_or_look(&client, looks, S).await, "looks: {looks}");
        assert_eq!(next_request(&client), (S, false), "looks: {looks}");
    }
}

/// The pace of a data node's client at the default lease, renewal and poll.
fn node_pace() -> VoterPace {
    VoterPace::of_lease(S * 15, S * 5, S * 2)
}

/// The metadata leader hangs, and another is elected after 8 s. The read at 7 s
/// asks the two others at once and again after 2 to 3 s, so it is served by
/// 10 s. Had the look before it counted, it would ask them again after 4 to 6 s,
/// at 11 s at the earliest.
#[tokio::test(start_paused = true)]
async fn a_look_does_not_put_off_the_read_that_finds_a_late_leader() {
    for draw in [0, 1_000] {
        voters::DRAWN.set(Some(Box::new(move || draw)));
        let began = Instant::now();
        let case = three_voters(Does::Hangs, elected(S * 8));
        let client = case.client(&Arc::default(), began).paced(node_pace());
        assert!(!read_or_look(&client, false, S * 5).await);
        tokio::time::sleep_until(began + S * 21 / 4).await;
        assert!(!read_or_look(&client, true, S * 7 / 4).await);
        tokio::time::sleep_until(began + S * 7).await;
        let served = read_or_look(&client, false, S * 5).await;
        let at = began.elapsed();
        assert!(
            served && at <= S * 10 + ROUNDING,
            "{draw}: {served}, {at:?}"
        );
    }
}

/// The metadata leader cannot serve and says so, then hangs, and another is
/// elected after 4.9 s. The read at 2 s waits 1 s for it, asks the two others,
/// and again after 2 to 3 s, so it is served by 6 s. Had the three looks before
/// it counted, it would not ask them again before its caller gives up.
#[tokio::test(start_paused = true)]
async fn looks_that_were_refused_do_not_put_off_the_next_read_either() {
    for draw in [0, 1_000] {
        voters::DRAWN.set(Some(Box::new(move || draw)));
        let (began, copies) = (Instant::now(), Arc::default());
        let case = three_voters(STOPPED, REDIRECTS);
        let mut client = case.client(&copies, began).paced(node_pace());
        assert!(!read_or_look(&client, false, S * 5).await);
        for quarters in [1, 3, 6] {
            tokio::time::sleep_until(began + S * quarters / 4).await;
            assert!(!read_or_look(&client, true, S / 4).await);
        }
        let hangs = three_voters(Does::Hangs, elected(S * 49 / 10));
        client.answers = Some(hangs.answers(&copies, began));
        tokio::time::sleep_until(began + S * 2).await;
        let served = read_or_look(&client, false, S * 5).await;
        let at = began.elapsed();
        assert!(served && at <= S * 6 + ROUNDING, "{draw}: {served}, {at:?}");
    }
}
