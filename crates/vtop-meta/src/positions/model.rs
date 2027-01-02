//! A search through the orders of events that the recorded positions are for.
//!
//! Replicas, their logs, the leader's memory and one old copy of one disk, in
//! steps small enough to try every order to a fixed depth. A leader appends, a
//! follower stores and confirms, the leader renews its lease, a disk is copied
//! and put back, a leader stops, and any replica stands for election before any
//! of the others. A replica that is down is one that does not answer.
//!
//! What metadata keeps, and how a candidate's log compares with it, is computed by
//! the code that ships ([`RangeReplicaPositionsRecord::after_renewal`],
//! [`RangeReplicaPositionsRecord::standing_of`] and
//! [`RangeReplicaPositionsRecord::agrees_with`]). What the leader reports and what
//! the candidate does with the answers is written here as rules, and each
//! rule can be left out. With all of them, the only acknowledged record that a
//! leader lacks is one of the known gap: a replica's disk went back over a
//! record that was newer than its recorded position, and the leader was gone
//! before a renewal recorded it. Without any one of them the search finds
//! another way to lose one, or an intact replica that is refused, so none of them is
//! there for nothing. One is covered by another: see
//! `a_position_that_is_not_under_the_mark_refuses_an_intact_replica`.
//!
//! Two smaller searches have an operator in them, who attests a promotion or
//! accepts a loss, and one of them is of a range with one replica. They do what
//! the state machine does with the two commands, but as rules written here: the
//! code of `state.rs` is not run.
//!
//! What the searches do not see, and other tests or nobody has to:
//!
//! - A change of the replica set, a recorded set that differs from the
//!   replicas, retention, and the record that a leader begins its epoch with in
//!   a log of format 2.
//! - Two replicas that have different names for one record. The candidate that has
//!   another name than the mark waits for every replica then, for nothing, and no
//!   search here says how long.
//! - The check that metadata makes itself when a promotion is reported. The
//!   candidate's own check stands for both.
//! - A renewal that arrives late or twice. Each is applied at once, and its
//!   answer is known before the next step.
//! - A replica that was called behind for nothing after a disk went back.
//!   [`Wrong::FalselyBehind`] is judged while none has, and without an
//!   attestation.

use super::{
    ConfirmedOffset, EpochOf, FollowerPosition, PositionReport, RangeReplicaPositionsRecord,
    RecordedOffset, RecordedPosition, Standing,
};
use crate::command::MetadataError;
use std::collections::HashMap;
use uuid::Uuid;

const MOST_REPLICAS: usize = 5;
const LONGEST_LOG: usize = 3;
const MOST_EPOCHS: usize = 5;

/// A record, by what tells it from another at its offset: the epoch it was
/// written under, and whether its writer had written one there before and was
/// then put back to an earlier moment, memory and all.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Record {
    epoch: u8,
    again: bool,
    /// The epoch that the replica's own history has for it. The same as `epoch`
    /// but for a log that is older than the histories (0), and for one that was
    /// filed as a whole under an attested promotion.
    filed: u8,
    /// A producer sent these bytes again after an answer that it did not get, and
    /// another leader gave them the same offset. Two such records have the same
    /// bytes, and what is below them need not be the same.
    sent_again: bool,
}

impl Record {
    fn is(&self, other: &Self) -> bool {
        (self.epoch, self.again) == (other.epoch, other.again)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Log {
    len: u8,
    records: [Record; LONGEST_LOG],
}

impl Log {
    fn of(epochs: &[u8]) -> Self {
        let mut log = Log::default();
        for epoch in epochs {
            log.push(Record {
                epoch: *epoch,
                filed: *epoch,
                ..Record::default()
            });
        }
        log
    }

    /// The same records, and the last one is of bytes that were sent again.
    fn and_the_last_was_sent_again(&self) -> Self {
        let mut log = *self;
        log.records[usize::from(self.len) - 1].sent_again = true;
        log
    }

    /// The same records, all of them filed under `epoch`.
    fn filed_under(&self, epoch: u8) -> Self {
        let mut log = Log::default();
        for record in self.held() {
            log.push(Record {
                filed: epoch,
                ..*record
            });
        }
        log
    }

    /// It has records and no history of them.
    fn has_no_history(&self) -> bool {
        self.held().iter().any(|record| record.filed == 0)
    }

    fn push(&mut self, record: Record) {
        self.records[usize::from(self.len)] = record;
        self.len += 1;
    }

    fn held(&self) -> &[Record] {
        &self.records[..usize::from(self.len)]
    }

    fn cut(&self, len: u8) -> Self {
        let mut log = Log::default();
        for record in &self.held()[..usize::from(len)] {
            log.push(*record);
        }
        log
    }

    /// The first `len` records of the two are the same.
    fn common(&self, other: &Self) -> u8 {
        let same = self
            .held()
            .iter()
            .zip(other.held())
            .take_while(|(mine, theirs)| mine.is(theirs))
            .count();
        same as u8
    }

    fn has(&self, epoch: u8) -> bool {
        self.held().iter().any(|record| record.filed == epoch)
    }

    fn place(&self, offset: u8) -> Place {
        Place {
            offset,
            epoch: usize::from(offset)
                .checked_sub(1)
                .and_then(|last| self.held().get(last))
                .map_or(0, |record| record.filed),
            inherited: false,
        }
    }

    fn holds(&self, place: Place, rules: Rules) -> bool {
        place.offset == 0
            || (self.len >= place.offset && (!rules.epoch_is_compared || !self.is_another(place)))
    }

    fn epoch_of(&self, offset: u64) -> Option<u64> {
        let record = self.held().get(offset as usize);
        record.map(|record| u64::from(record.filed))
    }

    /// Whether its history may make others discard records, by the code that ships. A
    /// replica without one sends none.
    fn agrees(&self, kept: &RangeReplicaPositionsRecord) -> bool {
        let epoch_of = |offset: u64| self.epoch_of(offset);
        self.has_no_history() || kept.agrees_with(u64::from(self.len), &epoch_of)
    }

    /// How it compares with what metadata has, by the code that ships.
    fn standing(&self, kept: &RangeReplicaPositionsRecord) -> Standing {
        let epoch_of = |offset: u64| self.epoch_of(offset);
        let history: Option<EpochOf<'_>> = match self.has_no_history() {
            true => None,
            false => Some(&epoch_of),
        };
        kept.standing_of(u64::from(self.len), history)
    }

    /// Whether it may have every record up to the mark, for all that its history shows.
    fn may_hold(&self, kept: &RangeReplicaPositionsRecord) -> bool {
        let shows_another = match self.standing(kept) {
            Standing::AnotherRecord(found) => found.own.is_some(),
            _ => false,
        };
        u64::from(self.len) >= kept.mark.offset && !shows_another
    }
}

impl Log {
    /// Its record at the end of `place` is not the one that was confirmed there,
    /// as far as the epochs tell. Either may be unknown.
    fn is_another(&self, place: Place) -> bool {
        let filed = self.place(place.offset).epoch;
        !place.inherited && place.epoch != 0 && filed != 0 && filed != place.epoch
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Place {
    offset: u8,
    epoch: u8,
    /// A later leader than the one that wrote the record stated it.
    inherited: bool,
}

/// What metadata has of the range.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Kept {
    mark: Place,
    positions: [Place; MOST_REPLICAS],
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Leader {
    node: u8,
    /// What each follower confirmed to this leader.
    confirmed: [u8; MOST_REPLICAS],
    mark: u8,
    /// Where its log ended when it was elected.
    began_at: u8,
    /// The newest epoch of another leader that may still have left a record
    /// somewhere. An inherited record of an older epoch is not committed until
    /// one of this leader's own is.
    rival: u8,
    /// It went back with its memory and no renewal has been accepted since.
    unseen: bool,
    /// Its election counted a replica that holds less than its position.
    counted_behind: bool,
    /// Where its log ended, if it filed it as a whole under an attestation.
    filed_below: u8,
    /// An operator accepted for it that records are lost.
    accepted: bool,
    /// For a range of one: a renewal was accepted.
    renewed: bool,
}

/// What an operator stated, until a promotion is recorded.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Attested {
    node: u8,
    /// The mark below which records may be lost. None says only that the
    /// replica's log is the range's, and is said only where that is true.
    accepts: Option<Place>,
}

/// An old copy of one replica's disk, and its memory if it led then.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Copied {
    node: u8,
    log: Log,
    led: Option<(u8, Leader)>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Disk {
    #[default]
    NeverCopied,
    Copied(Copied),
    WentBack,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct World {
    logs: [Log; MOST_REPLICAS],
    leader: Option<Leader>,
    /// Who each epoch was granted to, the first one first.
    grants: [u8; MOST_EPOCHS],
    epoch: u8,
    kept: Kept,
    /// The records some producer was told are safe.
    acknowledged: Log,
    disk: Disk,
    /// A disk went back over records that its position does not name: the gap.
    /// A replica that went back below its position as well is set aside, but
    /// only until somebody has filled it up to there.
    gap: bool,
    /// A leader that went back wrote another record at the offset and under the
    /// epoch of an acknowledged one. No position can tell the two apart.
    rewritten: bool,
    attested: Option<Attested>,
    /// A promotion used one. Replicas are rebuilt after that.
    was_attested: bool,
    /// The renewal of a leader was refused for records whose loss was accepted.
    refused_for_good: bool,
    /// An accepted loss was used although a replica that answered had what was given up.
    given_up_beside_a_holder: bool,
    /// For the search without [`Rules::each_grant_counts_anew`] only.
    left_over: [[u8; MOST_REPLICAS]; MOST_REPLICAS],
}

/// The rules, by what they say. All of them hold in [`Rules::ALL`].
#[derive(Clone, Copy, Debug)]
struct Rules {
    /// A candidate leads only if it holds the recorded mark, and a mark above 0
    /// says that an empty replica has lost what it had.
    candidate_holds_the_mark: bool,
    /// Holding an offset means holding the record of that epoch there.
    epoch_is_compared: bool,
    /// A replica that holds less than its position is not counted.
    behind_is_set_aside: bool,
    /// It is counted after all when every replica answered, but then only for a
    /// candidate that is at or beyond every answer.
    beyond_every_answer: bool,
    /// What a replica that is behind does not hold is no proof that it never
    /// led.
    behind_proves_no_absence: bool,
    /// Metadata refuses the renewal of a holder whose log ends below the mark.
    holder_has_the_mark: bool,
    /// A leader reports what a majority has, not what one follower has.
    not_above_the_mark: bool,
    /// What a follower confirmed to an earlier grant is not repeated.
    each_grant_counts_anew: bool,
    /// Metadata keeps the larger of two positions.
    larger_is_kept: bool,
    /// A candidate that has another name than the mark for the record there, where
    /// the leader that stated it had inherited the record, leads only once every
    /// replica has answered, or under an attestation.
    another_name_waits: bool,
    /// Nobody gives a record up for a candidate that what metadata has speaks against.
    it_agrees_before_others_cut: bool,
    /// Nor because an operator named it, before the answers let it lead.
    it_leads_before_others_cut: bool,
    /// It waits also if it has the same bytes at the mark.
    the_same_bytes_are_no_proof: bool,
    /// A replica without a history that is promoted under a plain attestation
    /// leaves the epochs unknown.
    attested_epochs_are_forgotten: bool,
    /// One that has a history leaves them as they are.
    a_history_keeps_the_epochs: bool,
    /// The leader of one does not bring its own name for them back.
    filed_is_not_stated: bool,
    /// An accepted loss counts also for a promotion that does not name it.
    acceptance_need_not_be_named: bool,
    /// It is not used while another replica answers and may have the records, unless the
    /// candidate has them as well.
    acceptance_yields_to_a_holder: bool,
    /// The only replica of a range has a renewal accepted before it writes.
    lone_leader_renews_first: bool,
}

impl Rules {
    const ALL: Rules = Rules {
        candidate_holds_the_mark: true,
        epoch_is_compared: true,
        behind_is_set_aside: true,
        beyond_every_answer: true,
        behind_proves_no_absence: true,
        holder_has_the_mark: true,
        not_above_the_mark: true,
        each_grant_counts_anew: true,
        larger_is_kept: true,
        another_name_waits: true,
        it_agrees_before_others_cut: true,
        it_leads_before_others_cut: true,
        the_same_bytes_are_no_proof: true,
        attested_epochs_are_forgotten: true,
        a_history_keeps_the_epochs: true,
        filed_is_not_stated: true,
        acceptance_need_not_be_named: true,
        acceptance_yields_to_a_holder: true,
        lone_leader_renews_first: true,
    };
}

#[derive(Clone, Copy, Debug)]
struct Bounds {
    replicas: u8,
    log: u8,
    epochs: u8,
    depth: usize,
    /// A leader's disk may also go back together with its memory, without a
    /// restart.
    with_memory: bool,
    /// An operator attests promotions and accepts losses.
    operator: bool,
    /// And attests the log of a replica that lacks acknowledged records.
    operator_errs: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Wrong {
    /// The one loss that is left.
    Gap,
    /// See [`World::rewritten`].
    Rewritten,
    /// A leader lacks a record below the recorded mark.
    LacksTheMark,
    /// A leader lacks an acknowledged record, elected with the answer of a
    /// replica that is behind.
    CountedBehind,
    /// A leader lacks an acknowledged record for any other reason.
    Lacks,
    /// An acknowledged record is on no replica any more, whoever leads.
    OnNoDisk,
    /// A replica whose disk never went back holds less than its position. It
    /// would be refused for nothing.
    FalselyBehind,
    /// A replica has the confirmed record, and is said to have another one.
    TakenForAnother,
    /// See [`World::refused_for_good`].
    RefusedForGood,
    /// See [`World::given_up_beside_a_holder`].
    GivenUpBesideAHolder,
}

// A failed search prints them, and nothing else reads them.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug)]
enum Step {
    Append,
    Store(u8),
    StoreAndConfirm(u8),
    Renew,
    RenewalRefused,
    LeaderStops,
    Copy(u8),
    GoesBack(u8),
    GoesBackWithMemory(u8),
    /// The candidate, a bit for each replica that answers it, and the outcome.
    Elect(u8, u8, bool),
    Attest(u8),
    AcceptLoss(u8),
}

struct Found {
    worlds: usize,
    /// The first and so a shortest way to each thing that went wrong.
    wrong: Vec<(Wrong, Vec<Step>)>,
}

impl Found {
    fn kinds(&self) -> Vec<Wrong> {
        let mut kinds: Vec<Wrong> = self.wrong.iter().map(|(wrong, _)| *wrong).collect();
        kinds.sort_unstable();
        kinds
    }
}

fn node(index: u8) -> Uuid {
    Uuid::from_u128(u128::from(index) + 1)
}

/// What metadata has, as it keeps it. The model has of the grant that stated a
/// place only whether it was a later one than that of the record.
fn recorded(world: &World, bounds: Bounds) -> Option<RangeReplicaPositionsRecord> {
    let epoch = u64::from(world.epoch);
    let recorded = |place: Place| RecordedOffset {
        offset: u64::from(place.offset),
        epoch: u64::from(place.epoch),
        confirmed_under: match place.inherited || place.epoch == 0 {
            true => epoch,
            false => u64::from(place.epoch),
        },
    };
    (world.kept.mark.offset > 0).then(|| RangeReplicaPositionsRecord {
        reported_under: epoch,
        reported_at_ms: 0,
        mark: recorded(world.kept.mark),
        positions: (0..bounds.replicas)
            .filter(|index| world.kept.positions[usize::from(*index)].offset > 0)
            .map(|index| RecordedPosition {
                node_uuid: node(index),
                confirmed: recorded(world.kept.positions[usize::from(index)]),
            })
            .collect(),
    })
}

/// What metadata has after the leader's renewal, by the code that ships.
fn after_renewal(
    world: &World,
    leader: &Leader,
    rules: Rules,
    bounds: Bounds,
) -> Result<Kept, MetadataError> {
    let own = world.logs[usize::from(leader.node)];
    let epoch = u64::from(world.epoch);
    let place = |offset: u8| {
        let place = own.place(offset);
        ConfirmedOffset {
            offset: u64::from(place.offset),
            epoch: u64::from(place.epoch),
        }
    };
    let mark = match rules.not_above_the_mark {
        true => leader.mark,
        false => leader.confirmed.iter().copied().fold(leader.mark, u8::max),
    };
    let followers: Vec<FollowerPosition> = (0..bounds.replicas)
        .filter(|follower| *follower != leader.node)
        .map(|follower| FollowerPosition {
            node_uuid: node(follower),
            confirmed: place(leader.confirmed[usize::from(follower)].min(mark)),
        })
        .collect();
    let current = recorded(world, bounds);
    let report = PositionReport {
        holder_node_uuid: node(leader.node),
        fencing_epoch: epoch,
        issued_at_ms: 0,
        holder_log_end: match rules.holder_has_the_mark {
            true => u64::from(own.len),
            false => u64::MAX,
        },
        mark: place(mark),
        followers: &followers,
    };
    let current = current.as_ref().filter(|_| rules.larger_is_kept);
    let filed_below = match rules.filed_is_not_stated {
        true => u64::from(leader.filed_below),
        false => 0,
    };
    let Some(record) =
        RangeReplicaPositionsRecord::after_renewal(current, None, filed_below, &report)?
    else {
        return Ok(Kept::default());
    };
    let back = |recorded: &RecordedOffset| Place {
        offset: recorded.offset as u8,
        epoch: recorded.epoch as u8,
        inherited: recorded.epoch != 0 && recorded.epoch != recorded.confirmed_under,
    };
    let mut kept = Kept {
        mark: back(&record.mark),
        ..Kept::default()
    };
    for index in 0..bounds.replicas {
        if let Some(position) = record.position_of(node(index)) {
            kept.positions[usize::from(index)] = back(position);
        }
    }
    Ok(kept)
}

/// The world after `candidate` asked the replicas in `voters`, and whether it
/// leads. Its first fence carries its history if nothing that metadata has speaks
/// against it. If something does, the history goes out with a second one, once the
/// answers to the first let it lead: under an operator's word.
fn elect(world: &World, candidate: u8, voters: u8, rules: Rules, bounds: Bounds) -> (World, bool) {
    let own = world.logs[usize::from(candidate)];
    let agrees = recorded(world, bounds).is_none_or(|kept| own.agrees(&kept));
    let is_named = world.attested.is_some_and(|made| made.node == candidate);
    let may_cut = agrees
        || !rules.it_agrees_before_others_cut
        || (is_named && !rules.it_leads_before_others_cut);
    let (first, leads) = fence(world, candidate, voters, rules, bounds, may_cut);
    let (mut after, leads) = match leads && !may_cut {
        true => fence(world, candidate, voters, rules, bounds, true),
        false => (first, leads),
    };
    // What the first fence left is what the candidate decided on.
    let mark = world.kept.mark.offset;
    let has_all = |log: &Log| log.common(&world.acknowledged) >= mark;
    let mut others = (0..bounds.replicas).filter(|it| *it != candidate && voters & (1 << it) != 0);
    after.given_up_beside_a_holder = leads
        && accepts(world, candidate)
        && !has_all(&own)
        && others.any(|index| has_all(&first.logs[usize::from(index)]));
    (after, leads)
}

/// Whether an operator accepted for `node` that the records up to the mark are lost.
fn accepts(world: &World, node: u8) -> bool {
    let made = world.attested.filter(|made| made.node == node);
    made.and_then(|made| made.accepts)
        .is_some_and(|mark| mark.offset >= world.kept.mark.offset)
}

/// One fence of `candidate`, and what comes of the answers. `may_cut`: it carries the
/// history.
fn fence(
    world: &World,
    candidate: u8,
    voters: u8,
    rules: Rules,
    bounds: Bounds,
    may_cut: bool,
) -> (World, bool) {
    let mut world = *world;
    world.grants[usize::from(world.epoch)] = candidate;
    world.epoch += 1;
    let mut own = world.logs[usize::from(candidate)];
    let attested = world.attested.filter(|made| made.node == candidate);
    let accepted = accepts(&world, candidate);
    if bounds.replicas == 1 {
        let acts = accepted && rules.acceptance_need_not_be_named;
        promoted(&mut world, candidate, acts, None, rules);
        let leader = Leader {
            node: candidate,
            mark: own.len,
            began_at: own.len,
            accepted,
            ..Leader::default()
        };
        world.leader = Some(leader);
        return (world, true);
    }
    let asked: Vec<u8> = (0..bounds.replicas)
        .filter(|index| voters & (1 << index) != 0)
        .collect();
    // The fence: a replica gives up what the candidate's history overrules, and
    // one whose own history is the newer one answers without proof.
    // Without a history on either side nothing is proven, and an attestation is
    // what makes up for it. A fence without a history changes nothing, and who differs
    // from the candidate is not proven.
    let standing = recorded(&world, bounds).map(|kept| own.standing(&kept));
    let mut answers: Vec<(u8, u8, bool)> = Vec::new();
    for voter in &asked {
        let theirs = world.logs[usize::from(*voter)];
        if *voter != candidate && (own.has_no_history() || theirs.has_no_history()) {
            answers.push((*voter, theirs.len, false));
            continue;
        }
        let parts = own
            .held()
            .iter()
            .zip(theirs.held())
            .position(|(mine, other)| mine.filed != other.filed);
        let proven = match parts {
            None => true,
            Some(at) => {
                let newest = theirs.held()[at..].iter().map(|record| record.filed).max();
                let overruled = may_cut && Some(own.held()[at].filed) > newest;
                if overruled {
                    world.logs[usize::from(*voter)] = theirs.cut(at as u8);
                }
                overruled
            }
        };
        answers.push((*voter, world.logs[usize::from(*voter)].len, proven));
    }
    if let Some(kept) = recorded(&world, bounds).filter(|_| accepted) {
        // The record at the mark was compared by its epoch, and is the recorded one.
        let has_them = kept.mark.epoch != 0
            && !own.has_no_history()
            && own.standing(&kept) == Standing::HoldsTheMark;
        let mut others = asked.iter().filter(|voter| **voter != candidate);
        let beside_a_holder = others.any(|voter| world.logs[usize::from(*voter)].may_hold(&kept));
        if rules.acceptance_yields_to_a_holder && !has_them && beside_a_holder {
            return (world, false);
        }
    }
    let kept = world.kept;
    let may_lead = match standing.filter(|_| rules.candidate_holds_the_mark && !accepted) {
        None | Some(Standing::HoldsTheMark) => Some(true),
        Some(Standing::EndsBelow { .. }) => Some(false),
        Some(Standing::AnotherRecord(_)) => Some(!rules.epoch_is_compared),
        // Whether everybody answered is known below.
        Some(Standing::AnotherName(found)) => {
            let at = found.offset as usize - 1;
            let sent_again = |log: &Log| log.held().get(at).is_some_and(|it| it.sent_again);
            let same_bytes = sent_again(&own) && sent_again(&world.acknowledged);
            let waits = rules.another_name_waits
                && rules.epoch_is_compared
                && (rules.the_same_bytes_are_no_proof || !same_bytes);
            (!waits).then_some(true)
        }
    };
    let behind = |voter: u8, rules: Rules| {
        let log = world.logs[usize::from(voter)];
        voter != candidate && log.len > 0 && !log.holds(kept.positions[usize::from(voter)], rules)
    };
    let everyone = asked.len() == usize::from(bounds.replicas)
        && answers
            .iter()
            .all(|(_, end, proven)| *proven && (!rules.beyond_every_answer || *end <= own.len));
    if !may_lead.unwrap_or(everyone || attested.is_some()) {
        return (world, false);
    }
    let has_records = rules.candidate_holds_the_mark && kept.mark.offset > 0;
    let counts = |voter: u8, end: u8, proven: bool| {
        let set_aside = rules.behind_is_set_aside && !everyone && behind(voter, rules);
        let emptied = has_records && voter != candidate && end == 0;
        proven && !set_aside && !emptied
    };
    // The attestation makes up for a missing history, an empty replica and one
    // that is behind. It does not for a history that says otherwise.
    let made_up = |voter: u8, end: u8, proven: bool| {
        let unknown = own.has_no_history() || world.logs[usize::from(voter)].has_no_history();
        attested.is_some() && (proven || unknown) && !counts(voter, end, proven)
    };
    let named = (may_lead.is_none() && !everyone)
        || answers
            .iter()
            .any(|(voter, end, proven)| made_up(*voter, *end, *proven));
    let counted: Vec<(u8, u8)> = answers
        .iter()
        .filter(|(voter, end, proven)| {
            counts(*voter, *end, *proven) || made_up(*voter, *end, *proven)
        })
        .map(|(voter, end, _)| (*voter, *end))
        .collect();
    let majority = usize::from(bounds.replicas) / 2 + 1;
    let not_above = counted.iter().filter(|(_, end)| *end <= own.len).count();
    if counted.len() < majority || not_above < majority {
        return (world, false);
    }
    let counted_behind = !accepted && counted.iter().any(|(voter, _)| behind(*voter, Rules::ALL));
    let filed = named && own.has_no_history();
    if filed {
        own = own.filed_under(world.epoch);
    }
    // Whose records may still be somewhere: an earlier holder is out of the way
    // only if it answered and holds nothing of its epoch.
    let mut rival = 0;
    for epoch in (1..world.epoch).rev() {
        let holder = world.grants[usize::from(epoch) - 1];
        if holder == candidate && own.has(epoch) {
            continue;
        }
        let answered = asked.contains(&holder);
        let believed =
            !rules.behind_proves_no_absence || !rules.behind_is_set_aside || !behind(holder, rules);
        let theirs = world.logs[usize::from(holder)];
        if answered && believed && !theirs.has(epoch) && !theirs.has_no_history() {
            continue;
        }
        rival = epoch;
        break;
    }
    world.logs[usize::from(candidate)] = own;
    let acts = accepted && (named || rules.acceptance_need_not_be_named);
    promoted(&mut world, candidate, acts, named.then_some(filed), rules);
    world.leader = Some(Leader {
        node: candidate,
        confirmed: world.left_over[usize::from(candidate)],
        mark: 0,
        began_at: own.len,
        rival,
        unseen: false,
        counted_behind,
        filed_below: match filed {
            true => own.len,
            false => 0,
        },
        accepted,
        renewed: false,
    });
    (world, true)
}

/// What metadata does when the promotion of `node` is recorded: it uses the live
/// attestation up, and acts on it. `named`: the promotion needed it, and whether
/// the replica had no history and filed its whole log anew.
fn promoted(world: &mut World, node: u8, accepted: bool, named: Option<bool>, rules: Rules) {
    world.attested = None;
    world.was_attested |= named.is_some() || accepted;
    let forgets = named.is_some_and(|filed| match filed {
        true => rules.attested_epochs_are_forgotten,
        false => !rules.a_history_keeps_the_epochs,
    });
    if accepted {
        // That a replica is behind is forgotten as well, until a renewal records
        // the new positions.
        world.kept = Kept::default();
        world.gap |= world.disk == Disk::WentBack;
        let left = world.logs[usize::from(node)].common(&world.acknowledged);
        world.acknowledged = world.acknowledged.cut(left);
    } else if forgets {
        let kept = &mut world.kept;
        for place in kept.positions.iter_mut().chain([&mut kept.mark]) {
            place.epoch = 0;
            place.inherited = false;
        }
    }
}

/// An operator attests a promotion where that is true, or accepts a loss for any
/// replica. Whether it was needed is not asked.
fn attest(world: &World, bounds: Bounds, steps: &mut Vec<(Step, World)>) {
    if !bounds.operator || world.attested.is_some() {
        return;
    }
    let with = |node, accepts| World {
        attested: Some(Attested { node, accepts }),
        ..*world
    };
    for node in 0..bounds.replicas {
        steps.push((Step::AcceptLoss(node), with(node, Some(world.kept.mark))));
        let holds = world.logs[usize::from(node)].common(&world.acknowledged);
        if holds == world.acknowledged.len || bounds.operator_errs {
            steps.push((Step::Attest(node), with(node, None)));
        }
    }
}

fn steps(world: &World, rules: Rules, bounds: Bounds) -> Vec<(Step, World)> {
    let mut steps = Vec::new();
    match world.leader {
        Some(leader) => lead(world, leader, rules, bounds, &mut steps),
        None if world.epoch < bounds.epochs => {
            attest(world, bounds, &mut steps);
            for candidate in 0..bounds.replicas {
                for voters in 1..1u8 << bounds.replicas {
                    let alone = voters.count_ones() < 2 && bounds.replicas > 1;
                    if voters & (1 << candidate) == 0 || alone {
                        continue;
                    }
                    let (next, leads) = elect(world, candidate, voters, rules, bounds);
                    steps.push((Step::Elect(candidate, voters, leads), next));
                }
            }
        }
        None => {}
    }
    match world.disk {
        Disk::NeverCopied => {
            for index in 0..bounds.replicas {
                let led = world.leader.filter(|leader| leader.node == index);
                steps.push((
                    Step::Copy(index),
                    World {
                        disk: Disk::Copied(Copied {
                            node: index,
                            log: world.logs[usize::from(index)],
                            led: led
                                .filter(|_| bounds.with_memory)
                                .map(|leader| (world.epoch, leader)),
                        }),
                        ..*world
                    },
                ));
            }
        }
        Disk::Copied(copied) if copied.log != world.logs[usize::from(copied.node)] => {
            go_back(world, copied, rules, &mut steps);
        }
        Disk::Copied(_) | Disk::WentBack => {}
    }
    steps
}

/// The world without its leader.
fn stopped(world: &World, leader: &Leader, rules: Rules) -> World {
    let mut next = World {
        leader: None,
        ..*world
    };
    if !rules.each_grant_counts_anew {
        next.left_over[usize::from(leader.node)] = leader.confirmed;
    }
    next
}

fn lead(
    world: &World,
    leader: Leader,
    rules: Rules,
    bounds: Bounds,
    steps: &mut Vec<(Step, World)>,
) {
    let own = world.logs[usize::from(leader.node)];
    let alone = bounds.replicas == 1;
    let waits = alone && rules.lone_leader_renews_first && !leader.renewed;
    if own.len < bounds.log && !waits {
        let mut next = *world;
        next.logs[usize::from(leader.node)].push(Record {
            epoch: world.epoch,
            again: leader.unseen,
            filed: world.epoch,
            sent_again: false,
        });
        next.rewritten |= leader.unseen && own.len < world.acknowledged.len;
        // What the only replica has synced is acknowledged.
        if alone {
            let own = next.logs[usize::from(leader.node)];
            next.leader = Some(Leader {
                mark: own.len,
                ..leader
            });
            if own.common(&world.acknowledged) == world.acknowledged.len {
                next.acknowledged = own;
            }
        }
        steps.push((Step::Append, next));
    }
    for follower in (0..bounds.replicas).filter(|index| *index != leader.node) {
        let at = usize::from(follower);
        let theirs = world.logs[at];
        let same = own.common(&theirs);
        let confirmed = leader.confirmed[at];
        let mut next = *world;
        let mut held = own.len;
        if same < own.len {
            // A log without a history gets none for what is added to it.
            let mut record = own.held()[usize::from(same)];
            let mut copy = theirs.cut(same);
            if copy.has_no_history() {
                record.filed = 0;
            }
            copy.push(record);
            next.logs[at] = copy;
            held = same + 1;
            steps.push((Step::Store(follower), next));
        }
        if held <= confirmed {
            continue;
        }
        let mut leader = leader;
        leader.confirmed[at] = held;
        let majority = nth_largest(&leader, bounds).min(own.len);
        let may_commit = majority > leader.began_at || own.place(majority).epoch >= leader.rival;
        if majority > leader.mark && may_commit {
            leader.mark = majority;
            let extends = own.common(&world.acknowledged) == world.acknowledged.len;
            if !leader.unseen && extends && majority > world.acknowledged.len {
                next.acknowledged = own.cut(majority);
            }
        }
        next.leader = Some(leader);
        steps.push((Step::StoreAndConfirm(follower), next));
    }
    match after_renewal(world, &leader, rules, bounds) {
        Ok(kept) => steps.push((
            Step::Renew,
            World {
                kept,
                leader: Some(Leader {
                    unseen: false,
                    renewed: bounds.replicas == 1,
                    ..leader
                }),
                ..*world
            },
        )),
        Err(_) => {
            let mut next = stopped(world, &leader, rules);
            next.refused_for_good = leader.accepted;
            steps.push((Step::RenewalRefused, next));
        }
    }
    steps.push((Step::LeaderStops, stopped(world, &leader, rules)));
}

/// The offset that the leader and enough followers for a majority have.
fn nth_largest(leader: &Leader, bounds: Bounds) -> u8 {
    let mut confirmed: Vec<u8> = (0..bounds.replicas)
        .filter(|index| *index != leader.node)
        .map(|index| leader.confirmed[usize::from(index)])
        .collect();
    confirmed.sort_unstable();
    confirmed[confirmed.len() - usize::from(bounds.replicas) / 2]
}

/// The copied disk is put back. A process reads its disk when it starts, so a
/// leader is gone then, unless its memory goes back too.
fn go_back(world: &World, copied: Copied, rules: Rules, steps: &mut Vec<(Step, World)>) {
    let at = usize::from(copied.node);
    let lost = world.logs[at];
    let position = world.kept.positions[at].offset;
    let mut next = *world;
    next.logs[at] = copied.log;
    next.disk = Disk::WentBack;
    next.gap |= lost.len > lost.common(&copied.log).max(position);
    let leads = world.leader.filter(|leader| leader.node == copied.node);
    let stands = match leads {
        Some(leader) => stopped(&next, &leader, rules),
        None => next,
    };
    steps.push((Step::GoesBack(copied.node), stands));
    if let (Some(_), Some((epoch, led))) = (leads, copied.led) {
        if epoch == world.epoch {
            next.leader = Some(Leader {
                unseen: true,
                ..led
            });
            steps.push((Step::GoesBackWithMemory(copied.node), next));
        }
    }
}

/// What is wrong with the world as it stands.
fn judge(world: &World, bounds: Bounds) -> Option<Wrong> {
    if world.refused_for_good {
        return Some(Wrong::RefusedForGood);
    }
    if world.given_up_beside_a_holder {
        return Some(Wrong::GivenUpBesideAHolder);
    }
    for index in 0..usize::from(bounds.replicas) {
        let (log, place) = (world.logs[index], world.kept.positions[index]);
        let intact = world.disk != Disk::WentBack && !world.was_attested;
        if intact && !log.holds(place, Rules::ALL) {
            return Some(Wrong::FalselyBehind);
        }
        let has_it = log.common(&world.acknowledged) >= place.offset;
        if place.offset > 0 && has_it && log.is_another(place) {
            return Some(Wrong::TakenForAnother);
        }
        // A candidate is measured against the places of all the others.
        let has_all = log.common(&world.acknowledged) >= world.kept.mark.offset;
        let standing = recorded(world, bounds).map(|kept| log.standing(&kept));
        if has_all && matches!(standing, Some(Standing::AnotherRecord(_))) {
            return Some(Wrong::TakenForAnother);
        }
    }
    let has_all = |log: &Log| log.common(&world.acknowledged) == world.acknowledged.len;
    // The only disk of a range of one is the one that went back.
    let known = !world.gap && !world.rewritten && bounds.replicas > 1;
    let Some(leader) = world.leader.filter(|leader| !leader.unseen) else {
        let held = world.logs[..usize::from(bounds.replicas)]
            .iter()
            .any(has_all);
        return (known && !held).then_some(Wrong::OnNoDisk);
    };
    // Nobody can tell the only replica of a range that it lost records before
    // its first renewal does.
    if bounds.replicas == 1 && !leader.renewed {
        return None;
    }
    let holds = world.logs[usize::from(leader.node)].common(&world.acknowledged);
    if holds == world.acknowledged.len {
        return None;
    }
    Some(if world.rewritten {
        Wrong::Rewritten
    } else if holds < world.kept.mark.offset {
        Wrong::LacksTheMark
    } else if leader.counted_behind {
        Wrong::CountedBehind
    } else if world.gap {
        Wrong::Gap
    } else {
        Wrong::Lacks
    })
}

/// One world for the six that differ only in which of three nodes is which.
fn canonical(world: World, bounds: Bounds) -> World {
    const ORDERS: [[u8; 3]; 6] = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    if bounds.replicas != 3 {
        return world;
    }
    let renamed = |to: &[u8; 3]| {
        let name = |index: u8| to[usize::from(index)];
        let rename = |leader: Leader| {
            let mut renamed = Leader {
                node: name(leader.node),
                ..leader
            };
            for (index, at) in to.iter().enumerate() {
                renamed.confirmed[usize::from(*at)] = leader.confirmed[index];
            }
            renamed
        };
        let mut next = world;
        for (index, at) in to.iter().enumerate() {
            let at = usize::from(*at);
            next.logs[at] = world.logs[index];
            next.kept.positions[at] = world.kept.positions[index];
            for (other, to_other) in to.iter().enumerate() {
                next.left_over[at][usize::from(*to_other)] = world.left_over[index][other];
            }
        }
        for grant in 0..usize::from(world.epoch) {
            next.grants[grant] = name(world.grants[grant]);
        }
        next.leader = world.leader.map(rename);
        next.attested = world.attested.map(|made| Attested {
            node: name(made.node),
            ..made
        });
        if let Disk::Copied(copied) = world.disk {
            next.disk = Disk::Copied(Copied {
                node: name(copied.node),
                led: copied.led.map(|(epoch, leader)| (epoch, rename(leader))),
                ..copied
            });
        }
        next
    };
    ORDERS.iter().map(renamed).min().unwrap_or(world)
}

/// Every order of steps from `start`, to the depth of `bounds`. A world that is
/// wrong is not followed further.
fn search(start: World, rules: Rules, bounds: Bounds) -> Found {
    let start = canonical(start, bounds);
    let mut seen: HashMap<World, usize> = HashMap::from([(start, 0)]);
    let mut came_by: Vec<Option<(usize, Step)>> = vec![None];
    let mut edge = vec![start];
    let mut wrong: Vec<(Wrong, Vec<Step>)> = Vec::new();
    for _ in 0..bounds.depth {
        let mut beyond = Vec::new();
        for world in edge {
            let from = seen[&world];
            for (step, next) in steps(&world, rules, bounds) {
                let next = canonical(next, bounds);
                if seen.contains_key(&next) {
                    continue;
                }
                seen.insert(next, came_by.len());
                came_by.push(Some((from, step)));
                let Some(kind) = judge(&next, bounds) else {
                    beyond.push(next);
                    continue;
                };
                if wrong.iter().all(|(known, _)| *known != kind) {
                    let mut way = Vec::new();
                    let mut at = came_by.len() - 1;
                    while let Some((before, step)) = came_by[at] {
                        way.push(step);
                        at = before;
                    }
                    way.reverse();
                    wrong.push((kind, way));
                }
            }
        }
        edge = beyond;
    }
    Found {
        worlds: seen.len(),
        wrong,
    }
}

const THREE: Bounds = Bounds {
    replicas: 3,
    log: 2,
    epochs: 3,
    depth: 9,
    with_memory: false,
    operator: false,
    operator_errs: false,
};

/// Three empty replicas, the first of them elected.
fn from_the_start() -> World {
    World {
        leader: Some(Leader::default()),
        epoch: 1,
        ..World::default()
    }
}

fn place(offset: u8, epoch: u8) -> Place {
    Place {
        offset,
        epoch,
        inherited: false,
    }
}

/// All three hold one record, and metadata knows it.
fn from_one_record() -> World {
    let first = place(1, 1);
    let mut world = from_the_start();
    for index in 0..3 {
        world.logs[index] = Log::of(&[1]);
        world.kept.positions[index] = first;
    }
    world.kept.mark = first;
    world.acknowledged = Log::of(&[1]);
    world.leader = Some(Leader {
        confirmed: [0, 1, 1, 0, 0],
        mark: 1,
        ..Leader::default()
    });
    world
}

/// The order of Raft's figure 8, at the point where the first leader is back:
/// node 0 wrote a record alone, node 1 another one at the same offset under the
/// next epoch, and node 0 leads the third without having heard of it.
fn from_a_rival_record() -> World {
    let mut world = World {
        epoch: 3,
        grants: [0, 1, 0, 0, 0],
        ..World::default()
    };
    world.logs[0] = Log::of(&[1]);
    world.logs[1] = Log::of(&[2]);
    world.leader = Some(Leader {
        began_at: 1,
        rival: 2,
        ..Leader::default()
    });
    world
}

fn expect_only_the_gap(name: &str, start: World, bounds: Bounds) {
    let found = search(start, Rules::ALL, bounds);
    assert!(
        found.worlds > 1_000,
        "{name}: only {} worlds were reached",
        found.worlds
    );
    assert_eq!(
        found.kinds(),
        vec![Wrong::Gap],
        "{name}, {} worlds: {:?}",
        found.worlds,
        found.wrong
    );
}

fn expect_without(what: &str, start: World, rules: Rules, bounds: Bounds, expected: Wrong) {
    let found = search(start, rules, bounds);
    assert!(
        found.kinds().contains(&expected),
        "without the rule that {what}, {} worlds were searched and {expected:?} was not among {:?}",
        found.worlds,
        found.wrong
    );
}

/// With every rule, no order of events to this depth loses an acknowledged
/// record except by the gap, and no replica whose disk was never put back is
/// taken for one that is behind.
#[test]
fn with_every_rule_only_the_gap_is_left() {
    expect_only_the_gap("from the start", from_the_start(), THREE);
    expect_only_the_gap(
        "from one record",
        from_one_record(),
        Bounds {
            log: 3,
            epochs: 2,
            depth: 11,
            ..THREE
        },
    );
    expect_only_the_gap(
        "from a rival record",
        from_a_rival_record(),
        Bounds {
            epochs: 5,
            depth: 7,
            ..THREE
        },
    );
}

#[test]
fn a_candidate_that_ignores_the_mark_loses_a_recorded_record() {
    let rules = Rules {
        candidate_holds_the_mark: false,
        ..Rules::ALL
    };
    let (start, bounds) = (from_the_start(), Bounds { depth: 6, ..THREE });
    expect_without(
        "a candidate holds the mark",
        start,
        rules,
        bounds,
        Wrong::LacksTheMark,
    );
}

/// An offset alone is a count: another leader's record at the mark's offset
/// looks like the one that was confirmed.
#[test]
fn a_mark_without_its_epoch_is_satisfied_by_another_record() {
    let mut start = World {
        epoch: 2,
        grants: [0, 1, 0, 0, 0],
        ..World::default()
    };
    start.logs[0] = Log::of(&[1, 1]);
    start.logs[1] = Log::of(&[1, 2]);
    start.logs[2] = Log::of(&[1]);
    start.leader = Some(Leader {
        node: 1,
        began_at: 1,
        ..Leader::default()
    });
    let rules = Rules {
        epoch_is_compared: false,
        ..Rules::ALL
    };
    let bounds = Bounds { depth: 6, ..THREE };
    expect_without(
        "the epoch is compared",
        start,
        rules,
        bounds,
        Wrong::LacksTheMark,
    );
    assert_eq!(search(start, Rules::ALL, bounds).kinds(), vec![Wrong::Gap]);
}

#[test]
fn a_replica_that_is_behind_must_not_count() {
    let bounds = Bounds {
        log: 3,
        epochs: 2,
        depth: 9,
        ..THREE
    };
    let counted = Rules {
        behind_is_set_aside: false,
        ..Rules::ALL
    };
    let start = from_one_record();
    expect_without(
        "it is set aside",
        start,
        counted,
        bounds,
        Wrong::CountedBehind,
    );
    let below_an_answer = Rules {
        beyond_every_answer: false,
        ..Rules::ALL
    };
    expect_without(
        "its leader is beyond every answer",
        start,
        below_an_answer,
        bounds,
        Wrong::CountedBehind,
    );
}

/// The earlier leader has to be one of a minority that is not needed for the
/// election, and its record on a replica that did not answer, so three replicas
/// do not show this. Of these five, node 1 led epoch 2, put a record on node 2
/// that nobody else has, and lost it with the rest of its disk.
#[test]
fn a_replica_that_is_behind_proves_nothing_about_what_it_wrote() {
    let confirmed = place(2, 1);
    let mut start = World {
        epoch: 2,
        grants: [0, 1, 0, 0, 0],
        kept: Kept {
            mark: confirmed,
            positions: [confirmed; MOST_REPLICAS],
        },
        acknowledged: Log::of(&[1, 1]),
        disk: Disk::WentBack,
        ..World::default()
    };
    start.logs = [
        Log::of(&[1, 1, 1]),
        Log::of(&[1]),
        Log::of(&[1, 1, 2]),
        Log::of(&[1, 1]),
        Log::of(&[1, 1]),
    ];
    let bounds = Bounds {
        replicas: 5,
        log: 3,
        epochs: 4,
        depth: 5,
        ..THREE
    };
    let rules = Rules {
        behind_proves_no_absence: false,
        ..Rules::ALL
    };
    expect_without("it proves no absence", start, rules, bounds, Wrong::Lacks);
    let found = search(start, Rules::ALL, bounds);
    assert_eq!(found.kinds(), vec![], "{:?}", found.wrong);
}

/// The two rules that keep a position true: what one follower has is not yet
/// safe from being cut, and what it confirmed to an earlier grant may have been
/// cut since.
///
/// The first is shown without the rule that a candidate agrees before the others cut.
/// With it, nobody cuts what is recorded, also where it was never acknowledged. The
/// candidate with the newer record then waits for no reason.
#[test]
fn a_position_that_is_not_under_the_mark_refuses_an_intact_replica() {
    let bounds = Bounds {
        epochs: 5,
        depth: 8,
        ..THREE
    };
    let start = from_a_rival_record();
    let raw = Rules {
        not_above_the_mark: false,
        it_agrees_before_others_cut: false,
        ..Rules::ALL
    };
    let shallow = Bounds { depth: 4, ..bounds };
    expect_without(
        "it is under the mark",
        start,
        raw,
        shallow,
        Wrong::FalselyBehind,
    );
    let carried_over = Rules {
        each_grant_counts_anew: false,
        ..Rules::ALL
    };
    expect_without(
        "it is of this grant",
        start,
        carried_over,
        bounds,
        Wrong::FalselyBehind,
    );
}

/// A new leader has heard of fewer confirmations than the one before. Were its
/// report taken as it is, a replica that lost records would be counted again.
#[test]
fn a_smaller_position_must_not_replace_a_larger_one() {
    let mut start = from_the_start();
    start.logs[0] = Log::of(&[1, 1]);
    start.logs[1] = Log::of(&[1, 1]);
    start.acknowledged = Log::of(&[1, 1]);
    start.leader = Some(Leader {
        confirmed: [0, 2, 0, 0, 0],
        mark: 2,
        ..Leader::default()
    });
    start.disk = Disk::Copied(Copied {
        node: 0,
        log: Log::of(&[1]),
        led: None,
    });
    let bounds = Bounds { depth: 7, ..THREE };
    let rules = Rules {
        larger_is_kept: false,
        ..Rules::ALL
    };
    expect_without("the larger is kept", start, rules, bounds, Wrong::Lacks);
    assert_eq!(search(start, Rules::ALL, bounds).kinds(), vec![Wrong::Gap]);
}

/// A leader that goes back with its memory does not restart, so no election
/// judges it, and its next renewal is what stops it. It stops it unless the
/// leader has written as many records again by then. Those are other records
/// under the same epoch, and nothing here tells them from the lost ones.
#[test]
fn a_leader_that_went_back_with_its_memory_is_refused_at_its_next_renewal() {
    let bounds = Bounds {
        epochs: 2,
        depth: 8,
        with_memory: true,
        ..THREE
    };
    let found = search(from_the_start(), Rules::ALL, bounds);
    assert_eq!(
        found.kinds(),
        vec![Wrong::Gap, Wrong::Rewritten],
        "{:?}",
        found.wrong
    );
    let rules = Rules {
        holder_has_the_mark: false,
        ..Rules::ALL
    };
    let bounds = Bounds { depth: 6, ..bounds };
    expect_without(
        "metadata refuses the renewal",
        from_the_start(),
        rules,
        bounds,
        Wrong::LacksTheMark,
    );
}

/// Three replicas that confirmed one record to the first leader, which is gone.
/// It has a history of its log, and the other two are of a release that kept
/// none, so nobody leads without an operator.
fn without_a_history() -> World {
    let mut world = from_one_record();
    world.leader = None;
    for index in [1, 2] {
        world.logs[index] = world.logs[index].filed_under(0);
    }
    world
}

const OPERATOR: Bounds = Bounds {
    depth: 8,
    operator: true,
    ..THREE
};

/// An operator who says what is true, or accepts a loss for any replica at any
/// time, makes nothing worse: no acknowledged record goes that was not given up,
/// no replica that has the confirmed records is said to have others, and the
/// leader for which a loss was accepted is renewed. Where two of the replicas have no
/// history not even the gap is reached in as many steps: a loss is not used while one of
/// them answers, which may have all that was acknowledged.
#[test]
fn an_attestation_and_an_accepted_loss_leave_only_the_gap() {
    for (name, start, left) in [
        ("without a history", without_a_history(), vec![]),
        (
            "with one",
            World {
                leader: None,
                ..from_one_record()
            },
            vec![Wrong::Gap],
        ),
    ] {
        let found = search(start, Rules::ALL, OPERATOR);
        assert!(found.worlds > 1_000, "{name}: {} worlds", found.worlds);
        assert_eq!(found.kinds(), left, "{name}: {:?}", found.wrong);
    }
}

/// A leader without a history files all it has under its own epoch. An epoch
/// recorded before, and the name that it gives the same records itself, would
/// each set replicas aside that lack nothing.
#[test]
fn an_epoch_from_before_an_attestation_takes_a_record_for_another() {
    let bounds = Bounds {
        depth: 6,
        ..OPERATOR
    };
    for (what, rules) in [
        (
            "the epochs are forgotten",
            Rules {
                attested_epochs_are_forgotten: false,
                ..Rules::ALL
            },
        ),
        (
            "the new name is not stated",
            Rules {
                filed_is_not_stated: false,
                ..Rules::ALL
            },
        ),
    ] {
        let start = without_a_history();
        expect_without(what, start, rules, bounds, Wrong::TakenForAnother);
    }
}

/// Two nodes led, and the second one put its record in the place of the first
/// one's on node 0. An old copy of node 0 still has the other record.
fn from_a_replaced_record() -> World {
    let mut world = World {
        epoch: 2,
        grants: [0, 1, 0, 0, 0],
        acknowledged: Log::of(&[1, 2]),
        disk: Disk::Copied(Copied {
            node: 0,
            log: Log::of(&[1, 1]),
            led: None,
        }),
        ..World::default()
    };
    world.logs[0] = Log::of(&[1, 2]);
    world.logs[1] = Log::of(&[1, 2]);
    world.logs[2] = Log::of(&[1]);
    world
}

const AN_OLD_COPY_STANDS: Bounds = Bounds {
    epochs: 4,
    depth: 7,
    ..THREE
};

fn expect_only_the_gap_from_an_old_copy(what: &str, start: World, rules: Rules, bounds: Bounds) {
    let found = search(start, rules, bounds);
    assert!(
        found.kinds().iter().all(|kind| *kind == Wrong::Gap),
        "{what}: {:?}",
        found.wrong
    );
}

/// Node 0 confirmed the second record to node 1, which wrote it, and leads next. So
/// the mark it states is another leader's record. Then its old copy is put back,
/// which has another record there, and node 1 does not answer. As an offset alone
/// the mark would be satisfied, and node 2 would vote for it.
#[test]
fn a_candidate_with_another_name_for_the_mark_waits_for_every_replica() {
    let start = from_a_replaced_record();
    let bounds = AN_OLD_COPY_STANDS;
    expect_only_the_gap_from_an_old_copy("it waits", start, Rules::ALL, bounds);
    let rules = Rules {
        another_name_waits: false,
        ..Rules::ALL
    };
    expect_without("it waits", start, rules, bounds, Wrong::LacksTheMark);
}

/// The same, and both second records are the same bytes: a producer sent them
/// again after its first leader was gone. What is below them is not the same. The
/// second leader wrote both of its records anew, so a comparison of the last
/// record, or of a digest of it, finds no difference where the first one is lost.
#[test]
fn the_same_bytes_at_the_mark_do_not_prove_what_is_below() {
    let mut start = from_a_replaced_record();
    let newer = Log::of(&[2, 2]).and_the_last_was_sent_again();
    start.acknowledged = newer;
    start.logs[0] = newer;
    start.logs[1] = newer;
    start.disk = Disk::Copied(Copied {
        node: 0,
        log: Log::of(&[1, 1]).and_the_last_was_sent_again(),
        led: None,
    });
    let bounds = AN_OLD_COPY_STANDS;
    expect_only_the_gap_from_an_old_copy("it waits", start, Rules::ALL, bounds);
    let rules = Rules {
        the_same_bytes_are_no_proof: false,
        ..Rules::ALL
    };
    expect_without(
        "the same bytes are no proof",
        start,
        rules,
        bounds,
        Wrong::LacksTheMark,
    );
}

/// Node 2 led epoch 2 and wrote a record that nobody else has. Its disk was copied
/// then. Node 0 led before and after, and had `acknowledged` confirmed by node 2, which
/// gave its own record up for them. Node 1 has the first record only. Metadata does not
/// know any of it yet.
fn from_a_record_that_lost(acknowledged: Log, epoch: u8) -> World {
    let mut world = World {
        epoch,
        grants: [0, 2, 0, 0, 0],
        acknowledged,
        disk: Disk::Copied(Copied {
            node: 2,
            log: Log::of(&[1, 2]),
            led: None,
        }),
        leader: Some(Leader {
            confirmed: [0, 0, acknowledged.len, 0, 0],
            mark: acknowledged.len,
            began_at: 2,
            ..Leader::default()
        }),
        ..World::default()
    };
    world.logs[0] = acknowledged;
    world.logs[1] = Log::of(&[1]);
    world.logs[2] = acknowledged;
    world
}

/// Then the old copy is put back. Its second record is of a newer epoch than the
/// acknowledged one, so its history says that node 0 has to give that up. If node 0
/// does, the record is on no disk any more, also when node 2 is refused. And if
/// everybody answers then, everybody agrees, and it leads.
#[test]
fn a_candidate_that_lacks_a_record_makes_nobody_else_give_it_up() {
    let rules = Rules {
        it_agrees_before_others_cut: false,
        ..Rules::ALL
    };
    let bounds = Bounds {
        log: 3,
        epochs: 5,
        depth: 6,
        ..THREE
    };
    let what = "it agrees before the others cut";
    // As many records as the copy has, and one more.
    let as_many = from_a_record_that_lost(Log::of(&[1, 1]), 4);
    expect_without(what, as_many, rules, bounds, Wrong::LacksTheMark);
    let more = from_a_record_that_lost(Log::of(&[1, 1, 1]), 4);
    for start in [as_many, more] {
        expect_without(what, start, rules, bounds, Wrong::OnNoDisk);
        expect_only_the_gap_from_an_old_copy(what, start, Rules::ALL, bounds);
    }
}

/// The same from one step earlier: node 0 leads epoch 3, node 2 still has the record of
/// epoch 2, and nobody was told that the second record of node 0 is safe. So it takes one
/// more election before it can be, and the search finds that itself. The bound is what
/// these steps need, and says nothing of longer orders.
#[test]
fn the_same_from_before_the_record_was_acknowledged() {
    let mut start = from_a_record_that_lost(Log::of(&[1, 1]), 3);
    start.acknowledged = Log::of(&[1]);
    start.logs[2] = Log::of(&[1, 2]);
    start.leader = Some(Leader {
        began_at: 2,
        rival: 2,
        ..Leader::default()
    });
    let bounds = Bounds {
        epochs: 5,
        depth: 8,
        ..THREE
    };
    let what = "it agrees before the others cut";
    expect_only_the_gap_from_an_old_copy(what, start, Rules::ALL, bounds);
    let rules = Rules {
        it_agrees_before_others_cut: false,
        ..Rules::ALL
    };
    expect_without(what, start, rules, bounds, Wrong::OnNoDisk);
}

/// An operator attests the log of the replica that went back, by mistake. It ends below
/// the mark, so it does not lead. If the others give their records up for it before that
/// is found, nobody has them any more.
#[test]
fn a_wrong_word_of_an_operator_takes_no_record_from_another_replica() {
    let acknowledged = Log::of(&[1, 1, 1]);
    let mut start = from_a_record_that_lost(acknowledged, 4);
    start.leader = None;
    start.kept.mark = place(3, 1);
    start.kept.positions = [
        place(3, 1),
        place(0, 0),
        place(3, 1),
        place(0, 0),
        place(0, 0),
    ];
    let bounds = Bounds {
        log: 3,
        epochs: 5,
        depth: 4,
        operator: true,
        operator_errs: true,
        ..THREE
    };
    let found = search(start, Rules::ALL, bounds);
    assert!(
        !found.kinds().contains(&Wrong::OnNoDisk),
        "{:?}",
        found.wrong
    );
    let rules = Rules {
        it_leads_before_others_cut: false,
        ..Rules::ALL
    };
    let what = "it leads before the others cut";
    expect_without(what, start, rules, bounds, Wrong::OnNoDisk);
}

/// An operator accepts the loss for the replica that went back, while node 0 was down.
/// Then node 0 is back with all that is acknowledged. Node 1 agrees with the candidate,
/// and the two are a majority. If that is enough, node 0 gives its records up, which are
/// on no other disk. The same if the log of the candidate has no record of its own.
#[test]
fn an_accepted_loss_takes_nothing_from_a_replica_with_the_acknowledged_records() {
    let acknowledged = Log::of(&[1, 1, 1]);
    let mut went_back = from_a_record_that_lost(acknowledged, 4);
    went_back.leader = None;
    went_back.kept.mark = place(3, 1);
    went_back.kept.positions[0] = place(3, 1);
    went_back.kept.positions[2] = place(3, 1);
    let mut is_short = went_back;
    is_short.logs[2] = Log::of(&[1, 1]);
    is_short.disk = Disk::WentBack;
    let bounds = Bounds {
        log: 3,
        epochs: 5,
        depth: 4,
        operator: true,
        ..THREE
    };
    let rules = Rules {
        acceptance_yields_to_a_holder: false,
        ..Rules::ALL
    };
    let what = "an acceptance yields to a replica with the records";
    for start in [went_back, is_short] {
        let found = search(start, Rules::ALL, bounds);
        assert!(found.worlds > 100, "{} worlds", found.worlds);
        let given_up = [Wrong::GivenUpBesideAHolder, Wrong::OnNoDisk];
        assert!(
            found.kinds().iter().all(|kind| !given_up.contains(kind)),
            "{:?}",
            found.wrong
        );
        expect_without(what, start, rules, bounds, Wrong::GivenUpBesideAHolder);
    }
}

/// What it costs that an epoch is unknown. The offset alone is left, and an old
/// copy with another record at just that offset satisfies it. It lasts until a
/// record of the new leader is confirmed. Here the epoch was known, and an
/// operator's word made it unknown. Node 2 has a new disk, so node 1 leads only
/// with such a word. It has a history, so its epochs need not be forgotten, and
/// are not.
#[test]
fn a_mark_without_an_epoch_is_an_offset_alone() {
    let mut start = from_a_replaced_record();
    start.logs[2] = Log::default();
    start.kept.mark = place(2, 2);
    start.kept.positions[0] = place(2, 2);
    start.kept.positions[1] = place(2, 2);
    let bounds = Bounds {
        operator: true,
        ..AN_OLD_COPY_STANDS
    };
    expect_only_the_gap_from_an_old_copy("with a history", start, Rules::ALL, bounds);
    let always = Rules {
        a_history_keeps_the_epochs: false,
        ..Rules::ALL
    };
    expect_without(
        "a history keeps the epochs",
        start,
        always,
        bounds,
        Wrong::LacksTheMark,
    );

    // Without its history node 1 files all it has anew. What is left of the gap.
    start.logs[1] = start.logs[1].filed_under(0);
    expect_without(
        "an operator's word makes an epoch unknown",
        start,
        Rules::ALL,
        bounds,
        Wrong::LacksTheMark,
    );
}

/// A range with one replica. Nobody is asked when it is promoted, so what it has
/// lost shows at its first renewal. Unless the loss is accepted then, it is
/// granted the range and refused again for ever.
#[test]
fn the_only_replica_leads_again_once_its_loss_is_accepted() {
    let bounds = Bounds {
        replicas: 1,
        log: 3,
        epochs: 5,
        depth: 16,
        ..OPERATOR
    };
    let start = World {
        leader: Some(Leader::default()),
        epoch: 1,
        ..World::default()
    };
    let found = search(start, Rules::ALL, bounds);
    assert!(found.worlds > 100, "{} worlds", found.worlds);
    assert_eq!(found.kinds(), vec![Wrong::Gap], "{:?}", found.wrong);

    let named = Rules {
        acceptance_need_not_be_named: false,
        ..Rules::ALL
    };
    expect_without(
        "a promotion need not name the accepted loss",
        start,
        named,
        bounds,
        Wrong::RefusedForGood,
    );
    // It wrote as many records again before it renewed, so its log is long
    // enough. Nothing makes a leader wait today.
    let writes = Rules {
        lone_leader_renews_first: false,
        ..Rules::ALL
    };
    expect_without(
        "it renews before it writes",
        start,
        writes,
        bounds,
        Wrong::LacksTheMark,
    );
}
