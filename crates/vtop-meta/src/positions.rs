//! What each replica of a range confirmed (from v0.14.0, feature level 12).
//!
//! An election counts the answers of replicas as if each still held what it
//! once stored. A replica whose disk was put back to an older copy does not,
//! and nothing on that disk can say so: every file on it is of the same age.
//! Metadata is somewhere else. So it keeps, per range, up to which offset each
//! replica confirmed records and up to which a majority did.
//!
//! The leader reports them with its lease renewal
//! ([`crate::MetadataCommand::RenewRangeLeaseWithPositions`]).
//! [`RangeReplicaPositionsRecord::after_renewal`] is the whole rule for what a
//! report changes; `positions/model.rs` searches the orders of events that it
//! has to survive.
//!
//! A candidate reads them once it holds its grant, when no older leader can add to
//! them, and before it fences anybody, and measures its own log against them
//! ([`RangeReplicaPositionsRecord::standing_of`]).

use crate::command::{MetadataError, PromotionOutcome, MAX_TRANSITION_QUORUM};
use crate::state::TransitionOutcome;
use crate::wire::{put_i64, put_u16, put_u64, put_uuid, CodecError, Reader};
use uuid::Uuid;

#[cfg(test)]
mod model;

/// The most positions a range's record holds: one for each answer a promotion
/// may record, the leader's among them.
pub const MAX_RECORDED_POSITIONS: usize = MAX_TRANSITION_QUORUM;

/// The most followers one report names. The leader's own position is the mark
/// of the report, so it is not in the list.
pub const MAX_REPORTED_FOLLOWERS: usize = MAX_RECORDED_POSITIONS - 1;

/// A place in a range's log as its leader states it: every record below
/// `offset`, of which the last was written under `epoch`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct ConfirmedOffset {
    pub offset: u64,
    /// What the leader's epoch history says of the record at `offset - 1`; 0
    /// when it cannot say, and when `offset` is 0.
    pub epoch: u64,
}

impl ConfirmedOffset {
    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) {
        put_u64(out, self.offset);
        put_u64(out, self.epoch);
    }

    pub(crate) fn decode_from(reader: &mut Reader<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            offset: reader.u64("confirmed offset")?,
            epoch: reader.u64("confirmed epoch")?,
        })
    }
}

/// What one follower confirmed to the leader that reports it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FollowerPosition {
    pub node_uuid: Uuid,
    /// Records this follower confirmed as this leader's, under this grant, and
    /// not above the mark of the same report. At offset 0 the follower is
    /// named as a replica of the range and nothing is claimed of it.
    pub confirmed: ConfirmedOffset,
}

/// A report as the state machine judges it.
#[derive(Clone, Copy, Debug)]
pub struct PositionReport<'a> {
    pub holder_node_uuid: Uuid,
    /// The grant the holder reports under.
    pub fencing_epoch: u64,
    pub issued_at_ms: i64,
    /// Where the holder's own log ends, read after the mark.
    pub holder_log_end: u64,
    /// Up to where a majority holds the holder's log, the holder included.
    pub mark: ConfirmedOffset,
    pub followers: &'a [FollowerPosition],
}

/// A [`ConfirmedOffset`] as metadata keeps it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RecordedOffset {
    pub offset: u64,
    /// As the leader reported it. 0 is unknown, and never makes a record another
    /// one: whoever compares has the offset alone then.
    pub epoch: u64,
    /// The grant under which it was reported. Where it equals `epoch`, the
    /// leader had written the record itself, and every copy of the record
    /// carries that epoch. Where it is higher, the record was there before the
    /// leader was, and a replica that was sent it by a release before
    /// v0.8.0 may file it under another epoch. A reader must not take that
    /// for a different record.
    pub confirmed_under: u64,
}

impl RecordedOffset {
    /// `filed_below`: see [`RangeReplicaPositionsRecord::after_renewal`].
    fn reported(confirmed: ConfirmedOffset, fencing_epoch: u64, filed_below: u64) -> Self {
        let only_filed = confirmed.epoch == fencing_epoch && confirmed.offset <= filed_below;
        Self {
            offset: confirmed.offset,
            epoch: if only_filed { 0 } else { confirmed.epoch },
            confirmed_under: fencing_epoch,
        }
    }

    /// The one of the two that says more.
    ///
    /// At one offset the statement of the leader that wrote the record itself
    /// stays. It is the only one that every copy has to agree with, so it shows
    /// which log has another record there. A leader that inherited the record gave
    /// it the name that its own history has, which need not be the name in others.
    /// There the last leader's word counts: what it has is what the others get
    /// from it. With the older name, a quiet range would be taken at every later
    /// election for one whose candidate may hold another record. A leader that
    /// cannot say the epoch replaces nothing.
    fn newer(self, other: Self) -> Self {
        let inherited = self.epoch < self.confirmed_under;
        let renamed = inherited && other.epoch != 0 && other.epoch != self.epoch;
        let says_more = other.offset > self.offset || (other.offset == self.offset && renamed);
        if says_more {
            other
        } else {
            self
        }
    }

    /// The leader that stated it had written the record itself.
    fn is_of_its_writer(&self) -> bool {
        self.epoch == self.confirmed_under
    }

    fn encode_into(&self, out: &mut Vec<u8>) {
        put_u64(out, self.offset);
        put_u64(out, self.epoch);
        put_u64(out, self.confirmed_under);
    }

    fn decode_from(reader: &mut Reader<'_>) -> Result<Self, CodecError> {
        Ok(Self {
            offset: reader.u64("recorded offset")?,
            epoch: reader.u64("recorded epoch")?,
            confirmed_under: reader.u64("recorded under epoch")?,
        })
    }

    fn is_valid(&self, reported_under: u64) -> bool {
        self.offset > 0
            && self.epoch <= self.confirmed_under
            && self.confirmed_under > 0
            && self.confirmed_under <= reported_under
    }
}

/// The epoch that a log's own history gives the record at an offset, if it says.
pub type EpochOf<'a> = &'a dyn Fn(u64) -> Option<u64>;

/// Where a place was recorded under another epoch than the log in question has
/// there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Disagreement {
    /// The end of the place: the record in question is the one before it.
    pub offset: u64,
    pub recorded: u64,
    /// `None` if the history of the log does not reach down to that record.
    pub own: Option<u64>,
}

/// How the log of a candidate compares with what was recorded of the range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// It holds every record below the mark, as far as the record can tell. Where
    /// an epoch is not known, that is by the offset alone.
    HoldsTheMark,
    /// It ends below the mark, so it lacks records that were acknowledged.
    EndsBelow { mark: u64 },
    /// It has another record than one that its leader wrote and a majority
    /// confirmed. So it lacks that one.
    AnotherRecord(Disagreement),
    /// The mark was stated by a leader that had inherited the record there, under
    /// the name that its own history has for it. This log has another name, or
    /// none. It may be another record. It may also be the same one, sent by a
    /// release before v0.8.0. Only the other replicas can tell.
    AnotherName(Disagreement),
}

/// What one replica confirmed, as metadata keeps it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordedPosition {
    pub node_uuid: Uuid,
    pub confirmed: RecordedOffset,
}

/// A range's mark and its replicas' positions.
///
/// Absent until a leader reports a mark above 0. Every position is at most the
/// mark. Each is a lower bound of what the replica stored once, never a
/// statement of what it holds now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeReplicaPositionsRecord {
    /// The grant and the sender's clock of the last report.
    pub reported_under: u64,
    pub reported_at_ms: i64,
    /// Every record below it was acknowledged, or could have been.
    pub mark: RecordedOffset,
    /// Sorted by node, one for each. A replica without one confirmed nothing
    /// that a leader has reported.
    pub positions: Vec<RecordedPosition>,
}

impl RangeReplicaPositionsRecord {
    /// The record after `report`, or why the renewal that carries it is
    /// refused. `members` is the range's recorded replica set, if it has one.
    /// `None` while nothing was ever confirmed.
    ///
    /// The mark and each position only rise. A later leader starts below them
    /// and says less, not something else: records under a mark are never cut,
    /// so an intact replica still holds them. What lowers them is in the state
    /// machine: an accepted loss removes the record, and a change of the
    /// replica set removes a member's position with the member.
    ///
    /// `filed_below` is where the log of a holder ended that had no epoch history
    /// and leads under an operator's attestation; 0 for any other. That holder
    /// filed everything below it under its own epoch, and wrote none of it. The
    /// epoch it reports there is a name that no other replica has for those
    /// records, so it is not kept. A later leader says it again under its own grant, and
    /// then it is known for an inherited one.
    pub fn after_renewal(
        current: Option<&Self>,
        members: Option<&[Uuid]>,
        filed_below: u64,
        report: &PositionReport<'_>,
    ) -> Result<Option<Self>, MetadataError> {
        check_report(report)?;
        // A holder whose log ends below what a majority confirmed has lost
        // records that were acknowledged. It must not go on leading, and the
        // records are still on another replica.
        let confirmed = current.map_or(0, |record| record.mark.offset);
        let confirmed = confirmed.max(report.mark.offset);
        if report.holder_log_end < confirmed {
            return Err(MetadataError::RecordsMissing {
                held: report.holder_log_end,
                confirmed,
            });
        }
        if confirmed == 0 {
            return Ok(None);
        }
        let under = report.fencing_epoch;
        let reported_mark = RecordedOffset::reported(report.mark, under, filed_below);
        let mut positions = current.map_or_else(Vec::new, |record| record.positions.clone());
        let holder = FollowerPosition {
            node_uuid: report.holder_node_uuid,
            confirmed: report.mark,
        };
        for FollowerPosition {
            node_uuid,
            confirmed,
        } in report.followers.iter().copied().chain([holder])
        {
            if confirmed.offset == 0 {
                continue;
            }
            let confirmed = RecordedOffset::reported(confirmed, under, filed_below);
            match positions.binary_search_by_key(&node_uuid, |position| position.node_uuid) {
                Ok(at) => positions[at].confirmed = positions[at].confirmed.newer(confirmed),
                Err(at) => positions.insert(
                    at,
                    RecordedPosition {
                        node_uuid,
                        confirmed,
                    },
                ),
            }
        }
        // A leader configured with a node outside the recorded set reports it
        // too. It is not a replica that an election counts.
        if let Some(members) = members {
            positions.retain(|position| members.contains(&position.node_uuid));
        }
        // Without a recorded set, nothing says that a node has left the range.
        // Its position does no harm until the record is full; then the ones go
        // that this leader does not know as replicas.
        if positions.len() > MAX_RECORDED_POSITIONS {
            positions.retain(|position| {
                position.node_uuid == report.holder_node_uuid
                    || report
                        .followers
                        .iter()
                        .any(|follower| follower.node_uuid == position.node_uuid)
            });
        }
        Ok(Some(Self {
            reported_under: under,
            reported_at_ms: report.issued_at_ms,
            mark: current.map_or(reported_mark, |record| record.mark.newer(reported_mark)),
            positions,
        }))
    }

    /// A replica without an epoch history was promoted under a plain attestation:
    /// the epochs are names that the range's history no longer has. The offsets
    /// stay, since no loss was accepted. The next leader to report them fills the epochs in.
    pub(crate) fn forget_epochs(&mut self) {
        self.mark.epoch = 0;
        for position in &mut self.positions {
            position.confirmed.epoch = 0;
        }
    }

    /// What `node_uuid` confirmed, if a leader ever reported it.
    pub fn position_of(&self, node_uuid: Uuid) -> Option<&RecordedOffset> {
        self.positions
            .binary_search_by_key(&node_uuid, |position| position.node_uuid)
            .ok()
            .map(|at| &self.positions[at].confirmed)
    }

    /// How a log that ends at `log_end` compares with this record. `epoch_of` is
    /// its own history, and `None` if it has none at all. Then there is nothing to
    /// compare but where it ends, and only an operator's word lets it lead.
    ///
    /// Every place that its leader wrote itself is compared, not only the mark.
    /// Each was under the mark of its report, so it names an acknowledged record,
    /// and every copy of one has the same epoch. That helps where the epoch at the
    /// mark is not known or is another leader's name for it. A replica whose answer
    /// agrees with such a log as far as both reach agrees with these places too. So
    /// whether that one is behind is a matter of its offset.
    ///
    /// A history that does not reach down to the mark counts as another one there.
    /// One that does not reach down to an older position says nothing about it: the
    /// position may be of a replica that has been gone for long.
    pub fn standing_of(&self, log_end: u64, epoch_of: Option<EpochOf<'_>>) -> Standing {
        if log_end < self.mark.offset {
            return Standing::EndsBelow {
                mark: self.mark.offset,
            };
        }
        let Some(epoch_of) = epoch_of else {
            return Standing::HoldsTheMark;
        };
        let differs = |place: &RecordedOffset| {
            let own = epoch_of(place.offset.checked_sub(1)?);
            (place.epoch != 0 && own != Some(place.epoch)).then_some(Disagreement {
                offset: place.offset,
                recorded: place.epoch,
                own,
            })
        };
        let at_the_mark = differs(&self.mark);
        if let Some(another) = at_the_mark.filter(|_| self.mark.is_of_its_writer()) {
            return Standing::AnotherRecord(another);
        }
        let another = self
            .positions
            .iter()
            .map(|position| &position.confirmed)
            .filter(|place| place.is_of_its_writer())
            .filter_map(differs)
            .find(|found| found.own.is_some());
        match another {
            Some(another) => Standing::AnotherRecord(another),
            None => at_the_mark.map_or(Standing::HoldsTheMark, Standing::AnotherName),
        }
    }

    /// Whether nothing here speaks against a log that ends at `log_end`, so that other
    /// replicas may discard what its history shows to be replaced.
    ///
    /// Where the epoch at the mark is not known, [`Self::standing_of`] has the offset
    /// alone. Then a position that an inheriting leader named counts here as well. It
    /// may be another name for the same record, but a record that was discarded does
    /// not come back.
    pub fn agrees_with(&self, log_end: u64, epoch_of: EpochOf<'_>) -> bool {
        let differs = |place: &RecordedOffset| {
            let own = place.offset.checked_sub(1).and_then(epoch_of);
            place.epoch != 0 && own.is_some_and(|own| own != place.epoch)
        };
        let mut places = self.positions.iter().map(|position| &position.confirmed);
        self.standing_of(log_end, Some(epoch_of)) == Standing::HoldsTheMark
            && (self.mark.epoch != 0 || !places.any(differs))
    }

    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        if self.positions.len() > MAX_RECORDED_POSITIONS {
            return Err(CodecError::BoundExceeded {
                what: "replica positions",
                actual: self.positions.len(),
                maximum: MAX_RECORDED_POSITIONS,
            });
        }
        put_u64(out, self.reported_under);
        put_i64(out, self.reported_at_ms);
        self.mark.encode_into(out);
        put_u16(out, self.positions.len() as u16);
        for position in &self.positions {
            put_uuid(out, position.node_uuid);
            position.confirmed.encode_into(out);
        }
        Ok(())
    }

    /// Reads only what [`Self::after_renewal`] can have made, so a snapshot
    /// that holds something else is refused where it is written.
    pub(crate) fn decode_from(reader: &mut Reader<'_>) -> Result<Self, CodecError> {
        let reported_under = reader.u64("positions reported under")?;
        let reported_at_ms = reader.i64("positions reported at")?;
        let mark = RecordedOffset::decode_from(reader)?;
        let count = usize::from(reader.u16("replica position count")?);
        if count > MAX_RECORDED_POSITIONS {
            return Err(CodecError::BoundExceeded {
                what: "replica positions",
                actual: count,
                maximum: MAX_RECORDED_POSITIONS,
            });
        }
        let mut positions = Vec::with_capacity(count);
        for _ in 0..count {
            positions.push(RecordedPosition {
                node_uuid: reader.uuid("replica position node")?,
                confirmed: RecordedOffset::decode_from(reader)?,
            });
        }
        let record = Self {
            reported_under,
            reported_at_ms,
            mark,
            positions,
        };
        if !record.is_valid() {
            return Err(CodecError::InvalidValue {
                what: "replica positions",
                reason: "must be sorted, distinct, above 0, not above the mark, and of no epoch \
                         above the report's",
            });
        }
        Ok(record)
    }

    fn is_valid(&self) -> bool {
        self.mark.is_valid(self.reported_under)
            && self
                .positions
                .windows(2)
                .all(|pair| pair[0].node_uuid < pair[1].node_uuid)
            && self.positions.iter().all(|position| {
                position.confirmed.is_valid(self.reported_under)
                    && position.confirmed.offset <= self.mark.offset
            })
    }
}

/// The boundary that each promotion in `chain` published, with its epoch. Where an
/// operator accepted that records are lost, the range began again, and what was
/// published before binds nobody. `chain`: the outcome of each epoch, in their order.
pub fn published_boundaries<'a>(
    chain: impl IntoIterator<Item = (u64, &'a TransitionOutcome)>,
) -> Vec<(u64, u64)> {
    let mut published = Vec::new();
    for (epoch, outcome) in chain {
        let TransitionOutcome::Reported { outcome, .. } = outcome else {
            continue;
        };
        let PromotionOutcome::Established {
            boundary_offset, ..
        } = outcome
        else {
            continue;
        };
        let accepts_a_loss = |used: &crate::PromotionAttestation| used.accepted_mark.is_some();
        if outcome.attestation().is_some_and(accepts_a_loss) {
            published.clear();
        }
        published.extend(boundary_offset.map(|boundary| (epoch, boundary)));
    }
    published
}

/// The highest of them, and the first promotion that published it.
pub fn published_through(published: &[(u64, u64)]) -> Option<(u64, u64)> {
    let highest = |best: (u64, u64), next: (u64, u64)| if next.1 > best.1 { next } else { best };
    published.iter().copied().reduce(highest)
}

/// Up to where records of a range were acknowledged, as far as metadata knows: what
/// an operator gives up by [`crate::MetadataCommand::AcceptLostRecords`]. A replica
/// that ends below either cannot lead, so it is the higher one of the recorded mark and
/// the boundaries in `published`. A boundary has the epoch of the promotion that
/// published it. Offset and epoch 0 if there is neither.
pub fn acknowledged_through(
    recorded: Option<&RangeReplicaPositionsRecord>,
    published: &[(u64, u64)],
) -> ConfirmedOffset {
    let mark = recorded.map_or_else(ConfirmedOffset::default, |record| ConfirmedOffset {
        offset: record.mark.offset,
        epoch: record.mark.epoch,
    });
    match published_through(published) {
        Some((epoch, offset)) if offset > mark.offset => ConfirmedOffset { offset, epoch },
        _ => mark,
    }
}

/// A report that contradicts itself is a fault of its sender, and no part of
/// it is kept.
fn check_report(report: &PositionReport<'_>) -> Result<(), MetadataError> {
    let refuse = |why: String| Err(MetadataError::invalid_transition(why));
    if report.followers.len() > MAX_REPORTED_FOLLOWERS {
        return Err(MetadataError::limit(format!(
            "a renewal reports at most {MAX_REPORTED_FOLLOWERS} followers, not {}",
            report.followers.len()
        )));
    }
    let places = report
        .followers
        .iter()
        .map(|follower| &follower.confirmed)
        .chain([&report.mark]);
    for place in places {
        if place.epoch > report.fencing_epoch || (place.offset == 0 && place.epoch != 0) {
            return refuse(format!(
                "a position at offset {} cannot be of epoch {} in a report of epoch {}",
                place.offset, place.epoch, report.fencing_epoch
            ));
        }
    }
    for (at, follower) in report.followers.iter().enumerate() {
        if follower.node_uuid == report.holder_node_uuid {
            return refuse(
                "a renewal reports the positions of followers; the holder's own is the mark"
                    .to_owned(),
            );
        }
        if report.followers[..at]
            .iter()
            .any(|earlier| earlier.node_uuid == follower.node_uuid)
        {
            return refuse(format!("follower {} is reported twice", follower.node_uuid));
        }
        if follower.confirmed.offset > report.mark.offset {
            return refuse(format!(
                "follower {} is reported at offset {}, above the mark {} of the same report",
                follower.node_uuid, follower.confirmed.offset, report.mark.offset
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record() -> RangeReplicaPositionsRecord {
        let at = |offset, epoch, confirmed_under| RecordedOffset {
            offset,
            epoch,
            confirmed_under,
        };
        let of = |node, confirmed| RecordedPosition {
            node_uuid: Uuid::from_u128(node),
            confirmed,
        };
        RangeReplicaPositionsRecord {
            reported_under: 7,
            reported_at_ms: 1_750_000_000_000,
            mark: at(500, 7, 7),
            positions: vec![
                of(10, at(500, 7, 7)),
                of(11, at(500, 0, 7)),
                of(12, at(320, 4, 5)),
            ],
        }
    }

    fn decoded(
        record: &RangeReplicaPositionsRecord,
    ) -> Result<RangeReplicaPositionsRecord, CodecError> {
        let mut bytes = Vec::new();
        record.encode_into(&mut bytes)?;
        let mut reader = Reader::new(&bytes);
        let decoded = RangeReplicaPositionsRecord::decode_from(&mut reader)?;
        reader.finish()?;
        Ok(decoded)
    }

    /// What a range with three replicas costs in the state: 162 bytes, and a
    /// key. It does not grow with time.
    #[test]
    fn a_record_has_a_known_size_and_reads_back() {
        let mut bytes = Vec::new();
        record().encode_into(&mut bytes).unwrap();
        assert_eq!(bytes.len(), 162);
        assert_eq!(decoded(&record()).unwrap(), record());
    }

    /// A log that ends at 600, by what its history says: where each epoch began.
    fn standing(record: &RangeReplicaPositionsRecord, began: &[(u64, u64)]) -> Standing {
        let epoch_of = |offset: u64| {
            let owner = began.iter().rev().find(|(_, start)| *start <= offset);
            owner.map(|(epoch, _)| *epoch)
        };
        record.standing_of(600, Some(&epoch_of))
    }

    /// The mark is of epoch 7, which wrote the record itself, and so is a position
    /// at 320 of epoch 4 in the second half.
    #[test]
    fn a_log_is_measured_by_its_end_and_by_its_epochs() {
        let another = |offset, recorded, own| Disagreement {
            offset,
            recorded,
            own,
        };
        let mut record = record();
        let cases = [
            (vec![(4, 0), (7, 499)], Standing::HoldsTheMark),
            // Its epoch 7 begins behind the record at the mark.
            (
                vec![(4, 0), (7, 500)],
                Standing::AnotherRecord(another(500, 7, Some(4))),
            ),
            (
                vec![(4, 0), (8, 400)],
                Standing::AnotherRecord(another(500, 7, Some(8))),
            ),
            // It does not reach down to the mark.
            (
                vec![(8, 550)],
                Standing::AnotherRecord(another(500, 7, None)),
            ),
        ];
        for (began, expected) in cases {
            assert_eq!(standing(&record, &began), expected, "{began:?}");
        }
        assert_eq!(
            record.standing_of(499, None),
            Standing::EndsBelow { mark: 500 }
        );
        assert_eq!(record.standing_of(500, None), Standing::HoldsTheMark);

        // A later leader stated it under its own name for it, or without one.
        record.reported_under = 9;
        record.mark.confirmed_under = 9;
        record.positions[0].confirmed = record.mark;
        // The record was written at 7. A report at 9 does not rename it.
        assert_eq!(standing(&record, &[(7, 0)]), Standing::HoldsTheMark);
        assert_eq!(
            standing(&record, &[(9, 0)]),
            Standing::AnotherName(another(500, 7, Some(9)))
        );
        let name = Standing::AnotherName(another(500, 7, Some(4)));
        assert_eq!(standing(&record, &[(4, 0)]), name);
        assert_eq!(
            standing(&record, &[(8, 550)]),
            Standing::AnotherName(another(500, 7, None))
        );
        record.mark.epoch = 0;
        record.positions[0].confirmed = record.mark;
        assert_eq!(standing(&record, &[(4, 0)]), Standing::HoldsTheMark);
        // Node 12 confirmed a record of epoch 4, whoever wrote it. A log with another
        // name there makes nobody discard anything. One that begins later says nothing.
        let agrees = |own: u64| record.agrees_with(600, &|at| (at >= own).then_some(own));
        assert!(agrees(4));
        assert!(!agrees(3));
        assert!(agrees(400));

        // The position of node 12 is another leader's name for the record, and so
        // no proof. The writer's own word is, whatever is known of the mark.
        let wrong_at_320 = [(3, 0), (7, 400)];
        assert_eq!(standing(&record, &wrong_at_320), Standing::HoldsTheMark);
        record.positions[2].confirmed.confirmed_under = 4;
        let lacks = Standing::AnotherRecord(another(320, 4, Some(3)));
        assert_eq!(standing(&record, &wrong_at_320), lacks);
        // A history that began later says nothing about it.
        assert_eq!(standing(&record, &[(7, 400)]), Standing::HoldsTheMark);
    }

    /// The reader of a snapshot takes only what a renewal can have left.
    #[test]
    fn a_record_that_no_renewal_left_does_not_decode() {
        type Break = fn(&mut RangeReplicaPositionsRecord);
        let breaks: [(&str, Break); 8] = [
            ("not sorted", |r| r.positions.swap(0, 1)),
            ("twice", |r| {
                r.positions[1].node_uuid = r.positions[0].node_uuid;
            }),
            ("a position at 0", |r| r.positions[2].confirmed.offset = 0),
            ("a mark at 0", |r| {
                r.positions.clear();
                r.mark.offset = 0;
            }),
            ("above the mark", |r| r.positions[2].confirmed.offset = 501),
            ("of a later epoch than its grant", |r| {
                r.positions[2].confirmed.epoch = 6;
            }),
            ("under a later grant than the last", |r| {
                r.positions[2].confirmed.confirmed_under = 8;
            }),
            ("under no grant", |r| {
                r.positions[1].confirmed.confirmed_under = 0;
            }),
        ];
        for (what, change) in breaks {
            let mut broken = record();
            change(&mut broken);
            assert!(
                matches!(decoded(&broken), Err(CodecError::InvalidValue { .. })),
                "{what}"
            );
        }
        let mut long = record();
        long.positions = vec![long.positions[0]; MAX_RECORDED_POSITIONS + 1];
        assert!(matches!(
            decoded(&long),
            Err(CodecError::BoundExceeded { .. })
        ));
    }
}
