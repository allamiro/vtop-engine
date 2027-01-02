//! What a renewal with positions changes in the metadata state, when it is
//! refused, and what takes a recorded position away again.
//!
//! `src/positions/model.rs` searches for orders of events in which these rules
//! are not enough. Here each rule is looked at alone.

use uuid::Uuid;
use vtop_meta::{
    AnswerLineage, CommandEnvelope, ConfirmedOffset, FollowerPosition, MetaKey, MetaStateMachine,
    MetaValue, MetadataCommand, MetadataError, MetadataResponse, PromotionAttestation,
    PromotionOutcome, QuorumAnswer, RangeReplicaPositionsRecord, RangeTransitionRecord,
    RecordedOffset, TransitionOutcome, MAX_RECORDED_POSITIONS, MAX_REPORTED_FOLLOWERS,
};

const A: Uuid = Uuid::from_u128(0x10);
const B: Uuid = Uuid::from_u128(0x11);
const C: Uuid = Uuid::from_u128(0x12);
const TOPIC: Uuid = Uuid::from_u128(0x20);
const RANGE: Uuid = Uuid::from_u128(0x21);
const LEASE_MS: i64 = 10_000;

fn at(offset: u64, epoch: u64) -> ConfirmedOffset {
    ConfirmedOffset { offset, epoch }
}

fn recorded(offset: u64, epoch: u64, confirmed_under: u64) -> RecordedOffset {
    RecordedOffset {
        offset,
        epoch,
        confirmed_under,
    }
}

/// A metadata state, a clock, and the next log index.
struct Range {
    state: MetaStateMachine,
    index: u64,
    now_ms: i64,
}

impl Range {
    /// One topic with one range, and three registered nodes.
    fn new() -> Self {
        let mut range = Self {
            state: MetaStateMachine::new(),
            index: 0,
            now_ms: 1_750_000_000_000,
        };
        for node in [A, B, C] {
            range.register(node);
        }
        let env = range.env();
        range.accepted(MetadataCommand::CreateTopic {
            env,
            name: "events.v1".to_owned(),
            topic_uuid: TOPIC,
            root_range_uuid: RANGE,
        });
        range
    }

    fn env(&self) -> CommandEnvelope {
        CommandEnvelope {
            request_id: Uuid::from_u128(0xdead_0000 + u128::from(self.index)),
            issued_at_ms: self.now_ms,
        }
    }

    fn apply(&mut self, command: MetadataCommand) -> MetadataResponse {
        self.index += 1;
        self.state.apply(self.index, &command)
    }

    fn accepted(&mut self, command: MetadataCommand) -> MetadataResponse {
        let response = self.apply(command.clone());
        assert!(
            !matches!(response, MetadataResponse::Rejected(_)),
            "{command:?}: {response:?}"
        );
        response
    }

    fn register(&mut self, node_uuid: Uuid) {
        let env = self.env();
        self.accepted(MetadataCommand::RegisterNode {
            env,
            node_uuid,
            addr: "10.0.0.1:9200".to_owned(),
            expected_generation: None,
        });
    }

    fn epoch_and_generation(&self) -> (u64, u64) {
        match self.state.record(&MetaKey::Range {
            topic_uuid: TOPIC,
            range_uuid: RANGE,
        }) {
            Some(MetaValue::Range(range)) => (range.fencing_epoch, range.generation),
            other => panic!("{other:?}"),
        }
    }

    fn deadline(&self) -> Option<i64> {
        match self.state.record(&MetaKey::Range {
            topic_uuid: TOPIC,
            range_uuid: RANGE,
        }) {
            Some(MetaValue::Range(range)) => range.lease.as_ref().and_then(|l| l.expires_at_ms),
            other => panic!("{other:?}"),
        }
    }

    /// `node` is granted the range once the last lease is over.
    fn grant(&mut self, node: Uuid) -> u64 {
        self.now_ms += 2 * LEASE_MS;
        let (env, (_, generation)) = (self.env(), self.epoch_and_generation());
        match self.accepted(MetadataCommand::AcquireRangeLease {
            env,
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: node,
            expected_range_generation: generation,
            lease_duration_ms: LEASE_MS as u64,
        }) {
            MetadataResponse::LeaseGranted { fencing_epoch } => fencing_epoch,
            other => panic!("{other:?}"),
        }
    }

    /// `node` reports that it leads `epoch`, with the answers of `others`, all
    /// of them at the offset its own log ends at.
    fn establish(
        &mut self,
        node: Uuid,
        epoch: u64,
        held: u64,
        others: &[Uuid],
        attestation: Option<PromotionAttestation>,
    ) -> MetadataResponse {
        let answers: Vec<(Uuid, u64, AnswerLineage)> = [node]
            .iter()
            .chain(others)
            .map(|node| (*node, held, AnswerLineage::Agreed))
            .collect();
        self.establish_with(node, epoch, held, &answers, attestation)
    }

    /// The same with these answers. Without any, the range has one replica and
    /// nobody was asked, its holder included.
    fn establish_with(
        &mut self,
        node: Uuid,
        epoch: u64,
        held: u64,
        answers: &[(Uuid, u64, AnswerLineage)],
        attestation: Option<PromotionAttestation>,
    ) -> MetadataResponse {
        let env = self.env();
        let votes = answers
            .iter()
            .filter(|(_, _, lineage)| attestation.is_some() || *lineage != AnswerLineage::Unknown)
            .count() as u32;
        self.apply(MetadataCommand::ReportPromotionOutcome {
            env,
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: node,
            fencing_epoch: epoch,
            outcome: PromotionOutcome::Established {
                boundary_offset: held.checked_sub(1),
                sealed_prefix_end: None,
                quorum: answers
                    .iter()
                    .map(|(node_uuid, offset, lineage)| QuorumAnswer {
                        node_uuid: *node_uuid,
                        offset: *offset,
                        lineage: Some(*lineage),
                    })
                    .collect(),
                votes,
                required: votes,
                attestation,
            },
        })
    }

    /// `node` leads a range of which it is the only replica.
    fn lead_alone(&mut self, node: Uuid, held: u64) -> u64 {
        let epoch = self.grant(node);
        assert_eq!(
            self.establish_with(node, epoch, held, &[], None),
            MetadataResponse::TransitionRecorded {
                fencing_epoch: epoch
            }
        );
        epoch
    }

    /// What is on record of the promotion of `epoch`.
    fn promotion(&self, epoch: u64) -> PromotionOutcome {
        match self.state.record(&MetaKey::RangeTransition {
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            fencing_epoch: epoch,
        }) {
            Some(MetaValue::RangeTransition(RangeTransitionRecord {
                outcome: TransitionOutcome::Reported { outcome, .. },
                ..
            })) => outcome.clone(),
            other => panic!("{other:?}"),
        }
    }

    /// The state read back from a snapshot is the same one.
    fn survives_a_snapshot(&self) {
        let snapshot = self.state.encode_snapshot().unwrap();
        let restored = MetaStateMachine::decode_snapshot(&snapshot).unwrap();
        assert_eq!(restored.encode_snapshot().unwrap(), snapshot);
    }

    fn lead(&mut self, node: Uuid, held: u64, others: &[Uuid]) -> u64 {
        let epoch = self.grant(node);
        let reported = self.establish(node, epoch, held, others, None);
        assert_eq!(
            reported,
            MetadataResponse::TransitionRecorded {
                fencing_epoch: epoch
            }
        );
        epoch
    }

    fn renewal(
        &self,
        node: Uuid,
        epoch: u64,
        log_end: u64,
        mark: ConfirmedOffset,
        followers: &[(Uuid, ConfirmedOffset)],
    ) -> MetadataCommand {
        MetadataCommand::RenewRangeLeaseWithPositions {
            env: self.env(),
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: node,
            expected_fencing_epoch: epoch,
            lease_duration_ms: LEASE_MS as u64,
            holder_log_end: log_end,
            mark,
            followers: followers
                .iter()
                .map(|(node_uuid, confirmed)| FollowerPosition {
                    node_uuid: *node_uuid,
                    confirmed: *confirmed,
                })
                .collect(),
        }
    }

    fn renew(
        &mut self,
        node: Uuid,
        epoch: u64,
        log_end: u64,
        mark: ConfirmedOffset,
        followers: &[(Uuid, ConfirmedOffset)],
    ) -> MetadataResponse {
        self.now_ms += 1_000;
        let command = self.renewal(node, epoch, log_end, mark, followers);
        self.apply(command)
    }

    fn set_members(&mut self, members: &[Uuid], expected_generation: u64) {
        let env = self.env();
        self.accepted(MetadataCommand::SetRangeReplicaSet {
            env,
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            members: members.to_vec(),
            expected_generation,
        });
    }

    /// An operator accepts it who takes the last lease to have run out.
    fn accept_loss(&mut self, replica: Uuid, accepted_mark: ConfirmedOffset) -> MetadataResponse {
        self.accept_loss_at(self.now_ms + 2 * LEASE_MS, replica, accepted_mark)
    }

    fn accept_loss_at(
        &mut self,
        issued_at_ms: i64,
        replica: Uuid,
        accepted_mark: ConfirmedOffset,
    ) -> MetadataResponse {
        let env = CommandEnvelope {
            issued_at_ms,
            ..self.env()
        };
        self.apply(MetadataCommand::AcceptLostRecords {
            env,
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            replica_node_uuid: replica,
            operator: "oncall".to_owned(),
            accepted_mark,
        })
    }

    fn attest(&mut self, replica: Uuid) {
        let env = self.env();
        self.accepted(MetadataCommand::AttestUnprovenPromotion {
            env,
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            replica_node_uuid: replica,
            operator: "oncall".to_owned(),
        });
    }

    fn live_attestation(&self) -> Option<PromotionAttestation> {
        self.state.promotion_attestation(TOPIC, RANGE).cloned()
    }

    fn positions(&self) -> Option<&RangeReplicaPositionsRecord> {
        self.state.range_replica_positions(TOPIC, RANGE)
    }

    fn position(&self, node: Uuid) -> Option<RecordedOffset> {
        self.positions()?.position_of(node).copied()
    }

    fn mark(&self) -> Option<RecordedOffset> {
        self.positions().map(|record| record.mark)
    }

    /// `command` is refused, and nothing but the answer to it is left behind.
    fn refuses(&mut self, command: MetadataCommand) -> MetadataError {
        let (positions, deadline) = (self.positions().cloned(), self.deadline());
        let before = (self.epoch_and_generation(), self.live_attestation());
        let MetadataResponse::Rejected(error) = self.apply(command.clone()) else {
            panic!("{command:?} was accepted");
        };
        assert_eq!(self.positions().cloned(), positions, "{command:?}");
        assert_eq!(self.deadline(), deadline, "{command:?}");
        let after = (self.epoch_and_generation(), self.live_attestation());
        assert_eq!(after, before, "{command:?}");
        error
    }
}

fn granted(epoch: u64) -> MetadataResponse {
    MetadataResponse::LeaseGranted {
        fencing_epoch: epoch,
    }
}

/// Three replicas up to offset 500 of epoch 1, C only up to 300.
fn reported() -> (Range, u64) {
    let mut range = Range::new();
    let epoch = range.lead(A, 0, &[B, C]);
    let answer = range.renew(
        A,
        epoch,
        520,
        at(500, 1),
        &[(C, at(300, 1)), (B, at(500, 1))],
    );
    assert_eq!(answer, granted(epoch));
    (range, epoch)
}

/// One command renews the lease and records the positions, sorted by node, with
/// the holder's own at the mark. A snapshot holds them, and another voter that
/// applies the same log writes the same snapshot.
#[test]
fn a_renewal_records_what_the_replicas_confirmed() {
    let (range, epoch) = reported();
    assert_eq!(range.deadline(), Some(range.now_ms + LEASE_MS));
    let record = range.positions().unwrap();
    assert_eq!(record.reported_under, epoch);
    assert_eq!(record.reported_at_ms, range.now_ms);
    assert_eq!(record.mark, recorded(500, 1, 1));
    let nodes: Vec<Uuid> = record.positions.iter().map(|p| p.node_uuid).collect();
    assert_eq!(nodes, [A, B, C]);
    assert_eq!(range.position(A), Some(recorded(500, 1, 1)));
    assert_eq!(range.position(B), Some(recorded(500, 1, 1)));
    assert_eq!(range.position(C), Some(recorded(300, 1, 1)));

    let snapshot = range.state.encode_snapshot().unwrap();
    let restored = MetaStateMachine::decode_snapshot(&snapshot).unwrap();
    assert_eq!(
        restored.range_replica_positions(TOPIC, RANGE),
        range.positions()
    );
    assert_eq!(restored.encode_snapshot().unwrap(), snapshot);
    assert_eq!(reported().0.state.encode_snapshot().unwrap(), snapshot);
}

/// The holder's log ends below what a majority confirmed: it lost records after
/// it had them. It keeps no lease on that, and what metadata knows stays. At the
/// mark exactly it has lost nothing.
#[test]
fn a_holder_that_ends_below_the_mark_is_not_renewed() {
    let (mut range, epoch) = reported();
    let missing = |held, confirmed| MetadataError::RecordsMissing { held, confirmed };
    // Below the recorded mark, whatever it says of its own one.
    for mark in [at(0, 0), at(400, 1), at(499, 1)] {
        let renewal = range.renewal(A, epoch, 499, mark, &[]);
        assert_eq!(range.refuses(renewal), missing(499, 500));
    }
    // Below the mark of the report itself.
    let renewal = range.renewal(A, epoch, 510, at(511, 1), &[]);
    assert_eq!(range.refuses(renewal), missing(510, 511));

    assert_eq!(
        range.renew(A, epoch, 500, at(500, 1), &[]),
        granted(epoch),
        "a holder that has all of the mark is renewed"
    );
}

/// What refuses a plain renewal refuses this one, and first.
#[test]
fn a_renewal_with_positions_is_judged_as_a_renewal() {
    let (mut range, epoch) = reported();
    let renewal = range.renewal(A, epoch + 1, 520, at(500, 1), &[]);
    assert!(matches!(
        range.refuses(renewal),
        MetadataError::EpochMismatch { .. }
    ));
    let renewal = range.renewal(B, epoch, 520, at(500, 1), &[]);
    assert!(matches!(
        range.refuses(renewal),
        MetadataError::InvalidTransition(why) if why.contains("held by")
    ));

    // After another node was granted the range, the old leader's late report
    // changes nothing.
    let later = range.lead(B, 500, &[C]);
    let renewal = range.renewal(A, epoch, 900, at(900, 1), &[(C, at(900, 1))]);
    range.refuses(renewal);
    assert_eq!(range.mark(), Some(recorded(500, 1, 1)));

    range.now_ms += 2 * LEASE_MS;
    let renewal = range.renewal(B, later, 520, at(500, 1), &[]);
    assert!(matches!(
        range.refuses(renewal),
        MetadataError::InvalidTransition(why) if why.contains("expired")
    ));
}

/// Until its promotion is recorded, a holder has shown nobody that its log is
/// the range's. It renews without positions.
#[test]
fn a_holder_reports_only_once_its_promotion_is_recorded() {
    let mut range = Range::new();
    let epoch = range.grant(A);
    let renewal = range.renewal(A, epoch, 10, at(10, 1), &[(B, at(10, 1))]);
    assert!(matches!(
        range.refuses(renewal),
        MetadataError::InvalidTransition(why) if why.contains("no established promotion")
    ));
    let env = range.env();
    range.accepted(MetadataCommand::RenewRangeLease {
        env,
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        holder_node_uuid: A,
        expected_fencing_epoch: epoch,
        lease_duration_ms: LEASE_MS as u64,
    });
    range.establish(A, epoch, 0, &[B], None);
    let answer = range.renew(A, epoch, 10, at(10, 1), &[(B, at(10, 1))]);
    assert_eq!(answer, granted(epoch));
}

/// A range on which nothing was ever confirmed is renewed like any other and
/// takes no room, and a leader that has written more than a majority holds is
/// not behind.
#[test]
fn a_range_without_confirmed_records_is_never_refused_and_has_no_record() {
    let mut range = Range::new();
    let epoch = range.lead(A, 0, &[B, C]);
    for (end, followers) in [
        (0, vec![]),
        (0, vec![(B, at(0, 0)), (C, at(0, 0))]),
        (7, vec![(B, at(0, 0))]),
    ] {
        let answer = range.renew(A, epoch, end, at(0, 0), &followers);
        assert_eq!(answer, granted(epoch));
        assert_eq!(range.positions(), None);
    }
}

/// A later leader begins with a lower mark and no follower's word. What was
/// recorded stays until the new leader says more, and keeps the grant it was
/// confirmed under.
#[test]
fn a_new_leader_never_lowers_what_is_recorded() {
    let (mut range, _) = reported();
    let second = range.lead(B, 500, &[C]);
    assert_eq!(second, 2);
    let before = range.positions().unwrap().clone();

    // It names no follower's progress yet, then C's under the old mark.
    for (mark, c) in [(at(0, 0), at(0, 0)), (at(400, 1), at(400, 1))] {
        let followers = [(A, at(0, 0)), (C, c)];
        assert_eq!(
            range.renew(B, second, 505, mark, &followers),
            granted(second)
        );
        assert_eq!(range.mark(), Some(recorded(500, 1, 1)));
        assert_eq!(range.position(A), before.position_of(A).copied());
        assert_eq!(range.position(B), before.position_of(B).copied());
    }
    assert_eq!(range.position(C), Some(recorded(400, 1, 2)));
    assert_eq!(range.positions().unwrap().reported_under, second);

    // Its own records move the mark, and who confirmed them.
    let followers = [(A, at(0, 0)), (C, at(505, 2))];
    range.renew(B, second, 505, at(505, 2), &followers);
    assert_eq!(range.mark(), Some(recorded(505, 2, 2)));
    assert_eq!(range.position(C), Some(recorded(505, 2, 2)));
    assert_eq!(range.position(A), Some(recorded(500, 1, 1)));
}

/// An epoch that one leader could not say is filled in by one that can. A leader
/// that cannot say it replaces nothing. Of two names for an inherited record the
/// last leader's counts, and the name that the writer of a record gave it stays.
#[test]
fn an_unknown_epoch_is_filled_in_and_a_known_one_stays() {
    let mut range = Range::new();
    let first = range.lead(A, 500, &[B, C]);
    range.renew(A, first, 500, at(500, 0), &[(B, at(500, 0))]);
    assert_eq!(range.mark(), Some(recorded(500, 0, 1)));
    let second = range.lead(B, 500, &[C]);
    range.renew(B, second, 500, at(500, 1), &[(C, at(500, 1))]);
    assert_eq!(range.mark(), Some(recorded(500, 1, 2)));
    let third = range.lead(A, 500, &[C]);
    range.renew(A, third, 500, at(500, 0), &[(C, at(500, 0))]);
    assert_eq!(range.mark(), Some(recorded(500, 1, 2)));
    assert_eq!(range.position(C), Some(recorded(500, 1, 2)));

    // C got the record from a release that filed it under the epoch of its sender.
    // It leads, so that is what the range calls it from now on.
    let fourth = range.lead(C, 500, &[B]);
    range.renew(C, fourth, 500, at(500, 2), &[(B, at(500, 2))]);
    assert_eq!(range.mark(), Some(recorded(500, 2, 4)));
    assert_eq!(range.position(C), Some(recorded(500, 2, 4)));
    assert_eq!(range.position(B), Some(recorded(500, 2, 4)));
    assert_eq!(
        range.position(A),
        Some(recorded(500, 0, 1)),
        "nobody has said it of A"
    );
    // It says it again, and nothing changes.
    range.renew(C, fourth, 500, at(500, 2), &[(B, at(500, 2))]);
    assert_eq!(range.mark(), Some(recorded(500, 2, 4)));

    // The leader before it is late with its own name, and has no say any more.
    let late = range.renewal(A, third, 500, at(500, 1), &[(C, at(500, 1))]);
    range.refuses(late);
    assert_eq!(range.mark(), Some(recorded(500, 2, 4)));

    // A record that its leader wrote itself keeps its name under every later one.
    range.renew(C, fourth, 501, at(501, 4), &[(B, at(501, 4))]);
    assert_eq!(range.mark(), Some(recorded(501, 4, 4)));
    let fifth = range.lead(B, 501, &[C]);
    range.renew(B, fifth, 501, at(501, 3), &[(C, at(501, 3))]);
    assert_eq!(range.mark(), Some(recorded(501, 4, 4)));
    assert_eq!(range.position(C), Some(recorded(501, 4, 4)));
}

/// A plain renewal, as every release before sends it, and the grants around it
/// leave the record as it is.
#[test]
fn a_renewal_without_positions_changes_none() {
    let (mut range, epoch) = reported();
    let before = range.positions().unwrap().clone();
    range.now_ms += 1_000;
    let env = range.env();
    range.accepted(MetadataCommand::RenewRangeLease {
        env,
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        holder_node_uuid: A,
        expected_fencing_epoch: epoch,
        lease_duration_ms: LEASE_MS as u64,
    });
    range.lead(B, 500, &[C]);
    assert_eq!(range.positions(), Some(&before));
}

/// A report that contradicts itself is refused whole.
#[test]
fn a_report_that_contradicts_itself_is_refused() {
    let (mut range, epoch) = reported();
    let many: Vec<(Uuid, ConfirmedOffset)> = (0..=MAX_REPORTED_FOLLOWERS as u128)
        .map(|node| (Uuid::from_u128(0x100 + node), at(1, 1)))
        .collect();
    for (what, mark, followers) in [
        ("above the mark", at(510, 1), vec![(B, at(511, 1))]),
        (
            "reported twice",
            at(510, 1),
            vec![(B, at(1, 1)), (B, at(2, 1))],
        ),
        (
            "the holder's own is the mark",
            at(510, 1),
            vec![(A, at(1, 1))],
        ),
        ("cannot be of epoch", at(510, epoch + 1), vec![]),
        (
            "cannot be of epoch",
            at(510, 1),
            vec![(B, at(1, epoch + 1))],
        ),
        ("cannot be of epoch", at(510, 1), vec![(B, at(0, 1))]),
        ("at most 31 followers", at(510, 1), many),
    ] {
        let renewal = range.renewal(A, epoch, 520, mark, &followers);
        let refused = range.refuses(renewal).to_string();
        assert!(refused.contains(what), "{what}: {refused}");
    }
}

/// With a recorded replica set only its members have positions: an election
/// counts nobody else.
#[test]
fn a_node_outside_the_recorded_set_gets_no_position() {
    let mut range = Range::new();
    range.set_members(&[A, B], 0);
    let epoch = range.lead(A, 0, &[B]);
    range.renew(A, epoch, 9, at(9, 1), &[(B, at(9, 1)), (C, at(9, 1))]);
    assert_eq!(range.position(B), Some(recorded(9, 1, 1)));
    assert_eq!(range.position(C), None);
}

/// Without a recorded set nothing says that a node has left. The record is
/// bounded all the same: the ones go that the leader does not name.
#[test]
fn a_range_without_a_recorded_set_keeps_a_bounded_list() {
    let (mut range, epoch) = reported();
    let others = |from: u128, count: usize| -> Vec<(Uuid, ConfirmedOffset)> {
        (0..count as u128)
            .map(|node| (Uuid::from_u128(from + node), at(500, 1)))
            .collect()
    };
    // B and C are not named, and there is room for them.
    range.renew(A, epoch, 520, at(500, 1), &others(0x100, 29));
    assert_eq!(
        range.positions().unwrap().positions.len(),
        MAX_RECORDED_POSITIONS
    );
    assert!(range.position(B).is_some());

    range.renew(A, epoch, 520, at(500, 1), &others(0x200, 31));
    let record = range.positions().unwrap();
    assert_eq!(record.positions.len(), MAX_RECORDED_POSITIONS);
    assert!(range.position(A).is_some() && range.position(B).is_none());
    assert!(range.position(Uuid::from_u128(0x200)).is_some());
    range.state.encode_snapshot().unwrap();
}

/// A member that leaves the set takes its position with it, and comes back
/// without one: its disk may be a new one. The mark is the range's and stays.
#[test]
fn a_member_that_leaves_takes_its_position_with_it() {
    let mut range = Range::new();
    range.set_members(&[A, B, C], 0);
    let first = range.lead(A, 0, &[B, C]);
    let followers = [(B, at(500, 1)), (C, at(500, 1))];
    range.renew(A, first, 500, at(500, 1), &followers);

    range.set_members(&[A, B], 1);
    assert_eq!(range.position(C), None);
    assert_eq!(range.position(B), Some(recorded(500, 1, 1)));
    assert_eq!(range.mark(), Some(recorded(500, 1, 1)));
    // The old leader's renewal was under way when the set changed. It must not
    // put the position back.
    let late = range.renewal(A, first, 500, at(500, 1), &followers);
    assert!(matches!(
        range.refuses(late),
        MetadataError::InvalidTransition(why) if why.contains("no lease")
    ));

    range.lead(A, 500, &[B]);
    range.set_members(&[A, B, C], 2);
    assert_eq!(range.position(C), None);
    let last = range.lead(A, 500, &[B, C]);
    range.renew(A, last, 500, at(500, 1), &[(C, at(20, 1))]);
    assert_eq!(range.position(C), Some(recorded(20, 1, last)));
}

/// Metadata itself refuses the promotion of a holder that ends below the mark,
/// also under an attestation: that one says the lineage cannot be proven, not
/// that confirmed records may go.
#[test]
fn a_promotion_below_the_mark_is_refused() {
    let (mut range, _) = reported();
    let epoch = range.grant(C);
    let missing = MetadataResponse::Rejected(MetadataError::RecordsMissing {
        held: 300,
        confirmed: 500,
    });
    assert_eq!(range.establish(C, epoch, 300, &[B], None), missing);

    range.attest(C);
    let attestation = range.live_attestation();
    assert!(attestation.is_some());
    assert_eq!(
        range.establish(C, epoch, 300, &[B], attestation.clone()),
        missing
    );
    assert_eq!(range.live_attestation(), attestation, "it is not used up");
    assert_eq!(range.mark(), Some(recorded(500, 1, 1)));

    // The same grant, once it has the records.
    assert_eq!(
        range.establish(C, epoch, 500, &[B], None),
        MetadataResponse::TransitionRecorded {
            fencing_epoch: epoch
        }
    );
    assert_eq!(range.mark(), Some(recorded(500, 1, 1)));
}

/// The operator's word that the records are lost lets that one replica lead.
/// The range begins again from what it holds: the old mark and every position
/// go, or the new leader's first renewal would be refused.
#[test]
fn an_accepted_loss_lets_the_replica_lead_and_clears_the_positions() {
    let (mut range, _) = reported();
    let accepted = range.accept_loss(C, at(500, 1));
    assert!(
        matches!(accepted, MetadataResponse::Ack { .. }),
        "{accepted:?}"
    );
    let attestation = range.live_attestation().unwrap();
    assert_eq!(attestation.accepted_mark, Some(at(500, 1)));
    assert_eq!(attestation.replica_node_uuid, C);
    assert!(range.positions().is_some(), "accepting alone changes none");

    let epoch = range.grant(C);
    assert_eq!(
        range.establish(C, epoch, 300, &[B], Some(attestation.clone())),
        MetadataResponse::TransitionRecorded {
            fencing_epoch: epoch
        }
    );
    assert_eq!(range.positions(), None);
    assert_eq!(range.live_attestation(), None, "it is used up");
    assert_eq!(
        range.promotion(epoch).attestation(),
        Some(&attestation),
        "it stays on record that a loss was accepted, and of what"
    );
    range.survives_a_snapshot();

    let followers = [(B, at(300, 1))];
    assert_eq!(
        range.renew(C, epoch, 300, at(300, 1), &followers),
        granted(epoch)
    );
    assert_eq!(range.mark(), Some(recorded(300, 1, epoch)));
    assert_eq!(range.position(A), None);
}

/// A loss is accepted for the mark that the operator was shown, and for no
/// record that was confirmed after it.
#[test]
fn a_loss_is_accepted_for_the_mark_that_was_shown() {
    let (mut range, epoch) = reported();
    // The last one is the offset of other records than those.
    for other in [at(0, 0), at(499, 1), at(501, 1), at(500, 0), at(500, 2)] {
        let MetadataResponse::Rejected(why) = range.accept_loss(C, other) else {
            panic!("a loss up to {other:?} was accepted");
        };
        assert!(
            why.to_string()
                .contains("acknowledged up to 500 of epoch 1; read it again"),
            "{why}"
        );
        assert_eq!(range.live_attestation(), None);
    }
    range.accept_loss(C, at(500, 1));
    // The leader was not gone after all.
    let followers = [(B, at(510, 1))];
    assert_eq!(
        range.renew(A, epoch, 510, at(510, 1), &followers),
        granted(epoch)
    );
    let attestation = range.live_attestation();
    let next = range.grant(C);
    let MetadataResponse::Rejected(why) = range.establish(C, next, 300, &[B], attestation) else {
        panic!("a loss that nobody accepted was recorded");
    };
    assert!(why.to_string().contains("confirmed up to 510"), "{why}");
    assert_eq!(range.mark(), Some(recorded(510, 1, 1)));

    // A plain attestation made later replaces this one, loss and all.
    range.attest(C);
    assert_eq!(range.live_attestation().unwrap().accepted_mark, None);
}

/// A range that is led has lost nothing, and the word would be used at a later failure.
/// So it is refused until the lease has run out, by the clock of the operator as for a
/// candidate. A holder that was not promoted is no leader. A lease without an end has to
/// be released.
#[test]
fn no_loss_is_accepted_while_the_range_is_led() {
    let (mut range, epoch) = reported();
    let deadline = range.deadline().unwrap();
    for (at_ms, until) in [(range.now_ms, deadline), (deadline - 1, deadline)] {
        let MetadataResponse::Rejected(why) = range.accept_loss_at(at_ms, C, at(500, 1)) else {
            panic!("a loss was accepted at {at_ms}, and {A} leads until {until}");
        };
        for part in [
            format!("{A} leads the range at epoch {epoch}"),
            format!("until {until} ms"),
        ] {
            assert!(why.to_string().contains(&part), "{part:?}: {why}");
        }
        assert_eq!(range.live_attestation(), None);
    }
    // A plain attestation gives nothing up, and stays as it was.
    range.attest(C);
    assert!(matches!(
        range.accept_loss_at(deadline, C, at(500, 1)),
        MetadataResponse::Ack { .. }
    ));
    let accepted = range.live_attestation().unwrap();
    assert_eq!(accepted.accepted_mark, Some(at(500, 1)));

    let next = range.grant(C);
    assert!(range.deadline().unwrap() > range.now_ms, "precondition");
    let now = range.now_ms;
    assert!(matches!(
        range.accept_loss_at(now, B, at(500, 1)),
        MetadataResponse::Ack { .. }
    ));
    range.establish(C, next, 500, &[B], None);
    let env = range.env();
    let (_, generation) = range.epoch_and_generation();
    range.accepted(MetadataCommand::GrantRangeLease {
        env,
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        holder_node_uuid: B,
        expected_range_generation: generation,
    });
    let (granted, _) = range.epoch_and_generation();
    range.establish(B, granted, 500, &[A], None);
    let mark = at(500, 1);
    let late = range.now_ms + 1_000 * LEASE_MS;
    let MetadataResponse::Rejected(why) = range.accept_loss_at(late, C, mark) else {
        panic!("a loss was accepted, and the lease has no end");
    };
    assert!(why.to_string().contains("release it first"), "{why}");
    let env = range.env();
    range.accepted(MetadataCommand::ReleaseRangeLease {
        env,
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        expected_fencing_epoch: granted,
    });
    assert!(matches!(
        range.accept_loss_at(now, C, mark),
        MetadataResponse::Ack { .. }
    ));
}

/// A boundary that a promotion published binds as the mark does, and no leader needs to
/// have reported one. So the operator accepts the loss of what is below the higher of
/// the two. After that the range begins again, and what was published before counts no
/// more.
#[test]
fn a_loss_is_accepted_up_to_a_published_boundary_above_the_mark() {
    let refused = |range: &mut Range, other, known: &str| {
        let MetadataResponse::Rejected(why) = range.accept_loss(C, other) else {
            panic!("a loss up to {other:?} was accepted");
        };
        assert!(why.to_string().contains(known), "{why}");
    };
    for reported in [None, Some(at(400, 1))] {
        let mut range = Range::new();
        let first = range.lead(A, 0, &[B, C]);
        if let Some(mark) = reported {
            let answer = range.renew(A, first, 501, mark, &[(B, mark)]);
            assert_eq!(answer, granted(first));
        }
        // Each publishes one below what it holds.
        let published = range.lead(A, 501, &[B]);
        range.lead(A, 501, &[B]);
        let known = format!("acknowledged up to 500 of epoch {published}");
        refused(&mut range, reported.unwrap_or(at(0, 0)), &known);

        range.accept_loss(C, at(500, published));
        let attestation = range.live_attestation();
        let epoch = range.grant(C);
        assert!(matches!(
            range.establish(C, epoch, 301, &[B], attestation),
            MetadataResponse::TransitionRecorded { .. }
        ));
        let known = format!("acknowledged up to 300 of epoch {epoch}");
        refused(&mut range, at(500, published), &known);
        range.accept_loss(C, at(300, epoch));
    }
}

/// Where no mark is recorded and nothing was published, metadata knows of no record
/// that could be lost. Then 0 is accepted, and the form works as the plain attestation
/// does.
#[test]
fn a_loss_can_be_accepted_where_no_record_is_known() {
    let mut range = Range::new();
    assert!(matches!(
        range.accept_loss(C, at(1, 0)),
        MetadataResponse::Rejected(_)
    ));
    range.accept_loss(C, at(0, 0));
    let attestation = range.live_attestation();
    let epoch = range.grant(C);
    assert!(matches!(
        range.establish(C, epoch, 3, &[B], attestation),
        MetadataResponse::TransitionRecorded { .. }
    ));
}

/// A promotion that needed no attestation retires a loss that was accepted, and
/// keeps the positions: nothing was lost.
#[test]
fn a_range_that_recovers_keeps_its_positions() {
    let (mut range, _) = reported();
    range.accept_loss(C, at(500, 1));
    let before = range.positions().cloned();
    range.lead(B, 500, &[C]);
    assert_eq!(range.live_attestation(), None);
    assert_eq!(range.positions().cloned(), before);
}

/// The children of a split begin with no records, so they have no positions. The
/// sealed parent keeps its own.
#[test]
fn a_split_leaves_the_positions_with_the_parent() {
    let (mut range, epoch) = reported();
    let (_, generation) = range.epoch_and_generation();
    let (left, right) = (Uuid::from_u128(0x22), Uuid::from_u128(0x23));
    let env = range.env();
    range.accepted(MetadataCommand::SplitRange {
        env,
        topic_uuid: TOPIC,
        parent_range_uuid: RANGE,
        left_range_uuid: left,
        right_range_uuid: right,
        transition_id: Uuid::from_u128(0x24),
        barrier_offset: 520,
        expected_range_generation: generation,
        holder_node_uuid: A,
        fencing_epoch: epoch,
    });
    assert_eq!(range.mark(), Some(recorded(500, 1, 1)));
    for child in [left, right] {
        assert_eq!(range.state.range_replica_positions(TOPIC, child), None);
    }
}

/// A range with one replica, whose disk went back to an older copy. Its
/// promotion asks nobody, so it has no quorum to name and no attestation either.
/// Metadata learns where its log ends from its first renewal and refuses it, at
/// every grant. An accepted loss ends that, though no promotion names it.
#[test]
fn a_lone_replica_leads_again_after_its_loss_was_accepted() {
    let missing = MetadataResponse::Rejected(MetadataError::RecordsMissing {
        held: 400,
        confirmed: 500,
    });
    // The same for a range that always had one replica, and for one that an
    // operator shrank to the one that was left.
    for shrunk in [false, true] {
        let mut range = Range::new();
        if shrunk {
            range.set_members(&[A, B, C], 0);
            let epoch = range.lead(A, 0, &[B, C]);
            range.renew(A, epoch, 500, at(500, 1), &[(B, at(500, 1))]);
            range.set_members(&[A, B], 1);
            range.lead(A, 500, &[B]);
            range.set_members(&[A], 2);
            assert_eq!(range.mark(), Some(recorded(500, 1, 1)));
        } else {
            let epoch = range.lead_alone(A, 0);
            assert_eq!(range.renew(A, epoch, 500, at(500, 1), &[]), granted(epoch));
        }

        for _ in 0..2 {
            let epoch = range.lead_alone(A, 400);
            assert_eq!(range.renew(A, epoch, 400, at(400, 1), &[]), missing);
        }

        range.accept_loss(A, at(500, 1));
        let accepted = range.live_attestation().unwrap();
        let epoch = range.lead_alone(A, 400);
        assert_eq!(range.positions(), None);
        assert_eq!(range.live_attestation(), None);
        let PromotionOutcome::Established {
            quorum,
            boundary_offset,
            attestation,
            ..
        } = range.promotion(epoch)
        else {
            panic!("epoch {epoch} is not established");
        };
        assert_eq!((quorum, boundary_offset), (vec![], Some(399)));
        assert_eq!(attestation, Some(accepted));
        range.survives_a_snapshot();

        assert_eq!(range.renew(A, epoch, 410, at(410, 1), &[]), granted(epoch));
        assert_eq!(range.mark(), Some(recorded(410, 1, epoch)));
        // And so it stays: the accepted loss was for that one promotion.
        let next = range.lead_alone(A, 410);
        assert_eq!(range.promotion(next).attestation(), None);
        assert_eq!(range.renew(A, next, 410, at(410, 1), &[]), granted(next));
    }
}

/// A holder that proves its lineage has no reason to name the attestation. The
/// loss was accepted for it all the same. An answer that could not prove its own
/// lineage was not counted, and is left out of the record: a reader of a record
/// with an attestation counts it.
#[test]
fn an_accepted_loss_counts_for_a_holder_that_does_not_name_it() {
    let (mut range, _) = reported();
    range.accept_loss(C, at(500, 1));
    let accepted = range.live_attestation();
    let epoch = range.grant(C);
    let answers = [
        (C, 300, AnswerLineage::Agreed),
        (B, 300, AnswerLineage::Agreed),
        (A, 200, AnswerLineage::Unknown),
    ];
    assert_eq!(
        range.establish_with(C, epoch, 300, &answers, None),
        MetadataResponse::TransitionRecorded {
            fencing_epoch: epoch
        }
    );
    assert_eq!(range.positions(), None);
    assert_eq!(range.live_attestation(), None);
    let PromotionOutcome::Established {
        quorum,
        votes,
        attestation,
        ..
    } = range.promotion(epoch)
    else {
        panic!("epoch {epoch} is not established");
    };
    assert_eq!(attestation, accepted);
    let counted: Vec<Uuid> = quorum.iter().map(|answer| answer.node_uuid).collect();
    assert_eq!((counted, votes), (vec![C, B], 2));
    assert_eq!(
        range.renew(C, epoch, 300, at(300, 1), &[(B, at(300, 1))]),
        granted(epoch)
    );
}

/// An accepted loss that the range has outgrown blocks no promotion that does
/// not need it, and helps none that does.
#[test]
fn an_accepted_loss_that_is_too_old_is_none() {
    let mut range = Range::new();
    let epoch = range.lead_alone(A, 0);
    range.renew(A, epoch, 500, at(500, 1), &[]);
    range.accept_loss(A, at(500, 1));
    // It was not gone after all, and wrote more.
    range.renew(A, epoch, 510, at(510, 1), &[]);
    let next = range.lead_alone(A, 510);
    assert_eq!(range.live_attestation(), None);
    assert_eq!(range.promotion(next).attestation(), None);
    assert_eq!(range.mark(), Some(recorded(510, 1, 1)));
    assert_eq!(range.renew(A, next, 510, at(510, 1), &[]), granted(next));

    // With a quorum it says where its log ends, and is told that the operator
    // has to decide again.
    let (mut range, epoch) = reported();
    range.accept_loss(C, at(500, 1));
    range.renew(A, epoch, 510, at(510, 1), &[(B, at(510, 1))]);
    let next = range.grant(C);
    let MetadataResponse::Rejected(why) = range.establish(C, next, 300, &[B], None) else {
        panic!("a loss that nobody accepted was recorded");
    };
    assert!(why.to_string().contains("confirmed up to 510"), "{why}");
}

/// A report says of itself that a loss was accepted only in the words of the
/// live attestation.
#[test]
fn a_promotion_cannot_accept_a_loss_itself() {
    let (mut range, _) = reported();
    range.attest(C);
    let mut claimed = range.live_attestation().unwrap();
    claimed.accepted_mark = Some(at(500, 1));
    let epoch = range.grant(C);
    let MetadataResponse::Rejected(why) = range.establish(C, epoch, 300, &[B], Some(claimed))
    else {
        panic!("the holder accepted its own loss");
    };
    assert!(
        why.to_string().contains("not the range's live attestation"),
        "{why}"
    );
    assert_eq!(range.mark(), Some(recorded(500, 1, 1)));
}

/// A plain attestation makes the log of a replica without a history the range's
/// history, under the epoch of the promotion. An epoch recorded before is then
/// one of several names for a record, so it is forgotten, or a quiet range would
/// one day have no replica with the record of that name. The offset is not
/// forgotten: no loss was accepted.
#[test]
fn a_promotion_of_a_replica_without_a_history_forgets_the_epochs() {
    let (mut range, _) = reported();
    range.attest(B);
    let attestation = range.live_attestation();
    let second = range.grant(B);
    let unproven = [
        (B, 500, AnswerLineage::Unknown),
        (C, 300, AnswerLineage::Unknown),
    ];
    range.establish_with(B, second, 500, &unproven, attestation);
    assert_eq!(range.live_attestation(), None);
    assert_eq!(range.mark(), Some(recorded(500, 0, 1)));
    assert_eq!(range.position(A), Some(recorded(500, 0, 1)));
    assert_eq!(range.position(B), Some(recorded(500, 0, 1)));
    assert_eq!(range.position(C), Some(recorded(300, 0, 1)));
    range.survives_a_snapshot();

    // The leader files all 500 under epoch 2 and wrote none of them. Said under
    // its own grant, that would read as its own record, which every copy has to
    // carry the epoch of.
    let followers = [(A, at(0, 0)), (C, at(500, second))];
    assert_eq!(
        range.renew(B, second, 500, at(500, second), &followers),
        granted(second)
    );
    assert_eq!(range.mark(), Some(recorded(500, 0, 1)));
    assert_eq!(range.position(C), Some(recorded(500, 0, second)));
    assert_eq!(range.position(A), Some(recorded(500, 0, 1)));

    // The next leader says it of records that it inherited, and that is known.
    let third = range.lead(C, 500, &[B]);
    range.renew(C, third, 500, at(500, second), &[(B, at(500, second))]);
    assert_eq!(range.mark(), Some(recorded(500, second, third)));
    assert_eq!(range.position(B), Some(recorded(500, second, third)));
    assert_eq!(range.position(A), Some(recorded(500, 0, 1)));
}

/// A promoted replica that has a history keeps it, so the recorded epochs are
/// still the names of those records. They stay, whether the attestation made the
/// answer of another replica count or was not needed at all: without them, an old
/// copy of a disk with another record at the mark's offset would pass.
#[test]
fn an_attested_promotion_of_a_replica_with_a_history_forgets_nothing() {
    for other in [AnswerLineage::Unknown, AnswerLineage::Agreed] {
        let (mut range, _) = reported();
        let before = range.positions().cloned();
        range.attest(B);
        let attestation = range.live_attestation();
        let second = range.grant(B);
        let answers = [(B, 500, AnswerLineage::Agreed), (C, 300, other)];
        range.establish_with(B, second, 500, &answers, attestation);
        assert_eq!(range.live_attestation(), None, "{other:?}");
        assert!(range.promotion(second).attestation().is_some());
        assert_eq!(range.positions().cloned(), before, "{other:?}");

        // And what it states below its log's end is from that history.
        let followers = [(A, at(0, 0)), (C, at(500, 1))];
        range.renew(B, second, 500, at(500, 1), &followers);
        assert_eq!(range.mark(), Some(recorded(500, 1, 1)));
        assert_eq!(range.position(C), Some(recorded(500, 1, second)));
    }
}

/// What the leader of an attested promotion writes itself has its epoch.
#[test]
fn an_attested_leader_states_the_epoch_of_what_it_wrote() {
    let (mut range, _) = reported();
    range.attest(B);
    let attestation = range.live_attestation();
    let second = range.grant(B);
    let unproven = [
        (B, 500, AnswerLineage::Unknown),
        (C, 500, AnswerLineage::Agreed),
    ];
    range.establish_with(B, second, 500, &unproven, attestation);
    let followers = [(A, at(500, second)), (C, at(501, second))];
    range.renew(B, second, 501, at(501, second), &followers);
    assert_eq!(range.mark(), Some(recorded(501, second, second)));
    assert_eq!(range.position(C), Some(recorded(501, second, second)));
    assert_eq!(range.position(A), Some(recorded(500, 0, 1)));
}

/// A quorum that leaves its holder out shows nothing of what the holder has.
#[test]
fn a_quorum_without_the_answer_of_its_holder_is_refused_above_a_mark() {
    let (mut range, _) = reported();
    let epoch = range.grant(C);
    let others = [
        (A, 500, AnswerLineage::Agreed),
        (B, 500, AnswerLineage::Agreed),
    ];
    let MetadataResponse::Rejected(why) = range.establish_with(C, epoch, 500, &others, None) else {
        panic!("a holder that says nothing of itself was promoted");
    };
    assert!(
        why.to_string().contains("without the answer of its holder"),
        "{why}"
    );

    // Without a mark there is nothing it could lack, as before level 12.
    let mut range = Range::new();
    let epoch = range.grant(C);
    assert_eq!(
        range.establish_with(C, epoch, 500, &others, None),
        MetadataResponse::TransitionRecorded {
            fencing_epoch: epoch
        }
    );
}
