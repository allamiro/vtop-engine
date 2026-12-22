//! A lease request that was made twice, and whose first copy is applied late
//! (#727).
//!
//! A metadata client that waited for a voter that hangs makes its lease request
//! again, with a new time and a new request id, so the request-id table does
//! not join the two. The first copy can still be applied at any later point:
//! the voter that had it may come back to life with it, or it was replicated
//! before the voter hung. These tests are the reason why that is harmless.
//!
//! Invariants: of two copies of a grant one is granted, so one epoch is minted;
//! a copy of a renewal mints none and never moves the deadline back; and
//! neither gives a lease back to a holder that has released or lost it.

use uuid::Uuid;
use vtop_meta::command::CommandEnvelope;
use vtop_meta::{
    MetaKey, MetaStateMachine, MetaValue, MetadataCommand, MetadataError, MetadataResponse,
    RangeRecord,
};

const TOPIC: Uuid = Uuid::from_u128(0x70);
const RANGE: Uuid = Uuid::from_u128(0x71);
const HOLDER: Uuid = Uuid::from_u128(0xA1);
const RIVAL: Uuid = Uuid::from_u128(0xA2);
const LEASE_MS: u64 = 15_000;
/// When the first copy was made, and how much later the second was.
const FIRST_MS: i64 = 1_000_000;
const WAITED_MS: i64 = 1_000;

struct Metadata {
    state: MetaStateMachine,
    index: u64,
}

impl Metadata {
    fn with_two_nodes_and_a_range() -> Self {
        let mut metadata = Self {
            state: MetaStateMachine::default(),
            index: 0,
        };
        for node_uuid in [HOLDER, RIVAL] {
            metadata.apply(|env| MetadataCommand::RegisterNode {
                env,
                node_uuid,
                addr: "10.0.0.1:9400".to_owned(),
                expected_generation: None,
            });
        }
        metadata.apply(|env| MetadataCommand::CreateTopic {
            env,
            name: "telemetry".to_owned(),
            topic_uuid: TOPIC,
            root_range_uuid: RANGE,
        });
        metadata
    }

    fn apply(&mut self, command: impl Fn(CommandEnvelope) -> MetadataCommand) -> MetadataResponse {
        self.apply_at(FIRST_MS, command)
    }

    /// Every command has a request id of its own, as two copies made apart do.
    fn apply_at(
        &mut self,
        made_ms: i64,
        command: impl Fn(CommandEnvelope) -> MetadataCommand,
    ) -> MetadataResponse {
        self.index += 1;
        let env = CommandEnvelope {
            request_id: Uuid::new_v4(),
            issued_at_ms: made_ms,
        };
        self.state.apply(self.index, &command(env))
    }

    fn range(&self) -> RangeRecord {
        let key = MetaKey::Range {
            topic_uuid: TOPIC,
            range_uuid: RANGE,
        };
        match self.state.record(&key) {
            Some(MetaValue::Range(range)) => range.clone(),
            other => panic!("the range is in metadata: {other:?}"),
        }
    }

    /// Who holds the range, at which epoch, until when.
    fn lease(&self) -> Option<(Uuid, u64, Option<i64>)> {
        let lease = self.range().lease?;
        Some((
            lease.holder_node_uuid,
            lease.fencing_epoch,
            lease.expires_at_ms,
        ))
    }
}

fn grant(to: Uuid, generation: u64) -> impl Fn(CommandEnvelope) -> MetadataCommand {
    move |env| MetadataCommand::AcquireRangeLease {
        env,
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        holder_node_uuid: to,
        expected_range_generation: generation,
        lease_duration_ms: LEASE_MS,
    }
}

fn renewal(epoch: u64) -> impl Fn(CommandEnvelope) -> MetadataCommand {
    move |env| MetadataCommand::RenewRangeLease {
        env,
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        holder_node_uuid: HOLDER,
        expected_fencing_epoch: epoch,
        lease_duration_ms: LEASE_MS,
    }
}

fn release(epoch: u64) -> impl Fn(CommandEnvelope) -> MetadataCommand {
    move |env| MetadataCommand::ReleaseRangeLease {
        env,
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        expected_fencing_epoch: epoch,
    }
}

fn until(made_ms: i64) -> Option<i64> {
    Some(made_ms + LEASE_MS as i64)
}

#[test]
fn of_two_copies_of_a_grant_one_is_granted() {
    let again_ms = FIRST_MS + WAITED_MS;
    // Whichever is applied first.
    for (first_applied_ms, then_ms) in [(FIRST_MS, again_ms), (again_ms, FIRST_MS)] {
        let mut metadata = Metadata::with_two_nodes_and_a_range();
        let generation = metadata.range().generation;
        let granted = metadata.apply_at(first_applied_ms, grant(HOLDER, generation));
        assert_eq!(granted, MetadataResponse::LeaseGranted { fencing_epoch: 1 });
        let held = metadata.lease();
        assert_eq!(held, Some((HOLDER, 1, until(first_applied_ms))));
        let second = metadata.apply_at(then_ms, grant(HOLDER, generation));
        assert!(
            matches!(
                second,
                MetadataResponse::Rejected(MetadataError::GenerationMismatch { .. })
            ),
            "{second:?}"
        );
        assert_eq!(metadata.lease(), held, "one epoch, and the lease stands");
        let transitions = metadata.state.range_transitions(TOPIC, RANGE, 0, 64);
        assert_eq!(transitions.len(), 1, "{transitions:?}");
    }
}

#[test]
fn a_late_copy_of_a_grant_gives_nothing_back() {
    let mut metadata = Metadata::with_two_nodes_and_a_range();
    let generation = metadata.range().generation;
    metadata.apply(grant(HOLDER, generation));
    metadata.apply(release(1));
    metadata.apply(grant(HOLDER, generation));
    assert_eq!(metadata.lease(), None, "it was released since");
    let now = metadata.range().generation;
    metadata.apply(grant(RIVAL, now));
    metadata.apply(grant(HOLDER, generation));
    assert_eq!(metadata.lease(), Some((RIVAL, 2, until(FIRST_MS))));
}

#[test]
fn a_late_copy_of_a_renewal_changes_nothing() {
    let mut metadata = Metadata::with_two_nodes_and_a_range();
    let generation = metadata.range().generation;
    metadata.apply_at(FIRST_MS - 5_000, grant(HOLDER, generation));
    let again_ms = FIRST_MS + WAITED_MS;
    let renewed = metadata.apply_at(again_ms, renewal(1));
    assert_eq!(renewed, MetadataResponse::LeaseGranted { fencing_epoch: 1 });
    let held = Some((HOLDER, 1, until(again_ms)));
    assert_eq!(metadata.lease(), held);
    metadata.apply_at(FIRST_MS, renewal(1));
    assert_eq!(metadata.lease(), held, "the deadline did not move back");
    assert_eq!(metadata.range().fencing_epoch, 1);

    metadata.apply(release(1));
    metadata.apply_at(FIRST_MS, renewal(1));
    assert_eq!(metadata.lease(), None, "a released lease stays released");
    let now = metadata.range().generation;
    metadata.apply_at(again_ms, grant(RIVAL, now));
    metadata.apply_at(FIRST_MS, renewal(1));
    assert_eq!(metadata.lease(), Some((RIVAL, 2, until(again_ms))));
}
