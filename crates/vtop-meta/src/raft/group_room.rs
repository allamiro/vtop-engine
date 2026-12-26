//! What consumer groups may add to the metadata state.
//!
//! A consumer group is kept for good: a consumer that came back to a removed
//! one would start at the wrong place. Every voter writes the whole state into
//! each snapshot, and the size of a snapshot has a limit. So the leader takes
//! nothing new for groups once its newest snapshot is large, and goes on taking
//! positions for what exists.
//!
//! Judged before a command is proposed, never when it is applied: voters of
//! different releases have to decide alike about an entry.

use crate::command::{MetadataCommand, MetadataError};
use crate::keys::MetaKey;
use crate::state::{MetaStateMachine, MetaValue};
use crate::storage::MetaStorage;
use std::sync::atomic::{AtomicU64, Ordering};

/// No group is added while the newest snapshot is larger than this.
///
/// Both marks stand below the 256 MiB that a voter of a release before v0.12.17
/// can write and read. A group adds at most 823 bytes (its name twice, 249 bytes
/// at most, with a member and a position) in two entries. So there is room for
/// about 81,500 groups above this mark, and for 40,700 above the other one. Three
/// things use it:
///
/// - The newest snapshot is up to 5,000 entries old when the next one begins.
/// - Entries go on while that one is written and checked, and once more if the
///   next has to wait for it. Nobody has measured how many of them can come from
///   groups in that time. With 1,000 a second there is room for 25 s at least.
/// - Proposals that were judged before may still be under way: at most as many
///   as `max_admin_connections`, 1,024 unless it is set. More than 10,000 could
///   use up what is left below 256 MiB.
pub const NEW_GROUP_SNAPSHOT_BYTES: u64 = 192 * 1024 * 1024;

/// Nor a member or a position of a group that exists, above this one. A group
/// that exists has more room than a new one.
pub const NEW_POSITION_SNAPSHOT_BYTES: u64 = 224 * 1024 * 1024;

/// What a command would add to the state for a consumer group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Growth {
    Group,
    /// A member, its hold on a range, or its first position there.
    Position,
}

impl Growth {
    /// `None` for a command that adds nothing: one that replaces a position,
    /// that repeats what stands, or that is not about groups.
    fn of(command: &MetadataCommand, state: &MetaStateMachine) -> Option<Self> {
        let holds = |key: MetaKey| state.record(&key).is_some();
        match command {
            MetadataCommand::CreateConsumerGroup { group_uuid, .. } => {
                let group_uuid = *group_uuid;
                (!holds(MetaKey::Group { group_uuid })).then_some(Self::Group)
            }
            MetadataCommand::JoinConsumerGroup {
                group_uuid,
                member_uuid,
                ..
            } => {
                let (group_uuid, member_uuid) = (*group_uuid, *member_uuid);
                (!holds(MetaKey::GroupMember {
                    group_uuid,
                    member_uuid,
                }))
                .then_some(Self::Position)
            }
            MetadataCommand::EnsureGroupMemberForRange {
                group_uuid,
                member_uuid,
                topic_uuid,
                range_uuid,
                ..
            }
            | MetadataCommand::EnsureGroupMemberCoordinated {
                group_uuid,
                member_uuid,
                topic_uuid,
                range_uuid,
                ..
            } => {
                let (group_uuid, member_uuid) = (*group_uuid, *member_uuid);
                // The member that stored a position goes on with it, also when
                // it left and has to come back for it.
                let stored = state.record(&MetaKey::GroupCursor {
                    group_uuid,
                    topic_uuid: *topic_uuid,
                    range_uuid: *range_uuid,
                });
                if matches!(stored, Some(MetaValue::GroupCursor(cursor))
                    if cursor.committed_by_member == member_uuid)
                {
                    return None;
                }
                if !holds(MetaKey::Group { group_uuid }) {
                    return Some(Self::Group);
                }
                let stands = match state.record(&MetaKey::GroupMember {
                    group_uuid,
                    member_uuid,
                }) {
                    Some(MetaValue::GroupMember(member)) => member.assigned.iter().any(|held| {
                        held.topic_uuid == *topic_uuid && held.range_uuid == *range_uuid
                    }),
                    _ => false,
                };
                (!stands).then_some(Self::Position)
            }
            MetadataCommand::CommitGroupCursor {
                group_uuid,
                topic_uuid,
                range_uuid,
                ..
            }
            | MetadataCommand::CommitGroupCursorFenced {
                group_uuid,
                topic_uuid,
                range_uuid,
                ..
            }
            | MetadataCommand::CommitGroupCursorCoordinated {
                group_uuid,
                topic_uuid,
                range_uuid,
                ..
            } => (!holds(MetaKey::GroupCursor {
                group_uuid: *group_uuid,
                topic_uuid: *topic_uuid,
                range_uuid: *range_uuid,
            }))
            .then_some(Self::Position),
            _ => None,
        }
    }
}

/// The marks, and how often each has refused something.
#[derive(Debug)]
pub(super) struct GroupRoom {
    new_group: AtomicU64,
    new_position: AtomicU64,
    groups_refused: AtomicU64,
    positions_refused: AtomicU64,
}

impl Default for GroupRoom {
    fn default() -> Self {
        Self {
            new_group: AtomicU64::new(NEW_GROUP_SNAPSHOT_BYTES),
            new_position: AtomicU64::new(NEW_POSITION_SNAPSHOT_BYTES),
            groups_refused: AtomicU64::new(0),
            positions_refused: AtomicU64::new(0),
        }
    }
}

/// A proposal that is not made, and what the proposer is told.
pub(super) struct Refused {
    growth: Growth,
    pub(super) error: MetadataError,
}

impl GroupRoom {
    pub(super) fn set_marks(&self, new_group: u64, new_position: u64) {
        self.new_group.store(new_group, Ordering::Relaxed);
        self.new_position.store(new_position, Ordering::Relaxed);
    }

    /// Whether a state with a newest snapshot of this size has any mark behind
    /// it. Below both, nothing is refused and nothing needs to be looked up.
    pub(super) fn is_tight(&self, newest_snapshot_bytes: u64) -> bool {
        let new_group = self.new_group.load(Ordering::Relaxed);
        let new_position = self.new_position.load(Ordering::Relaxed);
        newest_snapshot_bytes > new_group.min(new_position)
    }

    /// Whether `command` can add anything for a group.
    pub(super) fn concerns(command: &MetadataCommand) -> bool {
        matches!(
            command.subject(),
            MetadataCommand::CreateConsumerGroup { .. }
                | MetadataCommand::JoinConsumerGroup { .. }
                | MetadataCommand::EnsureGroupMemberForRange { .. }
                | MetadataCommand::EnsureGroupMemberCoordinated { .. }
                | MetadataCommand::CommitGroupCursor { .. }
                | MetadataCommand::CommitGroupCursorFenced { .. }
                | MetadataCommand::CommitGroupCursorCoordinated { .. }
        )
    }

    /// Why `command` is not to be proposed, if it is not.
    pub(super) fn refuse(
        &self,
        command: &MetadataCommand,
        storage: &MetaStorage,
    ) -> Option<Refused> {
        let held = storage.snapshots().newest()?.bytes;
        if !self.is_tight(held) {
            return None;
        }
        // A request that was applied already adds nothing: applied again it gets
        // the answer it had, also if what it made is gone by now.
        let state = storage.state();
        if state.has_applied_request(command.envelope().request_id) {
            return None;
        }
        let growth = Growth::of(command.subject(), state)?;
        let (mark, what) = match growth {
            Growth::Group => (&self.new_group, "consumer group"),
            Growth::Position => (&self.new_position, "partition of a consumer group"),
        };
        let mark = mark.load(Ordering::Relaxed);
        (held > mark).then(|| Refused {
            growth,
            error: MetadataError::limit(format!(
                "the metadata state is too large for a new {what}: its newest snapshot has \
                 {held} bytes, and none is added above {mark}. Positions that exist are still \
                 replaced"
            )),
        })
    }

    /// Count a refusal and say it, at most once in ten seconds for each kind.
    pub(super) fn refused(&self, refused: &Refused) {
        let (count, key) = match refused.growth {
            Growth::Group => (&self.groups_refused, "group-room-group"),
            Growth::Position => (&self.positions_refused, "group-room-position"),
        };
        let so_far = count.fetch_add(1, Ordering::Relaxed) + 1;
        crate::transport::warn_rate_limited(
            key,
            &format!(
                "refused before it was proposed: {}. Refused so far by this node: {so_far}. Find \
                 what makes new groups; the runbook section VtopMetaGroupsRefused says how",
                refused.error
            ),
        );
    }

    /// New groups refused so far, and new members and positions.
    pub(super) fn refusals(&self) -> (u64, u64) {
        (
            self.groups_refused.load(Ordering::Relaxed),
            self.positions_refused.load(Ordering::Relaxed),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::{CommandEnvelope, MetadataResponse};
    use crate::storage::log::MetaMembership;
    use crate::storage::snapshot::MetaSnapshots;
    use std::path::Path;
    use uuid::Uuid;
    use vtop_log::sim::SimStorage;

    const ENV: CommandEnvelope = CommandEnvelope {
        request_id: Uuid::from_u128(9),
        issued_at_ms: 1_750_000_000_000,
    };
    const NODE: Uuid = Uuid::from_u128(10);

    fn ensure_for_range(group_uuid: Uuid, member_uuid: Uuid, range_uuid: Uuid) -> MetadataCommand {
        MetadataCommand::EnsureGroupMemberForRange {
            env: ENV,
            name: "a group".to_owned(),
            group_uuid,
            member_uuid,
            topic_uuid: Uuid::from_u128(1),
            range_uuid,
            holder_node_uuid: NODE,
            fencing_epoch: 1,
        }
    }

    fn ensure_coordinated(
        group_uuid: Uuid,
        member_uuid: Uuid,
        range_uuid: Uuid,
    ) -> MetadataCommand {
        MetadataCommand::EnsureGroupMemberCoordinated {
            env: ENV,
            name: "a group".to_owned(),
            group_uuid,
            member_uuid,
            topic_uuid: Uuid::from_u128(1),
            range_uuid,
            coordinator_topic_uuid: Uuid::from_u128(1),
            coordinator_range_uuid: Uuid::from_u128(2),
            holder_node_uuid: NODE,
            fencing_epoch: 1,
        }
    }

    fn commit(group_uuid: Uuid, member_uuid: Uuid, range_uuid: Uuid) -> MetadataCommand {
        MetadataCommand::CommitGroupCursor {
            env: ENV,
            group_uuid,
            member_uuid,
            topic_uuid: Uuid::from_u128(1),
            range_uuid,
            topic_epoch: 1,
            range_generation: 0,
            segment_uuid: Uuid::nil(),
            segment_generation: 0,
            segment_root: [0; 32],
            record_offset: 2,
            record_index: 0,
            lineage_transition_id: None,
            expected_checkpoint_generation: None,
        }
    }

    fn commit_fenced(group_uuid: Uuid, member_uuid: Uuid, range_uuid: Uuid) -> MetadataCommand {
        MetadataCommand::CommitGroupCursorFenced {
            env: ENV,
            group_uuid,
            member_uuid,
            topic_uuid: Uuid::from_u128(1),
            range_uuid,
            topic_epoch: 1,
            range_generation: 0,
            segment_uuid: Uuid::nil(),
            segment_generation: 0,
            segment_root: [0; 32],
            record_offset: 2,
            record_index: 0,
            lineage_transition_id: None,
            expected_checkpoint_generation: None,
            holder_node_uuid: NODE,
            fencing_epoch: 1,
        }
    }

    fn commit_coordinated(
        group_uuid: Uuid,
        member_uuid: Uuid,
        range_uuid: Uuid,
    ) -> MetadataCommand {
        MetadataCommand::CommitGroupCursorCoordinated {
            env: ENV,
            group_uuid,
            member_uuid,
            topic_uuid: Uuid::from_u128(1),
            range_uuid,
            coordinator_topic_uuid: Uuid::from_u128(1),
            coordinator_range_uuid: Uuid::from_u128(2),
            topic_epoch: 1,
            range_generation: 0,
            segment_uuid: Uuid::nil(),
            segment_generation: 0,
            segment_root: [0; 32],
            record_offset: 2,
            record_index: 0,
            lineage_transition_id: None,
            expected_checkpoint_generation: None,
            holder_node_uuid: NODE,
            fencing_epoch: 1,
        }
    }

    /// Every command that can add something for a group, with what it adds: the
    /// mark for that refuses it, and the other one does not.
    #[test]
    fn each_command_is_refused_by_the_mark_for_what_it_adds() {
        // The group in the state, with its one member and one position.
        let (group, member, range) = (Uuid::from_u128(0), Uuid::from_u128(!0), Uuid::from_u128(2));
        let other = Uuid::from_u128(7);
        let create = |group_uuid| MetadataCommand::CreateConsumerGroup {
            env: ENV,
            name: "a group".to_owned(),
            group_uuid,
        };
        let join = |member_uuid| MetadataCommand::JoinConsumerGroup {
            env: ENV,
            group_uuid: group,
            member_uuid,
            expected_group_generation: 1,
        };
        let new_group = Some(Growth::Group);
        let new_position = Some(Growth::Position);
        let table = [
            (create(other), new_group),
            (create(group), None),
            (join(other), new_position),
            (join(member), None),
            (ensure_for_range(other, member, range), new_group),
            (ensure_for_range(group, other, range), new_position),
            (ensure_for_range(group, member, other), new_position),
            (ensure_for_range(group, member, range), None),
            (ensure_coordinated(other, member, range), new_group),
            (ensure_coordinated(group, other, range), new_position),
            (ensure_coordinated(group, member, other), new_position),
            (ensure_coordinated(group, member, range), None),
            (commit(group, member, other), new_position),
            (commit(group, member, range), None),
            (commit_fenced(group, member, other), new_position),
            (commit_fenced(group, member, range), None),
            (commit_coordinated(group, member, other), new_position),
            (commit_coordinated(group, member, range), None),
        ];

        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/meta"));
        let env = sim.env(0x7e12);
        let cluster = Uuid::from_u128(0x7e12);
        let payload = MetaStateMachine::with_groups_for_test(1)
            .encode_snapshot()
            .unwrap();
        MetaSnapshots::open_in(&env, "/meta", cluster)
            .unwrap()
            .write(5, 1, MetaMembership::default(), "groups", &payload, None)
            .unwrap();
        let storage = MetaStorage::open_in(&env, "/meta", cluster).unwrap();

        let room = GroupRoom::default();
        // Each mark is behind the snapshot, or it is not.
        for (group_mark, position_mark) in
            [(u64::MAX, u64::MAX), (0, u64::MAX), (u64::MAX, 0), (0, 0)]
        {
            room.set_marks(group_mark, position_mark);
            for (command, adds) in &table {
                assert!(GroupRoom::concerns(command), "{command:?}");
                let expected = adds.filter(|growth| match growth {
                    Growth::Group => group_mark == 0,
                    Growth::Position => position_mark == 0,
                });
                let refused = room.refuse(command, &storage).map(|refused| refused.growth);
                assert_eq!(
                    refused, expected,
                    "marks {group_mark} and {position_mark}: {command:?}"
                );
            }
        }
        // One that adds nothing for a group is not looked at.
        let leave = MetadataCommand::LeaveConsumerGroup {
            env: ENV,
            group_uuid: group,
            member_uuid: member,
            expected_member_generation: 0,
        };
        assert!(!GroupRoom::concerns(&leave));
    }

    /// A client that got no answer asks again with the same request id. The
    /// member it joined with can have left meanwhile.
    #[test]
    fn a_request_that_was_applied_already_is_not_refused() {
        let (group, member) = (Uuid::from_u128(0), Uuid::from_u128(7));
        let env = |request| CommandEnvelope {
            request_id: Uuid::from_u128(request),
            ..ENV
        };
        let join = |request| MetadataCommand::JoinConsumerGroup {
            env: env(request),
            group_uuid: group,
            member_uuid: member,
            expected_group_generation: 1,
        };
        let mut state = MetaStateMachine::with_groups_for_test(1);
        let joined = state.apply(2, &join(20));
        assert!(
            matches!(joined, MetadataResponse::MemberJoined { .. }),
            "{joined:?}"
        );
        let left = state.apply(
            3,
            &MetadataCommand::LeaveConsumerGroup {
                env: env(21),
                group_uuid: group,
                member_uuid: member,
                expected_member_generation: 0,
            },
        );
        assert!(matches!(left, MetadataResponse::Ack { .. }), "{left:?}");

        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/meta"));
        let disk = sim.env(0x7e13);
        let cluster = Uuid::from_u128(0x7e13);
        let payload = state.encode_snapshot().unwrap();
        MetaSnapshots::open_in(&disk, "/meta", cluster)
            .unwrap()
            .write(5, 1, MetaMembership::default(), "groups", &payload, None)
            .unwrap();
        let storage = MetaStorage::open_in(&disk, "/meta", cluster).unwrap();
        let room = GroupRoom::default();
        room.set_marks(0, 0);
        let refused = |command| {
            room.refuse(&command, &storage)
                .map(|refused| refused.growth)
        };

        assert_eq!(refused(join(20)), None, "the same request once more");
        assert_eq!(
            state.apply(6, &join(20)),
            joined,
            "it gets its first answer"
        );
        assert_eq!(refused(join(22)), Some(Growth::Position), "a new request");
    }

    /// A node refuses at these sizes unless a test sets others.
    #[test]
    fn the_marks_of_a_node_are_192_and_224_mib() {
        const MIB: u64 = 1024 * 1024;
        let room = GroupRoom::default();
        assert!(!room.is_tight(192 * MIB));
        assert!(room.is_tight(192 * MIB + 1));
        room.set_marks(u64::MAX, room.new_position.load(Ordering::Relaxed));
        assert!(!room.is_tight(224 * MIB));
        assert!(room.is_tight(224 * MIB + 1));
    }
}
