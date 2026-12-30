//! A snapshot from the leader, until it is complete.
//!
//! The leader sends it in parts, one after the other. They are put together
//! here, and openraft gets the whole snapshot when it is the one its message
//! names.

use crate::command::SUPPORTED_FEATURE_LEVEL;
use crate::raft::convert::{raft_log_id, to_meta_index, to_raft_index};
use crate::raft::type_config::{MetaRaftTypeConfig, NodeId};
use crate::state::MetaStateMachine;
use crate::storage::codec_corrupt;
use crate::storage::snapshot::{decode_snapshot_file, MAX_SNAPSHOT_FILE_BYTES};
use crate::transport::PeerRefusal;
use openraft::raft::InstallSnapshotRequest;
use openraft::{LogId, Vote};
use std::path::Path;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};
use uuid::Uuid;

/// A leader gives up on a part after 10 seconds and on the transfer after five
/// tries. One that got no part for this long does not go on.
pub(super) const PATIENCE: Duration = Duration::from_secs(60);

/// The snapshots this node receives now: at most one from the leader it follows,
/// and at most one from a leader of a later term, whose vote it has not taken
/// yet. The second one does not disturb the first.
///
/// One that nobody finishes is freed by [`free_old`]. Every message of another
/// node calls that: a heartbeat on a follower, and the answer to one on the
/// leader. A node that hears of no other one keeps it until it does.
pub(crate) struct SnapshotReceiver {
    max_bytes: usize,
    receiving: Vec<Receiving>,
}

struct Receiving {
    vote: Vote<NodeId>,
    snapshot_id: String,
    bytes: Vec<u8>,
    /// When the last part came.
    at: Instant,
}

/// Whether a leader with `vote` can still send to a node that has `held`. An
/// older one cannot, and neither can another node in a term that has a leader.
pub(crate) fn may_send(vote: &Vote<NodeId>, held: &Vote<NodeId>) -> bool {
    let (term, held_term) = (vote.leader_id().term, held.leader_id().term);
    vote == held || term > held_term || (term == held_term && !held.is_committed())
}

pub(crate) fn lock(snapshots: &Mutex<SnapshotReceiver>) -> MutexGuard<'_, SnapshotReceiver> {
    // A panic elsewhere can only leave a part of a snapshot behind, and the
    // whole is checked.
    snapshots
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Free what got no part for [`PATIENCE`].
pub(crate) fn free_old(snapshots: &Mutex<SnapshotReceiver>) {
    lock(snapshots).free_old(Instant::now());
}

impl SnapshotReceiver {
    pub(crate) fn new() -> Self {
        Self {
            max_bytes: MAX_SNAPSHOT_FILE_BYTES,
            receiving: Vec::new(),
        }
    }

    /// How many it receives now.
    #[cfg(test)]
    pub(crate) fn count(&self) -> usize {
        self.receiving.len()
    }

    fn free_old(&mut self, now: Instant) {
        self.receiving
            .retain(|one| now.saturating_duration_since(one.at) < PATIENCE);
    }

    /// Take the part in `request`, which a leader that [`may_send`] sent. `held`
    /// is the vote this node has. Returns the file when this was the last part.
    /// [`check_snapshot`] looks at it then.
    ///
    /// A leader that got no answer sends the same part again, and the first copy
    /// can still come after the next part. So a part that is here already is
    /// written over, and what came after it stays. Only the last part says where
    /// the file ends. A part may not begin after the end of what is here.
    /// Another snapshot has another id, and begins with an empty file.
    pub(crate) fn receive(
        &mut self,
        held: &Vote<NodeId>,
        now: Instant,
        request: &InstallSnapshotRequest<MetaRaftTypeConfig>,
    ) -> Result<Option<Vec<u8>>, PeerRefusal> {
        let id = &request.meta.snapshot_id;
        let position = self
            .receiving
            .iter()
            .position(|other| other.vote == request.vote && other.snapshot_id == *id);
        let here = position.map_or(0, |position| self.receiving[position].bytes.len());
        let offset = request.offset;
        let Some(start) = usize::try_from(offset).ok().filter(|start| *start <= here) else {
            return Err(PeerRefusal::SnapshotPart(format!(
                "it begins at byte {offset}, and {here} bytes are here"
            )));
        };
        let mut receiving = match position {
            Some(position) => self.receiving.swap_remove(position),
            None => Receiving {
                vote: request.vote,
                snapshot_id: id.clone(),
                bytes: Vec::new(),
                at: now,
            },
        };
        // It takes the place of the other one of its kind, and what comes from
        // a leader that is older now does not go on.
        let from_the_leader = request.vote == *held;
        self.receiving.retain(|other| {
            may_send(&other.vote, held) && (other.vote == *held) != from_the_leader
        });

        receiving.at = now;
        let bytes = &mut receiving.bytes;
        let end = start + request.data.len();
        if end > self.max_bytes {
            return Err(PeerRefusal::Snapshot(format!(
                "it has more than {} bytes",
                self.max_bytes
            )));
        }
        let (again, more) = request
            .data
            .split_at(request.data.len().min(bytes.len() - start));
        bytes[start..start + again.len()].copy_from_slice(again);
        bytes.extend_from_slice(more);
        if !request.done {
            self.receiving.push(receiving);
            return Ok(None);
        }
        bytes.truncate(end);
        Ok(Some(receiving.bytes))
    }
}

/// The file is whole, of this cluster, and ends at `named`, the entry the
/// message names, and not after `bound`. This build can read the state in it.
///
/// The storage looks at the file and its state again when it installs them. A
/// reason to refuse one belongs here too: here the node goes on.
///
/// The membership is not compared. A leader of an earlier release can send the
/// newest one it has applied, and that can be newer than the snapshot.
pub(crate) fn check_snapshot(
    cluster_id: Uuid,
    named: Option<LogId<NodeId>>,
    bound: u64,
    bytes: &[u8],
) -> Result<(), PeerRefusal> {
    let from = Path::new("the snapshot from the leader");
    let (file, payload) = decode_snapshot_file(from, cluster_id, bytes)
        .map_err(|error| PeerRefusal::Snapshot(error.to_string()))?;
    if file.last_index > bound {
        return Err(PeerRefusal::Snapshot(format!(
            "it ends at entry {}, and a node takes one up to entry {bound} now",
            file.last_index
        )));
    }
    let covered = to_raft_index(file.last_index).map(|index| raft_log_id(file.last_term, index));
    if covered != named {
        let entry = |id: Option<LogId<NodeId>>| {
            id.map_or("no entry".to_owned(), |id| {
                format!(
                    "entry {} of term {}",
                    to_meta_index(id.index),
                    id.leader_id.term
                )
            })
        };
        return Err(PeerRefusal::Snapshot(format!(
            "it ends at {}, and the message of the leader says {}",
            entry(covered),
            entry(named)
        )));
    }
    let state = MetaStateMachine::decode_snapshot(&payload)
        .map_err(|error| PeerRefusal::Snapshot(codec_corrupt(from, &error).to_string()))?;
    drop(payload);
    if state.feature_level() > SUPPORTED_FEATURE_LEVEL {
        return Err(PeerRefusal::Snapshot(format!(
            "it is at feature level {}, and this node supports up to level \
             {SUPPORTED_FEATURE_LEVEL}. Upgrade this node",
            state.feature_level()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::MetaNodeId;
    use crate::storage::log::MetaMembership;
    use crate::storage::snapshot::{encode_snapshot_file, last_snapshot_index};
    use openraft::{SnapshotMeta, StoredMembership};
    use std::ops::Range;

    const CLUSTER: Uuid = Uuid::from_u128(0x5a);

    /// The vote of the leader this node follows.
    fn held() -> Vote<NodeId> {
        Vote::new_committed(4, 1)
    }

    fn state(feature_level: u32) -> Vec<u8> {
        MetaStateMachine::at_feature_level_for_test(feature_level)
            .encode_snapshot()
            .unwrap()
    }

    fn file(cluster: Uuid, last_index: u64) -> Vec<u8> {
        file_with(cluster, last_index, &state(SUPPORTED_FEATURE_LEVEL))
    }

    fn file_with(cluster: Uuid, last_index: u64, state: &[u8]) -> Vec<u8> {
        let membership = MetaMembership {
            voters: vec![MetaNodeId(1), MetaNodeId(2)],
            learners: Vec::new(),
            joint_outgoing: None,
        };
        encode_snapshot_file(cluster, last_index, 3, &membership, "id", state, None).unwrap()
    }

    fn part(bytes: &[u8], range: Range<usize>) -> InstallSnapshotRequest<MetaRaftTypeConfig> {
        InstallSnapshotRequest {
            vote: held(),
            meta: SnapshotMeta {
                last_log_id: Some(raft_log_id(3, 9)),
                last_membership: StoredMembership::default(),
                snapshot_id: "id".to_owned(),
            },
            offset: range.start as u64,
            done: range.end == bytes.len(),
            data: bytes[range].to_vec(),
        }
    }

    fn of(
        mut part: InstallSnapshotRequest<MetaRaftTypeConfig>,
        term: u64,
        snapshot_id: &str,
    ) -> InstallSnapshotRequest<MetaRaftTypeConfig> {
        part.vote = Vote::new_committed(term, term);
        part.meta.snapshot_id = snapshot_id.to_owned();
        part
    }

    /// What `receiver` says to a part that comes now.
    fn give(
        receiver: &mut SnapshotReceiver,
        part: &InstallSnapshotRequest<MetaRaftTypeConfig>,
    ) -> Result<Option<Vec<u8>>, PeerRefusal> {
        receiver.receive(&held(), Instant::now(), part)
    }

    /// The parts of `bytes` in this order. Returns the answer to the last one.
    fn send(
        receiver: &mut SnapshotReceiver,
        bytes: &[u8],
        parts: &[(usize, usize)],
    ) -> Option<Vec<u8>> {
        let mut last = None;
        for (start, end) in parts {
            assert_eq!(last, None, "the file was complete already");
            last = give(receiver, &part(bytes, *start..*end)).unwrap();
        }
        last
    }

    fn no_place(result: Result<Option<Vec<u8>>, PeerRefusal>) -> String {
        match result {
            Err(PeerRefusal::SnapshotPart(reason)) => reason,
            other => panic!("not refused: {other:?}"),
        }
    }

    fn check(bytes: &[u8]) -> Result<(), PeerRefusal> {
        check_snapshot(CLUSTER, Some(raft_log_id(3, 9)), u64::MAX, bytes)
    }

    fn unused(result: Result<(), PeerRefusal>) -> String {
        match result {
            Err(PeerRefusal::Snapshot(reason)) => reason,
            other => panic!("not refused: {other:?}"),
        }
    }

    #[test]
    fn the_parts_of_a_snapshot_are_put_together_in_order() {
        let bytes = file(CLUSTER, 10);
        let end = bytes.len();
        let mut receiver = SnapshotReceiver::new();
        assert_eq!(send(&mut receiver, &bytes, &[(0, 50), (50, 90)]), None);
        for gap in [91, 1 << 40] {
            let mut later = part(&bytes, 90..100);
            later.offset = gap;
            let reason = no_place(give(&mut receiver, &later));
            assert!(reason.contains("90 bytes are here"), "{reason}");
        }
        let last = part(&bytes, 90..end);
        assert_eq!(give(&mut receiver, &last), Ok(Some(bytes.clone())));
        let whole = send(&mut receiver, &bytes, &[(0, end)]);
        assert_eq!(whole.as_ref(), Some(&bytes), "in one part");
        assert_eq!(check(&bytes), Ok(()));
        // Nothing is kept of a snapshot that is complete.
        assert!(no_place(give(&mut receiver, &last)).contains("0 bytes are here"));
    }

    /// The leader gave up on a part, sent it again and went on. Then the first
    /// copy comes.
    #[test]
    fn a_part_that_comes_again_later_takes_nothing_away() {
        let bytes = file(CLUSTER, 10);
        let end = bytes.len();
        for parts in [
            vec![(0, 50), (50, 90), (50, 90), (90, end)],
            vec![(0, 50), (50, 90), (90, 120), (50, 90), (120, end)],
            // Longer than what is left of the end: it goes on after it.
            vec![(0, 50), (50, 90), (70, 120), (120, end)],
            vec![(0, 50), (50, 90), (20, 60), (90, end)],
            vec![(0, 50), (50, 90), (0, 50), (90, end)],
        ] {
            let mut receiver = SnapshotReceiver::new();
            let whole = send(&mut receiver, &bytes, &parts);
            assert_eq!(whole.as_ref(), Some(&bytes), "{parts:?}");
        }
    }

    #[test]
    fn a_part_that_comes_again_with_other_bytes_is_found_by_the_check() {
        let bytes = file(CLUSTER, 10);
        let mut receiver = SnapshotReceiver::new();
        send(&mut receiver, &bytes, &[(0, 50), (50, 90), (90, 120)]);
        let mut other = part(&bytes, 50..90);
        other.data[3] ^= 1;
        assert_eq!(give(&mut receiver, &other), Ok(None));
        let last = part(&bytes, 120..bytes.len());
        let whole = give(&mut receiver, &last).unwrap().unwrap();
        assert_ne!(whole, bytes);
        assert!(unused(check(&whole)).contains("checksum"));
    }

    /// A transfer that was broken off leaves nothing behind for the next one,
    /// which is shorter.
    #[test]
    fn the_last_part_is_the_end_of_the_file() {
        let long = [file(CLUSTER, 10), vec![9; 300]].concat();
        let bytes = file(CLUSTER, 10);
        let end = bytes.len();
        let mut receiver = SnapshotReceiver::new();
        send(&mut receiver, &long, &[(0, end + 100)]);
        let whole = send(&mut receiver, &bytes, &[(0, 50), (50, end)]);
        assert_eq!(whole.as_ref(), Some(&bytes), "with the same id");

        // Another id begins at 0, whatever is here of the first one.
        send(&mut receiver, &long, &[(0, end + 100)]);
        let other = |range| InstallSnapshotRequest {
            vote: held(),
            ..of(part(&bytes, range), 4, "another")
        };
        assert!(no_place(give(&mut receiver, &other(50..end))).contains("0 bytes are here"));
        assert_eq!(give(&mut receiver, &other(0..50)), Ok(None));
        assert_eq!(receiver.count(), 1);
        assert_eq!(receiver.receiving[0].bytes, bytes[..50]);
        assert_eq!(
            give(&mut receiver, &other(50..end)),
            Ok(Some(bytes.clone()))
        );
    }

    /// Parts from a leader of a later term, whose vote this node has not taken,
    /// do not disturb the snapshot of the leader it follows.
    #[test]
    fn the_snapshot_of_the_leader_is_kept_apart() {
        let bytes = file(CLUSTER, 10);
        let end = bytes.len();
        let mut receiver = SnapshotReceiver::new();
        for (index, range) in [(0, 50), (50, 90), (90, 120)].into_iter().enumerate() {
            assert_eq!(send(&mut receiver, &bytes, &[range]), None);
            // Another snapshot each time, and never a second one beside it.
            let id = format!("other {index}");
            let other = of(part(&bytes, 0..60), 5, &id);
            assert_eq!(give(&mut receiver, &other), Ok(None));
            assert_eq!(receiver.count(), 2);
        }
        let whole = send(&mut receiver, &bytes, &[(120, end)]);
        assert_eq!(whole.as_ref(), Some(&bytes));

        // The node takes the vote of the later leader, and its snapshot goes on.
        let later = Vote::new_committed(5, 5);
        let rest = of(part(&bytes, 60..end), 5, "other 2");
        assert_eq!(
            receiver.receive(&later, Instant::now(), &rest),
            Ok(Some(bytes.clone()))
        );
    }

    /// A node that follows a new leader keeps nothing of older ones.
    #[test]
    fn what_an_older_leader_sent_is_dropped() {
        let bytes = file(CLUSTER, 10);
        let mut receiver = SnapshotReceiver::new();
        send(&mut receiver, &bytes, &[(0, 50)]);
        let later = of(part(&bytes, 0..50), 5, "of term 5");
        give(&mut receiver, &later).unwrap();
        let held_now = Vote::new_committed(6, 6);
        let newest = of(part(&bytes, 0..50), 6, "of term 6");
        receiver
            .receive(&held_now, Instant::now(), &newest)
            .unwrap();
        assert_eq!(receiver.count(), 1);
        assert_eq!(receiver.receiving[0].vote, held_now);
    }

    #[test]
    fn an_older_leader_and_a_second_one_may_not_send() {
        let committed = |term, node| Vote::new_committed(term, node);
        for (vote, held, may) in [
            (committed(4, 1), committed(4, 1), true),
            (committed(5, 2), committed(4, 1), true),
            (committed(4, 1), Vote::new(4, 2), true),
            (committed(4, 1), Vote::new(4, 1), true),
            (committed(4, 1), Vote::default(), true),
            (committed(4, 1), committed(4, 2), false),
            (committed(4, 1), Vote::new(5, 1), false),
            (committed(4, 1), committed(5, 1), false),
        ] {
            assert_eq!(may_send(&vote, &held), may, "{vote} to a node with {held}");
        }
    }

    #[test]
    fn a_snapshot_has_a_size_limit() {
        let bytes = file(CLUSTER, 10);
        let mut receiver = SnapshotReceiver::new();
        receiver.max_bytes = 80;
        send(&mut receiver, &bytes, &[(0, 50)]);
        let refused = give(&mut receiver, &part(&bytes, 50..90));
        assert!(
            matches!(&refused, Err(PeerRefusal::Snapshot(why)) if why.contains("than 80 bytes")),
            "{refused:?}"
        );
        assert!(receiver.receiving.is_empty(), "what was received is freed");
    }

    #[test]
    fn a_snapshot_is_the_one_its_message_names() {
        let bytes = file(CLUSTER, 10);
        for named in [None, Some(raft_log_id(3, 1 << 40)), Some(raft_log_id(4, 9))] {
            let reason = unused(check_snapshot(CLUSTER, named, u64::MAX, &bytes));
            assert!(reason.contains("it ends at entry"), "{named:?}: {reason}");
        }
        let mut damaged = bytes.clone();
        damaged[60] ^= 1;
        assert!(unused(check(&damaged)).contains("checksum"));
        assert!(unused(check(b"no snapshot")).contains("checksum"));
        let foreign = file(Uuid::from_u128(1), 10);
        assert!(unused(check(&foreign)).contains("belongs to cluster"));
    }

    #[test]
    fn a_snapshot_has_a_state_that_this_build_can_read() {
        let refused = |state: &[u8]| unused(check(&file_with(CLUSTER, 10, state)));
        let whole = state(SUPPORTED_FEATURE_LEVEL);
        assert_eq!(check(&file_with(CLUSTER, 10, &whole)), Ok(()));
        assert!(refused(&whole[..whole.len() - 1]).contains("corrupt"));
        assert!(refused(&[7; 200]).contains("snapshot payload version"));
        let above = SUPPORTED_FEATURE_LEVEL + 1;
        let reason = refused(&state(above));
        assert!(reason.contains(&format!("level {above}")), "{reason}");
    }

    /// The entries after a snapshot need numbers, too. And the group whose
    /// snapshot ends at the last one there can be now needs its next snapshot.
    #[test]
    fn a_snapshot_ends_at_an_entry_that_leaves_room() {
        let now = 1_798_000_000_000;
        let bound = last_snapshot_index(now);
        let check_at = |clock, last_index: u64| {
            let named = Some(raft_log_id(3, last_index - 1));
            let bytes = file(CLUSTER, last_index);
            check_snapshot(CLUSTER, named, last_snapshot_index(clock), &bytes)
        };
        assert_eq!(check_at(now, bound), Ok(()));
        for above in [bound + 1, bound + 5_000, u64::MAX] {
            assert!(unused(check_at(now, above)).contains("a node takes one up to"));
        }
        assert_eq!(check_at(now + 5, bound + 5_000), Ok(()));
        assert_eq!(last_snapshot_index(0), 1 << 63);
        assert_eq!(last_snapshot_index(u64::MAX), u64::MAX, "no time");
    }

    /// A transfer that nobody finishes does not stay in memory.
    #[test]
    fn what_got_no_part_for_a_minute_is_freed() {
        let bytes = file(CLUSTER, 10);
        let mut receiver = SnapshotReceiver::new();
        let begin = Instant::now();
        let later = of(part(&bytes, 0..50), 5, "of term 5");
        let mut give = |at: Duration, part: &InstallSnapshotRequest<MetaRaftTypeConfig>| {
            receiver.receive(&held(), begin + at, part).unwrap()
        };
        give(Duration::ZERO, &later);
        give(Duration::ZERO, &part(&bytes, 0..50));
        give(PATIENCE / 2, &part(&bytes, 50..90));
        receiver.free_old(begin + PATIENCE - Duration::from_millis(1));
        assert_eq!(receiver.count(), 2);
        receiver.free_old(begin + PATIENCE);
        assert_eq!(receiver.count(), 1, "one still gets its parts");
        assert_eq!(receiver.receiving[0].bytes, bytes[..90]);
        receiver.free_old(begin + PATIENCE * 2);
        assert!(receiver.receiving.is_empty());
    }
}
