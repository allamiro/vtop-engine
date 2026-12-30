//! [`openraft::storage::RaftStateMachine`] over [`crate::MetaStorage`].

use crate::raft::convert::{
    membership_to_meta, meta_to_membership, not_after, raft_log_id, sto_err_apply,
    sto_err_snapshot, to_meta_index, to_raft_index,
};
use crate::raft::store::{
    applied_raft_log_id, install_snapshot_bytes, read_snapshot_file_bytes,
    report_newer_level_refusal, MetaRaftStore,
};
use crate::raft::type_config::{MetaRaftTypeConfig, NodeId, Response};
use crate::storage::snapshot::SnapshotMeta as StoredSnapshotMeta;
use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine, Snapshot};
use openraft::{
    Entry, EntryPayload, LogId, OptionalSend, RaftLogId, SnapshotMeta, StorageError,
    StoredMembership,
};
use std::io::Cursor;

/// State-machine + snapshot half of the adapter.
#[derive(Clone)]
pub struct MetaRaftStateMachine {
    store: MetaRaftStore,
}

impl MetaRaftStateMachine {
    pub fn new(store: MetaRaftStore) -> Self {
        Self { store }
    }

    /// Name this replica in its applied audit records (#694).
    pub fn with_node_id(self, node_id: NodeId) -> Self {
        self.store.set_audit_node_id(node_id);
        self
    }

    pub fn store(&self) -> &MetaRaftStore {
        &self.store
    }
}

impl RaftSnapshotBuilder<MetaRaftTypeConfig> for MetaRaftStateMachine {
    async fn build_snapshot(
        &mut self,
    ) -> Result<Snapshot<MetaRaftTypeConfig>, StorageError<NodeId>> {
        let mut guard = self.store.lock();
        let meta = guard.storage.write_snapshot().map_err(sto_err_snapshot)?;
        self.store.note_newest_snapshot(&guard.storage);
        // The audit frontier is saved at every snapshot build (#706), so it
        // never falls further behind the log the snapshot lets be purged
        // than one interval. Read without the delivery lock: it only rises,
        // and a value read early is merely lower.
        let delivered = self
            .store
            .progress
            .delivered()
            .min(guard.storage.last_applied());
        if let Err(error) = guard.storage.save_audited(delivered) {
            crate::transport::warn_rate_limited(
                "audit-frontier-save",
                &format!(
                    "could not save the audit frontier at {delivered} with the snapshot \
                     ({error}); records above the last saved one are delivered again at \
                     restart, marked replayed"
                ),
            );
        }
        let bytes = read_snapshot_file_bytes(&guard, &meta.path)?;
        let last_log_id =
            to_raft_index(meta.last_index).map(|index| raft_log_id(meta.last_term, index));
        // Membership in the snapshot header is the applied membership; keep
        // the openraft StoredMembership log_id from the adapter's tracking.
        let last_membership = guard.last_membership.clone();
        Ok(Snapshot {
            meta: SnapshotMeta {
                last_log_id,
                last_membership,
                snapshot_id: meta.snapshot_id,
            },
            snapshot: Box::new(Cursor::new(bytes)),
        })
    }
}

fn covered_by(meta: &StoredSnapshotMeta) -> Option<LogId<NodeId>> {
    to_raft_index(meta.last_index).map(|index| raft_log_id(meta.last_term, index))
}

/// The membership that belongs to a snapshot: the members in its header, and an
/// id that is not after the last entry it covers. That of the state now can be
/// of a later entry. `applied` is its id, for a header that has none.
fn membership_of(
    meta: &StoredSnapshotMeta,
    applied: Option<LogId<NodeId>>,
) -> Result<StoredMembership<NodeId, openraft::EmptyNode>, StorageError<NodeId>> {
    let recorded = meta
        .membership_log_id
        .and_then(|id| to_raft_index(id.index).map(|index| raft_log_id(id.term, index)));
    Ok(StoredMembership::new(
        not_after(recorded.or(applied), covered_by(meta)),
        meta_to_membership(&meta.membership)?,
    ))
}

impl RaftStateMachine<MetaRaftTypeConfig> for MetaRaftStateMachine {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<LogId<NodeId>>,
            StoredMembership<NodeId, openraft::EmptyNode>,
        ),
        StorageError<NodeId>,
    > {
        let guard = self.store.lock();
        let last_applied = applied_raft_log_id(&guard.storage);
        Ok((last_applied, guard.last_membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<Response>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<MetaRaftTypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<Entry<MetaRaftTypeConfig>> = entries.into_iter().collect();
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        // The delivery lock first, then the store's (#706): a delivery and
        // the retry task must not interleave, and the order is the same
        // everywhere.
        let mut delivery = self.store.lock_delivery();
        let mut guard = self.store.lock();
        let first = to_meta_index(entries[0].get_log_id().index);
        let last = entries.last().expect("non-empty");
        let through_meta = to_meta_index(last.get_log_id().index);
        let responses = guard.storage.apply_through(through_meta).map_err(|error| {
            report_newer_level_refusal(
                "a feature level raise this build does not support",
                &guard.data_dir,
                &error,
            );
            sto_err_apply(*last.get_log_id(), error)
        })?;

        let mut resp_iter = responses.into_iter();
        let mut out = Vec::with_capacity(entries.len());
        let mut applied = Vec::new();
        for entry in &entries {
            let index = to_meta_index(entry.log_id.index);
            let term = entry.log_id.leader_id.term;
            match &entry.payload {
                EntryPayload::Normal(command) => {
                    let response = resp_iter.next().ok_or_else(|| {
                        sto_err_apply(
                            entry.log_id,
                            "apply_through returned fewer Normal responses than entries",
                        )
                    })?;
                    let bytes = response.encode().map_err(|error| {
                        sto_err_apply(entry.log_id, format!("encode response: {error}"))
                    })?;
                    if let Some(record) =
                        delivery.command_record(index, term, command, Some(&response))
                    {
                        applied.push(record);
                    }
                    out.push(bytes);
                }
                EntryPayload::Membership(membership) => {
                    // apply_through already updated MetaStorage membership and
                    // flushed meta.membership_log_id; keep the openraft view.
                    let meta = membership_to_meta(membership)?;
                    guard.last_membership =
                        StoredMembership::new(Some(entry.log_id), membership.clone());
                    applied.push(delivery.membership_record(index, term, &meta));
                    out.push(Vec::new());
                }
                EntryPayload::Blank => out.push(Vec::new()),
            }
        }
        if resp_iter.next().is_some() {
            return Err(sto_err_apply(
                *last.get_log_id(),
                "apply_through returned more Normal responses than Normal entries",
            ));
        }
        // After the store lock is released, and only for entries this call
        // applied: a log replayed when the store opens is applied inside
        // `MetaStorage`, never through here. The applied frontier is already
        // durable; the audit frontier follows only once the sink accepted
        // the records (#706), so a crash in between re-delivers them.
        drop(guard);
        self.store
            .deliver_applied(&mut delivery, first, through_meta, applied);
        Ok(out)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<NodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, openraft::EmptyNode>,
        mut snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<NodeId>> {
        let bytes = std::mem::take(snapshot.get_mut());
        let membership_log_id = *meta.last_membership.log_id();
        let membership_meta =
            membership_log_id.map(|log_id| (log_id.leader_id.term, to_meta_index(log_id.index)));
        let mut delivery = self.store.lock_delivery();
        let mut guard = self.store.lock();
        // Membership LogId is embedded in the published snapshot (and mirrored
        // to the sidecar) inside install_snapshot_bytes — no post-publish
        // sidecar-only window.
        install_snapshot_bytes(&mut guard, &bytes, membership_meta)?;
        self.store.note_newest_snapshot(&guard.storage);
        // Align adapter bookkeeping with the installed snapshot. The VTOP
        // file carries its own last_index/term/membership; openraft's meta is
        // the authority for the StoredMembership log_id.
        if let Some(last_log_id) = meta.last_log_id {
            match guard.last_purged {
                Some(prev) if prev.index >= last_log_id.index => {}
                _ => {
                    // Until the log store purges, readers still see old
                    // physical entries; logical purged catches up on purge().
                    // After a blank-disk install the log is empty and
                    // recover_last_purged already set this on reopen — refresh.
                    if guard.storage.log().last_index().is_none() {
                        guard.last_purged = Some(last_log_id);
                    }
                }
            }
        }
        // A purge that came before this install was not saved (see
        // `MetaRaftLogStore::purge`). Now what it covers is applied here.
        if let Some(purged) = guard.last_purged {
            let index = to_meta_index(purged.index);
            let saved = guard.storage.last_purged().map_or(0, |saved| saved.index);
            if saved < index && index <= guard.storage.last_applied() {
                guard
                    .storage
                    .save_purged(purged.leader_id.term, index)
                    .map_err(sto_err_snapshot)?;
            }
        }
        let recovered = meta_to_membership(guard.storage.membership())?;
        guard.last_membership = StoredMembership::new(membership_log_id, recovered);
        let installed_through = guard.storage.last_applied();
        drop(guard);
        // The entries the snapshot replaced were never applied here one by
        // one, so their applied records cannot be re-derived (#706).
        self.store
            .snapshot_installed(&mut delivery, installed_through)
            .map_err(sto_err_snapshot)?;
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<MetaRaftTypeConfig>>, StorageError<NodeId>> {
        let guard = self.store.lock();
        let Some(meta) = guard.storage.snapshots().newest() else {
            return Ok(None);
        };
        let bytes = read_snapshot_file_bytes(&guard, &meta.path)?;
        Ok(Some(Snapshot {
            meta: SnapshotMeta {
                last_log_id: covered_by(&meta),
                last_membership: membership_of(&meta, *guard.last_membership.log_id())?,
                snapshot_id: meta.snapshot_id,
            },
            snapshot: Box::new(Cursor::new(bytes)),
        }))
    }
}

/// #743: a follower never installs a snapshot, and no voter applies a raise,
/// above the feature level this build supports. Each is a storage error,
/// which stops this node's Raft engine; nothing is written first. A snapshot
/// that another node sends does not come that far: `snapshot_receiver` refuses
/// it, and the node goes on.
#[cfg(test)]
mod feature_level_refusal_tests {
    use super::*;
    use crate::command::{
        CommandEnvelope, MetadataCommand, BASELINE_FEATURE_LEVEL, SUPPORTED_FEATURE_LEVEL,
    };
    use crate::state::MetaStateMachine;
    use crate::storage::log::{MetaLogEntry, MetaLogPayload, MetaMembership};
    use crate::storage::snapshot::encode_snapshot_file;
    use crate::MetaStorageConfig;
    use openraft::{CommittedLeaderId, Membership};
    use std::collections::BTreeSet;
    use std::path::Path;
    use uuid::Uuid;
    use vtop_log::sim::SimStorage;

    const ABOVE: u32 = SUPPORTED_FEATURE_LEVEL + 1;

    fn cluster() -> Uuid {
        Uuid::from_u128(0x743)
    }

    fn follower() -> (SimStorage, vtop_log::env::Env, MetaRaftStateMachine) {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/follower"));
        let env = sim.env(0x743);
        let store = MetaRaftStore::open(&env, "/follower", cluster(), MetaStorageConfig::default())
            .unwrap();
        (sim, env, MetaRaftStateMachine::new(store))
    }

    fn snapshot_at(level: u32) -> (SnapshotMeta<NodeId, openraft::EmptyNode>, Vec<u8>) {
        let payload = MetaStateMachine::at_feature_level_for_test(level)
            .encode_snapshot()
            .unwrap();
        let membership = MetaMembership {
            voters: vec![crate::MetaNodeId(1), crate::MetaNodeId(2)],
            learners: vec![],
            joint_outgoing: None,
        };
        let bytes = encode_snapshot_file(
            cluster(),
            10,
            3,
            &membership,
            "from-the-leader",
            &payload,
            None,
        )
        .unwrap();
        let meta = SnapshotMeta {
            last_log_id: Some(LogId::new(CommittedLeaderId::new(3, 0), 9)),
            last_membership: StoredMembership::new(
                Some(LogId::new(CommittedLeaderId::new(3, 0), 0)),
                Membership::new(vec![BTreeSet::from([1u64, 2u64])], None::<BTreeSet<u64>>),
            ),
            snapshot_id: "from-the-leader".to_owned(),
        };
        (meta, bytes)
    }

    #[tokio::test]
    async fn a_follower_refuses_to_install_a_snapshot_above_its_level() {
        let (_sim, env, mut machine) = follower();
        let (meta, bytes) = snapshot_at(ABOVE);
        let error = machine
            .install_snapshot(&meta, Box::new(Cursor::new(bytes)))
            .await
            .expect_err("a snapshot above this build's level was installed");
        let text = error.to_string();
        assert!(text.contains(&format!("feature level {ABOVE}")), "{text}");
        assert!(
            text.contains(&format!("supports ({SUPPORTED_FEATURE_LEVEL})")),
            "{text}"
        );
        assert!(text.contains("Run a newer binary"), "{text}");
        // Nothing was written: no state, no applied frontier, no snapshot.
        machine.store().with_storage(|storage| {
            assert_eq!(storage.last_applied(), 0);
            assert_eq!(storage.state().feature_level(), BASELINE_FEATURE_LEVEL);
            assert_eq!(storage.snapshots().published_count(), 0);
        });
        // And the directory still opens, as it was.
        let reopened = MetaRaftStore::open_in(&env, "/follower", cluster()).unwrap();
        reopened.with_storage(|storage| {
            assert_eq!(storage.last_applied(), 0);
            assert_eq!(storage.state().feature_level(), BASELINE_FEATURE_LEVEL);
        });
    }

    /// The marks for consumer groups are compared with this size, also on a node
    /// that has not written a snapshot itself.
    #[tokio::test]
    async fn the_size_of_the_newest_snapshot_is_known_after_an_install_and_a_start() {
        let (_sim, env, mut machine) = follower();
        assert_eq!(machine.store().newest_snapshot_bytes(), 0);
        let (meta, bytes) = snapshot_at(SUPPORTED_FEATURE_LEVEL);
        machine
            .install_snapshot(&meta, Box::new(Cursor::new(bytes)))
            .await
            .unwrap();
        let on_disk = machine
            .store()
            .with_storage(|storage| storage.snapshots().newest().unwrap().bytes);
        assert!(on_disk > 0);
        assert_eq!(machine.store().newest_snapshot_bytes(), on_disk);

        let reopened = MetaRaftStore::open_in(&env, "/follower", cluster()).unwrap();
        assert_eq!(reopened.newest_snapshot_bytes(), on_disk);
    }

    /// openraft purges the log up to a snapshot while the snapshot is being
    /// installed. When the snapshot is refused, not one file may have changed,
    /// whichever of the two came first.
    #[tokio::test]
    async fn a_refused_snapshot_leaves_every_file_as_it_was() {
        use crate::raft::MetaRaftLogStore;
        use openraft::storage::RaftLogStorage;

        for purge_first in [true, false] {
            let (sim, _env, mut machine) = follower();
            let mut log = MetaRaftLogStore::new(machine.store().clone());
            let before = sim.snapshot();
            let (meta, bytes) = snapshot_at(ABOVE);
            let upto = meta.last_log_id.unwrap();
            if purge_first {
                log.purge(upto).await.unwrap();
            }
            machine
                .install_snapshot(&meta, Box::new(Cursor::new(bytes)))
                .await
                .expect_err("a snapshot above this build's level was installed");
            if !purge_first {
                log.purge(upto).await.unwrap();
            }
            assert_eq!(sim.snapshot(), before, "purge first: {purge_first}");
        }
    }

    #[tokio::test]
    async fn a_follower_installs_a_snapshot_at_its_level() {
        let (_sim, _env, mut machine) = follower();
        let (meta, bytes) = snapshot_at(SUPPORTED_FEATURE_LEVEL);
        machine
            .install_snapshot(&meta, Box::new(Cursor::new(bytes)))
            .await
            .expect("a snapshot at this build's level is installed");
        machine.store().with_storage(|storage| {
            assert_eq!(storage.last_applied(), 10);
            assert_eq!(storage.state().feature_level(), SUPPORTED_FEATURE_LEVEL);
        });
    }

    #[tokio::test]
    async fn a_raise_above_this_builds_level_stops_the_node_instead_of_being_rejected() {
        let (_sim, _env, mut machine) = follower();
        let command = MetadataCommand::SetFeatureLevel {
            env: CommandEnvelope {
                request_id: Uuid::from_u128(1),
                issued_at_ms: 1_750_000_000_000,
            },
            feature_level: ABOVE,
        };
        machine
            .store()
            .lock()
            .storage
            .append(&[MetaLogEntry {
                term: 1,
                index: 1,
                payload: MetaLogPayload::Normal(command.clone()),
            }])
            .unwrap();
        let entry = Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 0), 0),
            payload: EntryPayload::Normal(command),
        };
        let error = machine
            .apply(vec![entry])
            .await
            .expect_err("a raise above this build's level was applied");
        let text = error.to_string();
        assert!(text.contains(&format!("feature level {ABOVE}")), "{text}");
        assert!(text.contains("Run a newer binary"), "{text}");
        machine.store().with_storage(|storage| {
            assert_eq!(storage.last_applied(), 0, "the frontier moved");
            assert_eq!(storage.state().feature_level(), BASELINE_FEATURE_LEVEL);
        });
    }
}

#[cfg(test)]
mod snapshot_membership_tests {
    use super::*;
    use crate::keys::MetaNodeId;
    use crate::raft::network::PeerDirectory;
    use crate::raft::node::{start_meta_node, MetaNode, MetaNodeTimers};
    use crate::state::MetaStateMachine;
    use crate::storage::hardstate::HardState;
    use crate::storage::log::{MetaLogEntry, MetaLogPayload};
    use crate::storage::snapshot::encode_snapshot_file;
    use crate::transport::peer::PeerRpcHandler;
    use crate::transport::wire::{PeerInstallRequest, WireLogId};
    use openraft::{CommittedLeaderId, EmptyNode, Membership};
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::Path;
    use std::time::Duration;
    use uuid::Uuid;
    use vtop_log::env::Env;
    use vtop_log::sim::SimStorage;

    const CLUSTER: Uuid = Uuid::from_u128(7);

    fn open(env: &Env) -> MetaRaftStateMachine {
        MetaRaftStateMachine::new(MetaRaftStore::open_in(env, "/member", CLUSTER).unwrap())
    }

    fn member() -> (MetaRaftStateMachine, Env) {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/member"));
        let env = sim.env(7);
        (open(&env), env)
    }

    fn log_id(index: u64) -> LogId<NodeId> {
        LogId::new(CommittedLeaderId::new(1, 0), index)
    }

    fn members(voters: &[u64]) -> Membership<NodeId, EmptyNode> {
        let nodes: BTreeMap<_, _> = voters.iter().map(|id| (*id, EmptyNode {})).collect();
        Membership::new(vec![voters.iter().copied().collect::<BTreeSet<_>>()], nodes)
    }

    /// Append and apply a membership, as openraft does with a committed one.
    async fn change(machine: &mut MetaRaftStateMachine, index: u64, voters: &[u64]) {
        let membership = members(voters);
        let entry = MetaLogEntry {
            term: 1,
            index: to_meta_index(index),
            payload: MetaLogPayload::Membership(membership_to_meta(&membership).unwrap()),
        };
        machine.store.lock().storage.append(&[entry]).unwrap();
        let payload = EntryPayload::Membership(membership);
        let log_id = log_id(index);
        machine.apply([Entry { log_id, payload }]).await.unwrap();
    }

    fn is_of_the_first_entry(membership: &StoredMembership<NodeId, EmptyNode>) {
        assert_eq!(membership.voter_ids().collect::<Vec<_>>(), [1, 2]);
        assert_eq!(*membership.log_id(), Some(log_id(0)));
    }

    /// The leader sent its membership of the moment. The member then stored
    /// the members of the snapshot under the id of an entry it did not have.
    #[tokio::test]
    async fn a_snapshot_is_sent_with_its_own_membership() {
        let (mut leader, _) = member();
        change(&mut leader, 0, &[1, 2]).await;
        leader.build_snapshot().await.unwrap();
        change(&mut leader, 1, &[1, 2, 3]).await;

        let sent = leader.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(sent.meta.last_log_id, Some(log_id(0)));
        is_of_the_first_entry(&sent.meta.last_membership);
        let bytes = sent.snapshot.clone();
        let (mut follower, _) = member();
        follower
            .install_snapshot(&sent.meta, sent.snapshot)
            .await
            .unwrap();
        is_of_the_first_entry(&follower.applied_state().await.unwrap().1);

        // One that a leader of an earlier release sent, and that is sent on.
        let mut meta = sent.meta;
        meta.last_membership = leader.applied_state().await.unwrap().1;
        assert_eq!(*meta.last_membership.log_id(), Some(log_id(1)));
        let (mut follower, _) = member();
        follower.install_snapshot(&meta, bytes).await.unwrap();
        let sent = follower.get_current_snapshot().await.unwrap().unwrap();
        is_of_the_first_entry(&sent.meta.last_membership);

        // A header without an id, of an earlier release.
        let mut old = leader
            .store
            .with_storage(|storage| storage.snapshots().newest())
            .unwrap();
        old.membership_log_id = None;
        is_of_the_first_entry(&membership_of(&old, Some(log_id(1))).unwrap());
    }

    /// An apply saves how far it came first and the id of the membership after
    /// it. A kill in between leaves the new members under the old id.
    #[tokio::test]
    async fn a_kill_before_the_id_is_saved_does_not_send_the_newer_members() {
        let (mut leader, env) = member();
        change(&mut leader, 0, &[1, 2]).await;
        leader.build_snapshot().await.unwrap();
        change(&mut leader, 1, &[1, 2, 3]).await;
        let first = to_meta_index(0);
        let saved = leader.store.lock().storage.save_membership_log_id(1, first);
        saved.unwrap();
        drop(leader);

        let mut leader = open(&env);
        let (applied, membership) = leader.applied_state().await.unwrap();
        assert_eq!(applied, Some(log_id(1)));
        assert_eq!(membership.voter_ids().count(), 3);
        assert_eq!(*membership.log_id(), Some(log_id(0)), "precondition");
        let sent = leader.get_current_snapshot().await.unwrap().unwrap();
        is_of_the_first_entry(&sent.meta.last_membership);
    }

    /// A snapshot that ends at entry `last` with the members `held`, sent with
    /// the membership `current` of entry `id`.
    fn snapshot(last: u64, held: &[u64], id: u64, current: &[u64]) -> PeerInstallRequest {
        let state = MetaStateMachine::new().encode_snapshot().unwrap();
        let snapshot_id = format!("ends-at-{last}");
        let held = membership_to_meta(&members(held)).unwrap();
        let last = to_meta_index(last);
        let data =
            encode_snapshot_file(CLUSTER, last, 1, &held, &snapshot_id, &state, None).unwrap();
        let at = |index| Some(WireLogId { term: 1, index });
        PeerInstallRequest {
            vote: HardState {
                term: 1,
                voted_for: Some(MetaNodeId(1)),
                vote_committed: true,
            },
            last_log_id: at(last),
            membership_log_id: at(to_meta_index(id)),
            last_membership: membership_to_meta(&members(current)).unwrap(),
            snapshot_id,
            offset: 0,
            data,
            done: true,
        }
    }

    /// Entry 15 changes the members of the first snapshot and entry 30 changes
    /// them again. The first snapshot ends at entry 10.
    const FIRST: [u64; 3] = [1, 2, 3];
    const AT_15: [u64; 3] = [1, 4, 5];
    const AT_30: [u64; 3] = [1, 4, 6];

    /// The member is not a voter, so it never campaigns.
    async fn start(dir: &Path) -> MetaNode {
        let (peers, timers) = (PeerDirectory::new(), MetaNodeTimers::default());
        start_meta_node(&Env::real(), dir, CLUSTER, 9, peers, None, timers)
            .await
            .unwrap()
    }

    /// The members the Raft core counts with once it has the snapshot.
    async fn after(
        member: &MetaNode,
        snapshot: PeerInstallRequest,
    ) -> (Option<LogId<NodeId>>, Vec<u64>) {
        let last = to_raft_index(snapshot.last_log_id.unwrap().index).unwrap();
        member.peer_handler.handle_install(snapshot).await.unwrap();
        let metrics = member
            .consensus
            .raft()
            .wait(Some(Duration::from_secs(10)))
            .metrics(|m| m.snapshot == Some(log_id(last)), "the snapshot")
            .await
            .unwrap();
        let membership = &metrics.membership_config;
        (*membership.log_id(), membership.voter_ids().collect())
    }

    /// A leader of an earlier release sends the first snapshot with the id of
    /// entry 30, and one with the repair sends the second, which ends at 20.
    #[tokio::test]
    async fn an_id_that_is_too_high_does_not_outlast_the_next_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let member = start(dir.path()).await;
        let (id, _) = after(&member, snapshot(10, &FIRST, 30, &AT_30)).await;
        assert_eq!(id, Some(log_id(10)));
        let (id, voters) = after(&member, snapshot(20, &AT_15, 15, &AT_15)).await;
        assert_eq!((id, voters), (Some(log_id(15)), AT_15.to_vec()));
        member.consensus.raft().shutdown().await.unwrap();
    }

    /// The same with the first snapshot on disk since an earlier release. The
    /// members that are read back are those of entry 10.
    #[tokio::test]
    async fn an_id_that_is_too_high_on_disk_does_not_outlast_the_next_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let first = snapshot(10, &FIRST, 30, &AT_30);
        let store = MetaRaftStore::open_in(&Env::real(), dir.path(), CLUSTER).unwrap();
        let mut earlier = MetaRaftStateMachine::new(store);
        let meta = SnapshotMeta {
            last_log_id: Some(log_id(10)),
            last_membership: StoredMembership::new(Some(log_id(30)), members(&AT_30)),
            snapshot_id: first.snapshot_id,
        };
        let bytes = Box::new(Cursor::new(first.data));
        earlier.install_snapshot(&meta, bytes).await.unwrap();
        let stored = |storage: &crate::MetaStorage| storage.last_membership_log_id();
        let stored = earlier.store.with_storage(stored).unwrap();
        assert_eq!(stored.index, to_meta_index(30), "precondition");
        drop(earlier);

        let member = start(dir.path()).await;
        let (id, voters) = after(&member, snapshot(20, &AT_15, 15, &AT_15)).await;
        assert_eq!((id, voters), (Some(log_id(15)), AT_15.to_vec()));
        member.consensus.raft().shutdown().await.unwrap();
    }
}
