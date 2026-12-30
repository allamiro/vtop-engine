//! [`openraft::storage::RaftStateMachine`] over [`crate::MetaStorage`].

use crate::raft::convert::{
    membership_to_meta, meta_to_membership, not_after, raft_log_id, sto_err_apply, sto_err_logs,
    sto_err_snapshot, to_meta_index, to_raft_index,
};
use crate::raft::store::{
    applied_raft_log_id, install_snapshot_bytes, report_newer_level_refusal, MetaRaftStore,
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
        let store = self.store.clone();
        off_the_workers(move || build_snapshot(&store)).await
    }
}

/// Run `work` where it may block for as long as a disk needs: with one or two
/// workers the node would answer nobody meanwhile.
async fn off_the_workers<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, StorageError<NodeId>> + Send + 'static,
) -> Result<T, StorageError<NodeId>> {
    tokio::task::spawn_blocking(work).await.map_err(|error| {
        let why = crate::task_ended(error.is_panic(), &error);
        sto_err_snapshot(format!("snapshot work did not end: {why}"))
    })?
}

/// The store is locked while the state is encoded, and again to publish the
/// file. Not in between: a vote, an append or an apply that waits for a whole
/// build waits longer than an election timeout once the state is large.
fn build_snapshot(
    store: &MetaRaftStore,
) -> Result<Snapshot<MetaRaftTypeConfig>, StorageError<NodeId>> {
    let (encoded, last_membership) = {
        let guard = store.lock();
        let encoded = guard.storage.encode_snapshot().map_err(sto_err_snapshot)?;
        // Membership in the snapshot header is the applied membership; keep
        // the openraft StoredMembership log_id from the adapter's tracking.
        (encoded, guard.last_membership.clone())
    };
    let written = encoded.write().map_err(sto_err_snapshot)?;
    let mut guard = store.lock();
    let (meta, bytes) = guard
        .storage
        .publish_snapshot(written)
        .map_err(sto_err_snapshot)?;
    store.note_newest_snapshot(&guard.storage);
    // The audit frontier is saved at every snapshot build (#706), so it
    // never falls further behind the log the snapshot lets be purged
    // than one interval. Read without the delivery lock: it only rises,
    // and a value read early is merely lower.
    let delivered = store.progress.delivered().min(guard.storage.last_applied());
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
    drop(guard);
    Ok(Snapshot {
        meta: SnapshotMeta {
            last_log_id: covered_by(&meta),
            last_membership,
            snapshot_id: meta.snapshot_id,
        },
        snapshot: Box::new(Cursor::new(bytes)),
    })
}

/// The newest published snapshot, for a member that needs one.
fn current_snapshot(
    store: &MetaRaftStore,
) -> Result<Option<Snapshot<MetaRaftTypeConfig>>, StorageError<NodeId>> {
    loop {
        let (storage, meta, applied_membership) = {
            let guard = store.lock();
            let Some(meta) = guard.storage.snapshots().newest() else {
                return Ok(None);
            };
            (
                guard.env.storage.clone(),
                meta,
                *guard.last_membership.log_id(),
            )
        };
        let bytes = match storage.read(&meta.path) {
            Ok(bytes) => bytes,
            Err(source) => {
                // Newer ones can have retired it since. Then they are the
                // newest, and there is one to read.
                let newest = store.with_storage(|storage| storage.snapshots().newest());
                if newest.is_some_and(|newest| newest.path != meta.path) {
                    continue;
                }
                return Err(sto_err_logs(format!(
                    "read snapshot {}: {source}",
                    meta.path.display()
                )));
            }
        };
        return Ok(Some(Snapshot {
            meta: SnapshotMeta {
                last_log_id: covered_by(&meta),
                last_membership: membership_of(&meta, applied_membership)?,
                snapshot_id: meta.snapshot_id,
            },
            snapshot: Box::new(Cursor::new(bytes)),
        }));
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
        let store = self.store.clone();
        off_the_workers(move || current_snapshot(&store)).await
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

/// A build shares the store with everything else a member does (#727).
#[cfg(test)]
mod snapshot_beside_the_store_tests {
    use super::*;
    use crate::command::{CommandEnvelope, MetadataCommand};
    use crate::raft::log_store::MetaRaftLogStore;
    use crate::state::MetaStateMachine;
    use crate::storage::log::{MetaLogEntry, MetaLogPayload};
    use openraft::storage::RaftLogStorage;
    use openraft::{CommittedLeaderId, EmptyNode, Membership};
    use std::collections::{BTreeMap, BTreeSet};
    use std::io;
    use std::path::{Path, PathBuf};
    use std::sync::mpsc::{channel, Receiver, Sender};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use uuid::Uuid;
    use vtop_log::env::{DirEntryInfo, Env, OpenMode, Storage, StorageFile};
    use vtop_log::sim::SimStorage;

    const DIR: &str = "/member";
    const LONG: Duration = Duration::from_secs(10);

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Op {
        Open,
        Write,
        Sync,
        Read,
        Rename,
        SyncDir,
        Remove,
    }

    enum Then {
        /// Say so, and go on when told.
        Wait(Sender<()>, Receiver<()>),
        Fail,
        /// Read back something else than was written.
        Damage,
    }

    /// A disk that does something else once, at the first `Op` on a file whose
    /// name starts as given.
    struct Disk {
        inner: Arc<dyn Storage>,
        once: Once,
    }

    /// Where, on a file whose name starts how, and what then.
    type Fault = (Op, &'static str, Then);

    #[derive(Clone, Default)]
    struct Once(Arc<Mutex<Option<Fault>>>);

    impl Once {
        fn set(&self, op: Op, start: &'static str, then: Then) {
            *self.0.lock().unwrap() = Some((op, start, then));
        }
        /// Whether what is read there is damaged.
        fn at(&self, op: Op, path: &Path) -> io::Result<bool> {
            let name = path.file_name().and_then(|name| name.to_str()).unwrap();
            let mut once = self.0.lock().unwrap();
            let due = once
                .as_ref()
                .is_some_and(|(on, start, _)| *on == op && name.starts_with(start));
            let then = if due { once.take() } else { None };
            drop(once);
            match then {
                None => Ok(false),
                Some((_, _, Then::Damage)) => Ok(true),
                Some((_, _, Then::Fail)) => Err(io::Error::from(io::ErrorKind::StorageFull)),
                Some((_, _, Then::Wait(began, go))) => {
                    began.send(()).unwrap();
                    go.recv_timeout(3 * LONG).unwrap();
                    Ok(false)
                }
            }
        }
        /// Wait there. The first end says that it has come to it, the second
        /// one lets it go on.
        fn hold(&self, op: Op, start: &'static str) -> (Receiver<()>, Sender<()>) {
            let (began, has_begun) = channel();
            let (go, may_go) = channel();
            self.set(op, start, Then::Wait(began, may_go));
            (has_begun, go)
        }
    }

    struct OnDisk {
        file: Box<dyn StorageFile>,
        path: PathBuf,
        once: Once,
    }

    impl io::Read for OnDisk {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            self.file.read(buffer)
        }
    }

    impl io::Write for OnDisk {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            self.once.at(Op::Write, &self.path)?;
            self.file.write(buffer)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.file.flush()
        }
    }

    impl io::Seek for OnDisk {
        fn seek(&mut self, position: io::SeekFrom) -> io::Result<u64> {
            self.file.seek(position)
        }
    }

    impl StorageFile for OnDisk {
        fn sync_data(&mut self) -> io::Result<()> {
            self.once.at(Op::Sync, &self.path)?;
            self.file.sync_data()
        }
        fn set_len(&mut self, len: u64) -> io::Result<()> {
            self.file.set_len(len)
        }
        fn len(&self) -> io::Result<u64> {
            self.file.len()
        }
    }

    impl Storage for Disk {
        fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
            self.once.at(Op::Open, path)?;
            Ok(Box::new(OnDisk {
                file: self.inner.open(path, mode)?,
                path: path.to_path_buf(),
                once: self.once.clone(),
            }))
        }
        fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
            let damaged = self.once.at(Op::Read, path)?;
            let mut bytes = self.inner.read(path)?;
            if damaged {
                bytes[40] ^= 1;
            }
            Ok(bytes)
        }
        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.once.at(Op::Rename, from)?;
            self.inner.rename(from, to)
        }
        fn remove_file(&self, path: &Path) -> io::Result<()> {
            self.once.at(Op::Remove, path)?;
            self.inner.remove_file(path)
        }
        fn exists(&self, path: &Path) -> io::Result<bool> {
            self.inner.exists(path)
        }
        fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
            self.inner.read_dir(path)
        }
        fn sync_dir(&self, path: &Path) -> io::Result<()> {
            self.once.at(Op::SyncDir, path)?;
            self.inner.sync_dir(path)
        }
    }

    /// A member with an empty store, its disk, and what opens it again.
    fn member() -> (MetaRaftStateMachine, Arc<Disk>, Env) {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(DIR));
        let plain = sim.env(0x727);
        let disk = Arc::new(Disk {
            inner: plain.storage.clone(),
            once: Once::default(),
        });
        let env = Env {
            storage: disk.clone(),
            ..plain
        };
        (MetaRaftStateMachine::new(open(&env)), disk, env)
    }

    /// Every entry gets a chunk of its own, so that a purge drops it.
    fn open(env: &Env) -> MetaRaftStore {
        MetaRaftStore::open_tiny(env, DIR, Uuid::from_u128(7)).unwrap()
    }

    fn log_id(index: u64) -> LogId<NodeId> {
        LogId::new(CommittedLeaderId::new(1, 0), index)
    }

    fn members(voters: &[u64]) -> EntryPayload<MetaRaftTypeConfig> {
        let nodes: BTreeMap<_, _> = voters.iter().map(|id| (*id, EmptyNode {})).collect();
        let voters: BTreeSet<_> = voters.iter().copied().collect();
        EntryPayload::Membership(Membership::new(vec![voters], nodes))
    }

    fn topic(number: u64) -> EntryPayload<MetaRaftTypeConfig> {
        let id = u128::from(number) + 1;
        EntryPayload::Normal(MetadataCommand::CreateTopic {
            env: CommandEnvelope {
                request_id: Uuid::from_u128(id),
                issued_at_ms: 1_750_000_000_000,
            },
            name: format!("{number:0>200}"),
            topic_uuid: Uuid::from_u128((1 << 64) | id),
            root_range_uuid: Uuid::from_u128((2 << 64) | id),
        })
    }

    /// Append and apply one entry, as openraft does with a committed one.
    async fn write(
        machine: &mut MetaRaftStateMachine,
        index: u64,
        payload: EntryPayload<MetaRaftTypeConfig>,
    ) {
        let stored = match &payload {
            EntryPayload::Blank => MetaLogPayload::Blank,
            EntryPayload::Normal(command) => MetaLogPayload::Normal(command.clone()),
            EntryPayload::Membership(membership) => {
                MetaLogPayload::Membership(membership_to_meta(membership).unwrap())
            }
        };
        let entry = MetaLogEntry {
            term: 1,
            index: to_meta_index(index),
            payload: stored,
        };
        machine.store.lock().storage.append(&[entry]).unwrap();
        let log_id = log_id(index);
        machine.apply([Entry { log_id, payload }]).await.unwrap();
    }

    fn files(env: &Env) -> Vec<String> {
        let entries = env.storage.read_dir(Path::new(DIR)).unwrap();
        let name = |entry: DirEntryInfo| entry.path.file_name()?.to_str().map(str::to_owned);
        let mut names: Vec<_> = entries.into_iter().filter_map(name).collect();
        names.sort();
        names
    }

    fn newest(machine: &MetaRaftStateMachine) -> Option<u64> {
        let newest = |storage: &crate::MetaStorage| storage.snapshots().newest();
        machine
            .store
            .with_storage(newest)
            .map(|meta| meta.last_index)
    }

    async fn comes_to_it(begun: &Receiver<()>) {
        let come = async {
            while begun.try_recv().is_err() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let come = tokio::time::timeout(LONG, come).await;
        come.expect("it never came to that file");
    }

    /// What `work` gives, or nothing if it is not done in time.
    async fn in_time<T: Send + 'static>(
        work: impl std::future::Future<Output = T> + Send + 'static,
    ) -> Option<T> {
        let done = tokio::time::timeout(LONG, tokio::spawn(work)).await;
        done.ok().map(|done| done.unwrap())
    }

    /// A member goes on writing while its snapshot is written. What it wrote
    /// is not in the snapshot, stays in the log when the log is cut behind
    /// the snapshot, and is there after a restart.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_write_during_a_build_does_not_wait_and_is_not_lost() {
        let (mut machine, disk, env) = member();
        write(&mut machine, 0, members(&[1])).await;
        write(&mut machine, 1, topic(1)).await;

        let (begun, go) = disk.once.hold(Op::Open, ".snapshot-");
        let mut builder = machine.clone();
        let build = tokio::spawn(async move { builder.build_snapshot().await });
        comes_to_it(&begun).await;
        let mut writer = machine.clone();
        let written = in_time(async move { write(&mut writer, 2, topic(2)).await }).await;
        go.send(()).unwrap();
        let built = build.await.unwrap().unwrap();
        assert!(written.is_some(), "the write waited for the whole build");

        assert_eq!(built.meta.last_log_id, Some(log_id(1)));
        let mut log = MetaRaftLogStore::new(machine.store.clone());
        log.purge(log_id(1)).await.unwrap();
        let after = machine.store.with_storage(|storage| {
            let held = storage.log().first_index().unwrap();
            assert!(held > 1, "precondition: the log was cut");
            let entries = storage.log().read_range(3, 4).unwrap();
            assert_eq!(entries.len(), 1, "LOST: the entry after the snapshot");
            storage.state().clone()
        });
        drop((log, machine));
        open(&env).with_storage(|storage| {
            assert_eq!(storage.last_applied(), 3);
            assert!(*storage.state() == after, "LOST: a write during a build");
        });
    }

    /// On one worker thread, which a build would take for as long as its disk
    /// needs.
    #[tokio::test]
    async fn a_build_leaves_the_node_to_answer() {
        let (mut machine, disk, _) = member();
        write(&mut machine, 0, members(&[1])).await;
        let (begun, go) = disk.once.hold(Op::Open, ".snapshot-");
        let mut builder = machine.clone();
        let build = tokio::spawn(async move { builder.build_snapshot().await });
        comes_to_it(&begun).await;
        go.send(()).expect("nothing else ran during the build");
        build.await.unwrap().unwrap();
    }

    /// The leader's snapshot is installed while the member writes its own, for
    /// the same entry or for a later one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_install_does_not_wait_for_a_build() {
        for (sent, newest_after) in [(1, 2), (5, 6)] {
            let (mut leader, _, _) = member();
            write(&mut leader, 0, members(&[1, 2])).await;
            for index in 1..=sent {
                write(&mut leader, index, topic(index)).await;
            }
            let from_leader = leader.build_snapshot().await.unwrap();

            let (mut machine, disk, env) = member();
            write(&mut machine, 0, members(&[1, 2])).await;
            write(&mut machine, 1, topic(1)).await;
            let (begun, go) = disk.once.hold(Op::Read, ".snapshot-");
            let mut builder = machine.clone();
            let build = tokio::spawn(async move { builder.build_snapshot().await });
            comes_to_it(&begun).await;
            let mut follower = machine.clone();
            let installed = in_time(async move {
                follower
                    .install_snapshot(&from_leader.meta, from_leader.snapshot)
                    .await
            })
            .await;
            go.send(()).unwrap();
            let built = build.await.unwrap();
            installed
                .expect("the install waited for the build")
                .unwrap();
            assert_eq!(built.unwrap().meta.last_log_id, Some(log_id(1)), "{sent}");

            assert_eq!(newest(&machine), Some(newest_after), "{sent}");
            let left = files(&env);
            assert!(!left.iter().any(|name| name.ends_with(".tmp")), "{left:?}");
            drop(machine);
            open(&env).with_storage(|storage| {
                assert_eq!(storage.last_applied(), newest_after, "{sent}");
            });
        }
    }

    /// A build that ends after an install of a newer snapshot does not tell its
    /// own size: consumer groups are judged by the newest one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_build_that_ends_late_does_not_tell_its_size() {
        let (mut leader, _, _) = member();
        write(&mut leader, 0, members(&[1, 2])).await;
        for index in 1..=5 {
            write(&mut leader, index, topic(index)).await;
        }
        let from_leader = leader.build_snapshot().await.unwrap();
        let newer = from_leader.snapshot.get_ref().len() as u64;

        let (mut machine, disk, _env) = member();
        write(&mut machine, 0, members(&[1, 2])).await;
        write(&mut machine, 1, topic(1)).await;
        let (begun, go) = disk.once.hold(Op::Read, ".snapshot-");
        let mut builder = machine.clone();
        let build = tokio::spawn(async move { builder.build_snapshot().await });
        comes_to_it(&begun).await;
        let mut follower = machine.clone();
        let installed = in_time(async move {
            follower
                .install_snapshot(&from_leader.meta, from_leader.snapshot)
                .await
        })
        .await;
        go.send(()).unwrap();
        let built = build.await.unwrap().unwrap();
        installed.expect("the install waited").unwrap();
        let own = built.snapshot.get_ref().len() as u64;
        assert!(own < newer, "precondition: {own} and {newer}");
        assert_eq!(machine.store.newest_snapshot_bytes(), newer);
    }

    /// A build that fails leaves the member as it was: the snapshot before is
    /// the newest, the log is whole, no file stays, and the reason is said.
    #[tokio::test]
    async fn a_failed_build_changes_nothing() {
        let (mut machine, disk, env) = member();
        write(&mut machine, 0, members(&[1])).await;
        machine.build_snapshot().await.unwrap();
        write(&mut machine, 1, topic(1)).await;
        let look = |machine: &MetaRaftStateMachine| {
            let guard = machine.store.lock();
            let log = guard.storage.log();
            (log.first_index(), log.last_index(), guard.last_purged)
        };
        let (held, there) = (look(&machine), files(&env));

        for (op, then, why) in [
            (Op::Open, Then::Fail, "no storage space"),
            (Op::Write, Then::Fail, "no storage space"),
            (Op::Sync, Then::Fail, "no storage space"),
            (Op::Read, Then::Fail, "no storage space"),
            (Op::Read, Then::Damage, "checksum mismatch"),
            (Op::Rename, Then::Fail, "no storage space"),
        ] {
            disk.once.set(op, ".snapshot-", then);
            let error = machine.build_snapshot().await.unwrap_err().to_string();
            assert!(error.contains(why), "{op:?}: {error}");
            assert_eq!(newest(&machine), Some(1), "{op:?}");
            assert_eq!(look(&machine), held, "{op:?}");
            assert_eq!(files(&env), there, "{op:?}");
        }

        // A state its reader refuses, which is found after the lock is gone.
        let refused = MetaStateMachine::refused_by_its_reader_for_test();
        let good = {
            let mut guard = machine.store.lock();
            let good = guard.storage.state().clone();
            guard.storage.set_state_for_test(refused);
            good
        };
        let error = machine.build_snapshot().await.unwrap_err().to_string();
        assert!(error.contains("cannot encode state snapshot"), "{error}");
        assert!(error.contains("range parents"), "{error}");
        assert_eq!(newest(&machine), Some(1));
        assert_eq!(look(&machine), held);
        assert_eq!(files(&env), there);

        machine.store.lock().storage.set_state_for_test(good);
        machine.build_snapshot().await.unwrap();
        assert_eq!(newest(&machine), Some(2));

        // In place, but nobody knows whether that lasts: the member does not
        // use it, and a start finds it.
        write(&mut machine, 2, topic(2)).await;
        let held = look(&machine);
        disk.once.set(Op::SyncDir, "member", Then::Fail);
        let error = machine.build_snapshot().await.unwrap_err().to_string();
        assert!(error.contains("no storage space"), "{error}");
        assert_eq!(newest(&machine), Some(2));
        assert_eq!(look(&machine), held);
        drop(machine);
        let started = open(&env);
        started.with_storage(|storage| {
            assert_eq!(storage.snapshots().newest().unwrap().last_index, 3);
            assert_eq!(storage.last_applied(), 3);
        });
    }

    /// One file that cannot be deleted keeps no other, and is named.
    #[test]
    fn an_unfinished_snapshot_that_stays_is_named() {
        let (_, disk, env) = member();
        let there = files(&env);
        let id = Uuid::from_u128(1);
        let first = format!(".snapshot-{:020}-{:020}.vmsnap.{id}.tmp", 7, 1);
        for name in [&first, &format!(".snapshot-build.{id}.tmp")] {
            let path = Path::new(DIR).join(name);
            env.storage.open(&path, OpenMode::CreateNew).unwrap();
        }
        disk.once.set(Op::Remove, ".snapshot-0", Then::Fail);
        let left = crate::storage::snapshot::remove_unfinished(&env, Path::new(DIR));
        let left: Vec<_> = left.iter().map(ToString::to_string).collect();
        assert_eq!(left.len(), 1, "{left:?}");
        assert!(left[0].contains(&first), "{left:?}");
        let mut expected = there;
        expected.push(first);
        expected.sort();
        assert_eq!(files(&env), expected);
    }

    /// Two newer ones retire a snapshot before it is read for a member.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_snapshot_that_is_retired_before_it_is_read_is_not_an_error() {
        let (mut machine, disk, _) = member();
        write(&mut machine, 0, members(&[1])).await;
        machine.build_snapshot().await.unwrap();

        let (begun, go) = disk.once.hold(Op::Read, "snapshot-");
        let mut reader = machine.clone();
        let read = tokio::spawn(async move { reader.get_current_snapshot().await });
        comes_to_it(&begun).await;
        for index in 1..=2 {
            write(&mut machine, index, topic(index)).await;
            machine.build_snapshot().await.unwrap();
        }
        go.send(()).unwrap();
        let sent = read.await.unwrap().unwrap().unwrap();
        assert_eq!(sent.meta.last_log_id, Some(log_id(2)));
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
