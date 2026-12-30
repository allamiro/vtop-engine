//! Shared owner of [`crate::MetaStorage`] for the openraft log + state-machine
//! halves.
//!
//! Both [`super::MetaRaftLogStore`] and [`super::MetaRaftStateMachine`] clone
//! this handle; all durable work goes through [`crate::MetaStorage`] so store
//! guards (vote safety, truncate-below-applied, purge-above-snapshot) stay in
//! force.

use crate::raft::convert::{
    meta_to_membership, not_after, raft_log_id, sto_err_logs, to_raft_index,
};
use crate::storage::log::MetaLogConfig;
use crate::storage::membership_log_id::MembershipLogId;
use crate::storage::snapshot::MetaSnapshots;
use crate::{MetaStorage, MetaStorageConfig, MetaStoreResult};
use openraft::{LogId, StoredMembership};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use uuid::Uuid;
use vtop_log::env::Env;

use super::snapshot_receiver::SnapshotReceiver;
use super::type_config::NodeId;
use super::vote_guard::VoteGuard;
use crate::storage::hardstate::LAST_TERM;

/// Interior state behind the adapter.
pub(crate) struct MetaRaftInner {
    pub(crate) env: Env,
    pub(crate) data_dir: PathBuf,
    pub(crate) cluster_id: Uuid,
    pub(crate) config: MetaStorageConfig,
    pub(crate) storage: MetaStorage,
    /// Last membership observed at or below the applied frontier, in openraft
    /// coordinates (raft index, not meta index).
    pub(crate) last_membership: StoredMembership<NodeId, openraft::EmptyNode>,
    /// Openraft's last purged log id. Physical chunks may still hold bytes
    /// below this point (MetaLog only drops whole chunks); readers must not
    /// return them.
    pub(crate) last_purged: Option<LogId<NodeId>>,
    /// Kept here because whatever can write to the directory holds this.
    /// `None` for a store that no live node opened, or that cannot be locked.
    pub(crate) _directory_lock: Option<std::fs::File>,
}

/// Cloneable owner of a [`MetaStorage`], shared by the log-store and
/// state-machine adapters.
#[derive(Clone)]
pub struct MetaRaftStore {
    pub(crate) inner: Arc<Mutex<MetaRaftInner>>,
    /// The applied audit records' delivery cursor (#706). Taken BEFORE
    /// `inner` wherever both are held; see [`super::audit_delivery`].
    pub(crate) delivery: Arc<Mutex<super::audit_delivery::DeliveryState>>,
    pub(crate) progress: Arc<super::audit_delivery::AuditProgress>,
    /// Size of the newest snapshot, 0 before the first. Beside the lock, for
    /// readers that must not wait while a snapshot is written.
    newest_snapshot: Arc<AtomicU64>,
    /// What the votes of other nodes are measured against.
    pub(crate) votes: Arc<VoteGuard>,
    /// The snapshots that other nodes send now.
    pub(crate) snapshots: Arc<Mutex<SnapshotReceiver>>,
}

/// A [`MetaRaftStore`] that does not keep it alive.
pub(crate) struct WeakMetaRaftStore {
    inner: std::sync::Weak<Mutex<MetaRaftInner>>,
    delivery: std::sync::Weak<Mutex<super::audit_delivery::DeliveryState>>,
    progress: std::sync::Weak<super::audit_delivery::AuditProgress>,
    newest_snapshot: std::sync::Weak<AtomicU64>,
    votes: std::sync::Weak<VoteGuard>,
    snapshots: std::sync::Weak<Mutex<SnapshotReceiver>>,
}

impl WeakMetaRaftStore {
    pub(crate) fn upgrade(&self) -> Option<MetaRaftStore> {
        Some(MetaRaftStore {
            inner: self.inner.upgrade()?,
            delivery: self.delivery.upgrade()?,
            progress: self.progress.upgrade()?,
            newest_snapshot: self.newest_snapshot.upgrade()?,
            votes: self.votes.upgrade()?,
            snapshots: self.snapshots.upgrade()?,
        })
    }
}

impl MetaRaftStore {
    /// Open (or recover) the durable store and wrap it for openraft.
    pub fn open(
        env: &Env,
        data_dir: impl AsRef<Path>,
        cluster_id: Uuid,
        config: MetaStorageConfig,
    ) -> MetaStoreResult<Self> {
        let data_dir = data_dir.as_ref().to_path_buf();
        let mut storage = MetaStorage::open_with(env, &data_dir, cluster_id, config)?;
        // Raft append ≠ commit: pin meta.applied before the first append so a
        // crash with a durable uncommitted tail cannot fall into legacy
        // full-log replay (absent file). Legacy disks still full-replay once
        // in open_with above; this then migrates them to an explicit frontier.
        storage.ensure_raft_applied_frontier()?;
        // Crash window after snapshot install: applied/snapshot may be durable
        // while discard_stale_log_tail never ran. Heal on every reopen so the
        // recovered log is appendable from last_applied + 1.
        storage.discard_stale_log_tail()?;
        // And before the purged frontier is read as the end of the log.
        if let Some(saved) = storage.correct_purged_frontier()? {
            crate::stderr_line!(
                "metadata node: the log in {} was marked as purged through entry {}, but this \
                 node has applied only through entry {}. That is so, for example, when a \
                 snapshot from the leader was not installed to the end. The mark is corrected, \
                 and the leader sends again what is missing",
                data_dir.display(),
                saved.index,
                storage.last_applied()
            );
        }
        // The audit frontier (#706). A store a release before #706 wrote has
        // none: its trail starts at the applied frontier, and nothing is
        // replayed from before it.
        storage.ensure_audited_frontier()?;
        // A crash after an installed snapshot was published but before its
        // install floor was saved leaves the floor behind; once a local
        // snapshot is built on top, the stale branch below it would read as
        // the committed log (review of #767). Recover the floor before Raft
        // runs, so before any local snapshot.
        super::audit_delivery::recover_install_floor(&mut storage)?;
        let delivered = storage
            .audited_frontier()
            .unwrap_or_else(|| storage.last_applied());
        let (delivery, progress) = super::audit_delivery::new_delivery(delivered);
        let last_membership = recover_membership(&storage)?;
        let last_purged = recover_last_purged(&storage);
        let vote = *storage.hard_state();
        if vote.term > LAST_TERM {
            crate::stderr_line!(
                "WARN metadata node: the vote saved in {} has term {}, and the highest one there \
                 is is {}. The node goes on, but each election takes one more. Look at the term \
                 of every voter with `vtopctl meta status`, and ask for help while the group still \
                 has a leader. Delete nothing",
                data_dir.display(),
                vote.term,
                u64::MAX
            );
        }
        let votes = Arc::new(VoteGuard::new(vote, Arc::clone(&env.clock)));
        Ok(Self {
            delivery,
            progress,
            newest_snapshot: Arc::new(AtomicU64::new(newest_snapshot_bytes(&storage))),
            votes,
            snapshots: Arc::new(Mutex::new(SnapshotReceiver::new())),
            inner: Arc::new(Mutex::new(MetaRaftInner {
                env: env.clone(),
                data_dir,
                cluster_id,
                config,
                storage,
                last_membership,
                last_purged,
                _directory_lock: None,
            })),
        })
    }

    /// Convenience: default 8 MiB log chunks.
    pub fn open_in(
        env: &Env,
        data_dir: impl AsRef<Path>,
        cluster_id: Uuid,
    ) -> MetaStoreResult<Self> {
        Self::open(env, data_dir, cluster_id, MetaStorageConfig::default())
    }

    /// Tiny chunks for harness crash / multi-chunk scenarios.
    pub fn open_tiny(
        env: &Env,
        data_dir: impl AsRef<Path>,
        cluster_id: Uuid,
    ) -> MetaStoreResult<Self> {
        Self::open(
            env,
            data_dir,
            cluster_id,
            MetaStorageConfig {
                log: MetaLogConfig {
                    max_chunk_bytes: 256,
                },
            },
        )
    }

    /// A handle that does not keep the store alive.
    pub(crate) fn downgrade(&self) -> WeakMetaRaftStore {
        WeakMetaRaftStore {
            inner: Arc::downgrade(&self.inner),
            delivery: Arc::downgrade(&self.delivery),
            progress: Arc::downgrade(&self.progress),
            newest_snapshot: Arc::downgrade(&self.newest_snapshot),
            votes: Arc::downgrade(&self.votes),
            snapshots: Arc::downgrade(&self.snapshots),
        }
    }

    pub(crate) fn lock(&self) -> std::sync::MutexGuard<'_, MetaRaftInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Size of the newest snapshot, 0 before the first. Takes no lock.
    pub(crate) fn newest_snapshot_bytes(&self) -> u64 {
        self.newest_snapshot.load(Ordering::Relaxed)
    }

    /// A snapshot was written or installed. Called with the lock still held.
    pub(crate) fn note_newest_snapshot(&self, storage: &MetaStorage) {
        self.newest_snapshot
            .store(newest_snapshot_bytes(storage), Ordering::Relaxed);
    }

    /// Inspect the underlying state machine (test / admin helper).
    pub fn with_storage<R>(&self, f: impl FnOnce(&MetaStorage) -> R) -> R {
        let guard = self.lock();
        f(&guard.storage)
    }

    /// [`Self::with_storage`] without waiting: `None` while another holder
    /// (an apply, a snapshot) has the lock. For readers - a metrics scrape -
    /// that must never queue behind the state machine.
    pub fn try_with_storage<R>(&self, f: impl FnOnce(&MetaStorage) -> R) -> Option<R> {
        match self.inner.try_lock() {
            Ok(guard) => Some(f(&guard.storage)),
            Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                Some(f(&poisoned.into_inner().storage))
            }
            Err(std::sync::TryLockError::WouldBlock) => None,
        }
    }
}

fn newest_snapshot_bytes(storage: &MetaStorage) -> u64 {
    storage.snapshots().newest().map_or(0, |meta| meta.bytes)
}

fn recover_membership(
    storage: &MetaStorage,
) -> Result<StoredMembership<NodeId, openraft::EmptyNode>, crate::MetaStoreError> {
    if storage.last_applied() == 0 && storage.membership().voters.is_empty() {
        return Ok(StoredMembership::default());
    }
    let membership = meta_to_membership(storage.membership()).map_err(|error| {
        crate::MetaStoreError::InvalidConfig(format!("cannot map recovered membership: {error}"))
    })?;
    // Prefer the exact LogId the adapter persisted on apply / snapshot install.
    // Falling back to the applied frontier invents a membership version when the
    // membership entry was purged or never present on a blank follower.
    let recorded = |id: MembershipLogId| {
        let id = to_raft_index(id.index).map(|index| raft_log_id(id.term, index));
        not_after(id, applied_raft_log_id(storage))
    };
    if let Some(id) = storage.last_membership_log_id() {
        return Ok(StoredMembership::new(recorded(id), membership));
    }
    // Snapshot header (v2+) carries the LogId when install published it
    // atomically with the snapshot; covers the crash window before sidecar.
    if let Some(id) = storage
        .snapshots()
        .newest()
        .and_then(|meta| meta.membership_log_id)
    {
        return Ok(StoredMembership::new(recorded(id), membership));
    }
    // Legacy disks: scan the durable log for the last membership entry at or
    // below applied; only then fall back to the applied frontier.
    let mut membership_log_id = applied_raft_log_id(storage);
    let applied = storage.last_applied();
    if applied > 0 {
        if let Ok(entries) = storage.log().read_range(1, applied + 1) {
            for entry in entries {
                if matches!(entry.payload, crate::MetaLogPayload::Membership(_)) {
                    if let Some(raft_index) = to_raft_index(entry.index) {
                        membership_log_id = Some(raft_log_id(entry.term, raft_index));
                    }
                }
            }
        }
    }
    Ok(StoredMembership::new(membership_log_id, membership))
}

fn recover_last_purged(storage: &MetaStorage) -> Option<LogId<NodeId>> {
    // Prefer the exact LogId the adapter persisted on purge(). Inferring from
    // chunk layout is lossy when only whole chunks were removed.
    if let Some(purged) = storage.last_purged() {
        return to_raft_index(purged.index).map(|index| raft_log_id(purged.term, index));
    }
    match storage.log().first_index() {
        Some(first) if first > 1 => {
            let purged_meta = first - 1;
            // Without a durable purged file, fall back to the term of the
            // first live entry (never invent a snapshot-final term for an
            // index the snapshot may not have covered at that term).
            let term = storage
                .log()
                .read_range(first, first + 1)
                .ok()
                .and_then(|entries| entries.into_iter().next())
                .map(|entry| entry.term)
                .or_else(|| {
                    storage
                        .snapshots()
                        .newest()
                        .and_then(|meta| (meta.last_index == purged_meta).then_some(meta.last_term))
                })
                .unwrap_or(0);
            to_raft_index(purged_meta).map(|index| raft_log_id(term, index))
        }
        None => {
            // Empty log: if a snapshot covers anything, treat it as purged
            // through the snapshot frontier (blank-follower / post-purge).
            let meta = storage.snapshots().newest()?;
            if meta.last_index == 0 {
                return None;
            }
            to_raft_index(meta.last_index).map(|index| raft_log_id(meta.last_term, index))
        }
        _ => None,
    }
}

pub(crate) fn applied_raft_log_id(storage: &MetaStorage) -> Option<LogId<NodeId>> {
    let meta_index = storage.last_applied();
    if meta_index == 0 {
        return None;
    }
    let raft_index = to_raft_index(meta_index)?;
    let term = match storage.log().read_range(meta_index, meta_index + 1) {
        Ok(entries) => match entries.into_iter().next() {
            Some(entry) => entry.term,
            None => {
                let snap = storage.snapshots().newest()?;
                if snap.last_index == meta_index {
                    snap.last_term
                } else {
                    return None;
                }
            }
        },
        Err(_) => {
            let snap = storage.snapshots().newest()?;
            if snap.last_index == meta_index {
                snap.last_term
            } else {
                return None;
            }
        }
    };
    Some(raft_log_id(term, raft_index))
}

/// Say, on stderr, that this node refused a directory, a snapshot or a raise
/// above the feature level it supports (#743), and what it did about it.
/// Not rate-limited: it happens once, because the refusal stops this node's
/// Raft engine (a storage error is fatal to it), and an operator must see
/// why. This crate has no logger; the process boundary captures stderr.
pub(crate) fn report_newer_level_refusal(
    what: &str,
    data_dir: &Path,
    error: &crate::MetaStoreError,
) {
    if matches!(error, crate::MetaStoreError::NewerFeatureLevel { .. }) {
        crate::stderr_line!(
            "metadata node refused {what} in {}: {error}. This node's Raft engine stopped \
             instead of continuing at a level it does not understand; its state was not changed \
             and it takes no further writes. Upgrade this node, then restart it",
            data_dir.display()
        );
    }
}

pub(crate) fn read_snapshot_file_bytes(
    inner: &MetaRaftInner,
    path: &Path,
) -> Result<Vec<u8>, openraft::StorageError<NodeId>> {
    inner
        .env
        .storage
        .read(path)
        .map_err(|source| sto_err_logs(format!("read snapshot {}: {source}", path.display())))
}

pub(crate) fn install_snapshot_bytes(
    inner: &mut MetaRaftInner,
    bytes: &[u8],
    membership_log_id: Option<(u64, u64)>,
) -> Result<(), openraft::StorageError<NodeId>> {
    use crate::storage::snapshot::{decode_snapshot_file, encode_snapshot_file};

    // Embed the openraft membership LogId in the published snapshot bytes so
    // a crash after publish (before the sidecar write) still recovers the
    // exact LogId from the snapshot header on reopen.
    let publish_bytes = match membership_log_id {
        Some((term, meta_index)) => {
            let probe = std::path::Path::new("install-snapshot");
            let (meta, payload) =
                decode_snapshot_file(probe, inner.cluster_id, bytes).map_err(sto_err_logs)?;
            encode_snapshot_file(
                inner.cluster_id,
                meta.last_index,
                meta.last_term,
                &meta.membership,
                &meta.snapshot_id,
                &payload,
                Some(MembershipLogId {
                    term,
                    index: meta_index,
                }),
            )
            .map_err(sto_err_logs)?
        }
        None => bytes.to_vec(),
    };

    let mut snapshots = MetaSnapshots::open_in(&inner.env, &inner.data_dir, inner.cluster_id)
        .map_err(sto_err_logs)?;
    snapshots.install(&publish_bytes).map_err(|error| {
        report_newer_level_refusal("a snapshot from the leader", &inner.data_dir, &error);
        sto_err_logs(error)
    })?;
    // Full recovery path: newest snapshot + replay limited by durable applied.
    inner.storage =
        MetaStorage::open_with(&inner.env, &inner.data_dir, inner.cluster_id, inner.config)
            .map_err(sto_err_logs)?;
    // Snapshot install advances the applied cursor without apply_through; keep
    // the durable frontier aligned so a later reopen does not replay a stale
    // pre-snapshot applied file past the new baseline incorrectly.
    inner
        .storage
        .sync_applied_frontier()
        .map_err(sto_err_logs)?;
    // Sidecar is redundant when the snapshot header carries the LogId, but
    // keeps apply_through / recover paths uniform. Safe after publish because
    // reopen can rebuild from the snapshot if this write never happens.
    if let Some((term, meta_index)) = membership_log_id {
        inner
            .storage
            .save_membership_log_id(term, meta_index)
            .map_err(sto_err_logs)?;
    }
    // A non-blank follower may still hold a physical log ending below the
    // snapshot frontier. purge_upto cannot drop the newest chunk, so discard
    // that stale tail before the next append must extend from last_applied+1.
    inner
        .storage
        .discard_stale_log_tail()
        .map_err(sto_err_logs)?;
    Ok(())
}
