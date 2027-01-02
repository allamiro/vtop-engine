//! The backups that this node writes when it leads (`vtopctl meta backup`).

use crate::raft::consensus::{ConsensusError, ConsensusResult};
use crate::raft::store::MetaRaftStore;
use crate::storage::backup::{BackupDir, BackupError};
use crate::transport::wire::AdminBackupResponse;
use std::sync::{Arc, Mutex, PoisonError, RwLock, TryLockError};

/// Where the backups go, and that one is written at a time.
#[derive(Default)]
pub(super) struct Backups {
    dir: RwLock<Place>,
    running: Arc<Mutex<()>>,
}

#[derive(Clone, Default)]
enum Place {
    /// The node's configuration names no directory.
    #[default]
    NotConfigured,
    /// It names one that is not to be used, for this reason.
    Unusable(String),
    At(BackupDir),
}

impl Backups {
    pub(super) fn set_dir(&self, dir: BackupDir) {
        self.set(Place::At(dir));
    }

    pub(super) fn refuse(&self, why: String) {
        self.set(Place::Unusable(why));
    }

    fn set(&self, place: Place) {
        *self.dir.write().unwrap_or_else(PoisonError::into_inner) = place;
    }

    /// Write the applied state of `store`. The caller has made sure that this
    /// node leads; what is applied is committed in any case.
    ///
    /// The store is locked while the state is encoded, as for every snapshot,
    /// and not while the file is checked and written. That runs off the async
    /// workers, and to its end, also when nobody waits for the answer any more.
    pub(super) async fn take(
        &self,
        store: MetaRaftStore,
        node_id: u64,
    ) -> ConsensusResult<AdminBackupResponse> {
        let dir = self
            .dir
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let dir = match dir {
            Place::At(dir) => dir,
            Place::Unusable(why) => {
                return Err(ConsensusError::Refused(format!(
                    "metadata node {node_id} leads, and wrote no backup: {why}"
                )));
            }
            Place::NotConfigured => {
                return Err(ConsensusError::Refused(format!(
                    "metadata node {node_id} leads, and no backup_dir is configured there, so no \
                     backup was written. Set backup_dir on every metadata node: the one that \
                     leads writes the backup"
                )));
            }
        };
        let running = Arc::clone(&self.running);
        let at = dir.path.clone();
        let written = tokio::task::spawn_blocking(move || {
            let _running = match running.try_lock() {
                Ok(running) => running,
                Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
                Err(TryLockError::WouldBlock) => {
                    return Err(BackupError::Refused(
                        "this node is writing another backup, so this one was not begun. Ask \
                         again when that one is done"
                            .to_owned(),
                    ));
                }
            };
            let env = store.lock().env.clone();
            let written = dir.write(&env, node_id, || {
                store.with_storage(|storage| storage.encode_snapshot())
            })?;
            Ok((dir, written))
        })
        .await;
        let (dir, written) = match written {
            Ok(Ok(written)) => written,
            Ok(Err(BackupError::Refused(why))) => return Err(ConsensusError::Refused(why)),
            Ok(Err(BackupError::Store(error))) => {
                return Err(ConsensusError::Message(format!(
                    "metadata node {node_id} could not write the backup: {error}"
                )));
            }
            Ok(Err(error @ BackupError::MayBeThere { .. })) => {
                return Err(ConsensusError::Message(format!(
                    "metadata node {node_id} could not finish the backup, and {error}"
                )));
            }
            Err(ended) => {
                let why = crate::task_ended(ended.is_panic(), &ended);
                return Err(ConsensusError::Message(format!(
                    "metadata node {node_id} did not finish the backup, and it may be in {} all \
                     the same: {why}",
                    at.display()
                )));
            }
        };
        let contents = written.contents;
        Ok(AdminBackupResponse {
            node_id: crate::keys::MetaNodeId(node_id),
            path: dir.path.join(&written.file_name).display().to_string(),
            last_index: contents.last_index,
            last_term: contents.last_term,
            feature_level: contents.summary.feature_level,
            ranges: u32::try_from(contents.summary.ranges).unwrap_or(u32::MAX),
            bytes: contents.bytes,
            blake3: contents.blake3,
            taken_at_ms: written.taken_at_ms,
            held: written.held.finished,
            unfinished: written.held.unfinished,
            max_files: dir.max_files,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::command::{CommandEnvelope, MetadataCommand};
    use crate::raft::{
        start_meta_node, MetaNode, MetaNodeTimers, OpenraftConsensus, PeerDirectory,
    };
    use crate::storage::backup::{read_backup, BackupDir};
    use crate::transport::{AdminHandler, TransportError};
    use std::io;
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc::{channel, Receiver, Sender};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use uuid::Uuid;
    use vtop_log::env::{DirEntryInfo, Env, OpenMode, RealStorage, Storage, StorageFile};

    const LONG: Duration = Duration::from_secs(20);

    /// A disk that says when a file of this kind is about to be written, and does
    /// not write it before it is told to. It can fail to sync a directory.
    struct Held {
        holds: fn(&Path, OpenMode) -> bool,
        begun: Mutex<Sender<()>>,
        go: Mutex<Receiver<()>>,
        fails_to_sync: AtomicBool,
    }

    /// The file of a backup.
    fn of_a_backup(_: &Path, mode: OpenMode) -> bool {
        mode == OpenMode::CreateNewPrivate
    }

    /// The file of a snapshot that the Raft library asked for.
    fn of_a_snapshot(path: &Path, mode: OpenMode) -> bool {
        let name = path.file_name().unwrap().to_string_lossy();
        mode == OpenMode::CreateNew && name.starts_with(".snapshot-build.")
    }

    /// The disk, what says that a file is begun, and what lets it go on.
    fn held(holds: fn(&Path, OpenMode) -> bool) -> (Arc<Held>, Receiver<()>, Sender<()>) {
        let (begun, begins) = channel();
        let (go, gone) = channel();
        let disk = Held {
            holds,
            begun: Mutex::new(begun),
            go: Mutex::new(gone),
            fails_to_sync: AtomicBool::new(false),
        };
        (Arc::new(disk), begins, go)
    }

    async fn is_begun(begins: Receiver<()>) {
        tokio::task::spawn_blocking(move || {
            begins.recv_timeout(LONG).expect("the file is begun");
        })
        .await
        .unwrap();
    }

    impl Storage for Held {
        fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
            if (self.holds)(path, mode) {
                let _ = self.begun.lock().unwrap().send(());
                let _ = self.go.lock().unwrap().recv();
            }
            RealStorage.open(path, mode)
        }
        fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
            RealStorage.read(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            RealStorage.rename(from, to)
        }
        fn remove_file(&self, path: &Path) -> io::Result<()> {
            RealStorage.remove_file(path)
        }
        fn exists(&self, path: &Path) -> io::Result<bool> {
            RealStorage.exists(path)
        }
        fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
            RealStorage.read_dir(path)
        }
        fn sync_dir(&self, path: &Path) -> io::Result<()> {
            // The second one of a backup, which comes after both names.
            let named = |entry: &DirEntryInfo| {
                let name = entry.path.file_name().unwrap().to_string_lossy();
                name.starts_with("meta-backup-") && name.ends_with(".vmsnap")
            };
            if self.fails_to_sync.load(Ordering::SeqCst)
                && RealStorage.read_dir(path)?.iter().any(named)
            {
                return Err(io::ErrorKind::StorageFull.into());
            }
            RealStorage.sync_dir(path)
        }
    }

    async fn create_topic(node: &OpenraftConsensus, number: u128) {
        let command = MetadataCommand::CreateTopic {
            env: CommandEnvelope {
                request_id: Uuid::from_u128(number),
                issued_at_ms: 1_750_000_000_000,
            },
            name: format!("topic-{number}"),
            topic_uuid: Uuid::from_u128((1 << 64) | number),
            root_range_uuid: Uuid::from_u128((2 << 64) | number),
        };
        tokio::time::timeout(LONG, node.raft().client_write(command))
            .await
            .expect("the state machine is not held up")
            .unwrap();
    }

    /// The only voter of a group, with one topic and a directory for two backups.
    async fn leader(disk: Arc<Held>, meta: &Path, backups: &Path) -> Arc<OpenraftConsensus> {
        let env = Env {
            storage: disk,
            ..Env::real()
        };
        let MetaNode { consensus, .. } = start_meta_node(
            &env,
            meta,
            Uuid::from_u128(7),
            1,
            PeerDirectory::new(),
            None,
            MetaNodeTimers::default(),
        )
        .await
        .unwrap();
        AdminHandler::init(consensus.as_ref(), vec![1])
            .await
            .unwrap();
        consensus
            .raft()
            .wait(Some(LONG))
            .metrics(|m| m.current_leader == Some(1), "the only voter leads")
            .await
            .unwrap();
        create_topic(&consensus, 1).await;
        consensus.set_backup_dir(BackupDir {
            path: backups.to_owned(),
            max_files: 2,
        });
        consensus
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn writes_go_on_during_a_backup_and_a_second_one_waits_for_nothing() {
        let (meta, backups) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (disk, begins, go) = held(of_a_backup);
        let consensus = leader(disk, meta.path(), backups.path()).await;

        let asked = Arc::clone(&consensus);
        let first = tokio::spawn(async move { asked.backup().await });
        is_begun(begins).await;
        // The state was taken, and its file is not written yet.
        create_topic(&consensus, 2).await;
        // The Raft library takes a snapshot of its own meanwhile.
        consensus.raft().trigger().snapshot().await.unwrap();
        consensus
            .raft()
            .wait(Some(LONG))
            .metrics(|m| m.snapshot.is_some(), "a snapshot beside a backup")
            .await
            .unwrap();
        let second = tokio::time::timeout(LONG, consensus.backup()).await;
        match second.expect("it does not wait for the first one") {
            Err(TransportError::Refused(why)) => {
                assert!(why.contains("another backup"), "{why}");
            }
            other => panic!("{other:?}"),
        }
        drop(go);

        let first = first.await.unwrap().unwrap();
        let held = read_backup(&Env::real(), Path::new(&first.path)).unwrap();
        assert_eq!(held.last_index, first.last_index);
        assert_eq!(held.summary.ranges, 1, "what came later is not in it");
        assert!(Some(first.last_index) < consensus.observe().last_applied_index);

        let next = consensus.backup().await.unwrap();
        assert_eq!((next.ranges, next.held), (2, 2));
        consensus.raft().shutdown().await.unwrap();
    }

    /// A snapshot that the Raft library has begun does not hold up a backup, and
    /// each is of its own state.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_backup_is_taken_while_the_raft_library_writes_a_snapshot() {
        let (meta, backups) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (disk, begins, go) = held(of_a_snapshot);
        let consensus = leader(disk, meta.path(), backups.path()).await;

        consensus.raft().trigger().snapshot().await.unwrap();
        is_begun(begins).await;
        create_topic(&consensus, 2).await;
        let taken = tokio::time::timeout(LONG, consensus.backup()).await;
        let taken = taken.expect("it does not wait for the snapshot").unwrap();
        assert_eq!(taken.ranges, 2);
        let snapshot = || consensus.raft().metrics().borrow().snapshot;
        assert_eq!(snapshot(), None, "the snapshot was held all the time");
        drop(go);
        consensus
            .raft()
            .wait(Some(LONG))
            .metrics(|m| m.snapshot.is_some(), "the snapshot is written")
            .await
            .unwrap();
        // In the library's count, which begins at 0.
        let ends = snapshot().unwrap().index + 1;
        assert!(ends < taken.last_index, "{ends}");
        let held = read_backup(&Env::real(), Path::new(&taken.path)).unwrap();
        assert_eq!(held.last_index, taken.last_index);
        consensus.raft().shutdown().await.unwrap();
    }

    /// When the last step fails, the backup has its name. Whoever asked is told
    /// so, and where it is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_error_after_the_backup_has_its_name_says_that_it_may_be_there() {
        let (meta, backups) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (disk, _begins, go) = held(of_a_backup);
        drop(go);
        let consensus = leader(Arc::clone(&disk), meta.path(), backups.path()).await;
        disk.fails_to_sync.store(true, Ordering::SeqCst);
        let error = consensus.backup().await.unwrap_err().to_string();
        let there = Env::real().storage.read_dir(backups.path()).unwrap();
        let named = there
            .iter()
            .map(|entry| entry.path.display().to_string())
            .find(|path| path.ends_with(".vmsnap"))
            .unwrap();
        assert!(error.contains(&named), "{error}");
        assert!(error.contains("may be there all the same"), "{error}");
        read_backup(&Env::real(), Path::new(&named)).unwrap();
        consensus.raft().shutdown().await.unwrap();
    }
}
