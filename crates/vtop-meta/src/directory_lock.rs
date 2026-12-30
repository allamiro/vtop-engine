//! One process on a directory (#727): on that of a metadata node, and on that of
//! a range.
//!
//! Opening a metadata store writes to it: a torn tail is cut, and the last chunk
//! of the log is written again. A second process that is started on the directory
//! by mistake would do that under the running node, before it finds its ports
//! taken, and could take back an entry that node has acknowledged.
//!
//! The log of a range keeps its end in memory. If a process was paused, its
//! successor runs on the same directory, and the first goes on, it can still write
//! what it had begun or what was queued. Both take the same offset then, and a
//! restart keeps the record that comes first in the file. That need not be the one
//! that was acknowledged.
//!
//! The lock is the kernel's, on an open file, so it ends with the process that
//! holds it, a killed one too. The file stays, and nothing reads what is in it.
//! The time of its last change is when a metadata node started here last.

use std::fs::{File, OpenOptions, TryLockError};
use std::io::{ErrorKind, Write as _};
use std::path::Path;
use std::time::{Duration, SystemTime};

/// A kind of directory that belongs to one process: its lock file, and what the
/// lines about it say.
pub struct Owned {
    pub file_name: &'static str,
    directory: &'static str,
    holder: &'static str,
    goes_on: &'static str,
}

/// The directory of a metadata node.
pub const METADATA: Owned = Owned {
    file_name: "meta.lock",
    directory: "metadata directory",
    holder: "this node already runs",
    goes_on: "The metadata node",
};

/// The directory of a range: a data node's, or one that a command writes to. Its
/// lock has a name of its own, so that a co-located node can have both on one
/// directory.
pub const RANGE: Owned = Owned {
    file_name: "data.lock",
    directory: "data directory",
    holder: "a data node runs on it already, or was paused and has not ended, or vtopctl works \
             on it",
    goes_on: "This process",
};

/// How long a start waits for a process that is still ending.
const PATIENCE: Duration = Duration::from_secs(10);
const PAUSE: Duration = Duration::from_millis(100);

impl Owned {
    /// Lock `data_dir` for as long as the returned file is open.
    ///
    /// `None` if nothing can be locked there: a filesystem without locks, or no
    /// room for the file. A node that would run otherwise is not stopped by that.
    /// It says so and goes on.
    pub async fn take(&self, data_dir: &Path) -> Result<Option<File>, String> {
        take_by(self, data_dir, File::try_lock).await
    }
}

/// Lock the directory of a metadata node that starts, and note the start.
///
/// One that goes on without the lock notes it too: the lock can work again when
/// a command looks at the directory.
pub(crate) async fn take_and_mark(data_dir: &Path) -> Result<Option<File>, String> {
    take_and_mark_by(data_dir, File::try_lock).await
}

async fn take_and_mark_by(
    data_dir: &Path,
    try_lock: fn(&File) -> Result<(), TryLockError>,
) -> Result<Option<File>, String> {
    let lock = take_by(&METADATA, data_dir, try_lock).await?;
    match &lock {
        Some(lock) => mark_start(lock),
        None => match open(&data_dir.join(METADATA.file_name)) {
            Ok(file) => mark_start(&file),
            Err(error) => say_not_noted(&error),
        },
    }
    Ok(lock)
}

async fn take_by(
    owned: &Owned,
    data_dir: &Path,
    try_lock: fn(&File) -> Result<(), TryLockError>,
) -> Result<Option<File>, String> {
    let path = data_dir.join(owned.file_name);
    let file = match open(&path) {
        Ok(file) => file,
        Err(error) => return Ok(go_on_without(owned, &path, &error)),
    };
    let since = tokio::time::Instant::now();
    let mut said = false;
    loop {
        match try_lock(&file) {
            Ok(()) => {
                if said {
                    let waited = since.elapsed().as_millis();
                    say(&format!("{} is free after {waited} ms", path.display()));
                }
                return Ok(Some(file));
            }
            Err(TryLockError::Error(error))
                if error.kind() == ErrorKind::Interrupted && since.elapsed() < PATIENCE =>
            {
                tokio::time::sleep(PAUSE).await;
                continue;
            }
            Err(TryLockError::Error(error)) => return Ok(go_on_without(owned, &path, &error)),
            Err(TryLockError::WouldBlock) => {}
        }
        if since.elapsed() >= PATIENCE {
            return Err(format!(
                "another process holds {}, so the {} {} is in use. Most likely {}. This process \
                 changed nothing there. Start no second one: look for the first, and stop it if \
                 it should not run",
                path.display(),
                owned.directory,
                data_dir.display(),
                owned.holder
            ));
        }
        if !said {
            said = true;
            say(&format!(
                "another process holds {}; waiting up to {} s for it to end",
                path.display(),
                PATIENCE.as_secs()
            ));
        }
        tokio::time::sleep(PAUSE).await;
    }
}

/// Note in the lock file that a node starts here, before it does anything.
///
/// A node can tell others that it has an entry and write nothing new, so its
/// other files do not always show that it ran. `vtopctl meta raise-term` has to
/// know: what was compared before is void then. It is on the disk when this
/// returns.
pub(crate) fn mark_start(lock: &File) {
    mark_by(lock, |lock| lock.set_modified(SystemTime::now()));
}

/// Whether the start is noted. If not, the node says so and starts all the same.
fn mark_by(lock: &File, set_time: fn(&File) -> std::io::Result<()>) -> bool {
    let marked = set_time(lock)
        .or_else(|_| write_and_cut(lock))
        .and_then(|()| lock.sync_all());
    if let Err(error) = &marked {
        say_not_noted(error);
    }
    marked.is_ok()
}

fn say_not_noted(error: &std::io::Error) {
    say(&format!(
        "warning: cannot note this start in {}: {error}. If files for `vtopctl meta \
         compare-voters` were written before, write them again",
        METADATA.file_name
    ));
}

/// A write sets the time too, for a process that may write to the file and does
/// not own it. The byte that is left by a kill in between is in nobody's way.
fn write_and_cut(mut lock: &File) -> std::io::Result<()> {
    lock.write_all(b"\n")?;
    let _ = lock.set_len(0);
    Ok(())
}

/// When a node started on `data_dir` last, in nanoseconds since 1970.
pub(crate) fn last_start(data_dir: &Path) -> std::io::Result<u64> {
    changed_ns(&data_dir.join(METADATA.file_name))
}

/// When a file was written last, in nanoseconds since 1970.
pub(crate) fn changed_ns(path: &Path) -> std::io::Result<u64> {
    let changed = std::fs::metadata(path)?.modified()?;
    let since = changed.duration_since(SystemTime::UNIX_EPOCH).ok();
    since
        .and_then(|since| u64::try_from(since.as_nanos()).ok())
        .ok_or_else(|| std::io::Error::other("the time of the file is not between 1970 and 2554"))
}

/// A file that is there and may only be read, on a read-only mount or of
/// another user, can be locked all the same.
fn open(path: &Path) -> std::io::Result<File> {
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)
        .or_else(|error| File::open(path).map_err(|_| error))
}

fn go_on_without(owned: &Owned, path: &Path, error: &std::io::Error) -> Option<File> {
    say(&format!(
        "warning: cannot lock {}: {error}. {} goes on without the lock, and nothing stops a \
         second process on this directory: make sure that none is started",
        path.display(),
        owned.goes_on
    ));
    None
}

/// One line on stderr. A line that cannot be written does not stop the start.
fn say(line: &str) {
    let _ = writeln!(std::io::stderr(), "{line}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::{start_meta_node, MetaNode, MetaNodeTimers, PeerDirectory};
    use std::sync::{Arc, Mutex};
    use uuid::Uuid;
    use vtop_log::env::{DirEntryInfo, Env, OpenMode, Storage, StorageFile};

    async fn start(dir: &Path) -> Result<MetaNode, String> {
        start_on(&Env::real(), dir).await
    }

    async fn start_on(env: &Env, dir: &Path) -> Result<MetaNode, String> {
        start_meta_node(
            env,
            dir,
            Uuid::from_u128(0x727),
            1,
            PeerDirectory::new(),
            None,
            MetaNodeTimers::default(),
        )
        .await
    }

    fn files(dir: &Path) -> Vec<std::ffi::OsString> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect()
    }

    /// Every start leaves a mark, and a lock alone leaves none.
    #[tokio::test(start_paused = true)]
    async fn a_start_is_noted_and_a_lock_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        drop(METADATA.take(dir).await.unwrap().expect("a lock"));
        // A time that no start has.
        let file = OpenOptions::new()
            .write(true)
            .open(dir.join(METADATA.file_name));
        let long_ago = SystemTime::UNIX_EPOCH + Duration::from_secs(7);
        file.unwrap().set_modified(long_ago).unwrap();
        drop(METADATA.take(dir).await.unwrap().expect("a lock"));
        assert_eq!(last_start(dir).unwrap(), 7_000_000_000);

        start(dir).await.map(drop).unwrap();
        let first = last_start(dir).unwrap();
        assert!(first > 7_000_000_000);
        assert_eq!(std::fs::read(dir.join(METADATA.file_name)).unwrap(), b"");
    }

    /// Only the owner of a file may set its time. Another user that may write to it
    /// leaves a mark all the same.
    #[tokio::test]
    async fn a_start_is_noted_if_the_time_cannot_be_set() {
        fn not_the_owner(_: &File) -> std::io::Result<()> {
            Err(std::io::ErrorKind::PermissionDenied.into())
        }
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        let path = dir.join(METADATA.file_name);
        let long_ago = SystemTime::UNIX_EPOCH + Duration::from_secs(7);
        // Empty, and with the byte of a start that was killed.
        for left in ["", "\n"] {
            std::fs::write(&path, left).unwrap();
            let lock = METADATA.take(dir).await.unwrap().expect("a lock");
            lock.set_modified(long_ago).unwrap();
            assert!(mark_by(&lock, not_the_owner));
            assert!(last_start(dir).unwrap() > 7_000_000_000);
            assert_eq!(std::fs::read(&path).unwrap(), b"");
        }

        // Nothing can be written either, as on a full disk. It says so.
        let lock = File::open(&path).unwrap();
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(long_ago)
            .unwrap();
        assert!(!mark_by(&lock, not_the_owner));
        assert_eq!(last_start(dir).unwrap(), 7_000_000_000);
    }

    /// The lock can fail for a while only. A command that gets it later has to see
    /// that the node ran.
    #[tokio::test]
    async fn a_start_without_the_lock_is_noted() {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        let file = File::create(dir.join(METADATA.file_name)).unwrap();
        let long_ago = SystemTime::UNIX_EPOCH + Duration::from_secs(7);
        file.set_modified(long_ago).unwrap();
        let locked = take_and_mark_by(dir, |_| {
            Err(TryLockError::Error(std::io::ErrorKind::Unsupported.into()))
        })
        .await;
        assert!(locked.unwrap().is_none());
        assert!(last_start(dir).unwrap() > 7_000_000_000);
    }

    /// A start that was killed while it noted itself left a byte in the file.
    #[tokio::test(start_paused = true)]
    async fn a_byte_in_the_file_is_in_nobodys_way() {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        std::fs::write(dir.join(METADATA.file_name), "\n").unwrap();
        let running = METADATA.take(dir).await.unwrap().expect("a lock");
        assert!(start(dir).await.is_err(), "the lock holds");
        drop(running);
        start(dir).await.map(drop).unwrap();
    }

    /// The start of a node on a directory another process holds is refused,
    /// and before it opens anything: an open creates the store's files.
    #[tokio::test(start_paused = true)]
    async fn a_node_does_not_open_a_directory_another_process_holds() {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        let running = METADATA.take(dir).await.unwrap().expect("a lock");

        let refused = start(dir).await.err().expect("a second node started");
        assert!(refused.contains("another process"), "{refused}");
        assert!(
            refused.contains(&format!("directory {} is", dir.display())),
            "{refused}"
        );
        assert_eq!(files(dir), [METADATA.file_name]);

        drop(running);
        start(dir).await.map(drop).unwrap();
        assert!(files(dir).len() > 1, "precondition: an open writes");
    }

    /// A supervisor starts the next process while the last one is ending.
    #[tokio::test(start_paused = true)]
    async fn a_start_waits_for_a_process_that_is_still_ending() {
        let dir = tempfile::tempdir().unwrap();
        let ending = METADATA.take(dir.path()).await.unwrap().expect("a lock");
        tokio::spawn(async move {
            tokio::time::sleep(PATIENCE / 2).await;
            drop(ending);
        });
        start(dir.path()).await.map(drop).unwrap();
    }

    /// A disk that looks at each delete whether the start is noted already.
    struct SeesDeletes {
        disk: Arc<dyn Storage>,
        noted: Mutex<Vec<bool>>,
    }

    impl Storage for SeesDeletes {
        fn open(&self, path: &Path, mode: OpenMode) -> std::io::Result<Box<dyn StorageFile>> {
            self.disk.open(path, mode)
        }
        fn read(&self, path: &Path) -> std::io::Result<Vec<u8>> {
            self.disk.read(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
            self.disk.rename(from, to)
        }
        fn remove_file(&self, path: &Path) -> std::io::Result<()> {
            let started = last_start(path.parent().unwrap())?;
            self.noted.lock().unwrap().push(started > 7_000_000_000);
            self.disk.remove_file(path)
        }
        fn exists(&self, path: &Path) -> std::io::Result<bool> {
            self.disk.exists(path)
        }
        fn read_dir(&self, path: &Path) -> std::io::Result<Vec<DirEntryInfo>> {
            self.disk.read_dir(path)
        }
        fn sync_dir(&self, path: &Path) -> std::io::Result<()> {
            self.disk.sync_dir(path)
        }
    }

    /// The first change a start makes is to note itself. One that is killed after
    /// it deleted something is noted too.
    #[tokio::test]
    async fn a_start_is_noted_before_it_deletes_anything() {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        let long_ago = SystemTime::UNIX_EPOCH + Duration::from_secs(7);
        let lock = File::create(dir.join(METADATA.file_name)).unwrap();
        lock.set_modified(long_ago).unwrap();
        let left = ".snapshot-build.0d6c1f3e-5a4b-4c2d-8e9f-001122334455.tmp";
        std::fs::write(dir.join(left), "half a snapshot").unwrap();
        let real = Env::real();
        let disk = Arc::new(SeesDeletes {
            disk: Arc::clone(&real.storage),
            noted: Mutex::default(),
        });
        let env = Env {
            storage: disk.clone(),
            ..real
        };
        start_on(&env, dir).await.map(drop).unwrap();
        let noted = disk.noted.lock().unwrap().clone();
        assert!(
            !noted.is_empty() && noted.iter().all(|noted| *noted),
            "{noted:?}"
        );
    }

    /// What a killed process left of its snapshots goes at the next start, and
    /// nothing else does. Without the lock all of it stays: another process may
    /// be writing one of them.
    #[tokio::test]
    async fn a_start_deletes_unfinished_snapshots_only_under_the_lock() {
        let id = "0d6c1f3e-5a4b-4c2d-8e9f-001122334455";
        let snapshot = "snapshot-00000000000000000007-00000000000000000001.vmsnap";
        let left = [
            format!(".snapshot-build.{id}.tmp"),
            format!(".{snapshot}.{id}.tmp"),
        ];
        let others = [
            format!(".meta.applied.{id}.tmp"),
            ".snapshot-build.7E57ABCD-5A4B-4C2D-8E9F-001122334455.tmp".to_owned(),
            format!(".snapshot-build.{id}.tmp.old"),
            format!("snapshot-build.{id}.tmp"),
            ".snapshot-build.tmp".to_owned(),
            ".snapshot-7-1.vmsnap.tmp".to_owned(),
        ];
        for locked in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let dir = dir.path();
            if !locked {
                // The file cannot be made or opened, so the node goes on
                // without a lock.
                std::os::unix::fs::symlink(dir.join("gone/lock"), dir.join(METADATA.file_name))
                    .unwrap();
            }
            for name in left.iter().chain(&others) {
                std::fs::write(dir.join(name), "half a snapshot").unwrap();
            }
            let node = start(dir).await.unwrap();
            for name in &left {
                assert_eq!(dir.join(name).exists(), !locked, "{name}, {locked}");
            }
            for name in &others {
                assert!(dir.join(name).exists(), "{name}, {locked}");
            }
            drop(node);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_lock_call_that_was_interrupted_is_made_again() {
        use std::sync::atomic::{AtomicBool, Ordering};
        static CALLED: AtomicBool = AtomicBool::new(false);
        let dir = tempfile::tempdir().unwrap();
        let locked = take_by(&METADATA, dir.path(), |file| {
            if CALLED.swap(true, Ordering::Relaxed) {
                return file.try_lock();
            }
            Err(TryLockError::Error(ErrorKind::Interrupted.into()))
        })
        .await;
        assert!(locked.unwrap().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_filesystem_without_locks_does_not_stop_a_node() {
        let dir = tempfile::tempdir().unwrap();
        let locked = take_by(&METADATA, dir.path(), |_| {
            Err(TryLockError::Error(ErrorKind::Unsupported.into()))
        })
        .await;
        assert!(locked.unwrap().is_none());
    }
}
