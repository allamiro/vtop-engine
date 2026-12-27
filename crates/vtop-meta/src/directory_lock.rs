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
//! holds it, a killed one too. The file stays, and says nothing by itself.

use std::fs::{File, OpenOptions, TryLockError};
use std::io::{ErrorKind, Write as _};
use std::path::Path;
use std::time::Duration;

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
    use uuid::Uuid;
    use vtop_log::env::Env;

    async fn start(dir: &Path) -> Result<MetaNode, String> {
        start_meta_node(
            &Env::real(),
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
