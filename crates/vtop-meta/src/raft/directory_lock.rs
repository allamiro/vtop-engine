//! One process on a metadata directory (#727).
//!
//! Opening a store writes to it: a torn tail is cut, and the last chunk of the
//! log is written again. A second process that is started on the directory by
//! mistake would do that under the running node, before it finds its ports
//! taken, and could take back an entry that node has acknowledged.
//!
//! The lock is the kernel's, on an open file, so it ends with the process that
//! holds it, a killed one too. The file stays, and says nothing by itself.

use std::fs::{File, OpenOptions, TryLockError};
use std::io::Write as _;
use std::path::Path;
use std::time::Duration;

const FILE_NAME: &str = "meta.lock";
/// How long a start waits for a process that is still ending.
const PATIENCE: Duration = Duration::from_secs(10);
const PAUSE: Duration = Duration::from_millis(100);

/// Lock `data_dir` for as long as the returned file is open.
///
/// `None` if nothing can be locked there: a filesystem without locks, or no
/// room for the file. A voter that would run otherwise is not stopped by that.
/// It says so and goes on.
pub(super) async fn take(data_dir: &Path) -> Result<Option<File>, String> {
    take_by(data_dir, File::try_lock).await
}

async fn take_by(
    data_dir: &Path,
    try_lock: fn(&File) -> Result<(), TryLockError>,
) -> Result<Option<File>, String> {
    let path = data_dir.join(FILE_NAME);
    let file = match open(&path) {
        Ok(file) => file,
        Err(error) => return Ok(go_on_without(&path, &error)),
    };
    let until = tokio::time::Instant::now() + PATIENCE;
    let mut said = false;
    loop {
        match try_lock(&file) {
            Ok(()) => return Ok(Some(file)),
            Err(TryLockError::Error(error)) => return Ok(go_on_without(&path, &error)),
            Err(TryLockError::WouldBlock) => {}
        }
        if tokio::time::Instant::now() >= until {
            return Err(format!(
                "another process holds {}, so the metadata directory {} is in use. Most likely \
                 this node already runs. This process changed nothing there. Start no second one: \
                 look for the first, and stop it if it should not run",
                path.display(),
                data_dir.display()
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

fn go_on_without(path: &Path, error: &std::io::Error) -> Option<File> {
    say(&format!(
        "warning: cannot lock {}: {error}. The metadata node goes on without the lock, and nothing \
         stops a second process on this directory: make sure that none is started",
        path.display()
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
        let running = take(dir).await.unwrap().expect("a lock");

        let refused = start(dir).await.err().expect("a second node started");
        assert!(refused.contains("another process"), "{refused}");
        assert!(
            refused.contains(&format!("directory {} is", dir.display())),
            "{refused}"
        );
        assert_eq!(files(dir), [FILE_NAME]);

        drop(running);
        start(dir).await.map(drop).unwrap();
        assert!(files(dir).len() > 1, "precondition: an open writes");
    }

    /// A supervisor starts the next process while the last one is ending.
    #[tokio::test(start_paused = true)]
    async fn a_start_waits_for_a_process_that_is_still_ending() {
        let dir = tempfile::tempdir().unwrap();
        let ending = take(dir.path()).await.unwrap().expect("a lock");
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
                std::os::unix::fs::symlink(dir.join("gone/lock"), dir.join(FILE_NAME)).unwrap();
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
    async fn a_filesystem_without_locks_does_not_stop_a_node() {
        let dir = tempfile::tempdir().unwrap();
        let locked = take_by(dir.path(), |_| {
            Err(TryLockError::Error(std::io::ErrorKind::Unsupported.into()))
        })
        .await;
        assert!(locked.unwrap().is_none());
    }
}
