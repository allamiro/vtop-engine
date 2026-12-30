//! One process on a metadata directory (#727).
//!
//! Opening a store writes to it: a torn tail is cut, and the last chunk of the
//! log is written again. A second process that is started on the directory by
//! mistake would do that under the running node, before it finds its ports
//! taken, and could take back an entry that node has acknowledged.
//!
//! The lock is the kernel's, on an open file, so it ends with the process that
//! holds it, a killed one too. The file stays, and nothing reads what is in it.
//! The time of its last change is when a node started here last ([`mark_start`]).

use std::fs::{File, OpenOptions, TryLockError};
use std::io::Write as _;
use std::path::Path;
use std::time::{Duration, SystemTime};

pub(super) const FILE_NAME: &str = "meta.lock";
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

/// [`take`] for a node that starts, and note the start.
///
/// One that goes on without the lock notes it too: the lock can work again when
/// a command looks at the directory.
pub(super) async fn take_and_mark(data_dir: &Path) -> Result<Option<File>, String> {
    take_and_mark_by(data_dir, File::try_lock).await
}

async fn take_and_mark_by(
    data_dir: &Path,
    try_lock: fn(&File) -> Result<(), TryLockError>,
) -> Result<Option<File>, String> {
    let lock = take_by(data_dir, try_lock).await?;
    match &lock {
        Some(lock) => mark_start(lock),
        None => match open(&data_dir.join(FILE_NAME)) {
            Ok(file) => mark_start(&file),
            Err(error) => say_not_noted(&error),
        },
    }
    Ok(lock)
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

/// Note in the lock file that a node starts here, before it does anything.
///
/// A node can tell others that it has an entry and write nothing new, so its
/// other files do not always show that it ran. `vtopctl meta raise-term` has to
/// know: what was compared before is void then. It is on the disk when this
/// returns.
pub(super) fn mark_start(lock: &File) {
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
        "warning: cannot note this start in {FILE_NAME}: {error}. If files for `vtopctl meta \
         compare-voters` were written before, write them again"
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
pub(super) fn last_start(data_dir: &Path) -> std::io::Result<u64> {
    changed_ns(&data_dir.join(FILE_NAME))
}

/// When a file was written last, in nanoseconds since 1970.
pub(super) fn changed_ns(path: &Path) -> std::io::Result<u64> {
    let changed = std::fs::metadata(path)?.modified()?;
    let since = changed
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(std::io::Error::other)?;
    u64::try_from(since.as_nanos()).map_err(std::io::Error::other)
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

    /// Every start leaves a mark, and a lock alone leaves none.
    #[tokio::test(start_paused = true)]
    async fn a_start_is_noted_and_a_lock_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        drop(take(dir).await.unwrap().expect("a lock"));
        // A time that no start has.
        let file = OpenOptions::new().write(true).open(dir.join(FILE_NAME));
        let long_ago = SystemTime::UNIX_EPOCH + Duration::from_secs(7);
        file.unwrap().set_modified(long_ago).unwrap();
        drop(take(dir).await.unwrap().expect("a lock"));
        assert_eq!(last_start(dir).unwrap(), 7_000_000_000);

        start(dir).await.map(drop).unwrap();
        let first = last_start(dir).unwrap();
        assert!(first > 7_000_000_000);
        assert_eq!(std::fs::read(dir.join(FILE_NAME)).unwrap(), b"");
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
        let path = dir.join(FILE_NAME);
        let long_ago = SystemTime::UNIX_EPOCH + Duration::from_secs(7);
        // Empty, and with the byte of a start that was killed.
        for left in ["", "\n"] {
            std::fs::write(&path, left).unwrap();
            let lock = take(dir).await.unwrap().expect("a lock");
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
        let file = File::create(dir.join(FILE_NAME)).unwrap();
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
        std::fs::write(dir.join(FILE_NAME), "\n").unwrap();
        let running = take(dir).await.unwrap().expect("a lock");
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
