//! Injectable storage, clock, and randomness seam.
//!
//! Every durable byte the crate writes flows through these object-safe traits
//! so the same code paths can run against the real filesystem or the
//! deterministic in-memory simulator in [`crate::sim`]. The real
//! implementations wrap `std::fs` without changing any on-disk byte.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use uuid::Uuid;

/// How a storage file is opened. Covers exactly the `OpenOptions`
/// combinations the crate uses today.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenMode {
    /// Read-only; the file must exist.
    Read,
    /// Read and write; the file must exist.
    ReadWrite,
    /// Read and write; fail if the file already exists.
    CreateNew,
    /// [`OpenMode::CreateNew`], and only the owner can read the file (mode 0600
    /// on Unix).
    CreateNewPrivate,
    /// Read and write; create the file if it is missing, never truncate.
    CreateAppend,
}

/// An open file handle whose data durability is explicit.
#[allow(clippy::len_without_is_empty)]
pub trait StorageFile: Read + Write + Seek + Send {
    /// Make previously written data durable, as `File::sync_data` does.
    fn sync_data(&mut self) -> io::Result<()>;
    fn set_len(&mut self, len: u64) -> io::Result<()>;
    fn len(&self) -> io::Result<u64>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirEntryInfo {
    pub path: PathBuf,
    pub is_regular_file: bool,
}

pub trait Storage: Send + Sync {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>>;
    fn read(&self, path: &Path) -> io::Result<Vec<u8>>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn remove_file(&self, path: &Path) -> io::Result<()>;
    fn exists(&self, path: &Path) -> io::Result<bool>;
    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>>;
    /// Make directory entries (creates, renames, removals) durable.
    fn sync_dir(&self, path: &Path) -> io::Result<()>;
}

pub trait Clock: Send + Sync {
    fn now_millis(&self) -> i64;
}

pub trait Rng: Send + Sync {
    fn next_u128(&self) -> u128;
}

#[derive(Clone)]
pub struct Env {
    pub storage: Arc<dyn Storage>,
    pub clock: Arc<dyn Clock>,
    pub rng: Arc<dyn Rng>,
}

impl Env {
    pub fn real() -> Self {
        Self {
            storage: Arc::new(RealStorage),
            clock: Arc::new(RealClock),
            rng: Arc::new(RealRng),
        }
    }

    /// The same files, through a storage that refuses every change to them.
    pub fn read_only(&self) -> Self {
        Self {
            storage: Arc::new(ReadOnlyStorage(self.storage.clone())),
            ..self.clone()
        }
    }
}

/// A storage for a tool that must not change what it looks at. Whatever would
/// write, create, rename, remove or sync is refused before the storage behind
/// it is asked, and a file is only ever opened for reading.
struct ReadOnlyStorage(Arc<dyn Storage>);

struct ReadOnlyFile(Box<dyn StorageFile>);

fn read_only<T>() -> io::Result<T> {
    Err(io::Error::new(
        io::ErrorKind::PermissionDenied,
        "this program only reads here",
    ))
}

impl Storage for ReadOnlyStorage {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
        match mode {
            OpenMode::Read => Ok(Box::new(ReadOnlyFile(self.0.open(path, mode)?))),
            OpenMode::ReadWrite
            | OpenMode::CreateNew
            | OpenMode::CreateNewPrivate
            | OpenMode::CreateAppend => read_only(),
        }
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.0.read(path)
    }

    fn rename(&self, _from: &Path, _to: &Path) -> io::Result<()> {
        read_only()
    }

    fn remove_file(&self, _path: &Path) -> io::Result<()> {
        read_only()
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.0.exists(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
        self.0.read_dir(path)
    }

    fn sync_dir(&self, _path: &Path) -> io::Result<()> {
        read_only()
    }
}

impl Read for ReadOnlyFile {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.0.read(buffer)
    }
}

impl Write for ReadOnlyFile {
    fn write(&mut self, _buffer: &[u8]) -> io::Result<usize> {
        read_only()
    }

    fn flush(&mut self) -> io::Result<()> {
        read_only()
    }
}

impl Seek for ReadOnlyFile {
    fn seek(&mut self, position: io::SeekFrom) -> io::Result<u64> {
        self.0.seek(position)
    }
}

impl StorageFile for ReadOnlyFile {
    fn sync_data(&mut self) -> io::Result<()> {
        read_only()
    }

    fn set_len(&mut self, _len: u64) -> io::Result<()> {
        read_only()
    }

    fn len(&self) -> io::Result<u64> {
        self.0.len()
    }
}

pub struct RealStorage;

struct RealStorageFile(File);

impl Read for RealStorageFile {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.0.read(buffer)
    }
}

impl Write for RealStorageFile {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.0.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

impl Seek for RealStorageFile {
    fn seek(&mut self, position: io::SeekFrom) -> io::Result<u64> {
        self.0.seek(position)
    }
}

impl StorageFile for RealStorageFile {
    fn sync_data(&mut self) -> io::Result<()> {
        self.0.sync_data()
    }

    fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.0.set_len(len)
    }

    fn len(&self) -> io::Result<u64> {
        self.0.metadata().map(|metadata| metadata.len())
    }
}

impl Storage for RealStorage {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
        let mut options = OpenOptions::new();
        match mode {
            OpenMode::Read => options.read(true),
            OpenMode::ReadWrite => options.read(true).write(true),
            OpenMode::CreateNew => options.read(true).write(true).create_new(true),
            OpenMode::CreateNewPrivate => {
                // From the first moment: a mode set after the create leaves a
                // time in which others can open the file.
                #[cfg(unix)]
                std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
                options.read(true).write(true).create_new(true)
            }
            OpenMode::CreateAppend => options.read(true).write(true).create(true).truncate(false),
        };
        Ok(Box::new(RealStorageFile(options.open(path)?)))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        std::fs::read(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        std::fs::rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        std::fs::remove_file(path)
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        // Not `Path::exists`, which reports every error as "no such file".
        path.try_exists()
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
        let mut entries = Vec::new();
        for entry in std::fs::read_dir(path)? {
            let entry = entry?;
            entries.push(DirEntryInfo {
                path: entry.path(),
                is_regular_file: entry.file_type()?.is_file(),
            });
        }
        Ok(entries)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        File::open(path)?.sync_all()
    }
}

pub struct RealClock;

impl Clock for RealClock {
    fn now_millis(&self) -> i64 {
        use std::time::{SystemTime, UNIX_EPOCH};
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(elapsed) => i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX),
            Err(before) => -i64::try_from(before.duration().as_millis()).unwrap_or(i64::MAX),
        }
    }
}

/// Backs atomic-write temp names, which must keep the exact
/// `.{name}.{uuid}.tmp` shape that startup classification pattern-matches.
pub struct RealRng;

impl Rng for RealRng {
    fn next_u128(&self) -> u128 {
        Uuid::new_v4().as_u128()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A caller that asks whether a file is there decides something with the
    /// answer, so "could not look" must not read as "not there" (#727).
    #[test]
    fn a_file_that_cannot_be_looked_up_is_not_reported_as_absent() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        assert!(!RealStorage.exists(&file).unwrap());
        std::fs::write(&file, b"").unwrap();
        assert!(RealStorage.exists(&file).unwrap());
        #[cfg(unix)]
        {
            let looping = dir.path().join("loop");
            std::os::unix::fs::symlink(&looping, &looping).unwrap();
            assert!(RealStorage.exists(&looping).is_err());
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_private_file_is_new_and_only_its_owner_reads_it() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        let mut opened = RealStorage.open(&file, OpenMode::CreateNewPrivate).unwrap();
        opened.write_all(b"a").unwrap();
        let mode = std::fs::metadata(&file).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        let again = RealStorage.open(&file, OpenMode::CreateNewPrivate);
        assert_eq!(
            again.err().map(|error| error.kind()),
            Some(io::ErrorKind::AlreadyExists)
        );
        assert_eq!(std::fs::read(&file).unwrap(), b"a");
    }
}
