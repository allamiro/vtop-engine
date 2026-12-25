//! Which of the files a pattern matches the engine wrote itself.
//!
//! With its archive on a local disk below a watched directory, the engine read
//! its own objects and manifests as sources. Each one it archived wrote more
//! of them, so it never stopped before the disk was full, and with
//! `delete_after_commit` it deleted its own archive.
//!
//! A file is the engine's own by its place and its name together. An
//! application's file that lies in one of these places is still a source.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use vtop_core::work_dir::is_vtop_artifact;

/// Where the engine writes on this host. Empty (the default), no file is its
/// own.
#[derive(Debug, Clone, Default)]
pub struct OwnFiles {
    archive: Option<PathBuf>,
    work_dir: Option<PathBuf>,
    ledger: Option<PathBuf>,
}

impl OwnFiles {
    /// `archive` is the directory of the local archive (one bucket, or the
    /// root of all), `ledger` the SQLite file.
    pub fn new(archive: Option<PathBuf>, work_dir: PathBuf, ledger: Option<PathBuf>) -> Self {
        Self {
            archive,
            work_dir: Some(work_dir),
            ledger,
        }
    }

    /// For one listing.
    pub(crate) fn look(&self) -> Look {
        let resolved = |place: &Option<PathBuf>| place.as_ref()?.canonicalize().ok();
        let mut ledger = Vec::new();
        if let Some(file) = &self.ledger {
            // SQLite resolves a link to the database before it names the files
            // beside it. The lock is beside the link.
            let as_named = resolved_parent(file).zip(file.file_name());
            ledger.extend(as_named.map(|(dir, name)| dir.join(name)));
            ledger.extend(file.canonicalize());
        }
        Look {
            archive: resolved(&self.archive),
            work_dir: resolved(&self.work_dir),
            ledger,
            parents: HashMap::new(),
        }
    }
}

/// The directory `file` is in, with links resolved, or `None` if there is none.
fn resolved_parent(file: &Path) -> Option<PathBuf> {
    match file.parent() {
        Some(parent) if parent != Path::new("") => parent.canonicalize().ok(),
        _ => Path::new(".").canonicalize().ok(),
    }
}

/// The places with links resolved. One that is not there yet holds no file.
pub(crate) struct Look {
    archive: Option<PathBuf>,
    work_dir: Option<PathBuf>,
    ledger: Vec<PathBuf>,
    /// The directories of the files asked about, with links resolved.
    parents: HashMap<PathBuf, Option<PathBuf>>,
}

impl Look {
    /// The name decides first: most files need no look-up.
    pub(crate) fn is_own(&mut self, path: &Path) -> bool {
        let (Some(name), Some(parent)) = (path.file_name(), path.parent()) else {
            return false;
        };
        let in_archive = self.archive.is_some() && is_archived(name);
        let in_work_dir = self.work_dir.is_some() && is_staged(name);
        let of_ledger = |ledger: &&PathBuf| is_ledgers(name, ledger.file_name());
        if !(in_archive || in_work_dir || self.ledger.iter().any(|l| of_ledger(&l))) {
            return false;
        }
        let parent = self.parents.entry(parent.to_owned());
        let Some(parent) = parent.or_insert_with(|| resolved_parent(path)) else {
            return false;
        };
        let parent: &PathBuf = parent;
        let below_archive = |archive: &PathBuf| parent.starts_with(archive);
        (in_archive && self.archive.as_ref().is_some_and(below_archive))
            || (in_work_dir && self.work_dir.as_ref() == Some(parent))
            || self
                .ledger
                .iter()
                .filter(of_ledger)
                .any(|ledger| ledger.parent() == Some(parent.as_path()))
    }
}

/// An object, a manifest or a receipt, its checksum file, one of them half
/// written, or the marker file.
fn is_archived(name: &OsStr) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    if name.starts_with(".vtop-archive") {
        return true;
    }
    let name = without_staging(name);
    is_vtop_artifact(name.strip_suffix(".vtopck").unwrap_or(name))
}

/// `name` without the `.<pid>-<n>.partial` of a file that is being written.
fn without_staging(name: &str) -> &str {
    name.strip_suffix(".partial")
        .and_then(|name| name.rsplit_once('.'))
        .filter(|(_, ids)| ids.bytes().all(|b| b.is_ascii_digit() || b == b'-'))
        .map_or(name, |(name, _)| name)
}

/// What lies in the work directory itself: a batch on its way to the store,
/// the record of a multipart upload, or the lock.
fn is_staged(name: &OsStr) -> bool {
    name.to_str().is_some_and(|name| {
        is_vtop_artifact(name)
            || name.ends_with(".multipart.json")
            || name.ends_with(".multipart.json.tmp")
            || name == ".vtop.instance.lock"
    })
}

/// The ledger file, or one that SQLite or the engine keeps beside it.
fn is_ledgers(name: &OsStr, ledger: Option<&OsStr>) -> bool {
    let (Some(name), Some(ledger)) = (name.to_str(), ledger.and_then(OsStr::to_str)) else {
        return false;
    };
    name.strip_prefix(ledger)
        .is_some_and(|rest| ["", "-wal", "-shm", "-journal", ".vtop.lock"].contains(&rest))
}

#[cfg(test)]
mod tests {
    use super::*;

    const OBJECT: &str = "vtop-edge-a.log-0-9-i7-0123456789abcdef0123456789abcdef.jsonl.gz";

    /// Which of `files` are the engine's own, with the archive in
    /// `store/bkt`, the work directory `work` and the ledger `state/s.db`.
    /// `OBJECT` in a name stands for the name of an object.
    fn own<'a>(root: &Path, files: &[&'a str]) -> Vec<&'a str> {
        let at = |file: &str| root.join(file.replace("OBJECT", OBJECT));
        for file in files {
            std::fs::create_dir_all(at(file).parent().unwrap()).unwrap();
            std::fs::write(at(file), "x").unwrap();
        }
        let own = OwnFiles::new(
            Some(root.join("store/bkt")),
            root.join("work"),
            Some(root.join("state/s.db")),
        );
        let mut look = own.look();
        let mut found = files.to_vec();
        found.retain(|file| look.is_own(&at(file)));
        found
    }

    #[test]
    fn what_the_engine_writes_is_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let files = [
            "store/bkt/tenant=a/OBJECT",
            "store/bkt/tenant=a/OBJECT.vtopck",
            "store/bkt/tenant=a/OBJECT.41-7.partial",
            "store/bkt/tenant=a/OBJECT.vtopck.41-7.partial",
            "store/bkt/tenant=a/vtop-20261225T000000Z-a-0-9-01234567.manifest.json",
            "store/bkt/tenant=a/vtop-20261225T000000Z-a-0-9-01234567.receipt.json",
            "store/bkt/.vtop-archive",
            "store/bkt/.vtop-archive.41-7.partial",
            "work/vtop-20261225T000000Z-a-0-9-01234567.jsonl.gz",
            "work/0123456789abcdef0123456789abcdef.multipart.json",
            "work/.vtop.instance.lock",
            "state/s.db",
            "state/s.db-wal",
            "state/s.db-shm",
            "state/s.db-journal",
            "state/s.db.vtop.lock",
        ];
        assert_eq!(own(dir.path(), &files), files);
    }

    /// The same names elsewhere can be another engine's archive that this one
    /// is meant to read, and another name in one of its places is not a file
    /// it wrote.
    #[test]
    fn a_name_or_a_place_alone_does_not_make_a_file_the_engines() {
        let dir = tempfile::tempdir().unwrap();
        let files = [
            "other/tenant=a/OBJECT",
            "store/bkt2/OBJECT",
            "store/bkt/app.log",
            "store/bkt/vtop-notes.log",
            "store/bkt/s.db",
            "work/app.jsonl",
            "work/app/vtop-a.jsonl",
            "state/app.log",
            "state/s.db-old",
            "logs/s.db",
        ];
        assert!(own(dir.path(), &files).is_empty());
        let object = dir.path().join("store/bkt").join(OBJECT);
        std::fs::write(&object, "x").unwrap();
        let nothing_known = OwnFiles::default();
        assert!(!nothing_known.look().is_own(&object));
    }

    #[cfg(unix)]
    #[test]
    fn a_place_is_found_through_a_link_and_through_dots() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let object = root.join("disk/bkt").join(OBJECT);
        std::fs::create_dir_all(object.parent().unwrap()).unwrap();
        std::fs::write(&object, "x").unwrap();
        std::os::unix::fs::symlink(root.join("disk"), root.join("store")).unwrap();
        std::fs::write(root.join("disk/real.db"), "x").unwrap();
        std::os::unix::fs::symlink(root.join("disk/real.db"), root.join("s.db")).unwrap();
        let ledger = Some(root.join("s.db"));
        let own = OwnFiles::new(Some(root.join("store/bkt")), root.join("work"), ledger);
        for file in ["s.db", "s.db.vtop.lock", "disk/real.db", "disk/real.db-wal"] {
            assert!(own.look().is_own(&root.join(file)), "{file}");
        }
        assert!(own.look().is_own(&object));
        let dots = root.join("disk/../store/bkt").join(OBJECT);
        assert!(own.look().is_own(&dots));
    }
}
