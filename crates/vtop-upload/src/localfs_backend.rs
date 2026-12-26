//! Local-filesystem upload backend.
//!
//! Writes telemetry objects under a local directory tree
//! (`<root>/<bucket>/<key>`), with the engine-provided checksum stored in a
//! sidecar file (`<key>.vtopck`) as an inventory hint. Verification ignores the
//! sidecar and streams the stored body through the configured digest. Useful
//! for air-gapped / offline archival and for benchmarking the pipeline with
//! real disk I/O but no object-storage service. `s3://bucket/key` URIs are
//! mapped onto the local tree.
//!
//! A write is durable before it is reported done (the commit rule needs it:
//! verification reads the bytes back, and a page-cache read passes for an
//! object a power loss would then take). The staging file is synced, renamed
//! onto the key, and then the directory holding the key is synced, as is every
//! directory the write created and the parent each of those hangs from.
//!
//! The engine has a marker file ([`ARCHIVE_MARKER`]) put into a bucket's
//! directory before it first writes there, and nothing is written into one that
//! has lost it. The directory
//! is usually on a disk or share of its own. While that is not mounted, the
//! path is an empty directory on another disk, or absent, and a backend that
//! creates what is missing would archive there: the batches would be verified
//! and committed, and their objects hidden or gone once the disk is back.

use crate::base::{
    parse_s3_uri, read_bounded, verify_file_content, ObjectChecksum, ObjectHead, StoredManifest,
    StoredObject, UploadBackend, VerificationResult,
};
use async_trait::async_trait;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use vtop_core::errors::VtopError;

/// The two durability calls a write makes. They sit behind a trait so a test
/// can see that each write makes them, and in what order relative to the
/// rename; a power loss cannot be unit-tested, a missing call can.
pub(crate) trait DurabilitySync: Send + Sync {
    /// Flush the file's data and metadata to stable storage. The handle is
    /// the one the file was written through, so a file whose copied mode is
    /// read-only (a read-only source) is synced without reopening it.
    fn sync_file(&self, file: &std::fs::File, path: &Path) -> std::io::Result<()>;
    /// Flush a directory's entries (a create, a rename) to stable storage.
    fn sync_dir(&self, path: &Path) -> std::io::Result<()>;
}

/// The real calls: `fsync` the file, `fsync` the directory (a no-op where the
/// platform cannot open a directory, as on Windows).
struct OsSync;

impl DurabilitySync for OsSync {
    fn sync_file(&self, file: &std::fs::File, _path: &Path) -> std::io::Result<()> {
        file.sync_all()
    }

    fn sync_dir(&self, path: &Path) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            std::fs::File::open(path)?.sync_all()
        }
        #[cfg(not(unix))]
        {
            let _ = path;
            Ok(())
        }
    }
}

/// The file that says a bucket's directory is the archive, and not the empty
/// mount point of one that is not mounted.
pub const ARCHIVE_MARKER: &str = ".vtop-archive";

const MARKER_TEXT: &str = "This directory holds a VTOP archive. The engine writes here only while \
this file exists, so that it never writes into the empty mount point of a disk that is not \
mounted. Do not delete it.\n";

/// Whether a bucket's directory can be told from an empty mount point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Marker {
    Present,
    /// Never seen by this process: a new archive, one from before the marker,
    /// or a disk that is not mounted.
    Absent,
    /// The directory takes no marker (its owner is another user). Said once.
    NotPossible,
}

pub struct LocalFsBackend {
    /// The buckets this process has found marked (`true`), or could not mark.
    marked: Arc<Mutex<HashMap<String, bool>>>,
    root: PathBuf,
    sync: Arc<dyn DurabilitySync>,
    /// Directories this backend created whose own sync and whose parent's sync
    /// have not both succeeded yet. A directory that exists is not a directory
    /// that is durable: a sync that failed, or a concurrent writer still
    /// creating the tree, leaves it visible to the next put, which must finish
    /// the job rather than trust that it exists.
    unsynced_dirs: Arc<Mutex<HashSet<PathBuf>>>,
}

/// `create_dir_all`, then sync what it created: each new directory and the
/// parent that holds its entry. Without this a new bucket or partition
/// directory, and every object under it, can vanish after a power loss even
/// though the file inside was synced. A directory counts as done only once
/// both syncs succeeded (see `LocalFsBackend::unsynced_dirs`), so a retry after
/// a failed sync, or a put racing the writer that is creating the tree, syncs
/// the ancestors it finds already present.
fn create_dirs_durably(
    dir: &Path,
    sync: &dyn DurabilitySync,
    unsynced: &Mutex<HashSet<PathBuf>>,
) -> std::io::Result<()> {
    let mut todo = Vec::new();
    {
        let mut pending = unsynced.lock().unwrap_or_else(|p| p.into_inner());
        let mut at = Some(dir);
        while let Some(d) = at {
            if d.as_os_str().is_empty() {
                break;
            }
            if !d.exists() {
                pending.insert(d.to_path_buf());
            } else if !pending.contains(d) {
                break;
            }
            todo.push(d.to_path_buf());
            at = d.parent();
        }
    }
    std::fs::create_dir_all(dir)?;
    // Deepest first: a directory is synced before the entry that names it.
    for d in &todo {
        sync.sync_dir(d)?;
        // The parent of a relative top directory is the working directory
        // (`Path::parent` says "" for it), whose entry for `d` is the one
        // that makes a new relative root survive.
        if let Some(parent) = d.parent() {
            let parent = if parent.as_os_str().is_empty() {
                Path::new(".")
            } else {
                parent
            };
            sync.sync_dir(parent)?;
        }
        unsynced.lock().unwrap_or_else(|p| p.into_inner()).remove(d);
    }
    Ok(())
}

/// What `dir`, the directory of `bucket`, says of itself. An error when this
/// process has seen the marker there and it is gone, and when that cannot be
/// found out: in both cases nothing may be written.
fn marker_of(
    dir: &Path,
    bucket: &str,
    marked: &Mutex<HashMap<String, bool>>,
) -> Result<Marker, VtopError> {
    let mut marked = marked.lock().unwrap_or_else(|p| p.into_inner());
    match std::fs::symlink_metadata(dir.join(ARCHIVE_MARKER)) {
        Ok(_) => {
            marked.insert(bucket.to_owned(), true);
            Ok(Marker::Present)
        }
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            match marked.get(bucket) {
                Some(true) => Err(VtopError::Upload(format!(
                    "{} is not the archive this engine has been writing to: its marker file \
                     {ARCHIVE_MARKER} is gone. The disk or share is probably not mounted. Nothing \
                     is written there until it is back",
                    dir.display()
                ))),
                Some(false) => Ok(Marker::NotPossible),
                None => Ok(Marker::Absent),
            }
        }
        Err(e) => Err(VtopError::Upload(format!(
            "whether {} is the archive cannot be told: {e}",
            dir.join(ARCHIVE_MARKER).display()
        ))),
    }
}

/// Create `dir`, the directory of `bucket`, if it is absent, and mark it.
/// `false`: it could not be marked now, so nothing may be written there yet.
fn mark(
    dir: &Path,
    bucket: &str,
    sync: &dyn DurabilitySync,
    unsynced: &Mutex<HashSet<PathBuf>>,
    marked: &Mutex<HashMap<String, bool>>,
) -> bool {
    use std::io::{ErrorKind, Write};
    let path = dir.join(ARCHIVE_MARKER);
    // Written beside it and renamed: a marker that is seen is never taken away
    // again because its write failed, which would read as a disk that is gone.
    let staging = staging_beside(&path);
    let remember = |took| {
        let mut marked = marked.lock().unwrap_or_else(|p| p.into_inner());
        marked.insert(bucket.to_owned(), took);
    };
    let written = create_dirs_durably(dir, sync, unsynced).map(|()| {
        // New, or not at all: a link put there by another user would lead the
        // write to a file that is not in the archive.
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&staging)?;
        file.write_all(MARKER_TEXT.as_bytes())
            .and_then(|()| sync.sync_file(&file, &staging))
            .and_then(|()| std::fs::rename(&staging, &path))
            .inspect_err(|_| {
                let _ = std::fs::remove_file(&staging);
            })
            .and_then(|()| sync.sync_dir(dir))
    });
    match written {
        Ok(Ok(())) => {
            remember(true);
            true
        }
        // Another batch, or an engine that shares the archive, was first.
        Ok(Err(_)) if path.symlink_metadata().is_ok() => {
            remember(true);
            true
        }
        // It can be a passing state, so it is not remembered: the bucket is
        // looked at again before each upload.
        Ok(Err(e)) if e.kind() == ErrorKind::ReadOnlyFilesystem => {
            static SAID: std::sync::Once = std::sync::Once::new();
            SAID.call_once(|| {
                tracing::warn!(
                    path = %path.display(),
                    "{} cannot be created on a read-only disk. Until it is there, each upload \
                     reads the ledger to find out whether this is the archive",
                    path.display()
                );
            });
            true
        }
        // Objects can still go into directories below it that are ours.
        Ok(Err(e)) if e.kind() == ErrorKind::PermissionDenied => {
            remember(false);
            tracing::warn!(
                path = %path.display(),
                "{} cannot be created ({e}), so the engine cannot notice when the archive's disk \
                 is not mounted; create the file by hand while the disk is mounted",
                path.display()
            );
            true
        }
        Ok(Err(e)) | Err(e) => {
            tracing::warn!(
                path = %path.display(),
                "{} could not be created ({e}); nothing is written there until it can be, and it \
                 is tried again before the next upload",
                path.display()
            );
            false
        }
    }
}

/// A name of its own beside `dest`, for a file that is renamed onto it.
fn staging_beside(dest: &Path) -> PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut staging = dest.as_os_str().to_owned();
    staging.push(format!(".{}-{n}.partial", std::process::id()));
    PathBuf::from(staging)
}

/// Copy `local_path` beside `dest`, sync it, rename it onto `dest`, sync the
/// directory, then write the checksum sidecar (or remove a stale one) and sync
/// the directory again. Nothing is reported done before the syncs return.
fn store_blocking(
    sync: &dyn DurabilitySync,
    unsynced: &Mutex<HashSet<PathBuf>>,
    local_path: &Path,
    dest: &Path,
    checksum: Option<&str>,
) -> std::io::Result<()> {
    let parent = dest.parent().filter(|p| !p.as_os_str().is_empty());
    if let Some(parent) = parent {
        create_dirs_durably(parent, sync, unsynced)?;
    }
    // Copy beside the key, then rename onto it (review of #626): a
    // derived key can have a second writer of the same bytes, and a copy
    // straight onto the key truncates it first, so a crash mid-copy left
    // a verified object torn. The rename replaces the key whole.
    let staging = staging_beside(dest);
    let publish = || -> std::io::Result<()> {
        use std::io::Write;
        let mut src = std::fs::File::open(local_path)?;
        let mode = src.metadata()?.permissions();
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        // Owner-only from the first byte: the source's own mode is applied
        // after the copy, and until then a umask-default 0644 file would let
        // another user read a 0600 object as it is written.
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut out = options.open(&staging)?;
        // On Linux, `io::copy` from a file to a file uses `copy_file_range`
        // and moves no bytes through user space. Elsewhere it loops over an
        // 8 KiB buffer, which with several objects in flight cost several
        // times the system time per byte on macOS; one MiB keeps it flat.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        std::io::copy(&mut src, &mut out)?;
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        std::io::copy(
            &mut std::io::BufReader::with_capacity(
                vtop_core::compression::OBJECT_WRITE_BUFFER_BYTES,
                &mut src,
            ),
            &mut out,
        )?;
        out.flush()?;
        // The source's mode, as a copy keeps it, set through the handle so a
        // read-only source leaves a staging file this handle can still sync.
        out.set_permissions(mode)?;
        // The data before the rename, so the key never names unwritten bytes.
        sync.sync_file(&out, &staging)?;
        drop(out);
        std::fs::rename(&staging, dest)
    };
    if let Err(e) = publish() {
        let _ = std::fs::remove_file(&staging);
        return Err(e);
    }
    let sidecar = LocalFsBackend::checksum_sidecar(dest);
    match checksum {
        Some(c) => {
            use std::io::Write;
            let mut f = std::fs::File::create(&sidecar)?;
            f.write_all(c.as_bytes())?;
            sync.sync_file(&f, &sidecar)?;
        }
        None => {
            let _ = std::fs::remove_file(&sidecar);
        }
    }
    // The directory after the rename (and the sidecar change), so the new
    // name itself survives a power loss.
    if let Some(parent) = parent {
        sync.sync_dir(parent)?;
    }
    Ok(())
}

/// The error of a blocking task that ended without an answer.
fn task_failed(what: &str, error: &tokio::task::JoinError) -> VtopError {
    let why = vtop_core::task_ended(error.is_panic(), error);
    VtopError::Upload(format!("localfs {what} task: {why}"))
}

/// A read that failed: [`VtopError::NotFound`] only when the file is absent.
/// Every error used to read as NotFound, so an object that exists but cannot
/// be read (a permission error, an I/O failure) was reported as gone by
/// anything telling the two apart, `vtopctl scrub` among them (#628).
fn read_error(object_uri: &str, error: std::io::Error) -> VtopError {
    if error.kind() == std::io::ErrorKind::NotFound {
        VtopError::NotFound(object_uri.to_string())
    } else {
        VtopError::Upload(format!("localfs read {object_uri}: {error}"))
    }
}

impl LocalFsBackend {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            marked: Arc::default(),
            root: root.into(),
            sync: Arc::new(OsSync),
            unsynced_dirs: Arc::default(),
        }
    }

    #[cfg(test)]
    fn with_sync(root: impl Into<PathBuf>, sync: Arc<dyn DurabilitySync>) -> Self {
        Self {
            marked: Arc::default(),
            root: root.into(),
            sync,
            unsynced_dirs: Arc::default(),
        }
    }

    fn object_path(&self, uri: &str) -> Result<PathBuf, VtopError> {
        let (bucket, key) = parse_s3_uri(uri)?;
        // Defense in depth: reject any path-traversal / absolute segment so a
        // crafted URI can never escape the configured root, even if the key was
        // produced outside the normal (sanitized) partitioning path.
        for seg in std::iter::once(bucket.as_str()).chain(key.split('/')) {
            if seg == ".." || seg == "." {
                return Err(VtopError::Upload(format!(
                    "refusing path-traversal segment in object uri: {uri}"
                )));
            }
        }
        if key.starts_with('/') || bucket.starts_with('/') {
            return Err(VtopError::Upload(format!(
                "refusing absolute path in object uri: {uri}"
            )));
        }
        Ok(self.root.join(bucket).join(key))
    }

    fn checksum_sidecar(path: &Path) -> PathBuf {
        let mut p = path.as_os_str().to_owned();
        p.push(".vtopck");
        PathBuf::from(p)
    }

    async fn store(
        &self,
        local_path: &Path,
        uri: &str,
        checksum: Option<&str>,
    ) -> Result<(), VtopError> {
        let dest = self.object_path(uri)?;
        let (bucket, _) = parse_s3_uri(uri)?;
        let dir = self.root.join(&bucket);
        let sync = Arc::clone(&self.sync);
        let unsynced = Arc::clone(&self.unsynced_dirs);
        let marked = Arc::clone(&self.marked);
        let local_path = local_path.to_path_buf();
        let checksum = checksum.map(str::to_owned);
        let target = dest.clone();
        tokio::task::spawn_blocking(move || {
            // One that was never marked is not marked here: only the caller
            // that knows what was archived can tell it from a mount point.
            marker_of(&dir, &bucket, &marked)?;
            store_blocking(
                sync.as_ref(),
                &unsynced,
                &local_path,
                &target,
                checksum.as_deref(),
            )?;
            // Again: a disk that went away during the write left the object
            // on another one, and that is not reported as done.
            marker_of(&dir, &bucket, &marked).map(|_| ())
        })
        .await
        .map_err(|e| task_failed("write", &e))??;
        tracing::info!(uri, path = %dest.display(), "object written via localfs");
        Ok(())
    }
}

#[async_trait]
impl UploadBackend for LocalFsBackend {
    async fn put_object(
        &self,
        local_path: &Path,
        object_uri: &str,
        checksum: Option<ObjectChecksum<'_>>,
    ) -> Result<StoredObject, VtopError> {
        self.store(local_path, object_uri, checksum.map(|c| c.hex))
            .await
            .map(|()| StoredObject::default())
    }

    async fn put_manifest(
        &self,
        local_path: &Path,
        manifest_uri: &str,
        checksum: Option<ObjectChecksum<'_>>,
    ) -> Result<StoredManifest, VtopError> {
        self.store(local_path, manifest_uri, checksum.map(|c| c.hex))
            .await?;
        // A plain filesystem tree has no object versions to pin.
        Ok(StoredManifest::default())
    }

    async fn get_object(&self, object_uri: &str) -> Result<Vec<u8>, VtopError> {
        let path = self.object_path(object_uri)?;
        tokio::fs::read(&path)
            .await
            .map_err(|e| read_error(object_uri, e))
    }

    async fn get_object_bounded(
        &self,
        object_uri: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>, VtopError> {
        let path = self.object_path(object_uri)?;
        let file = tokio::fs::File::open(&path)
            .await
            .map_err(|e| read_error(object_uri, e))?;
        read_bounded(file, max_bytes, object_uri).await
    }

    async fn head_object(&self, object_uri: &str) -> Result<ObjectHead, VtopError> {
        let path = self.object_path(object_uri)?;
        let meta = tokio::fs::metadata(&path)
            .await
            .map_err(|e| read_error(object_uri, e))?;
        Ok(ObjectHead {
            uri: object_uri.to_string(),
            size_bytes: Some(meta.len()),
            etag: None,
            // The .vtopck file is written by this engine. It is useful as an
            // inventory hint, but cannot prove what bytes are in `path`.
            checksum_sha256: None,
            encryption: None,
        })
    }

    async fn verify_object(
        &self,
        object_uri: &str,
        expected_size: u64,
        expected: Option<ObjectChecksum<'_>>,
    ) -> Result<VerificationResult, VtopError> {
        let path = self.object_path(object_uri)?;
        verify_file_content(&path, expected_size, expected, "localfs").await
    }

    async fn delete_object(&self, object_uri: &str) -> Result<(), VtopError> {
        let path = self.object_path(object_uri)?;
        let _ = tokio::fs::remove_file(Self::checksum_sidecar(&path)).await;
        tokio::fs::remove_file(&path).await?;
        Ok(())
    }

    async fn is_marked(&self, bucket: &str) -> Result<bool, VtopError> {
        let dir = self.root.join(bucket);
        let bucket = bucket.to_owned();
        let marked = Arc::clone(&self.marked);
        tokio::task::spawn_blocking(move || marker_of(&dir, &bucket, &marked))
            .await
            .map_err(|e| task_failed("marker", &e))?
            .map(|marker| marker != Marker::Absent)
    }

    async fn mark_bucket(&self, bucket: &str, archived: &[String]) -> Result<bool, VtopError> {
        let root = self.root.clone();
        let dir = root.join(bucket);
        // Its own objects, or those of other buckets under the same root.
        let mut elsewhere = HashSet::new();
        let mut paths = Vec::with_capacity(archived.len());
        for uri in archived {
            paths.push(self.object_path(uri)?);
            let (other, _) = parse_s3_uri(uri)?;
            if other != bucket {
                elsewhere.insert(root.join(other).join(ARCHIVE_MARKER));
            }
        }
        let bucket = bucket.to_owned();
        let sync = Arc::clone(&self.sync);
        let unsynced = Arc::clone(&self.unsynced_dirs);
        let marked = Arc::clone(&self.marked);
        tokio::task::spawn_blocking(move || {
            if marker_of(&dir, &bucket, &marked)? != Marker::Absent {
                return Ok(true);
            }
            let mut found = paths.is_empty();
            let mut unreadable = None;
            for path in elsewhere.iter().chain(&paths) {
                match path.try_exists() {
                    _ if found => break,
                    Ok(there) => found = there,
                    // One directory that cannot be read; another may be.
                    Err(e) => unreadable = Some((path, e)),
                }
            }
            if !found {
                if let Some((path, e)) = unreadable {
                    return Err(VtopError::Upload(format!(
                        "whether {} is the archive cannot be told: {}: {e}",
                        dir.display(),
                        path.display()
                    )));
                }
                let place = if elsewhere.is_empty() { &dir } else { &root };
                return Err(VtopError::Upload(format!(
                    "{} holds none of the last {} objects that the ledger says were archived there, \
                     and {} has no marker file {ARCHIVE_MARKER}. The disk or share is probably not \
                     mounted: mount it. If this is the archive all the same (it is new, or its \
                     objects were moved away), create that file in {}, and the directory if it is \
                     not there",
                    place.display(),
                    paths.len(),
                    dir.display(),
                    dir.display()
                )));
            }
            Ok(mark(&dir, &bucket, sync.as_ref(), &unsynced, &marked))
        })
        .await
        .map_err(|e| task_failed("marker", &e))?
    }

    async fn ensure_bucket(&self, bucket: &str) -> Result<(), VtopError> {
        let dir = self.root.join(bucket);
        let sync = Arc::clone(&self.sync);
        let unsynced = Arc::clone(&self.unsynced_dirs);
        tokio::task::spawn_blocking(move || create_dirs_durably(&dir, sync.as_ref(), &unsynced))
            .await
            .map_err(|e| task_failed("mkdir", &e))??;
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "localfs"
    }
    fn supports_checksum_verification(&self) -> bool {
        true
    }

    fn shows_progress(&self) -> bool {
        true
    }

    fn reports_absent_objects(&self) -> bool {
        // read_error: NotFound only for an absent file (#626 relies on it).
        true
    }

    fn supports_multipart(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn tmp(data: &[u8]) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(data).unwrap();
        f.flush().unwrap();
        f
    }

    /// Only an absent file is NotFound. Something at the path that cannot be
    /// read (here a directory, which a test running as root cannot get from a
    /// permission bit) is an error of its own, so a scrub reports it as
    /// unreadable rather than missing (#628).
    #[tokio::test]
    async fn only_an_absent_file_reads_as_not_found() {
        let root = tempfile::tempdir().unwrap();
        let b = LocalFsBackend::new(root.path());
        let absent = "s3://bucket/a/absent.gz";
        assert!(matches!(
            b.get_object(absent).await,
            Err(VtopError::NotFound(_))
        ));
        let unreadable = "s3://bucket/a/dir.gz";
        std::fs::create_dir_all(b.object_path(unreadable).unwrap()).unwrap();
        for result in [
            b.get_object(unreadable).await,
            b.get_object_bounded(unreadable, 1024).await,
        ] {
            match result {
                Err(VtopError::NotFound(_)) => panic!("an unreadable path is not an absent one"),
                Err(_) => {}
                Ok(bytes) => panic!("read {} bytes from a directory", bytes.len()),
            }
        }
    }

    #[tokio::test]
    async fn writes_and_verifies() {
        let root = tempfile::tempdir().unwrap();
        let b = LocalFsBackend::new(root.path());
        let f = tmp(b"payload");
        let uri = "s3://telemetry-cef/a/b/obj.cef.gz";
        let digest = vtop_core::checksum::sha256_bytes(b"payload");
        let ck = ObjectChecksum::new("sha256", &digest);
        b.put_object(f.path(), uri, Some(ck)).await.unwrap();
        let res = b.verify_object(uri, 7, Some(ck)).await.unwrap();
        assert!(res.passed && !res.backend_limited);
        // wrong checksum fails
        let bad = b
            .verify_object(uri, 7, Some(ObjectChecksum::new("sha256", "0000")))
            .await
            .unwrap();
        assert!(!bad.passed);
    }

    #[tokio::test]
    async fn same_size_replacement_fails_even_when_sidecar_is_unchanged() {
        let root = tempfile::tempdir().unwrap();
        let b = LocalFsBackend::new(root.path());
        let f = tmp(b"payload-A");
        let uri = "s3://telemetry-cef/a/obj.cef.gz";
        let digest = vtop_core::checksum::sha256_bytes(b"payload-A");
        let ck = ObjectChecksum::new("sha256", &digest);
        b.put_object(f.path(), uri, Some(ck)).await.unwrap();

        // Replace only the stored body. The engine-written .vtopck sidecar
        // still asserts the original digest and must not make this pass.
        tokio::fs::write(b.object_path(uri).unwrap(), b"payload-B")
            .await
            .unwrap();
        let res = b.verify_object(uri, 9, Some(ck)).await.unwrap();
        assert!(!res.passed);
        assert!(!res.backend_limited);
    }

    #[tokio::test]
    async fn rejects_path_traversal() {
        let root = tempfile::tempdir().unwrap();
        let b = LocalFsBackend::new(root.path());
        let f = tmp(b"x");
        let err = b
            .put_object(f.path(), "s3://bucket/../../etc/evil", None)
            .await
            .unwrap_err();
        assert!(matches!(err, VtopError::Upload(_)));
    }

    #[tokio::test]
    async fn disabled_checksum_is_limited() {
        let root = tempfile::tempdir().unwrap();
        let b = LocalFsBackend::new(root.path());
        let f = tmp(b"xyz");
        let uri = "s3://telemetry-raw/o";
        b.put_object(f.path(), uri, None).await.unwrap();
        let res = b.verify_object(uri, 3, None).await.unwrap();
        assert!(res.passed && res.backend_limited);
    }

    /// While the disk is not mounted, the path is absent or an empty
    /// directory. Neither is created or written into, and the archive is used
    /// again once it is back.
    #[tokio::test]
    async fn nothing_is_written_where_the_archive_was_when_its_disk_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        // Mounted as the root, and as one bucket below it.
        for mounted in ["archive", "archive/bkt"] {
            let root = dir.path().join("archive");
            let b = LocalFsBackend::new(&root);
            let f = tmp(b"payload");
            b.mark_bucket("bkt", &[]).await.unwrap();
            b.put_object(f.path(), "s3://bkt/one", None).await.unwrap();
            assert!(root.join("bkt").join(ARCHIVE_MARKER).exists());
            let (disk, away) = (dir.path().join(mounted), dir.path().join("away"));
            std::fs::rename(&disk, &away).unwrap();
            for mount_point_left in [false, true] {
                if mount_point_left {
                    std::fs::create_dir(&disk).unwrap();
                }
                for manifest in [false, true] {
                    let uri = "s3://bkt/two";
                    let error = match manifest {
                        false => b.put_object(f.path(), uri, None).await.unwrap_err(),
                        true => b.put_manifest(f.path(), uri, None).await.unwrap_err(),
                    };
                    assert!(error.to_string().contains("not mounted"), "{error}");
                }
                assert!(b.is_marked("bkt").await.is_err());
                assert!(b.mark_bucket("bkt", &[]).await.is_err());
                assert_eq!(disk.exists(), mount_point_left);
            }
            assert_eq!(std::fs::read_dir(&disk).unwrap().count(), 0);
            std::fs::remove_dir(&disk).unwrap();
            std::fs::rename(&away, &disk).unwrap();
            b.put_object(f.path(), "s3://bkt/two", None).await.unwrap();
        }
    }

    /// The disk goes away while an object is written: the write went to
    /// another place, and is not reported as done.
    #[tokio::test]
    async fn a_disk_that_goes_away_during_a_write_fails_it() {
        struct GoesAway(PathBuf);
        impl DurabilitySync for GoesAway {
            fn sync_file(&self, file: &std::fs::File, path: &Path) -> std::io::Result<()> {
                // The object's own file, not that of the marker.
                let name = path.file_name().unwrap().to_string_lossy();
                if name.starts_with("one.") {
                    std::fs::remove_file(&self.0)?;
                }
                file.sync_all()
            }
            fn sync_dir(&self, _: &Path) -> std::io::Result<()> {
                Ok(())
            }
        }
        let root = tempfile::tempdir().unwrap();
        let marker = root.path().join("bkt").join(ARCHIVE_MARKER);
        let b = LocalFsBackend::with_sync(root.path(), Arc::new(GoesAway(marker)));
        let f = tmp(b"payload");
        assert!(b.mark_bucket("bkt", &[]).await.unwrap());
        let error = b.put_object(f.path(), "s3://bkt/one", None).await;
        assert!(error.unwrap_err().to_string().contains("not mounted"));
    }

    /// Whoever can write to the archive cannot lead the engine to another
    /// file with a link in the marker's place, or beside it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_link_beside_the_marker_is_not_followed() {
        let root = tempfile::tempdir().unwrap();
        let bucket = root.path().join("bkt");
        std::fs::create_dir(&bucket).unwrap();
        let other = root.path().join("other");
        std::fs::write(&other, b"not ours").unwrap();
        // A name that never changes, and the ones that come next here.
        let mut names = vec![format!("{ARCHIVE_MARKER}.new")];
        for n in 0..2_000 {
            names.push(format!(
                "{ARCHIVE_MARKER}.{}-{n}.partial",
                std::process::id()
            ));
        }
        for name in names {
            std::os::unix::fs::symlink(&other, bucket.join(name)).unwrap();
        }
        let b = LocalFsBackend::new(root.path());
        assert!(!b.mark_bucket("bkt", &[]).await.unwrap(), "tried again");
        assert_eq!(std::fs::read(&other).unwrap(), b"not ours");
    }

    /// An archive from before the marker is known by its objects. Without any
    /// of them the bucket is refused, until the operator says it is the one.
    #[tokio::test]
    async fn a_bucket_without_a_marker_is_known_by_the_objects_in_the_ledger() {
        let root = tempfile::tempdir().unwrap();
        let bucket = root.path().join("bkt");
        let archived = ["s3://bkt/gone".to_owned(), "s3://bkt/a/here".to_owned()];
        let b = LocalFsBackend::new(root.path());
        assert!(!b.is_marked("bkt").await.unwrap());
        let refused = b.mark_bucket("bkt", &archived).await.unwrap_err();
        assert!(refused.to_string().contains(ARCHIVE_MARKER), "{refused}");
        assert!(!bucket.exists(), "a refusal creates nothing");

        std::fs::create_dir_all(bucket.join("a")).unwrap();
        std::fs::write(bucket.join("a/here"), b"x").unwrap();
        b.mark_bucket("bkt", &archived).await.unwrap();
        assert!(b.is_marked("bkt").await.unwrap());

        // Marked by hand, and with nothing in the ledger.
        let b = LocalFsBackend::new(root.path());
        std::fs::remove_dir_all(&bucket).unwrap();
        std::fs::create_dir(&bucket).unwrap();
        std::fs::write(bucket.join(ARCHIVE_MARKER), b"").unwrap();
        assert!(b.is_marked("bkt").await.unwrap());
        b.mark_bucket("bkt", &archived).await.unwrap();
        b.mark_bucket("new", &[]).await.unwrap();
        assert!(b.is_marked("new").await.unwrap());
    }

    /// A bucket the ledger has nothing in is a new one in the archive if the
    /// objects or the marker of another are there, and refused if not: a
    /// bucket named by the day is new on the first day the disk is away too.
    #[tokio::test]
    async fn a_new_bucket_is_known_by_the_other_buckets() {
        let root = tempfile::tempdir().unwrap();
        let b = LocalFsBackend::new(root.path());
        let archived = ["s3://day-1/a".to_owned(), "s3://day-2/a".to_owned()];
        let refused = b.mark_bucket("day-3", &archived).await.unwrap_err();
        assert!(refused.to_string().contains("not mounted"), "{refused}");
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);

        let f = tmp(b"payload");
        b.put_object(f.path(), "s3://day-1/a", None).await.unwrap();
        assert!(
            !b.is_marked("day-1").await.unwrap(),
            "a write marks nothing"
        );
        b.mark_bucket("day-3", &archived).await.unwrap();
        assert!(b.is_marked("day-3").await.unwrap());

        // Its objects are gone, its marker is not.
        std::fs::remove_dir_all(root.path().join("day-1")).unwrap();
        b.mark_bucket("day-4", &["s3://day-3/a".to_owned()])
            .await
            .unwrap();
        assert!(b.is_marked("day-4").await.unwrap());
    }

    /// An object that cannot be looked at does not end the search, and is
    /// named when no other is found. (Its
    /// name is too long for the filesystem.)
    #[tokio::test]
    async fn an_object_that_cannot_be_looked_at_does_not_end_the_search() {
        let root = tempfile::tempdir().unwrap();
        let b = LocalFsBackend::new(root.path());
        std::fs::create_dir(root.path().join("bkt")).unwrap();
        std::fs::write(root.path().join("bkt/here"), b"x").unwrap();
        let bad = format!("s3://bkt/{}", "n".repeat(300));
        let refused = b.mark_bucket("bkt", std::slice::from_ref(&bad)).await;
        assert!(refused.unwrap_err().to_string().contains("cannot be told"));
        b.mark_bucket("bkt", &[bad, "s3://bkt/here".to_owned()])
            .await
            .unwrap();
        assert!(b.is_marked("bkt").await.unwrap());
    }

    /// A disk that is read-only for a while does not switch the check off:
    /// once it is gone, the bucket is refused like any other.
    #[tokio::test]
    async fn a_read_only_disk_is_looked_at_again() {
        struct ReadOnly;
        impl DurabilitySync for ReadOnly {
            fn sync_file(&self, _: &std::fs::File, _: &Path) -> std::io::Result<()> {
                Err(std::io::ErrorKind::ReadOnlyFilesystem.into())
            }
            fn sync_dir(&self, _: &Path) -> std::io::Result<()> {
                Ok(())
            }
        }
        let root = tempfile::tempdir().unwrap();
        let bucket = root.path().join("bkt");
        std::fs::create_dir(&bucket).unwrap();
        std::fs::write(bucket.join("a"), b"x").unwrap();
        let archived = ["s3://bkt/a".to_owned()];
        let b = LocalFsBackend::with_sync(root.path(), Arc::new(ReadOnly));
        assert!(b.mark_bucket("bkt", &archived).await.unwrap());
        std::fs::remove_file(bucket.join("a")).unwrap();
        assert!(!b.is_marked("bkt").await.unwrap());
        assert!(b.mark_bucket("bkt", &archived).await.is_err());
    }

    /// A marker that cannot be written leaves the bucket to be looked at
    /// again, and is no error.
    #[tokio::test]
    async fn a_marker_that_does_not_fit_is_tried_again() {
        struct Full(std::sync::atomic::AtomicBool);
        impl DurabilitySync for Full {
            fn sync_file(&self, _: &std::fs::File, path: &Path) -> std::io::Result<()> {
                // Another batch that looks now must not take it for marked.
                assert!(!path.with_file_name(ARCHIVE_MARKER).exists());
                match self.0.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    true => Err(std::io::ErrorKind::StorageFull.into()),
                    false => Ok(()),
                }
            }
            fn sync_dir(&self, _: &Path) -> std::io::Result<()> {
                Ok(())
            }
        }
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("file");
        std::fs::write(&file, b"x").unwrap();
        let b = LocalFsBackend::new(file.join("archive"));
        b.mark_bucket("bkt", &[]).await.unwrap();
        assert!(
            !b.is_marked("bkt").await.unwrap(),
            "no directory, no marker"
        );

        let b = LocalFsBackend::with_sync(root.path(), Arc::new(Full(true.into())));
        for marked in [false, true] {
            assert_eq!(b.mark_bucket("bkt", &[]).await.unwrap(), marked);
            assert_eq!(b.is_marked("bkt").await.unwrap(), marked);
            assert_eq!(
                root.path().join("bkt").join(ARCHIVE_MARKER).exists(),
                marked
            );
        }
    }

    /// Records every durability call with what the tree looked like at that
    /// moment, then performs it for real.
    #[derive(Default)]
    struct Recorder {
        events: std::sync::Mutex<Vec<String>>,
        watch: std::sync::Mutex<Option<PathBuf>>,
    }

    impl Recorder {
        fn log(&self, kind: &str, path: &Path) {
            let published = self
                .watch
                .lock()
                .unwrap()
                .as_ref()
                .map(|d| d.exists())
                .unwrap_or(false);
            let name = path.to_string_lossy().into_owned();
            self.events
                .lock()
                .unwrap()
                .push(format!("{kind} {name} key_exists={published}"));
        }
        fn events(&self) -> Vec<String> {
            self.events.lock().unwrap().clone()
        }
    }

    impl DurabilitySync for Recorder {
        fn sync_file(&self, file: &std::fs::File, path: &Path) -> std::io::Result<()> {
            self.log("file", path);
            OsSync.sync_file(file, path)
        }
        fn sync_dir(&self, path: &Path) -> std::io::Result<()> {
            self.log("dir", path);
            OsSync.sync_dir(path)
        }
    }

    fn recording(root: &Path) -> (LocalFsBackend, Arc<Recorder>) {
        let rec = Arc::new(Recorder::default());
        (LocalFsBackend::with_sync(root, rec.clone()), rec)
    }

    /// An object, a manifest and every directory they create are synced
    /// before the put returns: the staging file while the key is still
    /// absent (so the key never names unwritten bytes), then the key's
    /// directory after the rename, then each created directory and its
    /// parent. Before the fix none of these calls were made, and a power loss
    /// after SOURCE_COMMITTED could take an object the ledger counted as
    /// archived.
    #[tokio::test]
    async fn a_write_syncs_the_file_then_the_directory_before_it_returns() {
        for manifest in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let (b, rec) = recording(root.path());
            let uri = "s3://bkt/y=2026/m=11/obj.cef.gz";
            let dest = b.object_path(uri).unwrap();
            *rec.watch.lock().unwrap() = Some(dest.clone());
            let f = tmp(b"payload");
            let digest = vtop_core::checksum::sha256_bytes(b"payload");
            let ck = ObjectChecksum::new("sha256", &digest);
            if manifest {
                b.put_manifest(f.path(), uri, Some(ck)).await.unwrap();
            } else {
                b.put_object(f.path(), uri, Some(ck)).await.unwrap();
            }
            let ev = rec.events();
            let dir = dest.parent().unwrap().to_string_lossy().into_owned();

            // The staging file was synced while the key did not yet exist.
            let staged = ev
                .iter()
                .position(|e| e.starts_with("file ") && e.contains(".partial"))
                .unwrap_or_else(|| panic!("staging file never synced: {ev:?}"));
            assert!(ev[staged].ends_with("key_exists=false"), "{ev:?}");
            // The key's directory was synced after the rename, last of all.
            let last = ev.last().unwrap();
            assert!(
                last.starts_with(&format!("dir {dir} ")) && last.ends_with("key_exists=true"),
                "the key's directory is not synced after the rename: {ev:?}"
            );
            // The sidecar is synced too.
            assert!(ev.iter().any(|e| e.contains(".vtopck")), "{ev:?}");
            // Every directory the write created, and the root it hangs from.
            for d in [
                root.path().join("bkt"),
                root.path().join("bkt/y=2026"),
                root.path().join("bkt/y=2026/m=11"),
                root.path().to_path_buf(),
            ] {
                let want = format!("dir {} ", d.display());
                assert!(
                    ev.iter().any(|e| e.starts_with(&want)),
                    "{} not synced: {ev:?}",
                    d.display()
                );
            }
        }
    }

    /// A failing sync is a failing write: nothing is reported done past an
    /// fsync that did not succeed.
    #[tokio::test]
    async fn a_failed_sync_fails_the_write() {
        struct Failing;
        impl DurabilitySync for Failing {
            fn sync_file(&self, _: &std::fs::File, _: &Path) -> std::io::Result<()> {
                Err(std::io::Error::other("fsync failed"))
            }
            fn sync_dir(&self, _: &Path) -> std::io::Result<()> {
                Ok(())
            }
        }
        let root = tempfile::tempdir().unwrap();
        let b = LocalFsBackend::with_sync(root.path(), Arc::new(Failing));
        let f = tmp(b"payload");
        let uri = "s3://bkt/obj.gz";
        assert!(b.put_object(f.path(), uri, None).await.is_err());
        // Neither the key nor a staging file is left behind.
        assert!(!b.object_path(uri).unwrap().exists());
        let left: Vec<_> = std::fs::read_dir(root.path().join("bkt"))
            .unwrap()
            .collect();
        assert!(left.is_empty(), "{left:?}");
    }

    /// `ensure_bucket` syncs the directory it creates and the parent.
    #[tokio::test]
    async fn ensure_bucket_syncs_what_it_creates() {
        let root = tempfile::tempdir().unwrap();
        let (b, rec) = recording(root.path());
        b.ensure_bucket("fresh").await.unwrap();
        let ev = rec.events();
        for d in [root.path().join("fresh"), root.path().to_path_buf()] {
            let want = format!("dir {} ", d.display());
            assert!(ev.iter().any(|e| e.starts_with(&want)), "{ev:?}");
        }
    }

    /// A directory that exists is not a directory that is durable. When the
    /// first put's directory sync fails, the directories it created stay
    /// visible, so the retry must still sync them and the parents that name
    /// them, not stop at the first ancestor that exists.
    #[tokio::test]
    async fn a_retry_after_a_failed_directory_sync_still_syncs_the_ancestors() {
        struct FailsOnce {
            failed: std::sync::atomic::AtomicBool,
            dirs: Mutex<Vec<PathBuf>>,
        }
        impl DurabilitySync for FailsOnce {
            fn sync_file(&self, file: &std::fs::File, _: &Path) -> std::io::Result<()> {
                file.sync_all()
            }
            fn sync_dir(&self, path: &Path) -> std::io::Result<()> {
                if !self.failed.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    return Err(std::io::Error::other("dir fsync failed"));
                }
                self.dirs.lock().unwrap().push(path.to_path_buf());
                Ok(())
            }
        }
        let root = tempfile::tempdir().unwrap();
        let sync = Arc::new(FailsOnce {
            failed: Default::default(),
            dirs: Default::default(),
        });
        let b = LocalFsBackend::with_sync(root.path(), sync.clone());
        let f = tmp(b"payload");
        let uri = "s3://bkt/y=2026/obj.gz";
        assert!(b.put_object(f.path(), uri, None).await.is_err());
        b.put_object(f.path(), uri, None).await.unwrap();
        let dirs = sync.dirs.lock().unwrap().clone();
        for d in [
            root.path().join("bkt/y=2026"),
            root.path().join("bkt"),
            root.path().to_path_buf(),
        ] {
            assert!(
                dirs.contains(&d),
                "{} not synced on retry: {dirs:?}",
                d.display()
            );
        }
    }

    /// A read-only source leaves a read-only staging file, as a copy keeps the
    /// mode. The put still works and syncs it (the sync goes through the
    /// handle the file was written with, not a reopen for writing).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_read_only_source_is_still_uploaded_and_synced() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let (b, rec) = recording(root.path());
        let f = tmp(b"payload");
        std::fs::set_permissions(f.path(), std::fs::Permissions::from_mode(0o444)).unwrap();
        let uri = "s3://bkt/ro.gz";
        b.put_object(f.path(), uri, None).await.unwrap();
        assert_eq!(
            std::fs::read(b.object_path(uri).unwrap()).unwrap(),
            b"payload"
        );
        assert!(rec.events().iter().any(|e| e.starts_with("file ")));
    }

    /// The stored object has the source's mode, as a copy keeps it (the
    /// staging file starts owner-only and takes the source's mode through its
    /// handle, so a 0600 source is never exposed as a 0644 file mid-copy).
    #[cfg(unix)]
    #[tokio::test]
    async fn the_stored_object_keeps_the_source_mode() {
        use std::os::unix::fs::PermissionsExt;
        for mode in [0o600, 0o640, 0o444] {
            let root = tempfile::tempdir().unwrap();
            let b = LocalFsBackend::new(root.path());
            let f = tmp(b"payload");
            std::fs::set_permissions(f.path(), std::fs::Permissions::from_mode(mode)).unwrap();
            let uri = "s3://bkt/mode.gz";
            b.put_object(f.path(), uri, None).await.unwrap();
            let got = std::fs::metadata(b.object_path(uri).unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(got, mode);
        }
    }

    /// A new relative root (`upload.local_path: archive`) is named by an entry
    /// in the working directory; that directory is synced too, not skipped
    /// because `Path::parent` of `archive` is empty.
    #[tokio::test]
    async fn a_new_relative_root_syncs_the_working_directory() {
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let name = PathBuf::from(format!("vtop-relroot-test-{}", std::process::id()));
        let _cleanup = Cleanup(name.clone());
        let rec = Recorder::default();
        let unsynced = Mutex::default();
        create_dirs_durably(&name.join("bkt"), &rec, &unsynced).unwrap();
        let ev = rec.events();
        for want in [format!("dir {} ", name.display()), "dir . ".to_string()] {
            assert!(
                ev.iter().any(|e| e.starts_with(&want)),
                "{want:?} not in {ev:?}"
            );
        }
    }
}

/// A power-loss test of the localfs backend, against a model of what a power
/// loss keeps.
///
/// **Why not kill a process.** A killed process loses nothing the kernel has
/// accepted: every completed `write`, `rename` and `mkdir` stays in the page
/// cache, and the next process sees it whether or not anything was synced. So
/// a test that kills a writer at an injected point after the rename and before
/// the directory sync passes with every sync call removed: it cannot fail for
/// the bug it would be written to catch. Losing unsynced state takes a lost
/// page cache, which a test can get only from a virtual machine, a
/// device-mapper target or a FUSE filesystem that drops unsynced writes, none
/// of which this repository's test runners have.
///
/// **The model.** The worst case POSIX allows. After a power loss, a file
/// holds the bytes it held at its last `fsync`, or none if it was never
/// synced, and a directory holds the entries it held at its last `fsync`, or
/// (for one that existed before the write) the entries it held then. Each
/// sync the backend makes is recorded with a snapshot of what that sync makes
/// durable (the file's bytes; the directory's names and the inodes they point
/// at), taken from the real filesystem at the moment of the call. A power
/// loss after the `k`th sync keeps the tree as it was before the write plus
/// the first `k` snapshots. Each crash point is also read with every
/// directory change made so far already written, as background writeback may
/// have done on its own, and file bytes still only as synced: a rename that
/// reached the disk before the bytes it names is a torn object. Filesystems
/// that keep more (ext4 `data=ordered`) keep a superset of this.
///
/// **The invariants**, at every crash point, read both ways:
/// - the key never names bytes that are not durable (a torn object);
/// - the key holds the object it held before the write, or the new one, never
///   neither, when it held one before;
/// - once the put has returned, which is when the engine may verify and
///   commit it, the key holds the new object in full.
#[cfg(all(test, unix))]
mod power_loss {
    use super::*;
    use std::collections::HashMap;
    use std::ffi::OsString;
    use std::os::unix::fs::{DirEntryExt, MetadataExt};

    /// What one sync makes durable.
    #[derive(Debug, Clone)]
    enum Synced {
        File {
            ino: u64,
            bytes: Vec<u8>,
        },
        Dir {
            ino: u64,
            entries: HashMap<OsString, u64>,
        },
    }

    fn snapshot_dir(path: &Path) -> std::io::Result<Synced> {
        let ino = std::fs::metadata(path)?.ino();
        let mut entries = HashMap::new();
        for entry in std::fs::read_dir(path)? {
            let entry = entry?;
            entries.insert(entry.file_name(), entry.ino());
        }
        Ok(Synced::Dir { ino, entries })
    }

    /// Makes the real syncs and records what each made durable. `skip_dirs`
    /// stands for a backend that does not sync directories (the code before
    /// #827): the call is neither made nor recorded.
    #[derive(Default)]
    struct Snapshots {
        log: Mutex<Vec<Synced>>,
        skip_dirs: bool,
        /// The key's path, and the inode its name points at, live, as each
        /// sync starts and after the put: what a filesystem that had already
        /// written every directory change made so far would show.
        key: Mutex<Option<PathBuf>>,
        live: Mutex<Vec<Option<u64>>>,
    }

    impl Snapshots {
        fn note_live(&self) {
            if let Some(key) = self.key.lock().unwrap().as_ref() {
                let ino = std::fs::symlink_metadata(key).ok().map(|m| m.ino());
                self.live.lock().unwrap().push(ino);
            }
        }
    }

    impl DurabilitySync for Snapshots {
        fn sync_file(&self, file: &std::fs::File, path: &Path) -> std::io::Result<()> {
            self.note_live();
            OsSync.sync_file(file, path)?;
            let ino = file.metadata()?.ino();
            let bytes = std::fs::read(path)?;
            self.log.lock().unwrap().push(Synced::File { ino, bytes });
            Ok(())
        }
        fn sync_dir(&self, path: &Path) -> std::io::Result<()> {
            if self.skip_dirs {
                return Ok(());
            }
            self.note_live();
            OsSync.sync_dir(path)?;
            let snapshot = snapshot_dir(path)?;
            self.log.lock().unwrap().push(snapshot);
            Ok(())
        }
    }

    /// The tree under `root` as it is now: taken as durable, as a tree that
    /// was there before the write and has long been flushed. Each file is
    /// held open in `held` until the write is done: the model names a file by
    /// its inode, and a file the write replaces would otherwise free its
    /// inode for the next file the write creates (the sidecar), which the
    /// model would then read as the replaced object's bytes.
    fn durable_tree(root: &Path, out: &mut Vec<Synced>, held: &mut Vec<std::fs::File>) {
        out.push(snapshot_dir(root).unwrap());
        for entry in std::fs::read_dir(root).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                durable_tree(&path, out, held);
            } else {
                held.push(std::fs::File::open(&path).unwrap());
                out.push(Synced::File {
                    ino: entry.ino(),
                    bytes: std::fs::read(&path).unwrap(),
                });
            }
        }
    }

    /// What a power loss keeps: later snapshots replace earlier ones.
    #[derive(Default)]
    struct Image {
        files: HashMap<u64, Vec<u8>>,
        dirs: HashMap<u64, HashMap<OsString, u64>>,
    }

    impl Image {
        fn of(snapshots: &[Synced]) -> Self {
            let mut image = Self::default();
            for s in snapshots {
                match s {
                    Synced::File { ino, bytes } => {
                        image.files.insert(*ino, bytes.clone());
                    }
                    Synced::Dir { ino, entries } => {
                        image.dirs.insert(*ino, entries.clone());
                    }
                }
            }
            image
        }

        /// The bytes of the file `ino` names, as synced.
        fn file(&self, ino: u64) -> Survivor {
            match self.files.get(&ino) {
                Some(bytes) => Survivor::Bytes(bytes.clone()),
                None => Survivor::Torn,
            }
        }

        /// What the key under `root_ino` reads as, with directories as synced.
        fn read(&self, root_ino: u64, components: &[OsString]) -> Survivor {
            let mut at = root_ino;
            let (name, dirs) = components.split_last().expect("a key");
            for dir in dirs {
                match self.dirs.get(&at).and_then(|entries| entries.get(dir)) {
                    Some(ino) => at = *ino,
                    None => return Survivor::Absent,
                }
            }
            match self.dirs.get(&at).and_then(|entries| entries.get(name)) {
                Some(ino) => self.file(*ino),
                None => Survivor::Absent,
            }
        }
    }

    #[derive(Debug, PartialEq)]
    enum Survivor {
        Absent,
        /// The key names a file whose bytes were never synced.
        Torn,
        Bytes(Vec<u8>),
    }

    /// A power loss after `k` syncs, read with the directories as synced,
    /// and with every directory change made so far already written.
    #[derive(Debug)]
    struct CrashPoint {
        synced: Survivor,
        eager: Survivor,
    }

    /// Put `bytes` at `uri` through `sync`, with the tree under `root` taken
    /// as durable before it, and say what a power loss after each of the
    /// write's syncs leaves at the key: the first entry is a power loss
    /// before any of them, the last one after the put returned.
    async fn crash_points(
        root: &Path,
        uri: &str,
        bytes: &[u8],
        sync: Arc<Snapshots>,
    ) -> Vec<CrashPoint> {
        let mut before = Vec::new();
        let mut held = Vec::new();
        durable_tree(root, &mut before, &mut held);
        let root_ino = std::fs::metadata(root).unwrap().ino();
        let backend = LocalFsBackend::with_sync(root, sync.clone());
        *sync.key.lock().unwrap() = Some(backend.object_path(uri).unwrap());
        let source = tests_support::tmp(bytes);
        let digest = vtop_core::checksum::sha256_bytes(bytes);
        backend
            .put_object(
                source.path(),
                uri,
                Some(ObjectChecksum::new("sha256", &digest)),
            )
            .await
            .unwrap();
        sync.note_live();
        drop(held);
        let (bucket, key) = parse_s3_uri(uri).unwrap();
        let components: Vec<OsString> = std::iter::once(bucket.as_str())
            .chain(key.split('/'))
            .map(OsString::from)
            .collect();
        let log = sync.log.lock().unwrap().clone();
        let live = sync.live.lock().unwrap().clone();
        assert_eq!(live.len(), log.len() + 1, "{live:?}");
        (0..=log.len())
            .map(|k| {
                let mut kept = before.clone();
                kept.extend_from_slice(&log[..k]);
                let image = Image::of(&kept);
                CrashPoint {
                    synced: image.read(root_ino, &components),
                    eager: live[k].map_or(Survivor::Absent, |ino| image.file(ino)),
                }
            })
            .collect()
    }

    /// A new object under directories the write creates (a new bucket and
    /// new partition directories): absent until its directory entries are
    /// durable, never torn, and whole once the put has returned.
    #[tokio::test]
    async fn a_new_object_survives_a_power_loss_once_the_put_returns() {
        let root = tempfile::tempdir().unwrap();
        let got = crash_points(
            root.path(),
            "s3://bkt/tenant=t/year=2026/obj.cef.gz",
            b"new object",
            Arc::new(Snapshots::default()),
        )
        .await;
        assert!(got.len() > 1, "the write made no syncs: {got:?}");
        let new = Survivor::Bytes(b"new object".to_vec());
        for (k, point) in got.iter().enumerate() {
            for survivor in [&point.synced, &point.eager] {
                assert!(
                    *survivor == Survivor::Absent || *survivor == new,
                    "a power loss after sync {k} leaves {point:?}"
                );
            }
        }
        assert_eq!(
            got.last().unwrap().synced,
            new,
            "an object the put reported done is lost to a power loss: {got:?}"
        );
    }

    /// An object replaced at its key (a replay writing the same derived key,
    /// #626): at every crash point the key holds the old object or the new
    /// one, whole, and the new one once the put has returned.
    #[tokio::test]
    async fn a_replaced_object_is_old_or_new_at_every_crash_point() {
        let root = tempfile::tempdir().unwrap();
        let uri = "s3://bkt/p/obj.cef.gz";
        LocalFsBackend::new(root.path())
            .put_object(tests_support::tmp(b"old object").path(), uri, None)
            .await
            .unwrap();
        let got = crash_points(
            root.path(),
            uri,
            b"new object, longer",
            Arc::new(Snapshots::default()),
        )
        .await;
        let old = Survivor::Bytes(b"old object".to_vec());
        let new = Survivor::Bytes(b"new object, longer".to_vec());
        for (k, point) in got.iter().enumerate() {
            for survivor in [&point.synced, &point.eager] {
                assert!(
                    *survivor == old || *survivor == new,
                    "a power loss after sync {k} leaves {point:?}"
                );
            }
        }
        assert_eq!(got[0].synced, old);
        assert_eq!(got.last().unwrap().synced, new);
    }

    /// The model can fail: without the directory syncs (the backend before
    /// #827) an object the put reported done is not in the surviving tree.
    #[tokio::test]
    async fn without_directory_syncs_the_model_loses_the_object() {
        let root = tempfile::tempdir().unwrap();
        let got = crash_points(
            root.path(),
            "s3://bkt/p/obj.cef.gz",
            b"new object",
            Arc::new(Snapshots {
                skip_dirs: true,
                ..Snapshots::default()
            }),
        )
        .await;
        assert_eq!(got.last().unwrap().synced, Survivor::Absent, "{got:?}");
    }
}

#[cfg(all(test, unix))]
mod tests_support {
    use std::io::Write;

    pub(super) fn tmp(data: &[u8]) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(data).unwrap();
        f.flush().unwrap();
        f
    }
}
