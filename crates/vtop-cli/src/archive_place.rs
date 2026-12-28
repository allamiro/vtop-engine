//! Is the bucket the archive, or the empty mount point of one that is not
//! mounted? The backend knows what is there, the ledger what should be.

use std::collections::HashMap;

use vtop_core::config::VtopConfig;
use vtop_core::errors::VtopError;
use vtop_core::manifest::ManifestKeyring;
use vtop_state::{BatchRecord, StateStore};
use vtop_upload::localfs_backend::ARCHIVE_MARKER;
use vtop_upload::UploadBackend;

use crate::object_lock::bucket_is_templated;
use crate::scrub::{check_stored_batch, BatchCheck, ScrubResult};

/// How many of the newest archived objects are looked for.
const LOOKED_FOR: u32 = 100;

/// Before the engine reads a source or writes an object: a literal bucket. The buckets
/// that a template names are checked at the first upload to each, by
/// [`check`], as every bucket is before each upload.
pub(crate) async fn preflight(
    config: &VtopConfig,
    store: &dyn StateStore,
    backend: &dyn UploadBackend,
) -> Result<(), VtopError> {
    if bucket_is_templated(&config.upload.bucket) {
        return Ok(());
    }
    let bucket = vtop_core::partitioning::sanitize_bucket(&config.upload.bucket);
    // The right place that could not be marked, such as a full disk, is no
    // reason not to start: the batches fail until it can be.
    is_the_archive(store, backend, &bucket).await.map(|_| ())
}

/// Before an upload: refuse `bucket` if it is not the place the ledger's
/// objects are in, or not marked as that. Costs one look at a file, or nothing,
/// once the bucket is marked.
pub(crate) async fn check(
    store: &dyn StateStore,
    backend: &dyn UploadBackend,
    bucket: &str,
) -> Result<(), VtopError> {
    if is_the_archive(store, backend, bucket).await? {
        return Ok(());
    }
    Err(VtopError::Upload(format!(
        "the archive's marker file could not be created in bucket {bucket}, so nothing is \
         written there; the WARN before this says why"
    )))
}

/// Whether "`uri` is not there" is to be believed: `Err` says why not. A disk
/// that is not mounted has none of its objects, and a refused request is no such
/// answer, so only `localfs` has the doubt.
///
/// Writes nothing, unlike [`check`]: `vtopctl scrub` asks too.
pub(crate) async fn is_here(
    store: &dyn StateStore,
    backend: &dyn UploadBackend,
    uri: &str,
) -> Result<(), String> {
    is_here_by(store, backend, uri, &Newest::default()).await
}

/// The newest objects that the ledger has in a bucket, read once: `vtopctl
/// scrub` asks about each batch of an archive that is not there.
#[derive(Default)]
pub(crate) struct Newest(tokio::sync::Mutex<HashMap<String, Vec<String>>>);

/// [`is_here`], for one who asks about many objects.
pub(crate) async fn is_here_by(
    store: &dyn StateStore,
    backend: &dyn UploadBackend,
    uri: &str,
    newest: &Newest,
) -> Result<(), String> {
    let bucket = match vtop_upload::base::parse_s3_uri(uri) {
        Ok((bucket, _)) => bucket,
        // Nothing can be there.
        Err(_) => return Ok(()),
    };
    match backend.is_marked(&bucket).await {
        // Or a directory that takes no marker: its objects have to show it.
        Ok(true) => {
            let marker = format!("s3://{bucket}/{ARCHIVE_MARKER}");
            if backend.backend_name() != "localfs" || backend.head_object(&marker).await.is_ok() {
                return Ok(());
            }
        }
        Ok(false) => {}
        Err(e) => return Err(e.to_string()),
    }
    let archived = {
        let mut read = newest.0.lock().await;
        if !read.contains_key(&bucket) {
            let place = format!("s3://{bucket}/");
            let uris = store.newest_object_uris(Some(&place), LOOKED_FOR).await;
            let uris =
                uris.map_err(|e| format!("whether {bucket} is the archive cannot be told: {e}"))?;
            read.insert(bucket.clone(), uris);
        }
        read[&bucket].clone()
    };
    for uri in &archived {
        match backend.head_object(uri).await {
            Ok(_) => return Ok(()),
            Err(VtopError::NotFound(_)) => {}
            Err(e) => {
                return Err(format!(
                    "whether {bucket} is the archive cannot be told: {e}"
                ))
            }
        }
    }
    Err(format!(
        "nothing shows that bucket {bucket} is there: it has no marker file, and none of the last \
         {} objects that the ledger has in it. The disk or share is probably not mounted: mount \
         it. If this is the archive all the same, create the file {} in the directory of the bucket",
        archived.len(),
        ARCHIVE_MARKER
    ))
}

/// [`check_stored_batch`], for whoever acts on a batch that is missing: it is
/// unreadable while its bucket may only be away.
pub(crate) async fn check_batch(
    store: &dyn StateStore,
    backend: &dyn UploadBackend,
    keyring: &ManifestKeyring,
    rec: &BatchRecord,
) -> BatchCheck {
    let check = check_stored_batch(backend, keyring, rec).await;
    if check.result != ScrubResult::Missing {
        return check;
    }
    if let Err(why) = is_here(store, backend, rec.object_uri.as_deref().unwrap_or("")).await {
        return BatchCheck::unreadable(format!("{}; {why}", check.detail));
    }
    // It can have come back between the two.
    check_stored_batch(backend, keyring, rec).await
}

async fn is_the_archive(
    store: &dyn StateStore,
    backend: &dyn UploadBackend,
    bucket: &str,
) -> Result<bool, VtopError> {
    if backend.is_marked(bucket).await? {
        return Ok(true);
    }
    // One at a time: the batches of a new day all come here at once, and their
    // scans would take every connection the engine has to its ledger.
    static ONE_SCAN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _one = ONE_SCAN.lock().await;
    if backend.is_marked(bucket).await? {
        return Ok(true);
    }
    let archived = newest_objects(store, bucket).await?;
    backend.mark_bucket(bucket, &archived).await
}

/// The newest archived objects in `bucket`, or, if the ledger has none there,
/// in any bucket: a name that is new, such as one with the day in it, is not a
/// new archive, and the disk is as likely to be away on its first day as on any
/// other. Empty only if nothing was ever archived. Read once in a bucket's life:
/// only while it has no marker.
async fn newest_objects(store: &dyn StateStore, bucket: &str) -> Result<Vec<String>, VtopError> {
    let place = format!("s3://{bucket}/");
    let here = store.newest_object_uris(Some(&place), LOOKED_FOR).await?;
    if !here.is_empty() {
        return Ok(here);
    }
    store.newest_object_uris(None, LOOKED_FOR).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use std::sync::Arc;
    use vtop_core::state_machine::BatchState;
    use vtop_state::{test_battery::sample_record, BatchPatch, SqliteStateStore};
    use vtop_upload::localfs_backend::LocalFsBackend;

    /// A ledger with one committed batch in bucket `b`, and its object there.
    async fn archive(root: &Path) -> (Arc<SqliteStateStore>, String) {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let uri = "s3://b/first.log".to_owned();
        let (local, backend) = (root.join("local"), LocalFsBackend::new(root.join("disk")));
        std::fs::write(&local, "one\n").unwrap();
        check(&store, &backend, "b").await.unwrap();
        backend.put_object(&local, &uri, None).await.unwrap();
        store
            .save_batch_state(&sample_record("first"))
            .await
            .unwrap();
        for state in [
            BatchState::Sealed,
            BatchState::Compressed,
            BatchState::Checksummed,
            BatchState::ObjectUploaded,
            BatchState::ManifestUploaded,
            BatchState::Verified,
            BatchState::SourceCommitted,
        ] {
            let patch = BatchPatch {
                object_uri: (state == BatchState::ObjectUploaded).then(|| uri.clone()),
                ..Default::default()
            };
            store
                .update_batch_state("first", state, &patch)
                .await
                .unwrap();
        }
        (Arc::new(store), uri)
    }

    /// A disk that is not mounted leaves an empty directory, or none.
    #[tokio::test]
    async fn an_object_on_a_disk_that_is_away_is_not_missing() {
        for is_marked in [true, false] {
            for leaves_the_bucket in [true, false] {
                let at = format!("marked: {is_marked}, bucket: {leaves_the_bucket}");
                let dir = tempfile::tempdir().unwrap();
                let (store, uri) = archive(dir.path()).await;
                let (disk, away) = (dir.path().join("disk"), dir.path().join("away"));
                if !is_marked {
                    std::fs::remove_file(disk.join("b").join(ARCHIVE_MARKER)).unwrap();
                }
                let running = LocalFsBackend::new(&disk);
                is_here(store.as_ref(), &running, &uri).await.expect(&at);

                std::fs::rename(&disk, &away).unwrap();
                std::fs::create_dir(&disk).unwrap();
                if leaves_the_bucket {
                    std::fs::create_dir(disk.join("b")).unwrap();
                }
                // The engine that saw the disk, and one that starts without it.
                for backend in [&running, &LocalFsBackend::new(&disk)] {
                    let gone = backend.head_object(&uri).await;
                    assert!(matches!(gone, Err(VtopError::NotFound(_))), "{at}");
                    let why = is_here(store.as_ref(), backend, &uri).await;
                    assert!(why.unwrap_err().contains("mounted"), "{at}");
                }
                assert!(std::fs::read_dir(&disk).unwrap().all(|entry| {
                    std::fs::read_dir(entry.unwrap().path())
                        .unwrap()
                        .next()
                        .is_none()
                }));

                std::fs::remove_dir_all(&disk).unwrap();
                std::fs::rename(&away, &disk).unwrap();
                let backend = LocalFsBackend::new(&disk);
                is_here(store.as_ref(), &backend, "s3://b/other.log")
                    .await
                    .expect(&at);
            }
        }
    }
}
