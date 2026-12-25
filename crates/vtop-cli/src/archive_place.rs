//! Is the bucket the archive, or the empty mount point of one that is not
//! mounted? The backend knows what is there, the ledger what should be.

use vtop_core::config::VtopConfig;
use vtop_core::errors::VtopError;
use vtop_core::state_machine::BatchState;
use vtop_state::StateStore;
use vtop_upload::UploadBackend;

use crate::object_lock::bucket_is_templated;

/// How many of the newest archived objects are looked for.
const LOOKED_FOR: usize = 100;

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
    let (mut here, mut elsewhere) = (Vec::new(), Vec::new());
    store
        .for_each_batch(&mut |row| {
            if row.state != BatchState::SourceCommitted {
                return Ok(());
            }
            if let Some(uri) = row.object_uri {
                let found = match uri.starts_with(&place) {
                    true => &mut here,
                    false => &mut elsewhere,
                };
                if found.len() < LOOKED_FOR {
                    found.push(uri);
                }
            }
            Ok(())
        })
        .await?;
    Ok(if here.is_empty() { elsewhere } else { here })
}
