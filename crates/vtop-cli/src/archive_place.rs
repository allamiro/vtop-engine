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

/// Before the engine reads or writes anything: a literal bucket. The buckets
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
    check(store, backend, &bucket).await
}

/// Refuse `bucket` if it is not the place the ledger's objects are in. Costs
/// one look at a file, or nothing, once the bucket is marked.
pub(crate) async fn check(
    store: &dyn StateStore,
    backend: &dyn UploadBackend,
    bucket: &str,
) -> Result<(), VtopError> {
    if backend.is_marked(bucket).await? {
        return Ok(());
    }
    let archived = newest_objects(store, bucket).await?;
    backend.mark_bucket(bucket, &archived).await
}

/// Read once in a bucket's life: only while it has no marker.
async fn newest_objects(store: &dyn StateStore, bucket: &str) -> Result<Vec<String>, VtopError> {
    let place = format!("s3://{bucket}/");
    let mut found = Vec::new();
    store
        .for_each_batch(&mut |row| {
            if found.len() < LOOKED_FOR && row.state == BatchState::SourceCommitted {
                found.extend(row.object_uri.filter(|uri| uri.starts_with(&place)));
            }
            Ok(())
        })
        .await?;
    Ok(found)
}
