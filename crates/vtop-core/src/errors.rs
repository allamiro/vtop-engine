//! Error types for the VTOP Engine core.

use crate::state_machine::BatchState;
use thiserror::Error;

/// The canonical error type used across the engine.
#[derive(Debug, Error)]
pub enum VtopError {
    #[error("illegal state transition: {from:?} -> {to:?}")]
    IllegalStateTransition { from: BatchState, to: BatchState },

    #[error("commit forbidden: batch is in {actual:?}, SOURCE_COMMITTED requires VERIFIED")]
    CommitBeforeVerified { actual: BatchState },

    #[error(
        "batch is in an invalid state for this operation: expected {expected:?}, got {actual:?}"
    )]
    InvalidStateForOperation {
        expected: BatchState,
        actual: BatchState,
    },

    #[error("verification failed for {uri}: {message}")]
    VerificationFailed { uri: String, message: String },

    #[error("checksum mismatch for {uri}: expected {expected}, got {actual}")]
    ChecksumMismatch {
        uri: String,
        expected: String,
        actual: String,
    },

    #[error("configuration error: {0}")]
    Config(String),

    #[error("source adapter error: {0}")]
    Source(String),
    /// A range that was to be read again is not in its source any more: the
    /// adapter looked, and the file is gone, shorter or another one. Any other
    /// error of a rewind says only that it could not look (a file that does
    /// not open, no descriptor left), and the range is kept and asked for
    /// again. So a new error keeps a range until somebody proves it gone.
    #[error("{0}")]
    RangeGone(String),

    #[error("upload backend error: {0}")]
    Upload(String),
    /// The object store asked for LESS, not for a retry (#102): an HTTP 429
    /// or 503, or one of S3's throttling codes (`SlowDown`, `Throttling`,
    /// `RequestLimitExceeded`, ...), surfaced after the backend's own retries
    /// were spent. Kept apart from `Upload` because the two call for opposite
    /// responses — a throttle answered by retrying at the same rate is the
    /// overload it complains about — and so the engine can count them apart,
    /// for an operator now and for a concurrency controller later.
    #[error("upload backend throttled: {0}")]
    UploadThrottled(String),
    /// The store cannot continue a multipart upload the client is writing to
    /// (#668): S3's `NoSuchUpload`, after the upload was aborted (a lifecycle
    /// rule, another process's sweep) or completed by an earlier attempt; or
    /// `InvalidPart` / `InvalidPartOrder` on complete, where a part the store
    /// holds is not the one the client recorded. Kept apart from `Upload`
    /// because the answer is not a retry of the same request, which would
    /// fail the same way, but a new upload.
    #[error("upload session no longer exists at the store: {0}")]
    UploadSessionGone(String),

    #[error("state store error: {0}")]
    State(String),
    /// The state store's database refused, and refuses again until somebody
    /// changes something there: a login, a database, table or column it does
    /// not have, a privilege. Kept apart from `State` for a caller that would
    /// wait and ask again; repeated logins can lock an account.
    #[error("state store error: {0}")]
    StateRefused(String),

    #[error("compression error: {0}")]
    Compression(String),

    /// A manifest that claims a version newer than this build reads (#671).
    /// Only a claim: the version is read before anything is authenticated,
    /// so a reader acts on it only once it has proven the bytes are its
    /// fleet's (a pinned version carrying the ledger's self-hash). Distinct
    /// from [`VtopError::Manifest`] (malformed) and from the integrity errors.
    #[error(
        "manifest {}claims version {version}, which this build cannot authenticate (it reads versions up to {supported})",
        uri.as_deref().map(|uri| format!("{uri} ")).unwrap_or_default()
    )]
    UnsupportedManifestVersion {
        uri: Option<String>,
        version: String,
        supported: &'static str,
    },

    #[error("manifest error: {0}")]
    Manifest(String),

    #[error("replay error: {0}")]
    Replay(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("serde_json error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("serde_yaml error: {0}")]
    Yaml(#[from] serde_yaml::Error),

    #[error("{0}")]
    Other(String),
}

impl VtopError {
    /// Whether this is the store saying "slow down" (#102).
    pub fn is_upload_throttle(&self) -> bool {
        matches!(self, VtopError::UploadThrottled(_))
    }

    /// Name the manifest a [`VtopError::UnsupportedManifestVersion`] is
    /// about; any other error is returned unchanged.
    pub fn at_manifest_uri(self, at: &str) -> Self {
        match self {
            VtopError::UnsupportedManifestVersion {
                version, supported, ..
            } => VtopError::UnsupportedManifestVersion {
                uri: Some(at.to_owned()),
                version,
                supported,
            },
            other => other,
        }
    }
}

/// Convenience result alias.
pub type VtopResult<T> = Result<T, VtopError>;
