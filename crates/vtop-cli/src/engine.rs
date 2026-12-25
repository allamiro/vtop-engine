//! VTOP Engine runtime.
//!
//! Drives a telemetry batch through the full state machine and enforces, in
//! code, the core rule:
//!
//! ```text
//! SOURCE_COMMITTED is forbidden until VERIFIED is true.
//! ```
//!
//! The state store is updated after *every* transition so the engine is
//! crash-recoverable, and `commit_progress` is invoked on the source adapter
//! only after the batch reaches `VERIFIED`.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use tracing::instrument::WithSubscriber;
use tracing::Instrument;
use vtop_adapters::base::{DiscoveredSource, ReadResult, SourceAdapter};
use vtop_adapters::file_source::{ArchivedEnd, CommittedFile, LostWhileLeft, PassLimit};
use vtop_adapters::warn_limit::{Said, WarnLimiter};
#[cfg(feature = "kafka")]
use vtop_adapters::KafkaSource;
use vtop_adapters::{FileSource, SyslogSpoolSource};
use vtop_core::batch::{AdaptiveBatcher, BatchLimits, SealReason, TelemetryBatch};
use vtop_core::compression::compress_batch;
use vtop_core::config::{ResolvedStateStore, StreamConfig, StreamsConfig, VtopConfig};
use vtop_core::errors::VtopError;
use vtop_core::manifest::{
    ManifestBuilder, ManifestFormat, ManifestKeyring, ManifestWriteVersion, ParsedManifest,
    VerificationPlan, MAX_MANIFEST_BYTES,
};
use vtop_core::metrics::BatchMetrics;
use vtop_core::partitioning::{self, PartitionContext};
use vtop_core::replay::{next_recovery_action, RecoveryAction};
use vtop_core::state_machine::BatchState;
use vtop_core::telemetry;
use vtop_core::types::{ContentFingerprint, ProgressMarker, SourceType};
use vtop_core::work_dir::cleanup_work_dir;
use vtop_state::{connect_state_store_with_deadline, BatchPatch, BatchRecord, StateStore};
use vtop_upload::multipart::{self, MultipartFence, MultipartUploadConfig};
use vtop_upload::{ObjectChecksum, UploadBackend};

use crate::failed_ranges::FailedRanges;
use crate::failpoints;
use crate::rebuild::{RecordedWindow, RecordedWindows};
use crate::spans::{self, BatchTrace, Stage};
use crate::verification_mode::{self, Recheck};

/// How long a batch claim stays exclusive without renewal (#93). Batches
/// complete in seconds; the lease only has to outlive the slowest healthy
/// batch by a wide margin so a crashed engine's work transfers reasonably
/// fast. Renewal-per-transition can shorten this later if needed.
const LEASE_TTL_SECS: i64 = 600;

/// How many file sources with new data one read pass may hold between read
/// and settlement, counting those already buffered or in flight (#736).
///
/// A pass used to read every file that had anything new and seal each into a
/// batch with a task of its own, in that one pass: the in-flight bound
/// ([`Engine::inflight_is_full`]) is checked only before a pass, so it never
/// saw them. Each held its records, its markers, its window and a spawned
/// task, about 17 KB for a 4 KiB file, and the rows of every one were written
/// before the first could settle. 100,000 small files peaked at 1.73 GB and a
/// million were killed for memory on a 16 GiB host with none committed (the
/// scale benchmark, `benchmarks/scale`). With the bound, a pass reads at most
/// this many and the rest wait for later passes, which reach them in turn.
///
/// Every pass still globs and stats every matched file whatever it takes in,
/// so a backlog of N files costs about N / this many passes of that. The
/// number is chosen to keep that small next to the reads it hands on, but
/// that is not measured yet: a bounded pass logs its discovery and read time
/// at INFO (`file_pass_bounded`) so the next scale run can. A constant for
/// now, with no config key; the pass also stops at the in-flight byte budget
/// (review of #1046, S4).
const MAX_FILE_SOURCES_PER_PASS: usize = 4_096;

/// How many sources that cannot be read one pass names at WARN; one line more
/// gives the number of the others, which are named a minute later.
const MAX_UNREAD_NAMED: usize = 100;

/// The sources a pass of [`Engine::process_once`] did not finish with.
#[derive(Default)]
struct LeftBehind {
    /// Files with new data that the pass left for its bound (#736).
    deferred: Vec<DiscoveredSource>,
    /// Sources the pass read, but not on past a range it rebuilt or from
    /// where a renamed file was archived to: that second read failed on the
    /// budget the first had left, or the pass had no room for it.
    unfinished: Vec<DiscoveredSource>,
    /// The batches that settled in a pass that then ended in an error.
    settled: Vec<BatchOutcome>,
}

/// What `run` archives of a file or spool source as soon as it has read it
/// (#736): what was waiting when it started. A batch's age counts from its
/// first read in this process, so without this a restart holds everything it
/// finds for `max_batch_age_seconds`, and an engine that is killed more often
/// than that archives nothing that does not fill a batch.
///
/// Once a file that returned records has been read to its end, its buffer is
/// sealed. That is once per file and start, but for a file that grows while a
/// backlog larger than one pass is read: those passes seal what they read in
/// any case. A file with nothing new when the engine started, and one that
/// appears later, are sealed by the thresholds alone, or every new file would
/// be archived in one more object.
///
/// It waits for the file's earlier windows to commit. While the store is down
/// an engine that is killed again and again would otherwise seal one window
/// more at each start and rebuild all the earlier ones, with a ledger row for
/// each.
struct CatchUp {
    /// Until a pass has read and left no file for a later one.
    first_passes: bool,
    /// Files that returned records in those passes, or could not be read, and
    /// whether the last read went to their end. Each until its buffer is
    /// sealed, or it turns out to hold nothing. A file deleted before that can
    /// leave its name here: a later file at that path is sealed early once.
    waiting: HashMap<String, bool>,
}

impl CatchUp {
    fn new() -> Self {
        Self {
            first_passes: true,
            waiting: HashMap::new(),
        }
    }

    /// Whether a read of `name` that returned records, or failed, matters.
    fn wants(&self, name: &str) -> bool {
        self.first_passes || self.waiting.contains_key(name)
    }

    /// Account for a pass that returned records of `read`, or could not read
    /// them, and found the end of `at_end`. `left_none`: it left no file for a
    /// later pass.
    fn after_pass(
        &mut self,
        read: std::collections::HashSet<String>,
        at_end: &std::collections::HashSet<String>,
        left_none: bool,
    ) {
        self.waiting
            .extend(read.into_iter().map(|name| (name, false)));
        for (name, ended) in &mut self.waiting {
            *ended |= at_end.contains(name);
        }
        self.first_passes &= !left_none;
    }

    /// Whether all that waited in `name` has been read.
    fn has_read(&self, name: &str) -> bool {
        self.waiting.get(name).is_some_and(|ended| *ended)
    }

    fn is_done(&self) -> bool {
        !self.first_passes && self.waiting.is_empty()
    }
}

/// Outcome of processing a single batch.
#[derive(Debug, Clone)]
pub struct BatchOutcome {
    pub batch_id: String,
    pub final_state: BatchState,
    pub committed: bool,
    pub record_count: usize,
    pub object_uri: Option<String>,
    /// End-to-end timing / size / throughput metrics for this batch.
    pub metrics: Option<BatchMetrics>,
}

/// A batch that reached VERIFIED and is waiting only for its source commit.
///
/// Exists so the verify phase (concurrent, adapter-free) can hand work to the
/// commit phase (serial, needs `&mut` adapter) without either half knowing
/// about the other's scheduling.
pub struct VerifiedBatch {
    batch_id: String,
    object_uri: String,
    progress_end: ProgressMarker,
    record_count: usize,
    tenant: String,
    source_type: SourceType,
    format: vtop_core::types::TelemetryFormat,
    metrics: BatchMetrics,
    started: Instant,
    /// The batch's span, kept open across the hand-off so the commit is a
    /// child of the same batch (#683).
    trace: BatchTrace,
}

/// Deletes batch-local scratch files on every normal return path, including
/// failures after compression. A process crash cannot run `Drop`; startup's
/// bounded work-dir sweep handles those leftovers.
struct StagedFiles {
    paths: Vec<std::path::PathBuf>,
}

impl StagedFiles {
    fn new(path: std::path::PathBuf) -> Self {
        Self { paths: vec![path] }
    }

    fn track(&mut self, path: std::path::PathBuf) {
        self.paths.push(path);
    }
}

impl Drop for StagedFiles {
    fn drop(&mut self) {
        for path in &self.paths {
            if let Err(error) = std::fs::remove_file(path) {
                if error.kind() != std::io::ErrorKind::NotFound {
                    tracing::warn!(path = %path.display(), %error, "failed to remove staging artifact");
                }
            }
        }
    }
}

/// Result of the verify phase: either the batch is ready to commit, or it
/// already reached a terminal outcome (empty read, or FAILED) and there is
/// nothing left to do.
#[expect(
    clippy::large_enum_variant,
    reason = "one step per batch, consumed at once; the gap is the progress marker, which \
              grew with the content fingerprint (#578), and boxing either side only moves it"
)]
pub enum VerifyStep {
    Verified(VerifiedBatch),
    Finished(BatchOutcome),
}

/// Per-bucket provisioning cells; see [`Pipeline::provisioned_buckets`].
/// The outer sync mutex is held only to fetch a bucket's cell, never across
/// the network call the cell serializes.
pub type ProvisionedBuckets =
    Arc<std::sync::Mutex<std::collections::HashMap<String, Arc<tokio::sync::OnceCell<()>>>>>;

/// Borrowed context shared by every pipeline step.
pub struct Pipeline<'a> {
    pub store: &'a dyn StateStore,
    pub backend: Arc<dyn UploadBackend>,
    pub config: &'a VtopConfig,
    /// Runtime-only manifest keys (#685), resolved once at startup and never
    /// serialized: the active key signs, the key a manifest names verifies.
    pub manifest_keyring: Arc<ManifestKeyring>,
    /// Buckets whose versioning status passed the hardened-profile preflight
    /// (#135). Owned by [`Engine`] and shared into every pipeline so the
    /// check runs once per bucket per process, not per batch.
    pub versioned_buckets: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    /// Buckets whose writes are paused because they stopped keeping object
    /// versions under the hardened profile. Owned by [`Engine`] and shared
    /// like `versioned_buckets`.
    pub versioning_pauses: Arc<crate::bucket_versioning::VersioningPauses>,
    /// Throttles the store answered with, counted across the process (#102):
    /// the engine reads it before and after a cycle to learn whether the
    /// cycle was throttled, which is what the width controller consumes.
    pub throttles: Arc<AtomicU64>,
    /// Uploads ISSUED, whatever became of them (#102): the width controller
    /// judges only cycles that reached the store.
    pub attempts: Arc<AtomicU64>,
    /// Per-bucket provisioning cells for `ensure_bucket` when
    /// `upload.create_bucket` is set. Owned by [`Engine`] and shared into
    /// every pipeline, like `versioned_buckets`, so provisioning runs once
    /// per bucket per process, not per batch (#102). Per bucket rather than
    /// at startup because the bucket name is templated per batch. Keyed
    /// cells rather than one guard because both failure modes are real:
    /// concurrent first batches for ONE bucket must not issue width-many
    /// CreateBucket calls, and first batches for DIFFERENT buckets must not
    /// wait on each other's network round trip.
    pub provisioned_buckets: ProvisionedBuckets,
    /// Rate limit for object-key notices that repeat on every batch while a
    /// setting stays as it is (#626). Owned by [`Engine`] and shared like
    /// `versioned_buckets`.
    pub key_notices: Arc<KeyNotices>,
    /// The `created_at` of the ledger rows this process writes (#714), owned
    /// by [`Engine`] and shared, so every row is stamped above the one before
    /// it, whichever source it is of.
    pub row_stamps: Arc<crate::row_stamps::RowStamps>,
    /// Buckets whose Object Lock configuration passed the preflight (#684),
    /// owned by [`Engine`] and shared like `versioned_buckets`: a literal
    /// bucket is checked at startup, a templated one at its first upload.
    pub locked_buckets: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    /// The attempt key a replay last wrote for each derived key whose object
    /// was not locked as configured (#709), owned by [`Engine`] and shared
    /// like `key_notices`.
    pub lock_fallbacks: Arc<LockFallbacks>,
    /// Object keys a multipart upload is in progress for, in this process
    /// (review of #895), and the keys the abandoned-session sweep is working
    /// on. Batches now upload while the run loop goes on, so the sweep can
    /// run beside a live upload; it skips these, whatever their session's
    /// age, and an upload waits for a key the sweep holds. A key has one
    /// owner at a time: an upload of a key another upload holds waits for it
    /// too (a superseded window still uploading, and the replay of its range
    /// that names the same key).
    pub active_multipart: ActiveMultipart,
}

/// See [`Pipeline::active_multipart`].
pub type ActiveMultipart = Arc<std::sync::Mutex<ActiveKeys>>;

/// The keys of [`ActiveMultipart`]: uploads in progress, and the keys the
/// sweep holds while it aborts their sessions. Both are decided under one
/// lock, so a key is never both, and neither holds a key twice.
#[derive(Debug, Default)]
pub struct ActiveKeys {
    live: std::collections::HashSet<String>,
    sweeping: std::collections::HashSet<String>,
}

/// Take up to `most` of the permits owed to a narrower width off `debt`, and
/// say how many were taken.
fn repay_slot_debt(debt: &AtomicUsize, most: usize) -> usize {
    let mut owed = debt.load(Ordering::Acquire);
    loop {
        let take = owed.min(most);
        if take == 0 {
            return 0;
        }
        match debt.compare_exchange(owed, owed - take, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return take,
            Err(now) => owed = now,
        }
    }
}

/// Wait for an upload slot. A permit that comes back while the width is
/// narrower than the permits in existence goes to the first task waiting for
/// one, and `forget_permits` cannot take it back from there: so the task
/// withdraws it itself, and waits again, until the permits left match the
/// width (review of #895).
async fn acquire_upload_slot(
    slots: &Arc<tokio::sync::Semaphore>,
    debt: &AtomicUsize,
) -> Option<tokio::sync::OwnedSemaphorePermit> {
    loop {
        let permit = Arc::clone(slots).acquire_owned().await.ok()?;
        if repay_slot_debt(debt, 1) == 1 {
            permit.forget();
            continue;
        }
        return Some(permit);
    }
}

/// Owns one object key's multipart session until dropped, however the upload
/// ends: the session file, the upload id and what is done with them after a
/// failure are one writer's at a time.
///
/// Two uploads of a key can be live at once: a window is superseded while it
/// is still uploading, its range is read again, and the replacement names the
/// same derived key (same source, range and bytes, filed under the same hour)
/// and so the same session file. The second waits here for the first to end,
/// failure settling included, and then finds the object (probe) or the
/// session the first left (resume).
struct LiveMultipart {
    keys: ActiveMultipart,
    key: String,
}

impl LiveMultipart {
    /// Takes `key`, once no other upload owns it and the sweep is not working
    /// on it. The sweep holds a key for one abort request, so that wait is
    /// short; an upload holds it for as long as the upload takes.
    async fn start(keys: &ActiveMultipart, key: &str) -> Self {
        loop {
            {
                let mut active = keys.lock().unwrap();
                if !active.sweeping.contains(key) && !active.live.contains(key) {
                    active.live.insert(key.to_owned());
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Self {
            keys: Arc::clone(keys),
            key: key.to_owned(),
        }
    }
}

impl Drop for LiveMultipart {
    fn drop(&mut self) {
        self.keys.lock().unwrap().live.remove(&self.key);
    }
}

/// What the sweep holds on a key while it aborts the key's session: no upload
/// of the key starts until it is dropped.
struct SweepingKey {
    keys: ActiveMultipart,
    key: String,
}

impl SweepingKey {
    /// `None` when an upload of `key` is live.
    fn claim(keys: &ActiveMultipart, key: &str) -> Option<Self> {
        let mut active = keys.lock().unwrap();
        if active.live.contains(key) {
            return None;
        }
        active.sweeping.insert(key.to_owned());
        Some(Self {
            keys: Arc::clone(keys),
            key: key.to_owned(),
        })
    }
}

impl Drop for SweepingKey {
    fn drop(&mut self) {
        self.keys.lock().unwrap().sweeping.remove(&self.key);
    }
}

/// Rate limit for the object-key notices a setting repeats on every batch
/// (#626): no checksum, a backend that cannot report an absent key, a probe
/// the store refuses. The first is logged at once; later ones at most once a
/// minute per kind, with how many were suppressed in between. Each decision
/// is still counted in `vtop_object_key_decisions_total`.
type NoticeKey = (&'static str, String);

#[derive(Debug)]
pub struct KeyNotices {
    every: Duration,
    /// (kind, source) -> (when one was last logged, suppressed since).
    last: std::sync::Mutex<HashMap<NoticeKey, (Instant, u64)>>,
}

impl Default for KeyNotices {
    fn default() -> Self {
        Self::every(Duration::from_secs(60))
    }
}

impl KeyNotices {
    fn every(every: Duration) -> Self {
        Self {
            every,
            last: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// `Some(suppressed since the last one logged)` when a notice of `kind`
    /// about `source` should be logged now, `None` when it is suppressed. Per
    /// source, so one stream's notices never hide another's; sources are
    /// bounded by configuration and discovery.
    pub(crate) fn admit(&self, kind: &'static str, source: &str) -> Option<u64> {
        self.admit_at(kind, source, Instant::now())
    }

    fn admit_at(&self, kind: &'static str, source: &str, now: Instant) -> Option<u64> {
        let mut last = self.last.lock().unwrap();
        match last.get_mut(&(kind, source.to_owned())) {
            None => {
                last.insert((kind, source.to_owned()), (now, 0));
                Some(0)
            }
            Some((at, suppressed)) if now.duration_since(*at) >= self.every => {
                let n = *suppressed;
                *at = now;
                *suppressed = 0;
                Some(n)
            }
            Some((_, suppressed)) => {
                *suppressed += 1;
                None
            }
        }
    }
}

/// How long a replay withholds a new fallback object after the last one it
/// wrote for the same derived key turned out unusable (#709).
const LOCK_FALLBACK_COOLDOWN: Duration = Duration::from_secs(300);
/// Entries older than this are dropped when one is recorded.
const LOCK_FALLBACK_KEEP: Duration = Duration::from_secs(3_600);
/// At most this many derived keys are remembered.
const LOCK_FALLBACK_MAX: usize = 4_096;

/// The attempt key a replay last wrote for a derived key whose object was not
/// locked as configured, and when (#709). Without it, two ordinary states
/// write one more object per replay: a fallback object that landed while its
/// manifest was throttled (the next replay would fall back again instead of
/// reusing it), and a store that does not keep the lock (every fallback
/// object fails its check). Process-local and bounded: a restart forgets it,
/// which costs at most one more object per range.
#[derive(Debug)]
pub struct LockFallbacks {
    cooldown: std::sync::Mutex<Duration>,
    last: std::sync::Mutex<HashMap<String, (String, Instant)>>,
}

impl Default for LockFallbacks {
    fn default() -> Self {
        Self {
            cooldown: std::sync::Mutex::new(LOCK_FALLBACK_COOLDOWN),
            last: std::sync::Mutex::new(HashMap::new()),
        }
    }
}

impl LockFallbacks {
    /// The attempt key last written for `derived`, and how long ago.
    pub(crate) fn earlier(&self, derived: &str) -> Option<(String, Duration)> {
        self.last
            .lock()
            .unwrap()
            .get(derived)
            .map(|(key, at)| (key.clone(), at.elapsed()))
    }

    /// Remember that `attempt` was written for `derived`, now.
    pub(crate) fn record(&self, derived: &str, attempt: &str) {
        self.record_at(derived, attempt, Instant::now());
    }

    fn record_at(&self, derived: &str, attempt: &str, now: Instant) {
        let mut last = self.last.lock().unwrap();
        last.retain(|_, (_, at)| now.saturating_duration_since(*at) < LOCK_FALLBACK_KEEP);
        if last.len() >= LOCK_FALLBACK_MAX && !last.contains_key(derived) {
            if let Some(oldest) = last
                .iter()
                .min_by_key(|(_, (_, at))| *at)
                .map(|(k, _)| k.clone())
            {
                last.remove(&oldest);
            }
        }
        last.insert(derived.to_owned(), (attempt.to_owned(), now));
    }

    pub(crate) fn cooldown(&self) -> Duration {
        *self.cooldown.lock().unwrap()
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.last.lock().unwrap().len()
    }
}

/// What a replay finds when it asks for the object an earlier attempt
/// recorded, on a backend that cannot report an absent key (#773).
#[derive(Debug)]
enum Adoption {
    /// Nothing to ask about: no recorded object, no digest to verify against,
    /// or the rebuilt bytes are not the recorded ones (`bytes_differ`, which
    /// the rebuild report already says).
    NotApplicable,
    /// The recorded object, read back, holds exactly this batch's bytes.
    Adopted(String),
    /// The recorded object cannot be used, with why. It is never written to.
    Rejected { key: String, why: String },
    /// The store throttled the read-back: the batch fails and is retried.
    Throttled { key: String, error: VtopError },
}

/// What the attempt key a replay wrote earlier for the same derived key
/// holds now (#709).
#[derive(Debug)]
enum EarlierFallback {
    /// These bytes, verified strongly and locked as configured: reuse it.
    Usable,
    /// The upload never landed: writing one now is not an extra object.
    Absent,
    /// There and not usable, with why.
    Unusable(String),
    /// The store could not answer: the batch fails with this message.
    Failed(String),
    /// The store throttled a request: the batch fails as a throttled probe.
    Throttled(String),
}

impl EarlierFallback {
    /// What a probe of the earlier fallback key says, short of a verified
    /// object (review of #757). Absent: the upload never landed, so writing
    /// one now is not an extra object. An object that differs or verifies
    /// only by size: there and not usable. A 403: S3 answers it both for a
    /// missing key (to a caller without list permission) and for an object
    /// the caller may not read, so it does not prove the upload never
    /// landed; it is judged as not usable, under the cooldown, and a replay
    /// within the cooldown writes nothing (second review of #757: read as
    /// absent, credentials that may write but not read attempt keys wrote a
    /// locked object and a manifest on every replay). A probe the store did
    /// not answer, or an object that could not be read: the store said
    /// nothing, so the batch fails rather than writing on an error.
    fn from_probe(uri: &str, probe: KeyProbe) -> Self {
        match probe {
            KeyProbe::Free => Self::Absent,
            KeyProbe::Unchecked(why) if why.contains("403") => Self::Unusable(format!(
                "the store refused to say whether it is there ({}), which S3 answers for an \
                 object the credentials may not read as well as for a missing one",
                multipart::redact_urls(&why)
            )),
            KeyProbe::Differs(why) | KeyProbe::SizeOnly(why) => {
                Self::Unusable(multipart::redact_urls(&why))
            }
            KeyProbe::Unchecked(why) | KeyProbe::Unreadable(why) => Self::Failed(format!(
                "the check of {uri}, the object an earlier replay of this range wrote, failed \
                 ({}); nothing was written: the batch was marked failed and will be replayed; \
                 check the store's health",
                multipart::redact_urls(&why)
            )),
            // A verified object is judged by its lock, not here.
            KeyProbe::Holds | KeyProbe::NotLocked { .. } => {
                Self::Unusable(multipart::redact_urls(probe.reason()))
            }
        }
    }
}

impl<'a> Pipeline<'a> {
    /// `bucket` no longer keeps object versions under the hardened profile:
    /// stop writing to it (see [`crate::bucket_versioning::VersioningPauses`]),
    /// and say so. A newly paused bucket is an ERROR every time; a check
    /// that finds it still off is an ERROR at most once a minute per bucket,
    /// with the count suppressed in between. A PUT that finds a bucket
    /// another batch paused already says nothing more: that batch did.
    fn versioning_off(
        &self,
        bucket: &str,
        batch_id: &str,
        cause: crate::bucket_versioning::PauseCause,
    ) {
        use crate::bucket_versioning::{self as versioning, PauseCause};
        self.versioned_buckets.lock().unwrap().remove(bucket);
        if let Some(first) = self.versioning_pauses.pause(bucket) {
            // Stamped, so a check right after it does not log again.
            let _ = self.key_notices.admit("bucket_versioning_paused", bucket);
            tracing::error!(
                event = "bucket_versioning_paused",
                batch_id,
                bucket = %bucket,
                cause = ?cause,
                "{}",
                versioning::paused_message(bucket, cause, first)
            );
            return;
        }
        if cause != PauseCause::Check {
            return;
        }
        let off = self.versioning_pauses.still_off(bucket);
        if let Some(suppressed) = self.key_notices.admit("bucket_versioning_paused", bucket) {
            tracing::error!(
                event = "bucket_versioning_paused",
                batch_id,
                bucket = %bucket,
                checks = off.checks,
                suppressed,
                "{}",
                versioning::still_off_message(bucket, off, suppressed)
            );
        }
    }

    /// Read the retention of an object the batch would reuse and judge it
    /// against the profile (#709).
    async fn judge_reuse(
        &self,
        uri: &str,
        lock: &vtop_core::config::ObjectLockConfig,
        batch_id: &str,
        tenant: &str,
        labels: [&str; 3],
    ) -> crate::object_lock::Reuse {
        let expected = crate::object_lock::reuse_expectation(lock, unix_now_secs());
        let mut read = note_store_request(
            self.backend.verify_retention(uri, None, &expected).await,
            "object_retention_probe",
            labels,
            &self.attempts,
            &self.throttles,
        );
        // A HEAD answers a caller without s3:GetObjectRetention (or
        // s3:GetObjectLegalHold) with no lock headers at all, which reads as
        // no lock. Writing a new object on that would repeat for every
        // replay while the permission is missing (review of #757), so an
        // absence is confirmed with a request that is refused instead.
        let part = match &read {
            Ok(vtop_upload::RetentionCheck::Missing) => Some(vtop_upload::LockPart::Retention),
            Ok(vtop_upload::RetentionCheck::LegalHoldMissing) => {
                Some(vtop_upload::LockPart::LegalHold)
            }
            _ => None,
        };
        if let Some(part) = part {
            let confirmed = note_store_request(
                self.backend.confirm_lock_absent(uri, None, part).await,
                "object_retention_probe",
                labels,
                &self.attempts,
                &self.throttles,
            );
            match confirmed {
                Ok(true) => {}
                Ok(false) => {
                    read = Err(VtopError::Upload(format!(
                        "a HEAD of it reported no {}, but the request {} governs reports one",
                        part.describe(),
                        part.permission()
                    )))
                }
                // Kept as it is, so the caller handles it as a throttle.
                Err(e) if e.is_upload_throttle() => read = Err(e),
                Err(e) => {
                    read = Err(VtopError::Upload(format!(
                        "a HEAD of it reported no {}, and confirming that was refused or \
                         failed: {e}; without {} a store answers a HEAD with no lock at all",
                        part.describe(),
                        part.permission()
                    )))
                }
            }
        }
        crate::object_lock::judge_reuse(read, batch_id, tenant, uri, lock)
    }

    /// Whether the object an earlier attempt uploaded for exactly this window
    /// can be used instead of writing another (#773).
    ///
    /// A backend that cannot tell a missing key from a refused request never
    /// writes to a derived key, but nothing stops it reading a key the ledger
    /// recorded. The recorded object is adopted only when a read of its
    /// stored bytes verifies STRONGLY against this batch's size and full
    /// digest: the name, the ledger's digest and a size match prove nothing
    /// about what is stored. Whatever else is found there (damaged, missing,
    /// size-only, unreadable) is left exactly as it is and the batch goes under
    /// its own attempt key, so nothing is ever written to the recorded key. A
    /// key outside the configured bucket and prefix is not read at all: the
    /// ledger may name a store this engine is no longer pointed at.
    async fn adopt_recorded_object(
        &self,
        window: &RecordedWindow,
        bucket: &str,
        size: u64,
        checksum: ObjectChecksum<'_>,
        labels: [&str; 3],
    ) -> Adoption {
        let (Some(key), Some(recorded)) = (window.object_uri.as_deref(), window.digest.as_deref())
        else {
            return Adoption::NotApplicable;
        };
        if recorded != checksum.hex {
            return Adoption::NotApplicable;
        }
        if !partitioning::is_under_prefix(key, bucket, &self.config.upload.prefix) {
            return Adoption::Rejected {
                key: key.to_owned(),
                why: format!(
                    "it is not under the configured bucket {bucket} and upload.prefix, so it \
                     was not read"
                ),
            };
        }
        match note_store_request(
            self.backend.verify_object(key, size, Some(checksum)).await,
            "object_probe_verify",
            labels,
            &self.attempts,
            &self.throttles,
        ) {
            Ok(v) if v.passed && !v.backend_limited => Adoption::Adopted(key.to_owned()),
            Ok(v) if v.passed => Adoption::Rejected {
                key: key.to_owned(),
                why: format!("the backend could confirm only its size ({})", v.message),
            },
            Ok(v) => Adoption::Rejected {
                key: key.to_owned(),
                why: format!("its bytes do not verify against this batch ({})", v.message),
            },
            Err(error) if error.is_upload_throttle() => Adoption::Throttled {
                key: key.to_owned(),
                error,
            },
            Err(error) => Adoption::Rejected {
                key: key.to_owned(),
                why: format!(
                    "it could not be read back to verify it ({})",
                    multipart::redact_urls(&error.to_string())
                ),
            },
        }
    }

    /// What the attempt key written earlier for this range holds now (#709):
    /// probed and verified like a derived key, then its retention judged.
    #[expect(
        clippy::too_many_arguments,
        reason = "the probe's own inputs, the lock, and the batch's identifiers for its messages"
    )]
    async fn judge_earlier_fallback(
        &self,
        uri: &str,
        size: u64,
        checksum: Option<ObjectChecksum<'_>>,
        lock: &vtop_core::config::ObjectLockConfig,
        batch_id: &str,
        tenant: &str,
        labels: [&str; 3],
    ) -> EarlierFallback {
        match probe_object_key(
            self.backend.as_ref(),
            uri,
            size,
            checksum,
            labels,
            &self.attempts,
            &self.throttles,
        )
        .await
        {
            Ok(KeyProbe::Holds) => {
                match self.judge_reuse(uri, lock, batch_id, tenant, labels).await {
                    crate::object_lock::Reuse::Locked => EarlierFallback::Usable,
                    crate::object_lock::Reuse::Unlocked { why, .. } => {
                        EarlierFallback::Unusable(why)
                    }
                    crate::object_lock::Reuse::Unanswered(message) => {
                        EarlierFallback::Failed(message)
                    }
                    crate::object_lock::Reuse::Throttled(message) => {
                        EarlierFallback::Throttled(message)
                    }
                }
            }
            Ok(probe) => EarlierFallback::from_probe(uri, probe),
            // `probe_object_key` returns an error only for a throttle.
            Err(e) => EarlierFallback::Throttled(format!(
                "object key probe of {uri} was throttled: {}",
                multipart::redact_urls(&e.to_string())
            )),
        }
    }

    /// What becomes of a failed multipart upload's session (#668).
    ///
    /// Kept, when a replay can resume it: the object is under its derived
    /// key, which a replay of the same bytes names again (#626), and the
    /// session on disk is one this upload can continue. Its completed parts
    /// stay at the store and the replay sends only what is missing. A replay
    /// whose bytes differ names another key and leaves this session to the
    /// abandoned-session sweep, and a bucket lifecycle rule is the backstop
    /// for an engine that never comes back.
    ///
    /// Aborted otherwise, as every failed upload was before #668: under a
    /// per-attempt key nothing will ever name the session again, and a
    /// session the upload refused to resume cannot be continued.
    #[expect(
        clippy::too_many_arguments,
        reason = "each argument is a fact the decision or its notice needs; a struct would \
                  only name them twice"
    )]
    async fn settle_failed_multipart(
        &self,
        batch_id: &str,
        object_uri: &str,
        key_is_derived: bool,
        fence: &MultipartFence,
        report: &multipart::MultipartReport,
        error: &VtopError,
        work_dir: &std::path::Path,
    ) {
        let cause = multipart::redact_urls(&error.to_string());
        let abandon = self.config.upload.multipart_abandon_after_secs;
        if report.session_left && key_is_derived && !fence.content_digest_hex.is_empty() {
            if let Some(mx) = telemetry::metrics() {
                mx.multipart_sessions_total
                    .with_label_values(&["kept_after_failure"])
                    .inc();
            }
            tracing::warn!(
                event = "multipart_session_kept",
                batch_id,
                key = object_uri,
                parts_kept = report.parts_kept,
                parts_total = report.parts_total,
                error = %cause,
                "{cause}; the batch was marked failed and will be replayed, and the replay \
                 resumes the session if its bytes are unchanged; incomplete uploads are aborted \
                 after upload.multipart_abandon_after_secs ({abandon} s); nothing to do unless \
                 this repeats, then check the link to the store"
            );
            return;
        }
        let session = work_dir.join(multipart::session_file_name(object_uri, fence));
        if !session.exists() {
            // Nothing was left to keep or abort: the upload failed before a
            // session was written, or the store had already lost it.
            return;
        }
        let why = if key_is_derived {
            "the session on disk cannot be resumed by this upload"
        } else {
            "it was written under the batch's per-attempt key, which no replay names again"
        };
        match multipart::abort_session(self.backend.as_ref(), work_dir, object_uri, fence).await {
            Ok(()) => tracing::warn!(
                event = "multipart_session_aborted",
                batch_id,
                key = object_uri,
                reason = why,
                error = %cause,
                "{cause}; the multipart upload of {object_uri} was aborted rather than kept: \
                 {why}; the replay uploads the object from its first byte; nothing to do"
            ),
            Err(abort_err) => tracing::warn!(
                event = "multipart_session_aborted",
                batch_id,
                key = object_uri,
                reason = why,
                error = %multipart::redact_urls(&abort_err.to_string()),
                "could not abort the failed multipart upload of {object_uri} ({}); the \
                 abandoned-session sweep aborts it after upload.multipart_abandon_after_secs \
                 ({abandon} s); nothing to do unless this repeats",
                multipart::redact_urls(&abort_err.to_string())
            ),
        }
    }

    /// The tenant a window is filed under: its stream's, else the engine's.
    fn window_tenant(&self, stream: Option<&StreamConfig>) -> String {
        stream
            .map(|s| s.tenant.clone())
            .unwrap_or_else(|| self.config.engine.tenant.clone())
    }

    /// Format precedence: explicit stream config > content detection.
    /// Detection lets one pipeline handle CEF/JSON/JSONL/syslog/text without
    /// per-source configuration and keeps the object extension + manifest
    /// `format` accurate.
    fn window_format(
        &self,
        source: &DiscoveredSource,
        read: &ReadResult,
        stream: Option<&StreamConfig>,
    ) -> vtop_core::types::TelemetryFormat {
        match stream.map(|s| s.format.clone()) {
            Some(f) => f,
            None => {
                let detected = vtop_core::detect::detect_batch(&read.records);
                tracing::info!(
                    source = %source.source_name,
                    format = %detected,
                    "format_detected"
                );
                detected
            }
        }
    }

    /// The ledger row a window is born with: BATCHING, over the range it
    /// reads, owned by this engine.
    #[allow(clippy::too_many_arguments)]
    fn batching_record(
        &self,
        source: &DiscoveredSource,
        read: &ReadResult,
        tenant: &str,
        format: &vtop_core::types::TelemetryFormat,
        batch_id: &str,
        sealed_at: chrono::DateTime<Utc>,
        now: &str,
    ) -> BatchRecord {
        BatchRecord {
            batch_id: batch_id.to_owned(),
            tenant: tenant.to_owned(),
            source_type: source.source_type.clone(),
            source_name: source.source_name.clone(),
            format: format.clone(),
            state: BatchState::Batching,
            progress_start: read.progress_start.clone(),
            progress_end: read.progress_end.clone(),
            object_uri: None,
            manifest_uri: None,
            object_sha256: None,
            manifest_sha256: None,
            manifest_version_id: None,
            object_size_bytes: None,
            verification_class: None,
            // Recorded with the row's first write (#626): a replay of this
            // range after a restart reads it back and files its object
            // under the same hour, so it names the same key.
            sealed_at: Some(sealed_at.to_rfc3339()),
            record_count: Some(read.records.len() as i64),
            error_message: None,
            // Ownership (#93): this engine claims the batch at birth, leased so
            // a crashed engine's work is reclaimable and a live one's is not.
            owner: Some(self.config.engine.name.clone()),
            lease_expires_at: Some(
                (Utc::now() + chrono::Duration::seconds(LEASE_TTL_SECS)).to_rfc3339(),
            ),
            created_at: now.to_owned(),
            updated_at: now.to_owned(),
        }
    }

    /// Write a window's first ledger row, created after every row the ledger
    /// holds: at `queued_at`, or just above the newest where the clock was set
    /// back below it (#714, [`crate::row_stamps`]). The one place a row is
    /// inserted.
    async fn write_first_row(
        &self,
        record: &mut BatchRecord,
        queued_at: chrono::DateTime<Utc>,
    ) -> Result<(), VtopError> {
        record.created_at = self
            .row_stamps
            .next(self.store, queued_at, &self.key_notices)
            .await?
            .to_rfc3339();
        self.store.save_batch_state(record).await
    }

    /// Write a sealed window's ledger row (BATCHING) at the moment it is
    /// handed to the pipeline, in the order the windows were sealed, before
    /// its task can compete for an upload slot. Tasks start in any order: a
    /// later window's can win the slot, reach VERIFIED and wait for the
    /// earlier one to settle, and a crash then would leave recovery a
    /// VERIFIED range with no row for the range below it, which it would
    /// commit, moving the source past data no row records (review of #924).
    ///
    /// Returns the window's format and the batch id the row was written
    /// under, which the task is handed so the row is not written twice and is
    /// updated under the same id (a second `build_batch_id` call names a new
    /// id: it carries the time and a random part); `None` for an empty read,
    /// which has no row.
    async fn record_queued(
        &self,
        source: &DiscoveredSource,
        read: &ReadResult,
        stream: Option<&StreamConfig>,
        sealed_at: chrono::DateTime<Utc>,
        queued_at: chrono::DateTime<Utc>,
    ) -> Result<Option<QueuedRow>, VtopError> {
        if read.is_empty() {
            return Ok(None);
        }
        let tenant = self.window_tenant(stream);
        let format = self.window_format(source, read, stream);
        let batch_id = vtop_core::batch::build_batch_id(&source.source_name, &window_marker(read));
        let mut record = self.batching_record(
            source,
            read,
            &tenant,
            &format,
            &batch_id,
            sealed_at,
            &queued_at.to_rfc3339(),
        );
        self.write_first_row(&mut record, queued_at).await?;
        Ok(Some(QueuedRow { format, batch_id }))
    }

    /// Run a [`ReadResult`] all the way through the state machine. Source
    /// progress is committed only if (and after) verification passes.
    ///
    /// Thin wrapper over the two halves below, kept so existing callers and
    /// tests drive one batch end to end unchanged.
    pub async fn process(
        &self,
        adapter: &mut dyn SourceAdapter,
        source: &DiscoveredSource,
        read: ReadResult,
        stream: Option<&StreamConfig>,
    ) -> Result<BatchOutcome, VtopError> {
        match self
            .process_until_verified(source, read, stream, Utc::now(), Utc::now(), None, None)
            .await?
        {
            VerifyStep::Finished(outcome) => Ok(outcome),
            VerifyStep::Verified(v) => self.commit_verified(adapter, v).await,
        }
    }

    /// Everything up to and including VERIFIED: seal, compress, checksum,
    /// upload, manifest, verify.
    ///
    /// Deliberately takes NO source adapter. That is what makes it safe to run
    /// for many batches concurrently — it touches only `&self` (store, backend,
    /// config), and the expensive stages here are dominated by blocking network
    /// I/O. `commit_progress` is the one step that needs exclusive adapter
    /// access, and it stays in `commit_verified` below.
    ///
    /// The invariant is unaffected: a batch still reaches SOURCE_COMMITTED only
    /// after IT has reached VERIFIED. Concurrency is ACROSS batches, never
    /// within one, and never between one batch's verify and another's commit.
    ///
    /// `sealed_at` is when the batch's contents were fixed: the caller takes
    /// it as the read leaves its buffer, before the batch queues for an upload
    /// slot. The time partition is taken from it (#559). For a window that
    /// rebuilds one an earlier attempt sealed (`rebuild`, #626) it is that
    /// attempt's instant, so the window is filed under the same hour and
    /// names the same key; what the rebuild came to is counted once its key
    /// is decided.
    ///
    /// `queued_at` is when the window was handed to the pipeline, in the order
    /// the windows were sealed. It is the ledger row's `created_at` (unless
    /// the clock is behind the ledger, #714), which a
    /// restart's cursor lookups sort by: taken here, after the batch has
    /// waited for an upload slot, two windows of one unit could be stamped in
    /// the reverse of their seal order (review of #895).
    ///
    /// `recorded` is the format and batch id [`Pipeline::record_queued`]
    /// decided when it wrote the window's ledger row: the row exists already,
    /// is not written again, and is carried on under that same id. `None`
    /// writes it here, as the first thing the batch does.
    #[allow(clippy::too_many_arguments)]
    async fn process_until_verified(
        &self,
        source: &DiscoveredSource,
        read: ReadResult,
        stream: Option<&StreamConfig>,
        sealed_at: chrono::DateTime<Utc>,
        queued_at: chrono::DateTime<Utc>,
        rebuild: Option<RecordedWindow>,
        recorded: Option<QueuedRow>,
    ) -> Result<VerifyStep, VtopError> {
        if read.is_empty() {
            return Ok(VerifyStep::Finished(BatchOutcome {
                batch_id: String::new(),
                final_state: BatchState::Discovered,
                committed: false,
                record_count: 0,
                object_uri: None,
                metrics: None,
            }));
        }
        // The batch's span (#683), opened before anything can fail so that a
        // batch failing at any step is a trace with an error, not a gap. It is
        // current while this batch's future is polled, and only then, so the
        // batch's log lines carry its trace id.
        let trace = BatchTrace::start(
            source.source_type.as_str(),
            &source.source_name,
            read.records.len(),
        );
        let span = trace.span().clone();
        // Boxed: the pipeline's state is large, and every caller that awaits
        // it inline (`process`, and through it the CLI's commands) would
        // otherwise carry it in its own future, on the stack of whoever polls
        // it (see `commands::dispatch`).
        Box::pin(
            self.verify_traced(
                trace,
                source,
                read,
                stream,
                (sealed_at, queued_at),
                rebuild,
                recorded,
            )
            .instrument(span),
        )
        .await
    }

    /// [`Pipeline::process_until_verified`] inside its batch's span.
    #[allow(clippy::too_many_arguments)]
    async fn verify_traced(
        &self,
        mut trace: BatchTrace,
        source: &DiscoveredSource,
        read: ReadResult,
        stream: Option<&StreamConfig>,
        (sealed_at, queued_at): (chrono::DateTime<Utc>, chrono::DateTime<Utc>),
        rebuild: Option<RecordedWindow>,
        recorded: Option<QueuedRow>,
    ) -> Result<VerifyStep, VtopError> {
        let started = Instant::now();

        let tenant = self.window_tenant(stream);
        let already_recorded = recorded.is_some();
        let (format, queued_batch_id) = match recorded {
            Some(row) => (row.format, Some(row.batch_id)),
            None => (self.window_format(source, &read, stream), None),
        };
        // Optional path rename (e.g. app_events -> app) for the object key.
        let s3_source = stream
            .and_then(|s| s.s3_source_name.clone())
            .unwrap_or_else(|| source.source_name.clone());

        // The range the batch's object holds, for its name and its manifest.
        // The ledger and the adapter commit keep `read.progress_end` as it is.
        let window = window_marker(&read);
        // The id the queued row was written under, when it was: an id built
        // again here would name a row that does not exist (it carries the
        // time and a random part).
        let batch_id = queued_batch_id
            .unwrap_or_else(|| vtop_core::batch::build_batch_id(&source.source_name, &window));
        let now = queued_at.to_rfc3339();
        trace.record("batch_id", batch_id.as_str());
        trace.record("tenant", tenant.as_str());
        trace.record("format", format.as_str());

        // ---- DISCOVERED -> BATCHING (persisted) -------------------------
        // Built while `read` is whole; written below unless the window's
        // row was written when it was queued (`record_queued`).
        let mut unwritten_row = (!already_recorded).then(|| {
            self.batching_record(source, &read, &tenant, &format, &batch_id, sealed_at, &now)
        });
        let mut batch = TelemetryBatch {
            batch_id: batch_id.clone(),
            tenant: tenant.clone(),
            source_type: source.source_type.clone(),
            source_name: source.source_name.clone(),
            format: format.clone(),
            records: read.records,
            record_count: 0,
            first_timestamp: read.first_timestamp.clone(),
            last_timestamp: read.last_timestamp.clone(),
            progress_start: read.progress_start.clone(),
            progress_end: read.progress_end.clone(),
            created_at: now.clone(),
            sealed_at: None,
            state: BatchState::Batching,
            verbatim: read.verbatim,
        };

        // Ledger-write time is accumulated across the WHOLE pipeline (~8
        // writes per batch): it was the unmeasured gap between staged time and
        // total_ms (#87), and an unmeasured stage is where regressions hide.
        let mut state_write = Duration::ZERO;
        if let Some(record) = &mut unwritten_row {
            let t_write = Instant::now();
            self.write_first_row(record, queued_at).await?;
            state_write += t_write.elapsed();
        }
        tracing::info!(batch_id, source = %source.source_name, "batch_started");

        // The record count `fail!` reports. Declared here, before the macro,
        // because macro hygiene only exposes bindings that already exist at the
        // macro's definition site — and `fail!` cannot read `batch` directly,
        // since compression moves it into a blocking task. `seal()` sets
        // record_count to exactly `records.len()`, so this is the sealed count
        // without having to wait for (or mutate after) the seal.
        let sealed_record_count = batch.records.len();

        // Helper to fail a batch and bail out.
        //
        // The ledger records the decision the way recovery does, FAILED then
        // REPLAY_REQUIRED, but the decision does not wait on it (#627): the
        // caller hands the range back to the source whether or not these
        // writes land. A FAILED write that fails surfaces as `Err`, which the
        // cycle rewinds too; a REPLAY_REQUIRED write that fails is logged and
        // leaves the row FAILED, which the next recovery replays all the same.
        // See the rewind in `run_cycle` for why withholding it would lose data.
        macro_rules! fail {
            ($msg:expr) => {{
                let m: String = $msg;
                // The message goes on the span redacted: a backend error can
                // quote the signed URL it failed on.
                trace.fail_with("failed", &m);
                self.store.mark_failed(&batch_id, &m).await?;
                let replay_recorded = match self
                    .store
                    .update_batch_state(&batch_id, BatchState::ReplayRequired, &BatchPatch::default())
                    .await
                {
                    Ok(()) => true,
                    Err(e) => {
                        tracing::warn!(
                            batch_id,
                            error = %e,
                            "could not record REPLAY_REQUIRED for a failed batch; the row stays \
                             FAILED and its range is handed back to the source regardless"
                        );
                        false
                    }
                };
                // Failure accounting. Deliberately label-free of batch_id: the
                // identifier is unbounded and belongs in the log line below,
                // not in a metric label.
                if let Some(mx) = telemetry::metrics() {
                    let l = [tenant.as_str(), source.source_type.as_str(), format.extension()];
                    mx.failed_total.with_label_values(&l).inc();
                    mx.batches_total
                        .with_label_values(&[l[0], l[1], l[2], BatchState::Failed.as_str()])
                        .inc();
                    if replay_recorded {
                        mx.replay_required_total.with_label_values(&l).inc();
                        mx.batches_total
                            .with_label_values(&[
                                l[0],
                                l[1],
                                l[2],
                                BatchState::ReplayRequired.as_str(),
                            ])
                            .inc();
                    }
                }
                tracing::error!(batch_id, error = %m, "batch failed");
                return Ok(VerifyStep::Finished(BatchOutcome {
                    batch_id: batch_id.clone(),
                    final_state: BatchState::Failed,
                    committed: false,
                    // Read from the sealed count captured before compression
                    // rather than from `batch`: compression moves the batch into
                    // a blocking task, so a macro that touched `batch` directly
                    // would not compile at any call site after that point.
                    record_count: sealed_record_count,
                    object_uri: None,
                    metrics: None,
                }));
            }};
        }

        // Record every state the batch enters, not just terminal ones: the
        // dashboards claim `sum by (state)` shows WHERE batches stop, which is
        // only true if the intermediate states are counted too.
        macro_rules! mark_state {
            ($state:expr) => {
                if let Some(mx) = telemetry::metrics() {
                    mx.batches_total
                        .with_label_values(&[
                            tenant.as_str(),
                            source.source_type.as_str(),
                            format.extension(),
                            $state.as_str(),
                        ])
                        .inc();
                }
            };
        }
        mark_state!(BatchState::Batching);

        // ---- BATCHING -> SEALED -----------------------------------------
        // Stamped with the drain instant, not the time this line runs: the
        // batch may have waited for an upload slot and its first ledger write
        // since, possibly across an hour boundary, and the partition below and
        // the recorded seal time must name the same hour (review on #570).
        trace.begin(Stage::Seal);
        batch.seal_at(sealed_at)?;
        let t_write = Instant::now();
        self.store
            .update_batch_state(&batch_id, BatchState::Sealed, &BatchPatch::default())
            .await?;
        state_write += t_write.elapsed();
        mark_state!(BatchState::Sealed);
        tracing::info!(batch_id, records = batch.record_count, "batch_sealed");
        trace.end();

        let mut metrics = BatchMetrics::new(&batch_id, batch.record_count, 0);

        // ---- SEALED -> COMPRESSED ---------------------------------------
        trace.begin(Stage::Compress);
        let work_dir = std::path::PathBuf::from(&self.config.engine.work_dir);
        let t = Instant::now();
        // Compression is CPU-bound AND writes the object to disk, so running it
        // inline would block this tokio worker for the whole stage (80ms p95 —
        // the largest stage in the pipeline). That stalls everything else
        // sharing the runtime: the metrics server, signal handling, and every
        // other batch once batches run concurrently. spawn_blocking moves it to
        // the blocking pool where stalling is expected and harmless.
        //
        // `batch` is moved in and handed back out because compress_batch borrows
        // it and later stages still need it; the alternative (cloning every
        // record) would cost more than the stage itself.
        let kind = self.config.compression.kind;
        let level = self.config.compression.level;
        let wd = work_dir.clone();
        let (batch, compress_result) = tokio::task::spawn_blocking(move || {
            let r = compress_batch(&batch, kind, level, &wd);
            (batch, r)
        })
        .await
        .map_err(|e| VtopError::Config(format!("compression task panicked: {e}")))?;
        let compressed = match compress_result {
            Ok(c) => c,
            Err(e) => fail!(format!("compression failed: {e}")),
        };
        let mut staged_files = StagedFiles::new(compressed.path.clone());
        metrics.compress_ms = t.elapsed().as_millis() as u64;
        metrics.uncompressed_bytes = compressed.uncompressed_bytes;
        metrics.set_compression(compressed.size_bytes);
        let t_write = Instant::now();
        self.store
            .update_batch_state(&batch_id, BatchState::Compressed, &BatchPatch::default())
            .await?;
        state_write += t_write.elapsed();
        mark_state!(BatchState::Compressed);
        tracing::info!(
            batch_id,
            size = compressed.size_bytes,
            uncompressed = compressed.uncompressed_bytes,
            ratio = format!("{:.2}", metrics.compression_ratio),
            "object_compressed"
        );
        trace.record("bytes", compressed.uncompressed_bytes);
        trace.record("compressed_bytes", compressed.size_bytes);
        trace.end();

        // ---- COMPRESSED -> CHECKSUMMED ----------------------------------
        // Algorithm is configurable: sha256, blake3, or disabled (None), per
        // stream with the global value as the default (#669). This is the
        // only place a new batch's algorithm is chosen; recovery and scrub
        // re-verify with the algorithm recorded in each batch's manifest.
        trace.begin(Stage::Checksum);
        let algo = vtop_core::config::effective_algorithm(self.config, stream);
        trace.record("checksum_algorithm", algo.as_str());
        trace.record(
            "verification_method",
            vtop_upload::verification_method(self.config.upload.backend.as_str(), algo).as_str(),
        );
        let t = Instant::now();
        let object_checksum = match vtop_core::checksum::digest_file(algo, &compressed.path).await {
            Ok(d) => d,
            Err(e) => fail!(format!("checksum failed: {e}")),
        };
        metrics.checksum_ms = t.elapsed().as_millis() as u64;
        let t_write = Instant::now();
        self.store
            .update_batch_state(&batch_id, BatchState::Checksummed, &BatchPatch::default())
            .await?;
        state_write += t_write.elapsed();
        mark_state!(BatchState::Checksummed);
        tracing::info!(
            batch_id,
            algorithm = %algo,
            checksum = object_checksum.as_deref().unwrap_or("(disabled)"),
            "checksum_calculated"
        );
        trace.end();

        // ---- Resolve object / manifest URIs -----------------------------
        // Counted in the object upload: the bucket provisioning and the
        // versioning preflight below are that upload's store round trips.
        trace.begin(Stage::UploadObject);
        // The time partition comes from the seal time (or, on request, the
        // earliest record time), never from the wall clock at this point: by
        // now the batch has been compressed and checksummed, and a batch
        // sealed at 12:59 used to be filed under hour 13 (#559).
        let partition_at = partitioning::partition_time(
            self.config.partitioning.time_source,
            sealed_at,
            batch.first_timestamp.as_deref(),
        );
        let ctx = PartitionContext::new(&tenant, &s3_source, format.clone(), partition_at);
        let ctx = match &stream.and_then(|s| s.retention_class.clone()) {
            Some(rc) => ctx.with("retention_class", rc.clone()),
            None => ctx,
        };
        let resolved_prefix =
            partitioning::resolve_template(&self.config.partitioning.template, &ctx);
        // Bucket may be templated (e.g. "telemetry-{format}") for one bucket
        // per data format.
        let bucket = partitioning::resolve_bucket(&self.config.upload.bucket, &ctx);
        // Two candidate object keys (#626). The DERIVED key is named by the
        // source, the range and the digest of the bytes, so a replay that
        // produces the same bytes finds the object an earlier attempt left;
        // it needs a digest. The ATTEMPT key is named by this attempt's
        // batch id, unique by construction: the fallback when there is no
        // digest, when the backend cannot tell an absent key from a refused
        // request, or when the derived key holds bytes that do not verify.
        let attempt_object_uri = partitioning::object_uri(
            &bucket,
            &self.config.upload.prefix,
            &resolved_prefix,
            &batch_id,
            format.clone(),
            compressed.compression,
        );
        let derived_object_uri: Result<String, String> = match object_checksum.as_deref() {
            None => Err(
                "checksums are disabled (checksum.algorithm: none), so the object cannot be \
                 named by its content; enable a checksum so a replay of this range reuses it"
                    .to_string(),
            ),
            Some(_) if !self.backend.reports_absent_objects() => Err(format!(
                "backend {} cannot tell a missing key from a refused request, so a derived key \
                 could be written over; use the s3_native or localfs backend so a replay of \
                 this range reuses it",
                self.backend.backend_name()
            )),
            Some(digest) => Ok(partitioning::object_uri(
                &bucket,
                &self.config.upload.prefix,
                &resolved_prefix,
                &vtop_core::batch::build_object_name(
                    &self.config.engine.name,
                    &source.source_name,
                    &window,
                    digest,
                ),
                format.clone(),
                compressed.compression,
            )),
        };
        let manifest_uri = partitioning::manifest_uri(
            &bucket,
            &self.config.upload.prefix,
            &resolved_prefix,
            &batch_id,
        );

        // Optionally provision the (per-format) bucket on demand. Cached like
        // the versioning preflight below: uncached, every batch of a soak paid
        // a live CreateBucket round trip against the very store whose
        // absorption capacity was being measured, visible only inside
        // `total_ms` (#102). The in-flight state is keyed per bucket: batches
        // racing for the SAME bucket serialize on its cell (a check released
        // around the await let every concurrent first batch observe the
        // bucket absent and provision it again), while distinct buckets
        // provision concurrently — the registry lock is held only to fetch
        // the cell, never across the network call. A failed init leaves the
        // cell empty, so a transient provisioning failure is retried on the
        // next batch instead of latched as done.
        if self.config.upload.create_bucket {
            let cell = {
                let mut registry = self.provisioned_buckets.lock().unwrap();
                std::sync::Arc::clone(registry.entry(bucket.clone()).or_default())
            };
            if let Err(e) = cell
                .get_or_try_init(|| async {
                    note_store_request(
                        self.backend.ensure_bucket(&bucket).await,
                        "ensure_bucket",
                        [
                            tenant.as_str(),
                            source.source_type.as_str(),
                            format.extension(),
                        ],
                        &self.attempts,
                        &self.throttles,
                    )
                })
                .await
            {
                fail!(format!("ensure_bucket {bucket} failed: {e}"));
            }
        }

        // The S3 Object Lock profile (#684): the bucket must have Object Lock
        // enabled before anything is written to it. A literal bucket passed
        // this at startup; a templated one is checked here, at the first
        // upload to each bucket it names, and cached like versioning.
        // Checked BEFORE versioning, as startup does (review of #770): a
        // store without Object Lock usually lacks versioning too, and is
        // refused for the lock no bucket setting can add, not for versioning
        // advice it cannot follow.
        if self.config.upload.object_lock.is_some()
            && !self.locked_buckets.lock().unwrap().contains(&bucket)
        {
            let checked = note_store_request(
                self.backend.bucket_object_lock(&bucket).await,
                "bucket_object_lock",
                [
                    tenant.as_str(),
                    source.source_type.as_str(),
                    format.extension(),
                ],
                &self.attempts,
                &self.throttles,
            );
            let refusal = match checked {
                Ok(vtop_upload::BucketFeature::Enabled) => None,
                Ok(vtop_upload::BucketFeature::NotSupported) => {
                    crate::object_lock::count(&tenant, "store_unsupported");
                    Some(crate::object_lock::store_unsupported(
                        &bucket,
                        "the batch was not uploaded and will be replayed",
                    ))
                }
                Ok(vtop_upload::BucketFeature::NotEnabled) => {
                    crate::object_lock::count(&tenant, "bucket_not_locked");
                    Some(crate::object_lock::bucket_refusal(
                        &bucket,
                        "the batch was not uploaded and will be replayed",
                    ))
                }
                Err(e) => {
                    crate::object_lock::count(&tenant, "error");
                    Some(crate::object_lock::bucket_unreadable(
                        &bucket,
                        "the batch was not uploaded and will be replayed",
                        &e,
                    ))
                }
            };
            match refusal {
                None => {
                    self.locked_buckets.lock().unwrap().insert(bucket.clone());
                }
                Some(m) => {
                    tracing::error!(
                        event = "object_lock_bucket_refused",
                        batch_id,
                        bucket = %bucket,
                        "{m}"
                    );
                    fail!(m)
                }
            }
        }

        // Hardened manifest profile (#135): refuse to upload into a bucket
        // that discards overwritten versions — version pinning below is only
        // meaningful if the store keeps what we pin.
        if self.config.upload.require_object_versioning {
            use crate::bucket_versioning as versioning;
            if !self.backend.supports_object_versions() {
                fail!(versioning::backend_without_versions(
                    self.backend.backend_name(),
                    versioning::Refuser::BATCH,
                ));
            }
            // A bucket that stopped keeping versions under a running engine
            // is not written to until its versioning is enabled again: a
            // batch for it fails here, before its first PUT, unless it is
            // the one due to check the bucket again.
            let gate = self.versioning_pauses.gate(&bucket);
            if let versioning::Gate::Wait { next_check_in } = &gate {
                let next_check_in = *next_check_in;
                if let Some(mx) = telemetry::metrics() {
                    mx.bucket_versioning_paused_batches_total
                        .with_label_values(&[
                            tenant.as_str(),
                            source.source_type.as_str(),
                            format.extension(),
                        ])
                        .inc();
                }
                fail!(versioning::paused_batch(&bucket, next_check_in));
            }
            let checked = matches!(gate, versioning::Gate::Open)
                && self.versioned_buckets.lock().unwrap().contains(&bucket);
            if !checked {
                // A literal bucket passed this at startup unless the store
                // could not answer then (#722); a templated one is checked
                // here, at the first upload to each bucket it names; and a
                // paused one is checked here when it is due.
                let answer = note_store_request(
                    self.backend.bucket_versioning(&bucket).await,
                    "bucket_versioning",
                    [
                        tenant.as_str(),
                        source.source_type.as_str(),
                        format.extension(),
                    ],
                    &self.attempts,
                    &self.throttles,
                );
                let refusal = match &answer {
                    Ok(answer) => versioning::refusal(*answer, &bucket, versioning::Refuser::BATCH),
                    Err(e) => Some(versioning::unreadable(
                        &bucket,
                        versioning::Refuser::BATCH,
                        e,
                    )),
                };
                match (&answer, refusal) {
                    (_, None) => {
                        self.versioned_buckets
                            .lock()
                            .unwrap()
                            .insert(bucket.clone());
                        if let Some(paused_for) = self.versioning_pauses.resume(&bucket) {
                            tracing::info!(
                                event = "bucket_versioning_resumed",
                                batch_id,
                                bucket = %bucket,
                                paused_for_seconds = paused_for.as_secs(),
                                "bucket {bucket} has versioning enabled again; the engine \
                                 resumed writing to it after {}s paused, and the batches that \
                                 failed meanwhile are replayed; nothing to do",
                                paused_for.as_secs()
                            );
                        }
                    }
                    (Ok(vtop_upload::BucketFeature::NotEnabled), Some(m)) => {
                        self.versioning_off(&bucket, &batch_id, versioning::PauseCause::Check);
                        fail!(m);
                    }
                    (_, Some(m)) => {
                        // Not a definite "versioning is off": a store that
                        // does not implement versioning, or no answer. A
                        // paused bucket stays paused, checked on its
                        // backoff.
                        if matches!(gate, versioning::Gate::Check(_)) {
                            self.versioning_off(&bucket, &batch_id, versioning::PauseCause::Check);
                        } else {
                            tracing::error!(
                                event = "bucket_versioning_refused",
                                batch_id,
                                bucket = %bucket,
                                "{m}"
                            );
                        }
                        fail!(m);
                    }
                }
            }
        }

        // ---- CHECKSUMMED -> OBJECT_UPLOADED -----------------------------
        // Engine-computed object checksum (algorithm + hex), if enabled.
        let object_ck = object_checksum
            .as_deref()
            .map(|h| ObjectChecksum::new(algo.as_str(), h));

        // Which key the bytes go under, and whether they are already there
        // (#626). An object already at the derived key is reused only when it
        // verifies STRONGLY against this batch's digest: then it holds these
        // bytes and putting them again would only add a version. Anything
        // else at the key is never overwritten - it may be a damaged object
        // a scrub has yet to report - and the batch goes under its attempt
        // key instead. The reused object is verified again below like any
        // other, so VERIFIED still rests on a read of the stored bytes.
        let labels = [
            tenant.as_str(),
            source.source_type.as_str(),
            format.extension(),
        ];
        // Every outcome is logged for the operator with what happened, what
        // the engine did and what to do, with the batch id, keys and range as
        // fields, and counted by decision (#626). The notices a setting
        // repeats on every batch are rate-limited; the counter is not.
        let range = window.range_token();
        let source_name = source.source_name.as_str();
        let decided = |decision: &str| {
            debug_assert!(
                telemetry::OBJECT_KEY_DECISIONS.contains(&decision),
                "{decision} is not a pinned decision value"
            );
            if let Some(mx) = telemetry::metrics() {
                mx.object_key_decisions_total
                    .with_label_values(&[labels[0], labels[1], labels[2], decision])
                    .inc();
            }
        };
        // A derived key has one uploader at a time. A window superseded while
        // it uploads goes on uploading, and the replay of its range names the
        // same derived key (same source, range, bytes and hour), so the same
        // multipart session file. The key is taken before the check below, so
        // the replay waits for that upload to end and then finds its object
        // (reuse) or the session it left (resume); it never writes the
        // session beside it, or deletes it under it.
        let mp_cfg = MultipartUploadConfig::from_upload(&self.config.upload, work_dir.clone());
        let mut owned_key: Option<LiveMultipart> = None;
        if let Ok(derived) = &derived_object_uri {
            if mp_cfg.should_multipart(self.backend.as_ref(), compressed.size_bytes) {
                owned_key = Some(LiveMultipart::start(&self.active_multipart, derived).await);
            }
        }
        // Whether the object is the one an earlier attempt recorded and this
        // replay adopted (#773), not one the key names.
        let mut adopted = false;
        let (object_uri, reused, key_is_derived) = match derived_object_uri {
            Err(why) => {
                // A backend that cannot report an absent key can still read
                // the object an earlier attempt recorded (#773). Only with a
                // digest (a checksum-less batch has nothing to verify
                // against), only for a window that rebuilds the recorded
                // range, and not under the Object Lock profile, whose
                // retention checks a command backend cannot make.
                let adoption = match (&rebuild, object_ck) {
                    (Some(earlier), Some(ck))
                        if self.config.upload.object_lock.is_none()
                            && !self.backend.reports_absent_objects() =>
                    {
                        self.adopt_recorded_object(
                            earlier,
                            &bucket,
                            compressed.size_bytes,
                            ck,
                            labels,
                        )
                        .await
                    }
                    _ => Adoption::NotApplicable,
                };
                let earlier_batch = rebuild
                    .as_ref()
                    .and_then(|w| w.batch_id.as_deref())
                    .unwrap_or("unrecorded");
                match adoption {
                    Adoption::Adopted(key) => {
                        decided("adopted");
                        adopted = true;
                        tracing::info!(
                            event = "object_key_adopted",
                            batch_id,
                            earlier_batch_id = earlier_batch,
                            source = source_name,
                            range,
                            key = %key,
                            "range {range} of {source_name} was uploaded by an earlier attempt \
                             (batch {earlier_batch}) as {key}; its stored bytes were read back \
                             and match this batch's digest, so it is adopted and nothing is \
                             uploaded (this backend cannot tell a missing key from a refused \
                             request, so it does not name keys by content); nothing to do"
                        );
                        (key, true, false)
                    }
                    Adoption::Rejected { key, why } => {
                        decided("adopt_rejected");
                        tracing::warn!(
                            event = "object_key_adopt_rejected",
                            batch_id,
                            earlier_batch_id = earlier_batch,
                            source = source_name,
                            range,
                            key = %key,
                            fallback_key = %attempt_object_uri,
                            reason = %why,
                            "range {range} of {source_name} was uploaded by an earlier attempt \
                             (batch {earlier_batch}) as {key}, but {why}; writing it under \
                             {attempt_object_uri} instead, a second object, and leaving {key} \
                             as it is (never written over or deleted); nothing is lost, run \
                             `vtopctl scrub` to see whether a committed batch names {key}"
                        );
                        (attempt_object_uri, false, false)
                    }
                    Adoption::Throttled { key, error } => {
                        decided("probe_throttled");
                        tracing::warn!(
                            event = "object_key_probe_throttled",
                            batch_id,
                            source = source_name,
                            range,
                            key = %key,
                            error = %error,
                            "the store throttled the read-back of {key}, the object an earlier \
                             attempt uploaded for range {range} of {source_name}; nothing was \
                             written, the batch fails and the range is handed back for retry; \
                             nothing to do unless it persists, then reduce upload concurrency"
                        );
                        fail!(format!(
                            "read-back of recorded object {key} failed: {error}"
                        ))
                    }
                    Adoption::NotApplicable => {
                        decided("per_attempt");
                        if let Some(suppressed) = self.key_notices.admit("per_attempt", source_name)
                        {
                            tracing::info!(
                                event = "object_key_per_attempt",
                                batch_id,
                                source = source_name,
                                range,
                                key = %attempt_object_uri,
                                reason = %why,
                                suppressed,
                                "range {range} of {source_name} is written under its per-attempt \
                                 key {attempt_object_uri}, so a replay of it will write another \
                                 object (nothing is lost): {why} ({suppressed} more like this \
                                 suppressed since the last notice)"
                            );
                        }
                        (attempt_object_uri, false, false)
                    }
                }
            }
            Ok(derived) => match match (
                probe_object_key(
                    self.backend.as_ref(),
                    &derived,
                    compressed.size_bytes,
                    object_ck,
                    labels,
                    &self.attempts,
                    &self.throttles,
                )
                .await,
                self.config.upload.object_lock.as_ref(),
            ) {
                // Under the Object Lock profile (#709), bytes already at the
                // derived key are reused only if that object is still locked
                // as configured. One whose lock has ended, that was stored
                // unlocked, or that is in the other mode or lacks the
                // configured legal hold would fail the check before the
                // commit on every replay, and the range would stall. A
                // retention the store cannot report fails the batch instead:
                // falling back on an error would write a second object for
                // every replay during an outage.
                (Ok(KeyProbe::Holds), Some(lock)) => match self
                    .judge_reuse(&derived, lock, &batch_id, &tenant, labels)
                    .await
                {
                    crate::object_lock::Reuse::Locked => Ok(KeyProbe::Holds),
                    crate::object_lock::Reuse::Unlocked { decision, why } => {
                        Ok(KeyProbe::NotLocked { decision, why })
                    }
                    crate::object_lock::Reuse::Unanswered(message) => fail!(message),
                    crate::object_lock::Reuse::Throttled(message) => {
                        decided("probe_throttled");
                        tracing::warn!(
                            event = "object_key_probe_throttled",
                            batch_id,
                            source = source_name,
                            range,
                            key = %derived,
                            "the store throttled the retention read of {derived}; nothing was \
                             written, the batch fails and range {range} of {source_name} is \
                             handed back for retry; nothing to do unless it persists, then \
                             reduce upload concurrency"
                        );
                        fail!(message)
                    }
                },
                (probe, _) => probe,
            } {
                Ok(KeyProbe::Free) => {
                    decided("derived");
                    tracing::info!(
                        event = "object_key_derived",
                        batch_id,
                        source = source_name,
                        range,
                        key = %derived,
                        "no object for range {range} of {source_name} is stored yet; uploading it \
                         under its derived key {derived}, so a replay of the same bytes will reuse \
                         it; nothing to do"
                    );
                    (derived, false, true)
                }
                Ok(KeyProbe::Holds) => {
                    decided("reused");
                    tracing::info!(
                        event = "object_key_reused",
                        batch_id,
                        source = source_name,
                        range,
                        key = %derived,
                        "object for range {range} of {source_name} already archived and verified; \
                         reusing key {derived}, no upload; nothing to do"
                    );
                    (derived, true, true)
                }
                // Not reused (#709): the batch is written as a fresh object
                // under its attempt key, and the check before the commit
                // holds it to the configured lock on the exact version
                // written, so the commit rule is unchanged. The old object
                // is never written over, deleted or re-locked.
                //
                // What stops this from writing an object per replay: the
                // attempt key last written for this derived key is
                // remembered (process-local). If it holds these bytes,
                // locked, it is reused, as when the fallback's manifest was
                // throttled. If it is there and not usable (a store that
                // does not keep the lock), nothing is written until
                // `LockFallbacks::cooldown` has passed: one extra object per
                // window, not one per replay.
                Ok(KeyProbe::NotLocked { decision, why }) => {
                    let lock = self
                        .config
                        .upload
                        .object_lock
                        .as_ref()
                        .expect("NotLocked is only decided under the profile");
                    let earlier = match self.lock_fallbacks.earlier(&derived) {
                        None => None,
                        Some((key, age)) => {
                            let found = self
                                .judge_earlier_fallback(
                                    &key,
                                    compressed.size_bytes,
                                    object_ck,
                                    lock,
                                    &batch_id,
                                    &tenant,
                                    labels,
                                )
                                .await;
                            Some((found, key, age))
                        }
                    };
                    let cooldown = self.lock_fallbacks.cooldown();
                    match earlier {
                        Some((EarlierFallback::Failed(message), _, _)) => fail!(message),
                        Some((EarlierFallback::Throttled(message), earlier_key, _)) => {
                            decided("probe_throttled");
                            tracing::warn!(
                                event = "object_key_probe_throttled",
                                batch_id,
                                source = source_name,
                                range,
                                key = %earlier_key,
                                "the store throttled the check of {earlier_key}, the object an \
                                 earlier replay of range {range} of {source_name} wrote; nothing \
                                 was written, the batch fails and the range is handed back for \
                                 retry; nothing to do unless it persists, then reduce upload \
                                 concurrency"
                            );
                            fail!(message)
                        }
                        Some((EarlierFallback::Usable, earlier_key, _)) => {
                            decided("reused");
                            tracing::info!(
                                event = "object_key_reused",
                                batch_id,
                                source = source_name,
                                range,
                                key = %earlier_key,
                                key_source = "earlier_fallback",
                                "range {range} of {source_name} already has a verified, locked \
                                 object from an earlier attempt of this process at \
                                 {earlier_key} (written because {derived} is not locked as \
                                 configured); reusing it, no upload; nothing to do"
                            );
                            (earlier_key, true, false)
                        }
                        Some((EarlierFallback::Unusable(found), earlier_key, age))
                            if age < cooldown =>
                        {
                            decided("lock_withheld");
                            let message = format!(
                                "range {range} of {source_name} is archived at {derived}, but \
                                 {why}, and the object this engine wrote for it {}s ago at \
                                 {earlier_key} is not usable either ({found}); nothing was \
                                 written: the batch was marked failed and will be replayed, and \
                                 a replay after {}s may write one more object; the store may \
                                 not be keeping the lock it is asked for: check the bucket's \
                                 Object Lock configuration and the credentials' \
                                 s3:PutObjectRetention, s3:GetObjectRetention and \
                                 s3:GetObjectLegalHold permissions",
                                age.as_secs(),
                                cooldown.as_secs(),
                            );
                            if let Some(suppressed) =
                                self.key_notices.admit("lock_withheld", source_name)
                            {
                                tracing::warn!(
                                    event = "object_key_fallback",
                                    batch_id,
                                    source = source_name,
                                    range,
                                    key = %derived,
                                    fallback_key = %earlier_key,
                                    reason = %found,
                                    decision = "lock_withheld",
                                    suppressed,
                                    "{message} ({suppressed} more like this suppressed since \
                                     the last notice)"
                                );
                            }
                            fail!(message)
                        }
                        _ => {
                            decided(decision);
                            self.lock_fallbacks.record(&derived, &attempt_object_uri);
                            // Rate-limited per source and kind: a store that
                            // drops the lock headers repeats this.
                            if let Some(suppressed) = self.key_notices.admit(decision, source_name)
                            {
                                tracing::warn!(
                                    event = "object_key_fallback",
                                    batch_id,
                                    source = source_name,
                                    range,
                                    key = %derived,
                                    fallback_key = %attempt_object_uri,
                                    reason = %why,
                                    decision,
                                    suppressed,
                                    "range {range} of {source_name} is already archived at \
                                     {derived}, but {why}; writing batch {batch_id} under its \
                                     attempt key {attempt_object_uri} instead, as a fresh \
                                     object locked {} for {} days, and the engine commits it \
                                     only once that lock is read back; {derived} is left as it \
                                     is (not written over, deleted or re-locked); {} \
                                     ({suppressed} more like this suppressed since the last \
                                     notice)",
                                    lock.mode,
                                    lock.retain_days,
                                    crate::object_lock::fallback_advice(decision),
                                );
                            }
                            (attempt_object_uri, false, false)
                        }
                    }
                }
                Ok(probe) => {
                    let (decision, what, todo) = match &probe {
                        KeyProbe::Differs(_) => (
                            "fallback_differs",
                            "exists but its bytes differ from this batch",
                            "nothing is lost; run `vtopctl scrub` to see whether a committed \
                             batch names the damaged object",
                        ),
                        KeyProbe::SizeOnly(_) => (
                            "fallback_size_only",
                            "exists but the backend could confirm only its size",
                            "nothing is lost; use a backend and checksum that verify stored \
                             content so a replay can reuse it",
                        ),
                        KeyProbe::Unreadable(_) => (
                            "fallback_unreadable",
                            "exists but could not be read to verify it",
                            "nothing is lost; run `vtopctl scrub` to see whether a committed \
                             batch names it, and check the store's health",
                        ),
                        KeyProbe::Unchecked(why) if why.contains("403") => (
                            "fallback_unchecked",
                            "could not be checked: the store refused the request",
                            "nothing is lost; grant list permission on the bucket: without it \
                             S3 answers a missing key with 403, not 404, and no replay can reuse \
                             an object",
                        ),
                        _ => (
                            "fallback_unchecked",
                            "could not be checked: the store did not answer the request",
                            "nothing is lost; check the store's health if this persists",
                        ),
                    };
                    decided(decision);
                    // A failed check of the key repeats for every batch while
                    // the store or its permissions stay as they are; an
                    // object that does not verify, verifies by size only or
                    // cannot be read is about one key and is always reported.
                    let suppressed = if decision == "fallback_unchecked" {
                        self.key_notices.admit(decision, source_name)
                    } else {
                        Some(0)
                    };
                    if let Some(suppressed) = suppressed {
                        let why = probe.reason();
                        tracing::warn!(
                            event = "object_key_fallback",
                            batch_id,
                            source = source_name,
                            range,
                            key = %derived,
                            fallback_key = %attempt_object_uri,
                            reason = %why,
                            decision,
                            suppressed,
                            "object at {derived} {what} ({why}); writing range {range} of \
                             {source_name} under {attempt_object_uri} instead of overwriting it; \
                             {todo}"
                        );
                    }
                    (attempt_object_uri, false, false)
                }
                Err(e) => {
                    decided("probe_throttled");
                    tracing::warn!(
                        event = "object_key_probe_throttled",
                        batch_id,
                        source = source_name,
                        range,
                        key = %derived,
                        error = %e,
                        "the store throttled the check of {derived}; nothing was written, the \
                         batch fails and range {range} of {source_name} is handed back for retry; \
                         nothing to do unless it persists, then reduce upload concurrency"
                    );
                    fail!(format!("object key probe of {derived} failed: {e}"))
                }
            },
        };
        metrics.object_reused = reused;
        // Held only for the key the bytes are sent under: an object that is
        // already there sends nothing, and an attempt key is named by this
        // batch alone (taken below, once it is known to be sent).
        if reused || owned_key.as_ref().is_some_and(|k| k.key != object_uri) {
            owned_key = None;
        }

        // ONE PUT, OR RESUMABLE MULTIPART above the threshold (#482). The
        // retransmission unit for a single put is the whole batch — a lost
        // object near the end of a 100 MB batch costs the whole 100 MB
        // again through mark_failed -> replay. Multipart makes the part the
        // unit, using machinery the repository already owns; the config is
        // built ONE way for both this path and `vtopctl tier`, so part
        // sizes and fencing cannot drift.
        //
        // The fence is derived from the object key and the content digest,
        // NOT a lease this path does not have. What it protects: a session
        // resumed for THIS object identity carries THIS content — the
        // resume re-checks every kept part against the local bytes, so a
        // re-derived batch (a new digest) never adopts a stale session. It
        // does NOT fence against a writer in another process. An attempt
        // key has one writer by construction; a derived key is named by its
        // content digest, so two writers of it write the same bytes (#626),
        // which is the property that stands in for the lease `tier` holds.
        // Within this process a key has one uploader at a time (see
        // `LiveMultipart`), so a superseded window's upload and the replay of
        // its range never share a session file. A replay of the same bytes after a failed
        // attempt or a crash resumes the session that attempt left under the
        // derived key (#668), and sends only the parts it is missing.
        let t = Instant::now();
        let multipart_used =
            !reused && mp_cfg.should_multipart(self.backend.as_ref(), compressed.size_bytes);
        trace.record_stage("multipart", multipart_used);
        trace.record_stage("reused", reused);
        let fence = MultipartFence {
            // No segment lineage on the telemetry path; the identity is
            // the batch's bytes.
            expected_segment_generation: 0,
            fencing_epoch: 0,
            content_digest_hex: object_checksum.clone().unwrap_or_default(),
            content_digest_algorithm: algo.as_str().to_owned(),
            byte_length: compressed.size_bytes,
        };
        let mut mp_report = multipart::MultipartReport::default();
        // What the write returned, kept for the Object Lock check (#684):
        // the version it made and the retention it asked for. `None` for a
        // reused object, which this attempt did not write.
        let mut written: Option<vtop_upload::StoredObject> = None;
        let upload_result = if reused {
            None
        } else if multipart_used {
            if owned_key.is_none() {
                owned_key = Some(LiveMultipart::start(&self.active_multipart, &object_uri).await);
            }
            let result = multipart::upload_resumable_with_report(
                self.backend.as_ref(),
                &mp_cfg,
                &compressed.path,
                &object_uri,
                object_ck,
                fence.clone(),
                &mut mp_report,
            )
            .await
            .map(|stored| written = Some(stored));
            // Every request the upload made, and every throttle among them
            // (#668): the per-part retries inside it would otherwise hide all
            // but the last throttle from the width controller.
            note_multipart_requests(
                &mp_report,
                &object_uri,
                labels,
                &self.attempts,
                &self.throttles,
            );
            record_multipart(&mp_report);
            Some(result)
        } else {
            // A reused object made no request here, so none is counted.
            Some(note_store_request(
                self.backend
                    .put_object(&compressed.path, &object_uri, object_ck)
                    .await
                    .map(|stored| written = Some(stored)),
                "object_upload",
                labels,
                &self.attempts,
                &self.throttles,
            ))
        };
        if let Some(Err(e)) = upload_result {
            if multipart_used {
                self.settle_failed_multipart(
                    &batch_id,
                    &object_uri,
                    key_is_derived,
                    &fence,
                    &mp_report,
                    &e,
                    &work_dir,
                )
                .await;
            }
            fail!(format!("object upload failed: {e}"));
        }
        // The session is settled (completed, kept or aborted): the key is
        // free for the next upload of it.
        drop(owned_key);
        // The hardened profile: an object PUT that returned no version is
        // the first sign of a bucket whose versioning was suspended under
        // the running engine. A multipart upload recovered after its
        // completion reports none either, so the store is asked before
        // anything else is written: when versioning is off, the manifest
        // is not put, and nothing more goes to the bucket (see
        // `VersioningPauses`).
        if self.config.upload.require_object_versioning
            && written.as_ref().is_some_and(|w| w.version_id.is_none())
        {
            let off = self.versioning_pauses.is_paused(&bucket)
                || matches!(
                    note_store_request(
                        self.backend.bucket_versioning(&bucket).await,
                        "bucket_versioning",
                        labels,
                        &self.attempts,
                        &self.throttles,
                    ),
                    Ok(vtop_upload::BucketFeature::NotEnabled)
                );
            if off {
                self.versioning_off(
                    &bucket,
                    &batch_id,
                    crate::bucket_versioning::PauseCause::ObjectPut,
                );
                fail!(format!(
                    "object upload to {object_uri} returned no object version and bucket \
                     {bucket} does not have versioning enabled \
                     (require_object_versioning is set); the manifest was not written"
                ));
            }
        }
        metrics.object_upload_ms = t.elapsed().as_millis() as u64;
        if multipart_used {
            tracing::info!(batch_id, uri = %object_uri, "object_uploaded via multipart");
        }
        failpoints::hit(failpoints::AFTER_OBJECT_PUT_BEFORE_LEDGER);
        let obj_patch = BatchPatch {
            object_uri: Some(object_uri.clone()),
            object_sha256: Some(object_checksum.clone().unwrap_or_default()),
            // Recorded so recovery's storage re-check can compare size even
            // when no digest is available (#125).
            object_size_bytes: Some(compressed.size_bytes as i64),
            record_count: Some(batch.record_count as i64),
            ..Default::default()
        };
        let t_write = Instant::now();
        self.store
            .update_batch_state(&batch_id, BatchState::ObjectUploaded, &obj_patch)
            .await?;
        state_write += t_write.elapsed();
        mark_state!(BatchState::ObjectUploaded);
        if !reused {
            tracing::info!(batch_id, uri = %object_uri, "object_uploaded");
        }
        trace.end();

        // The object's check needs nothing from the manifest, so it is sent
        // now and runs while the manifest is built, written and recorded:
        // on a long link that is one round trip to the store fewer per
        // batch. Its answer is still required, and judged exactly as before,
        // before VERIFIED; a batch that fails first drops the check. It is
        // sent only after OBJECT_UPLOADED is recorded, so it can never be
        // the evidence for an upload the ledger does not know of.
        let object_check = {
            let backend = Arc::clone(&self.backend);
            let uri = object_uri.clone();
            let size = compressed.size_bytes;
            let expected = object_checksum
                .clone()
                .map(|hex| (algo.as_str().to_owned(), hex));
            // The answer is counted here, as it arrives, not where the batch
            // joins the task: a batch that fails first (its manifest upload,
            // say) never joins it, and a throttle the store answered the
            // check with must still reach the width controller (#102).
            let (attempts, throttles) = (Arc::clone(&self.attempts), Arc::clone(&self.throttles));
            let labels = (
                tenant.clone(),
                source.source_type.as_str().to_owned(),
                format.extension().to_owned(),
            );
            AbortOnDrop(tokio::spawn(
                async move {
                    let expected = expected
                        .as_ref()
                        .map(|(algorithm, hex)| ObjectChecksum::new(algorithm, hex));
                    let started = Instant::now();
                    let answer = note_store_request(
                        backend.verify_object(&uri, size, expected).await,
                        "object_verify",
                        [labels.0.as_str(), labels.1.as_str(), labels.2.as_str()],
                        &attempts,
                        &throttles,
                    );
                    (answer, started.elapsed())
                }
                .in_current_span()
                .with_current_subscriber(),
            ))
        };

        // ---- Build + upload manifest ------------------------------------
        trace.begin(Stage::UploadManifest);
        // `manifest.write_version` (#671 release B): 0.4 unless set to 0.3 (#743).
        // A 0.4 plan names the method `validate --print-effective` and the
        // startup log print for this backend and algorithm; a backend with
        // none fails the batch rather than promising an unknown check.
        let manifest_format = match self.config.manifest.write_version {
            ManifestWriteVersion::V0_3 => ManifestFormat::V0_3,
            ManifestWriteVersion::V0_4 => match VerificationPlan::for_backend(
                &self.config.upload.backend,
                algo,
                self.config.upload.require_strong_verification,
            ) {
                Ok(plan) => ManifestFormat::V0_4 { plan },
                Err(e) => fail!(format!("manifest build failed: {e}")),
            },
        };
        let manifest = ManifestBuilder {
            batch_id: batch_id.clone(),
            tenant: tenant.clone(),
            source_type: source.source_type.clone(),
            source_name: source.source_name.clone(),
            format: format.clone(),
            compression: compressed.compression,
            record_count: batch.record_count,
            first_timestamp: batch.first_timestamp.clone(),
            last_timestamp: batch.last_timestamp.clone(),
            // Without the #578 fields: an older verifier would drop them
            // and fail the self-hash (see `ProgressMarker::for_manifest`).
            source_progress: window.for_manifest(),
            object_uri: object_uri.clone(),
            object_size: compressed.size_bytes,
            object_checksum_algorithm: algo.as_str().to_string(),
            object_checksum: object_checksum.clone().unwrap_or_default(),
            manifest_uri: manifest_uri.clone(),
            path_template: self.config.partitioning.template.clone(),
            resolved_prefix: resolved_prefix.clone(),
            upload_backend: self.backend.backend_name().to_string(),
            created_at: now.clone(),
        }
        .build_signed(manifest_format, &self.manifest_keyring)?;
        let manifest_version = manifest.fields().version.clone();

        // Track the expected path before writing so even a short/failed write
        // is removed on unwind through this function.
        let expected_manifest_path = work_dir.join(format!("{batch_id}.manifest.json"));
        staged_files.track(expected_manifest_path);
        let manifest_path = manifest.write_to_file(&work_dir)?;
        // Storage-integrity digest of the manifest file (configured algorithm).
        // The manifest's own self-hash (manifest.manifest.sha256) is the
        // reproducible corruption-detection record and is always SHA-256.
        let manifest_checksum = vtop_core::checksum::digest_file(algo, &manifest_path).await?;
        let manifest_ck = manifest_checksum
            .as_deref()
            .map(|h| ObjectChecksum::new(algo.as_str(), h));
        let manifest_size = std::fs::metadata(&manifest_path)?.len();

        // ---- OBJECT_UPLOADED -> MANIFEST_UPLOADED -----------------------
        // Another batch may have found the bucket's versioning off while
        // this one uploaded its object: its manifest could not be pinned.
        if self.config.upload.require_object_versioning && self.versioning_pauses.is_paused(&bucket)
        {
            fail!(format!(
                "bucket {bucket} stopped keeping object versions while this batch uploaded its \
                 object (another batch found its versioning off); the manifest was not written \
                 and the batch will be replayed"
            ));
        }
        let t = Instant::now();
        let stored_manifest = match note_store_request(
            self.backend
                .put_manifest(&manifest_path, &manifest_uri, manifest_ck)
                .await,
            "manifest_upload",
            [
                tenant.as_str(),
                source.source_type.as_str(),
                format.extension(),
            ],
            &self.attempts,
            &self.throttles,
        ) {
            Ok(stored) => stored,
            Err(e) => {
                fail!(format!("manifest upload failed: {e}"))
            }
        };
        // The hardened profile pins recovery to this exact stored version;
        // an upload the store did not version cannot be pinned, so it cannot
        // advance (#135).
        if self.config.upload.require_object_versioning && stored_manifest.version_id.is_none() {
            // The bucket's state, not a transient failure: a retry would put
            // another manifest it cannot pin. Writes to it stop until its
            // versioning is enabled again.
            self.versioning_off(
                &bucket,
                &batch_id,
                crate::bucket_versioning::PauseCause::ManifestPut,
            );
            fail!("manifest upload returned no object version to pin \
                   (require_object_versioning is set)"
                .to_string());
        }
        metrics.manifest_upload_ms = t.elapsed().as_millis() as u64;
        failpoints::hit(failpoints::AFTER_MANIFEST_PUT_BEFORE_LEDGER);
        let man_patch = BatchPatch {
            manifest_uri: Some(manifest_uri.clone()),
            manifest_sha256: Some(manifest.fields().manifest.sha256.clone()),
            manifest_version_id: stored_manifest.version_id.clone(),
            ..Default::default()
        };
        let t_write = Instant::now();
        self.store
            .update_batch_state(&batch_id, BatchState::ManifestUploaded, &man_patch)
            .await?;
        state_write += t_write.elapsed();
        mark_state!(BatchState::ManifestUploaded);
        if let Some(mx) = telemetry::metrics() {
            mx.manifests_written_total
                .with_label_values(&[tenant.as_str(), manifest_version.as_str()])
                .inc();
        }
        tracing::info!(
            batch_id,
            uri = %manifest_uri,
            version = %manifest_version,
            "manifest_uploaded"
        );
        trace.end();

        // ---- MANIFEST_UPLOADED -> VERIFIED (or FAILED) ------------------
        trace.begin(Stage::Verify);
        let t = Instant::now();
        // 1) the manifest is internally consistent (self-hash),
        if let Err(e) = manifest.authenticate(&self.manifest_keyring).into_result() {
            fail!(format!("manifest authentication verification failed: {e}"));
        }
        // 2) the stored object matches size + checksum,
        // A throttled verification is the store asking for less traffic too
        // (review): counted like an upload, so the cycle's verdict sees it.
        // `verify_ms` counts the object check's whole duration once, though
        // most of it ran beside the manifest upload, not only the part left
        // to wait for here.
        let waiting = Instant::now();
        let (object_answer, object_check_took) = object_check.join().await;
        let object_check_waited = waiting.elapsed();
        // Counted by the task (attempt and throttle) when it answered.
        let obj_v = object_answer?;
        if !obj_v.passed {
            if let Some(mx) = telemetry::metrics() {
                mx.verification_failures_total
                    .with_label_values(&[
                        tenant.as_str(),
                        source.source_type.as_str(),
                        format.extension(),
                    ])
                    .inc();
            }
            fail!(format!("object verification failed: {}", obj_v.message));
        }
        // 3) the stored manifest matches size + checksum.
        let man_v = note_store_request(
            self.backend
                .verify_object(&manifest_uri, manifest_size, manifest_ck)
                .await,
            "manifest_verify",
            [
                tenant.as_str(),
                source.source_type.as_str(),
                format.extension(),
            ],
            &self.attempts,
            &self.throttles,
        )?;
        if !man_v.passed {
            if let Some(mx) = telemetry::metrics() {
                mx.verification_failures_total
                    .with_label_values(&[
                        tenant.as_str(),
                        source.source_type.as_str(),
                        format.extension(),
                    ])
                    .inc();
            }
            fail!(format!("manifest verification failed: {}", man_v.message));
        }
        // 4) the S3 Object Lock profile (#684): the object and the manifest
        // carry the retention asked for, read on the exact versions written.
        // Strictly against the date each write asked for (never the clock
        // now, so engine-store skew cannot fail a batch); a reused object
        // with the weaker bound, still locked in the configured mode, since
        // its lock was set when it was first archived. Recovery and the
        // scrub never run this: a retention that has ended is normal there.
        if let Some(lock) = &self.config.upload.object_lock {
            let now_secs = unix_now_secs();
            let object_expected = if reused {
                Some(crate::object_lock::reuse_expectation(lock, now_secs))
            } else {
                // Never earlier than now (review of #708): a fresh write asks
                // for now plus at least a day, so this cannot fail on skew,
                // and a multipart session resumed past its own date (fixed at
                // its create) cannot pass with a lock that has ended.
                written.as_ref().and_then(|w| w.retention).map(|r| {
                    let mut expected = r.expectation();
                    expected.retain_until_at_least_unix_secs =
                        expected.retain_until_at_least_unix_secs.max(now_secs);
                    expected
                })
            };
            let object_version = written.as_ref().and_then(|w| w.version_id.clone());
            let checks = [
                (
                    "object",
                    object_uri.as_str(),
                    object_version.as_deref(),
                    reused,
                    object_expected,
                ),
                (
                    "manifest",
                    manifest_uri.as_str(),
                    stored_manifest.version_id.as_deref(),
                    false,
                    stored_manifest.retention.map(|r| r.expectation()),
                ),
            ];
            for (what, uri, version_id, was_reused, expected) in checks {
                let subject = crate::object_lock::Subject {
                    batch_id: &batch_id,
                    tenant: &tenant,
                    what,
                    uri,
                    version_id,
                    reused: was_reused,
                    legal_hold_configured: lock.legal_hold,
                };
                if let Err(failed) =
                    crate::object_lock::check(self.backend.as_ref(), subject, expected).await
                {
                    if failed.verification_failure {
                        if let Some(mx) = telemetry::metrics() {
                            mx.verification_failures_total
                                .with_label_values(&[
                                    tenant.as_str(),
                                    source.source_type.as_str(),
                                    format.extension(),
                                ])
                                .inc();
                        }
                    }
                    fail!(failed.message);
                }
            }
        }
        // A MAC is meaningful only if we authenticate the bytes that actually
        // reached storage. Backend metadata can describe content supplied by
        // the engine rather than content read back from the object (#64), so
        // keyed mode always downloads the small manifest and checks its
        // binding before the batch may reach VERIFIED.
        if self.manifest_keyring.is_configured() {
            // When storage assigned a version, authenticate the bytes of that
            // exact immutable version — the same bytes recovery will pin to —
            // instead of whatever currently sits at the key.
            let stored_read = note_store_request(
                match stored_manifest.version_id.as_deref() {
                    Some(version) => {
                        self.backend
                            .get_manifest_pinned(&manifest_uri, version, MAX_MANIFEST_BYTES)
                            .await
                    }
                    None => {
                        self.backend
                            .get_object_bounded(&manifest_uri, MAX_MANIFEST_BYTES)
                            .await
                    }
                },
                "manifest_readback",
                [
                    tenant.as_str(),
                    source.source_type.as_str(),
                    format.extension(),
                ],
                &self.attempts,
                &self.throttles,
            );
            let stored_bytes = match stored_read {
                Ok(bytes) => bytes,
                Err(e) => fail!(format!("stored manifest download failed: {e}")),
            };
            let stored = match ParsedManifest::from_slice(&stored_bytes) {
                Ok(stored) => stored,
                Err(e) => fail!(format!("stored manifest parse failed: {e}")),
            };
            // The stored bytes' check is the one counted by key (#685): it
            // is what every later reader will repeat.
            let authentication = stored.authenticate(&self.manifest_keyring);
            authentication.count();
            if let Err(e) = authentication.into_result() {
                fail!(format!("stored manifest authentication failed: {e}"));
            }
            if stored.fields().batch_id != batch_id
                || stored.fields().manifest.uri != manifest_uri
                || stored.fields().object.uri != object_uri
            {
                fail!("stored manifest batch binding failed".to_string());
            }
        }
        metrics.verify_ms = (t.elapsed().saturating_sub(object_check_waited) + object_check_took)
            .as_millis() as u64;
        let backend_limited = obj_v.backend_limited || man_v.backend_limited;
        trace.record(
            "verification_result",
            if backend_limited {
                "size_only"
            } else {
                "strong"
            },
        );
        // Strict by default: refuse to commit on size-only (backend-limited)
        // verification. `false` is an explicit compatibility/lab opt-out.
        if backend_limited && self.config.upload.require_strong_verification {
            fail!(format!(
                "strong verification required but backend only confirmed size/existence \
                 (object: {}; manifest: {})",
                obj_v.message, man_v.message
            ));
        }
        // The authoritative post-verification status lives in the state store
        // (VERIFIED -> SOURCE_COMMITTED below). The on-disk manifest was written
        // and uploaded *before* this step (its hash must be stable), so we do
        // not re-stamp it here — querying the store is the source of truth.
        // The class goes into the ledger with the transition (#664): a
        // recovery after a restart counts the commit by it, not by what its
        // own re-check of the store finds then. The backends' own messages
        // name the check that ran (a store checksum, a read-back, size only).
        let class = if backend_limited {
            vtop_state::VerificationClass::SizeOnly
        } else {
            vtop_state::VerificationClass::Strong
        };
        if backend_limited {
            tracing::warn!(
                batch_id,
                verification_class = class.as_str(),
                object_check = %obj_v.message,
                manifest_check = %man_v.message,
                "verification_passed (backend_limited: size-only)"
            );
        } else {
            tracing::info!(
                batch_id,
                verification_class = class.as_str(),
                object_check = %obj_v.message,
                manifest_check = %man_v.message,
                "verification_passed"
            );
        }
        let t_write = Instant::now();
        self.store.mark_verified(&batch_id, class).await?;
        state_write += t_write.elapsed();
        // What the rebuild came to (#626), reported once the batch is
        // VERIFIED: an attempt that fails before is no rebuild, and counting
        // it would count every retry of an outage as a second object.
        if let Some(window) = &rebuild {
            crate::rebuild::note_rebuilt(
                window,
                &batch_id,
                source_name,
                &range,
                &object_uri,
                object_checksum.as_deref(),
                // An adopted object is the earlier attempt's own: no second
                // object, as under a derived key (#773).
                key_is_derived || adopted,
                batch.record_count,
                labels,
            );
        }
        // Counted only AFTER the store has persisted ManifestUploaded ->
        // Verified. Incrementing first would let a failed state write leave
        // verified_total claiming a verification the ledger never recorded -
        // and this counter is one half of how the invariant is checked.
        if let Some(mx) = telemetry::metrics() {
            let l = [
                tenant.as_str(),
                source.source_type.as_str(),
                format.extension(),
            ];
            mx.verified_total.with_label_values(&l).inc();
            mx.batches_total
                .with_label_values(&[l[0], l[1], l[2], BatchState::Verified.as_str()])
                .inc();
            if backend_limited {
                // Verified by size/existence under an explicit weak-mode
                // opt-out, so count it separately from strong verification.
                mx.verification_backend_limited_total
                    .with_label_values(&l)
                    .inc();
            }
        }

        // The verification receipt (#671 release B, D5): after VERIFIED is
        // durable, in this concurrent phase rather than the serial commit.
        // Never a precondition for the commit (D6): a receipt that cannot be
        // written is counted and logged, and the batch goes on to commit.
        if self.config.manifest.verification_receipts {
            let facts = crate::receipts::Facts {
                batch_id: &batch_id,
                tenant: &tenant,
                manifest_uri: &manifest_uri,
                manifest_sha256: &manifest.fields().manifest.sha256,
                manifest_version_id: stored_manifest.version_id.as_deref(),
                object_uri: &object_uri,
                object_size_bytes: compressed.size_bytes,
                checksum_algorithm: algo.as_str(),
                object_checksum: object_checksum.as_deref().unwrap_or_default(),
                // The version this attempt wrote; none for a reused object.
                object_version_id: written.as_ref().and_then(|w| w.version_id.as_deref()),
                class,
                // What the backend ran on the OBJECT (D9): native S3's
                // store checksum, or its read-back of a multipart object.
                method: obj_v.method,
                origin: vtop_core::manifest::RECEIPT_ORIGIN_ENGINE,
            };
            crate::receipts::write_after_verify(
                self.backend.as_ref(),
                &self.manifest_keyring,
                self.config,
                &self.key_notices,
                &source.source_name,
                &facts,
            )
            .await;
        }

        // Converted ONCE: per-write as_millis() truncation made eight sub-ms
        // WAL writes export as 0.
        metrics.state_write_ms = state_write.as_millis() as u64;
        trace.end();

        Ok(VerifyStep::Verified(VerifiedBatch {
            batch_id,
            object_uri,
            progress_end: read.progress_end.clone(),
            record_count: batch.record_count,
            tenant,
            source_type: source.source_type.clone(),
            format,
            metrics,
            started,
            trace,
        }))
    }

    /// VERIFIED -> SOURCE_COMMITTED. Needs `&mut` on the adapter, so it runs
    /// serially even when the verify phase above ran concurrently. This is
    /// cheap (~1ms measured) next to the stages it follows.
    async fn commit_verified(
        &self,
        adapter: &mut dyn SourceAdapter,
        v: VerifiedBatch,
    ) -> Result<BatchOutcome, VtopError> {
        let span = v.trace.span().clone();
        self.commit_traced(adapter, v).instrument(span).await
    }

    /// A VERIFIED batch whose source commit is held back (review of #626
    /// PR 2): it stays VERIFIED in the ledger, and the engine settles it
    /// later ([`Engine::settle_verified`]).
    fn hold_verified(v: VerifiedBatch) -> BatchOutcome {
        let VerifiedBatch {
            batch_id,
            object_uri,
            record_count,
            mut metrics,
            started,
            mut trace,
            ..
        } = v;
        trace.finish("held_back");
        metrics.finalize(started.elapsed().as_millis() as u64);
        BatchOutcome {
            batch_id,
            final_state: BatchState::Verified,
            committed: false,
            record_count,
            object_uri: Some(object_uri),
            metrics: Some(metrics),
        }
    }

    /// [`Pipeline::commit_verified`] inside its batch's span.
    async fn commit_traced(
        &self,
        adapter: &mut dyn SourceAdapter,
        v: VerifiedBatch,
    ) -> Result<BatchOutcome, VtopError> {
        let VerifiedBatch {
            batch_id,
            object_uri,
            progress_end,
            record_count,
            tenant,
            source_type,
            format,
            mut metrics,
            started,
            mut trace,
        } = v;

        // ---- VERIFIED -> SOURCE_COMMITTED -------------------------------
        // Only now is it legal to advance source progress.
        trace.begin(Stage::Commit);
        let t = Instant::now();
        failpoints::hit(failpoints::BEFORE_SOURCE_COMMIT);
        if let Err(e) = adapter.commit_progress(&progress_end).await {
            // Verified but commit failed: leave as VERIFIED so recovery retries
            // the commit. NEVER lose the verified object.
            tracing::error!(batch_id, error = %e, "source_commit_failed (will retry on recovery)");
            trace.fail_with("commit_failed", &e.to_string());
            metrics.finalize(started.elapsed().as_millis() as u64);
            return Ok(BatchOutcome {
                batch_id,
                final_state: BatchState::Verified,
                committed: false,
                record_count,
                object_uri: Some(object_uri),
                metrics: Some(metrics),
            });
        }
        metrics.commit_ms = t.elapsed().as_millis() as u64;
        failpoints::hit(failpoints::AFTER_SOURCE_COMMIT_BEFORE_LEDGER);
        let t_write = Instant::now();
        self.store.mark_source_committed(&batch_id).await?;
        metrics.state_write_ms += t_write.elapsed().as_millis() as u64;
        tracing::info!(batch_id, "source_committed");
        trace.finish("committed");

        metrics.finalize(started.elapsed().as_millis() as u64);

        // Export what the batch actually measured. Recorded only on the
        // committed path: commits_total must never exceed verified_total, which
        // is how the core invariant becomes observable rather than merely
        // asserted in tests.
        if let Some(mx) = telemetry::metrics() {
            let l = [tenant.as_str(), source_type.as_str(), format.extension()];
            mx.commits_total.with_label_values(&l).inc();
            mx.batches_total
                .with_label_values(&[l[0], l[1], l[2], BatchState::SourceCommitted.as_str()])
                .inc();
            mx.records_total
                .with_label_values(&l)
                .inc_by(metrics.records as u64);
            mx.bytes_in_total
                .with_label_values(&l)
                .inc_by(metrics.uncompressed_bytes);
            // A reused object put nothing on the wire (#626).
            if !metrics.object_reused {
                mx.bytes_out_total
                    .with_label_values(&l)
                    .inc_by(metrics.compressed_bytes);
            }
            mx.batch_duration_seconds
                .with_label_values(&l)
                .observe(metrics.total_ms as f64 / 1000.0);
            if metrics.compression_ratio.is_finite() && metrics.compression_ratio > 0.0 {
                mx.compression_ratio
                    .with_label_values(&l)
                    .observe(metrics.compression_ratio);
            }
            // Per-stage latency as histograms, so p95/p99 are answerable; an
            // average would hide the tail that actually pages someone.
            for (stage, ms) in [
                ("compress", metrics.compress_ms),
                ("checksum", metrics.checksum_ms),
                ("object_upload", metrics.object_upload_ms),
                ("manifest_upload", metrics.manifest_upload_ms),
                ("verify", metrics.verify_ms),
                ("commit", metrics.commit_ms),
                ("state_write", metrics.state_write_ms),
            ] {
                // A reused object made no upload; a 0 ms sample would pull
                // the upload latency distribution down.
                if stage == "object_upload" && metrics.object_reused {
                    continue;
                }
                mx.stage_duration_seconds
                    .with_label_values(&[l[0], l[1], l[2], stage])
                    .observe(ms as f64 / 1000.0);
            }
        }

        tracing::info!(
            batch_id,
            records = metrics.records,
            uncompressed_bytes = metrics.uncompressed_bytes,
            compressed_bytes = metrics.compressed_bytes,
            compression_ratio = format!("{:.2}", metrics.compression_ratio),
            total_ms = metrics.total_ms,
            // The same stage timings `process-once` prints and the
            // `vtop_stage_duration_seconds` histograms observe. `run` drops
            // its outcomes, so this line is the only place a long-running
            // engine reports them per batch (still one line per committed
            // batch, with no new label or span).
            compress_ms = metrics.compress_ms,
            checksum_ms = metrics.checksum_ms,
            object_upload_ms = metrics.object_upload_ms,
            manifest_upload_ms = metrics.manifest_upload_ms,
            verify_ms = metrics.verify_ms,
            commit_ms = metrics.commit_ms,
            state_write_ms = metrics.state_write_ms,
            object_reused = metrics.object_reused,
            records_per_sec = format!("{:.0}", metrics.records_per_sec),
            upload_mib_per_sec = format!("{:.2}", metrics.upload_mib_per_sec),
            "batch_metrics"
        );

        Ok(BatchOutcome {
            batch_id,
            final_state: BatchState::SourceCommitted,
            committed: true,
            record_count,
            object_uri: Some(object_uri),
            metrics: Some(metrics),
        })
    }
}

/// Per-source accumulation buffer that coalesces records read across multiple
/// poll cycles into one adaptive batch.
///
/// This is what wires [`AdaptiveBatcher`] (and therefore the
/// `max_batch_age_seconds` threshold) into the running engine: records are held
/// until a size/record/age threshold trips, instead of being flushed eagerly on
/// every read. Holding data here is replay-safe because nothing is persisted to
/// the state store or committed to the source until the buffer is flushed
/// through the pipeline; an unflushed buffer simply re-reads from the last
/// committed source position after a crash.
struct PendingBuffer {
    source: DiscoveredSource,
    batcher: AdaptiveBatcher,
    /// Progress marker covering the most recent read — the candidate commit
    /// point for the whole accumulated window.
    latest_end: Option<ProgressMarker>,
    first_timestamp: Option<String>,
    last_timestamp: Option<String>,
    /// Record framing for this source (whole-file/binary = verbatim). All reads
    /// for a given source share the same framing.
    verbatim: bool,
    /// The recorded end of the window this buffer rebuilds (#626), when its
    /// first read started where a window handed back started and the source
    /// bounds the re-read there. Until the buffer reaches it, no threshold,
    /// age or forced flush seals it; at it, it is sealed at once.
    rebuild_end: Option<i128>,
}

impl PendingBuffer {
    fn new(tenant: &str, source: DiscoveredSource, limits: BatchLimits) -> Self {
        let batcher = AdaptiveBatcher::new(
            tenant,
            source.source_type.clone(),
            source.source_name.clone(),
            source.format.clone(),
            limits,
        );
        Self {
            source,
            batcher,
            latest_end: None,
            first_timestamp: None,
            last_timestamp: None,
            verbatim: false,
            rebuild_end: None,
        }
    }

    /// Where the buffered window ends now, if it holds anything.
    fn end_position(&self) -> Option<i128> {
        self.latest_end.as_ref().map(end_position)
    }

    /// Whether the buffer holds a rebuilt window that has reached its
    /// recorded end (#626).
    fn rebuild_complete(&self) -> bool {
        self.rebuild_end.is_some() && self.rebuild_end == self.end_position()
    }

    /// Whether the buffer holds a rebuilt window short of its recorded end.
    fn rebuilding(&self) -> bool {
        self.rebuild_end.is_some() && !self.rebuild_complete() && !self.is_empty()
    }

    fn is_empty(&self) -> bool {
        self.batcher.is_empty()
    }

    /// Whether appending `read` would take the buffered window past a size
    /// threshold (`max_records` or `max_bytes`). If it would, the window is
    /// sealed first and the read starts the next one, so a batch holds at
    /// most `max_bytes` of records, as `batching.max_bytes` documents.
    ///
    /// Without this, `run` closed file batches at about twice `max_bytes`: a
    /// read stops at `max_bytes` counting each line's newline, the batcher
    /// counts records without it, so one full read stays just under the
    /// threshold and the next full read was appended to it. A Kafka read
    /// stops short of `max_bytes` when the next record does not fit, with the
    /// same result. `process-once` makes one read, so it never doubled.
    ///
    /// A rebuilt window (#626) is never split here: it must reproduce the
    /// recorded window, and it seals at its recorded end.
    fn would_overflow(&self, read: &ReadResult) -> bool {
        if self.is_empty() || self.rebuild_end.is_some() {
            return false;
        }
        let limits = &self.batcher.limits;
        let read_bytes: usize = read.records.iter().map(Vec::len).sum();
        self.batcher.len().saturating_add(read.records.len()) > limits.max_records
            || self.batcher.byte_len().saturating_add(read_bytes) > limits.max_bytes
    }

    /// Whether a read starting at `start` picks up exactly where the buffered
    /// window ends. Byte-offset sources are continuous by construction until
    /// a rotation or truncation restarts the file at byte 0, or a different
    /// file takes the path (#558). A Kafka read continues a window unless both
    /// name a topic id and the ids differ: two incarnations of a topic number
    /// their offsets separately, so one window of both would carry a range no
    /// marker can claim. Nor does a read that starts at or below its end.
    fn continues(&self, start: &ProgressMarker) -> bool {
        let Some(end) = self.latest_end.as_ref() else {
            return true;
        };
        // An unknown inode on either side cannot prove a change of file.
        let same_file = |a: Option<u64>, b: Option<u64>| match (a, b) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        };
        match (end, start) {
            (
                ProgressMarker::File {
                    inode: end_inode,
                    end_byte,
                    ..
                },
                ProgressMarker::File {
                    inode: start_inode,
                    start_byte,
                    ..
                },
            )
            | (
                ProgressMarker::SyslogSpool {
                    inode: end_inode,
                    end_byte,
                    ..
                },
                ProgressMarker::SyslogSpool {
                    inode: start_inode,
                    start_byte,
                    ..
                },
            ) => same_file(*end_inode, *start_inode) && end_byte == start_byte,
            // Within one log a later read starts higher. A lower start is
            // another log's, or the same one read from its beginning again:
            // the brokers named another id for the topic and then this one
            // again (review of #1189).
            (
                ProgressMarker::Kafka {
                    topic_id: end_id,
                    end_offset,
                    ..
                },
                ProgressMarker::Kafka {
                    topic_id: start_id,
                    start_offset,
                    ..
                },
            ) => {
                let other_topic = matches!((end_id, start_id), (Some(a), Some(b)) if a != b);
                !other_topic && start_offset > end_offset
            }
            _ => true,
        }
    }

    /// Append a non-empty read into the buffer. The first read's
    /// `progress_start` becomes the window start (the replayable position); the
    /// latest read's `progress_end` becomes the candidate commit point.
    fn append(&mut self, read: ReadResult) {
        self.verbatim = read.verbatim;
        let start = read.progress_start.clone();
        for record in read.records {
            // Only the first marker observed sets the window start; the rest are
            // ignored by the batcher.
            self.batcher.push(record, &start, None);
        }
        // The window's event-time range is the earliest and latest of its
        // reads' ranges, not the first read's start and the last read's end:
        // record times arrive out of order (#559).
        self.first_timestamp =
            vtop_core::event_time::earliest(self.first_timestamp.take(), read.first_timestamp);
        self.last_timestamp =
            vtop_core::event_time::latest(self.last_timestamp.take(), read.last_timestamp);
        // A spool marker's received-time range likewise covers every read of
        // the window, not only the last one's lines. The times are not part
        // of the range the adapter settles a commit by.
        let mut end = read.progress_end;
        if let Some(prev) = &self.latest_end {
            end.widen_received_times(prev);
        }
        self.latest_end = Some(end);
        if self
            .rebuild_end
            .is_some_and(|end| self.end_position() > Some(end))
        {
            // The source read past the recorded end, which a bounded read
            // never does: the window is no longer the recorded one.
            self.rebuild_end = None;
        }
    }

    /// Whether an accumulated buffer has tripped a sealing threshold
    /// (`max_records`, `max_bytes`, or `max_batch_age_seconds`).
    fn should_seal(&self, now: Instant) -> Option<SealReason> {
        self.batcher.should_seal(now)
    }

    /// Drain the buffer into a single [`ReadResult`] spanning the whole window,
    /// resetting the underlying batcher for reuse. Returns `None` if empty.
    fn drain(&mut self) -> Option<ReadResult> {
        self.rebuild_end = None;
        let end = self.latest_end.take()?;
        let batch = self.batcher.seal(end).ok()?;
        Some(ReadResult {
            records: batch.records,
            progress_start: batch.progress_start,
            progress_end: batch.progress_end,
            first_timestamp: self.first_timestamp.take(),
            last_timestamp: self.last_timestamp.take(),
            verbatim: self.verbatim,
        })
    }
}

/// Count a throttle apart from every other upload failure (#102). The batch
/// fails and replays either way; what changes is what an operator sees. A
/// store asking for less is a signal a same-rate retry only worsens, and
/// until #102's controller consumes it, the counter is how it is seen.
/// Every store request feeds the cycle's verdict (review): it is an attempt,
/// and a throttle on it is a throttle — a preflight before the first upload
/// and a read-back after the last one included, since the store asks for less
/// traffic on any of them.
fn note_store_request<T>(
    result: Result<T, VtopError>,
    stage: &str,
    labels: [&str; 3],
    attempts: &AtomicU64,
    throttles: &AtomicU64,
) -> Result<T, VtopError> {
    attempts.fetch_add(1, Ordering::Relaxed);
    if let Err(error) = &result {
        note_upload_throttle(error, stage, labels, throttles);
    }
    result
}

/// The engine's clock in whole Unix seconds, for the Object Lock checks'
/// "a date still ahead" bound (#684, #709).
fn unix_now_secs() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
    )
    .unwrap_or(i64::MAX)
}

/// What a batch's derived object key holds (#626).
#[derive(Debug, Clone, PartialEq, Eq)]
enum KeyProbe {
    /// The store says nothing is there: put the batch under it.
    Free,
    /// An object is there and verified strongly against the batch's size and
    /// digest: these bytes are already stored, reuse it.
    Holds,
    /// An object is there and does not verify against this batch.
    Differs(String),
    /// An object is there and the backend could confirm only its size.
    SizeOnly(String),
    /// An object is there and its verification failed with an error.
    Unreadable(String),
    /// The store refused or failed the check of the key (a 403 without list
    /// permission, a 5xx, a timeout): it did not say the key is absent.
    Unchecked(String),
    /// Under the Object Lock profile (#709): an object is there and holds
    /// these bytes, but it is not under the configured lock. `decision` is
    /// its `vtop_object_key_decisions_total` value.
    NotLocked { decision: &'static str, why: String },
}

impl KeyProbe {
    fn reason(&self) -> &str {
        match self {
            KeyProbe::Free | KeyProbe::Holds => "",
            KeyProbe::Differs(why)
            | KeyProbe::SizeOnly(why)
            | KeyProbe::Unreadable(why)
            | KeyProbe::Unchecked(why)
            | KeyProbe::NotLocked { why, .. } => why,
        }
    }
}

/// Look at a derived object key before writing to it (#626). A throttle is
/// returned as an error, since the store is asking for less traffic and the
/// batch is retried like any other stage's; every other failure only makes
/// the key unusable, so the batch falls back to its attempt key rather than
/// fail on a probe a backend may refuse (a HEAD without list permission is a
/// 403 on S3).
async fn probe_object_key(
    backend: &dyn UploadBackend,
    uri: &str,
    size: u64,
    checksum: Option<ObjectChecksum<'_>>,
    labels: [&str; 3],
    attempts: &AtomicU64,
    throttles: &AtomicU64,
) -> Result<KeyProbe, VtopError> {
    match note_store_request(
        backend.head_object(uri).await,
        "object_probe",
        labels,
        attempts,
        throttles,
    ) {
        Ok(_) => {}
        Err(VtopError::NotFound(_)) => return Ok(KeyProbe::Free),
        Err(e) if e.is_upload_throttle() => return Err(e),
        Err(e) => return Ok(KeyProbe::Unchecked(format!("the probe failed: {e}"))),
    }
    match note_store_request(
        backend.verify_object(uri, size, checksum).await,
        "object_probe_verify",
        labels,
        attempts,
        throttles,
    ) {
        Ok(v) if v.passed && !v.backend_limited => Ok(KeyProbe::Holds),
        Ok(v) if v.passed => Ok(KeyProbe::SizeOnly(v.message)),
        Ok(v) => Ok(KeyProbe::Differs(v.message)),
        Err(e) if e.is_upload_throttle() => Err(e),
        Err(e) => Ok(KeyProbe::Unreadable(format!(
            "an object is there and could not be verified: {e}"
        ))),
    }
}

/// Count every request a multipart upload made, and every throttle among
/// them (#668). The upload retries a part itself, so a throttle it recovered
/// from never reaches the caller as an error; without this the width
/// controller would see only a throttle the retries could not outlast.
fn note_multipart_requests(
    report: &multipart::MultipartReport,
    object_uri: &str,
    labels: [&str; 3],
    attempts: &AtomicU64,
    throttles: &AtomicU64,
) {
    attempts.fetch_add(u64::from(report.requests), Ordering::Relaxed);
    let throttled = report.throttled_requests;
    if throttled == 0 {
        return;
    }
    throttles.fetch_add(u64::from(throttled), Ordering::Relaxed);
    if let Some(mx) = telemetry::metrics() {
        mx.upload_throttled_total
            .with_label_values(&[labels[0], labels[1], labels[2], "object_upload"])
            .inc_by(u64::from(throttled));
    }
    tracing::warn!(
        event = "upload_throttled",
        stage = "object_upload",
        key = object_uri,
        throttled,
        "the store throttled {throttled} multipart request(s) for {object_uri}; each was \
         retried after a pause, and the engine narrows its upload width when \
         batching.adaptive_width is on; nothing to do unless this persists, then reduce \
         upload concurrency"
    );
}

/// The multipart metrics for one upload call (#668).
fn record_multipart(report: &multipart::MultipartReport) {
    let Some(mx) = telemetry::metrics() else {
        return;
    };
    for (result, n) in [
        ("uploaded", report.parts_uploaded),
        ("reused", report.parts_reused),
        ("retried", report.part_retries),
        ("failed", report.parts_failed),
    ] {
        if n > 0 {
            mx.multipart_parts_total
                .with_label_values(&[result])
                .inc_by(u64::from(n));
        }
    }
    for (outcome, happened) in [
        ("completed", report.completed),
        ("resumed", report.resumed),
        ("restarted", report.restarted),
    ] {
        if happened {
            mx.multipart_sessions_total
                .with_label_values(&[outcome])
                .inc();
        }
    }
    mx.multipart_bytes_reused_total.inc_by(report.bytes_reused);
}

fn note_upload_throttle(error: &VtopError, stage: &str, labels: [&str; 3], throttles: &AtomicU64) {
    if !error.is_upload_throttle() {
        return;
    }
    throttles.fetch_add(1, Ordering::Relaxed);
    if let Some(mx) = telemetry::metrics() {
        mx.upload_throttled_total
            .with_label_values(&[labels[0], labels[1], labels[2], stage])
            .inc();
    }
    tracing::warn!(stage, error = %error, "upload_throttled");
}

/// AIMD over the upload width (#102): halve on a cycle the store throttled,
/// grow by one on a clean cycle, never below the floor nor above the
/// ceiling. Every clean cycle IS the forced probe the issue demands — the
/// controller cannot settle below the ceiling while the store is quiet —
/// and the floor keeps forward progress possible however hard the store
/// throttles, which is the piece the reverted poll-window heuristic (#99)
/// was missing: that one shrank until it could not succeed and had no way
/// back. The signal is the throttle count alone, not latency: a throttle is
/// the store saying "less" in so many words, while latency needs a load
/// nobody has yet put on the store to mean anything (#102's own warning).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WidthController {
    ceiling: usize,
    floor: usize,
    current: usize,
}

impl WidthController {
    pub fn new(ceiling: usize, floor: usize) -> Self {
        Self::under_operator_ceiling(ceiling, floor, None)
    }

    /// The controller, with its bounds clamped to the operator's
    /// `upload.max_concurrency_ceiling` (#481). BOTH bounds are clamped: the
    /// ceiling so no configured width exceeds the operator's, and the floor
    /// because a minimum width is a value below which the flow refuses to
    /// yield — left unclamped it would be the way round the ceiling. Validation
    /// already refuses either contradiction; this makes the controller hold the
    /// operator's number by construction rather than by the order of checks
    /// elsewhere. `None` is exactly [`WidthController::new`]. The AIMD law
    /// itself is untouched.
    pub fn under_operator_ceiling(
        ceiling: usize,
        floor: usize,
        operator_ceiling: Option<usize>,
    ) -> Self {
        let ceiling = operator_ceiling
            .map_or(ceiling, |operator| ceiling.min(operator))
            .max(1);
        let floor = floor.clamp(1, ceiling);
        Self {
            ceiling,
            floor,
            current: ceiling,
        }
    }

    pub fn width(&self) -> usize {
        self.current
    }

    /// One cycle's verdict in, the next cycle's width out.
    pub fn observe_cycle(&mut self, throttled: bool) -> usize {
        self.current = if throttled {
            (self.current / 2).max(self.floor)
        } else {
            self.current.saturating_add(1).min(self.ceiling)
        };
        self.current
    }
}

/// A spawned task that is cancelled when its handle is dropped.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl AbortOnDrop<(Result<vtop_upload::VerificationResult, VtopError>, Duration)> {
    /// The check's answer and how long it took; a task that ended abnormally
    /// is a failed request.
    async fn join(mut self) -> (Result<vtop_upload::VerificationResult, VtopError>, Duration) {
        (&mut self.0).await.unwrap_or_else(|e| {
            (
                Err(VtopError::Upload(format!(
                    "object check ended abnormally: {e}"
                ))),
                Duration::ZERO,
            )
        })
    }
}

/// The full engine: config, streams, state store, upload backend, adapters.
pub struct Engine {
    pub config: VtopConfig,
    pub streams: StreamsConfig,
    pub store: Arc<dyn StateStore>,
    pub backend: Arc<dyn UploadBackend>,
    pub adapters: HashMap<SourceType, Box<dyn SourceAdapter>>,
    /// Runtime-only manifest keys (#685), resolved from their environment
    /// variables or files before any backend is initialized.
    manifest_keyring: Arc<ManifestKeyring>,
    /// Process-wide hardened-profile preflight cache (#135); see
    /// [`Pipeline::versioned_buckets`].
    versioned_buckets: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    /// Process-wide record of buckets whose writes are paused; see
    /// [`Pipeline::versioning_pauses`].
    versioning_pauses: Arc<crate::bucket_versioning::VersioningPauses>,
    /// Throttles counted across the process, shared into every pipeline (#102).
    throttles: Arc<AtomicU64>,
    /// Uploads issued across every pipeline, see `Pipeline::attempts`.
    attempts: Arc<AtomicU64>,
    /// The width controller (#102); consulted only when
    /// `batching.adaptive_width.enabled`.
    width: WidthController,
    /// Process-wide bucket-provisioning cells (#102); see
    /// [`Pipeline::provisioned_buckets`].
    provisioned_buckets: ProvisionedBuckets,
    /// Process-wide object-key notice limiter (#626); see
    /// [`Pipeline::key_notices`].
    key_notices: Arc<KeyNotices>,
    /// [`Pipeline::row_stamps`].
    row_stamps: Arc<crate::row_stamps::RowStamps>,
    /// Process-wide Object Lock preflight cache (#684); see
    /// [`Pipeline::locked_buckets`].
    locked_buckets: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    /// Process-wide Object Lock fallback memory (#709); see
    /// [`Pipeline::lock_fallbacks`].
    lock_fallbacks: Arc<LockFallbacks>,
    active_multipart: ActiveMultipart,
    /// Per-source accumulation buffers, keyed by `(source_type, source_name)`.
    pending: HashMap<(SourceType, String), PendingBuffer>,
    /// Set by a read cycle that returned any records; drives the adaptive
    /// inter-cycle sleep in [`Engine::run`]. Reset at the top of each cycle.
    cycle_had_data: bool,
    /// Set by a cycle in which any batch ended FAILED (or errored before
    /// VERIFIED) and was handed back to its source for re-reading. Reset at
    /// the top of each cycle by [`Engine::run`]; it keeps a failing store from
    /// being retried at read speed.
    cycle_had_failure: bool,
    /// Set by a cycle in which a batch was committed, by the pass that
    /// verified it or by a later one ([`Engine::settle_one`]). Reset at the
    /// top of each cycle by [`Engine::run`].
    cycle_had_commit: bool,
    /// Consecutive failures seen by the loop. Drives the retry backoff in
    /// [`Engine::run`]; see [`next_failure_streak`] for what ends it.
    failure_streak: u32,
    /// Last committed-history prune attempt (#128); pruning is idle-cycle
    /// only and rate-limited, so a busy pipeline never pays for it.
    last_ledger_prune: Option<std::time::Instant>,
    /// Last abandoned-multipart sweep (#668). Failed uploads keep their
    /// sessions for the replay now, so a long-running engine sweeps every
    /// [`Engine::multipart_sweep_interval`], not only at startup.
    last_multipart_sweep: Option<std::time::Instant>,
    /// VERIFIED rows this process holds and has not committed (#624): held
    /// back by recovery above a range of the same unit that is being read
    /// again, or whose source commit failed. Each is re-checked after every
    /// later pass of its source type ([`Engine::settle_verified`]). Before,
    /// only the next restart looked at them again.
    unsettled: Vec<Unsettled>,
    /// Windows handed back to their sources and not yet read again (#626):
    /// a drained window that covers exactly one of these is sealed at the
    /// instant the earlier attempt recorded, so it names the same key.
    recorded: RecordedWindows,
    /// Kafka ranges that failed and are not archived yet, for the report of
    /// what is lost when their topic is recreated ([`Engine::name_lost_ranges`]).
    failed_ranges: FailedRanges,
    /// The clock a drained window's seal instant is read from. `Utc::now`,
    /// except in tests that replay a window in another hour.
    seal_clock: SealClock,
    /// Batches sealed and handed to the pipeline whose outcome this engine
    /// has not yet acted on, per source type, in the order they were sealed.
    /// They are carried through upload and verification by tasks that
    /// outlive the cycle that sealed them, so reading goes on while earlier
    /// batches are still on the wire; commits are applied from the front of
    /// the queue only, so a batch still commits after IT is VERIFIED and
    /// after every batch sealed before it has settled.
    inflight: HashMap<SourceType, VecDeque<InFlight>>,
    /// Upload slots: at most this many batches are between seal and VERIFIED
    /// at once, whichever cycle sealed them. Sized to the upload width.
    upload_slots: Arc<tokio::sync::Semaphore>,
    /// The width `upload_slots` currently stands for.
    upload_slots_size: usize,
    /// Requests and throttles the width controller last saw (#102).
    width_seen: (u64, u64),
    /// Permits still to be withdrawn after the width narrowed while they
    /// were in use. Shared with the batch tasks: a permit handed to a waiting
    /// task is withdrawn there, so a narrower width holds for the batches
    /// already queued behind the slots as well as for the next ones.
    upload_slots_debt: Arc<AtomicUsize>,
    /// How many file sources with new data a read pass may hold, buffered
    /// and in flight together ([`MAX_FILE_SOURCES_PER_PASS`], #736). A field
    /// so a test can make it small.
    file_sources_per_pass: usize,
    /// Set for the shutdown flush: a flush finishes what is buffered and
    /// takes in no new files (review of #1046, N3).
    shutting_down: bool,
    /// Per file and spool source type, what [`Engine::run_until`] still seals
    /// early after its start (#736). Empty before it, and once that is done.
    catch_up: HashMap<SourceType, CatchUp>,
    /// How many files with new data the last file pass left for a later one
    /// (#736), for `process-once` to report.
    files_left: usize,
    /// How many sources the last pass could not read, or every pass of the
    /// last [`Engine::process_once`], for `process-once` to report: such a
    /// source may hold data nothing archived (#736).
    sources_not_read: usize,
    /// Per source type, which sources' failed reads were logged lately: one
    /// that cannot be read fails on every pass.
    read_warnings: HashMap<SourceType, WarnLimiter>,
    /// What the same passes found of files that had changed before their
    /// turn (#736). The lost ones are among the sources not read.
    lost_while_left: LostWhileLeft,
    /// See [`Self::files_left_behind`].
    files_left_behind: usize,
    /// The batches a [`Engine::process_once`] settled that ended in an error.
    settled_before_error: Vec<BatchOutcome>,
    /// Set for each pass of [`Engine::process_once`], to be filled with the
    /// sources the pass did not finish with (#736). `None` in `run`, whose
    /// next pass lists every source again.
    left: Option<LeftBehind>,
    /// The sources the next pass reads, in place of all that are found.
    only: Option<Vec<DiscoveredSource>>,
    /// Exclusive work-dir lock held for the engine's lifetime (#66).
    /// Held only by [`Engine::new_exclusive`] instances; empty for read-only
    /// construction (#66).
    _instance_locks: Vec<InstanceLock>,
}

/// A window's ledger row written when it was queued (#924): its format and
/// the batch id the row was written under, handed to the window's task so it
/// carries the batch on under that id instead of building a new one.
#[derive(Debug, Clone)]
pub(crate) struct QueuedRow {
    pub(crate) format: vtop_core::types::TelemetryFormat,
    pub(crate) batch_id: String,
}

/// One sealed batch between seal and settlement; see [`Engine::inflight`].
struct InFlight {
    /// The unit (Kafka partition, file at its inode) the window was read from.
    unit: String,
    window: Box<RecordedWindow>,
    /// The window's uncompressed bytes, held in memory until it settles.
    bytes: usize,
    /// A window of the same unit sealed BEFORE this one did not reach
    /// VERIFIED and was handed back: this window's range is read again, so it
    /// must not commit. If it verifies it is held, as an in-cycle hold was
    /// (#626 PR 2); if it fails, it hands nothing back (the rewind below it
    /// covers it).
    superseded: bool,
    /// Superseded, and the rewind below it was refused: nothing reads its
    /// range again, so if it fails too, that is reported as its own loss.
    not_read_again: bool,
    /// Set once this window's failure has been acted on.
    failure_handled: bool,
    task: Option<tokio::task::JoinHandle<Result<VerifyStep, VtopError>>>,
    result: Option<Result<VerifyStep, VtopError>>,
}

/// How long [`Engine::wait_for_inflight`] waits.
enum Wait {
    /// Every batch task of the source type.
    All,
    /// Until any one has finished, or the limit has passed.
    Any(Option<Duration>),
}

/// A batch task's result; a task that panicked or was cancelled is an error
/// before VERIFIED, whose range is handed back like any other.
fn joined(
    result: Result<Result<VerifyStep, VtopError>, tokio::task::JoinError>,
) -> Result<VerifyStep, VtopError> {
    result.unwrap_or_else(|e| {
        Err(VtopError::Other(format!(
            "batch task ended abnormally: {e}"
        )))
    })
}

impl InFlight {
    fn failed(&self) -> bool {
        match &self.result {
            Some(Ok(VerifyStep::Finished(outcome))) => outcome.final_state == BatchState::Failed,
            Some(Ok(VerifyStep::Verified(_))) | None => false,
            Some(Err(_)) => true,
        }
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        // A batch task outliving its engine would go on writing the ledger
        // of an engine that is gone. Cut it off, as dropping the engine's
        // future cut off a batch before tasks carried them: whatever it had
        // reached is recovered or re-read on the next start, as after a crash.
        for queue in self.inflight.values() {
            for entry in queue {
                if let Some(task) = &entry.task {
                    task.abort();
                }
            }
        }
    }
}

/// [`Pipeline`]'s context, owned, so a batch task can carry it.
#[derive(Clone)]
struct OwnedPipeline {
    store: Arc<dyn StateStore>,
    backend: Arc<dyn UploadBackend>,
    config: Arc<VtopConfig>,
    manifest_keyring: Arc<ManifestKeyring>,
    versioned_buckets: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    /// The engine's bucket-versioning pauses (#883), shared, so a batch task
    /// and the engine see one pause per bucket.
    versioning_pauses: Arc<crate::bucket_versioning::VersioningPauses>,
    throttles: Arc<AtomicU64>,
    attempts: Arc<AtomicU64>,
    provisioned_buckets: ProvisionedBuckets,
    key_notices: Arc<KeyNotices>,
    row_stamps: Arc<crate::row_stamps::RowStamps>,
    locked_buckets: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    lock_fallbacks: Arc<LockFallbacks>,
    active_multipart: ActiveMultipart,
}

impl OwnedPipeline {
    fn pipeline(&self) -> Pipeline<'_> {
        Pipeline {
            store: self.store.as_ref(),
            backend: Arc::clone(&self.backend),
            config: &self.config,
            manifest_keyring: Arc::clone(&self.manifest_keyring),
            versioned_buckets: Arc::clone(&self.versioned_buckets),
            versioning_pauses: Arc::clone(&self.versioning_pauses),
            throttles: Arc::clone(&self.throttles),
            attempts: Arc::clone(&self.attempts),
            provisioned_buckets: Arc::clone(&self.provisioned_buckets),
            key_notices: Arc::clone(&self.key_notices),
            row_stamps: Arc::clone(&self.row_stamps),
            locked_buckets: Arc::clone(&self.locked_buckets),
            lock_fallbacks: Arc::clone(&self.lock_fallbacks),
            active_multipart: Arc::clone(&self.active_multipart),
        }
    }
}

/// A source whose newest ledger row is another one by `created_at` than by the
/// order the rows were written in (#714): an engine of an earlier release
/// stamped them with a clock that was set back.
#[derive(Debug, PartialEq, Eq)]
struct Disagreement {
    source: String,
    /// Where it resumes, and the other row's end: bytes, or for Kafka the last
    /// offset archived.
    resumes_at: i128,
    passed_over: i128,
}

impl Disagreement {
    fn of_file(cursor: &vtop_state::CommittedCursor) -> Option<Self> {
        let passed_over = cursor.passed_over?;
        // A file that is gone is not read, whatever its rows say; it would be
        // named at every start for as long as its rows are kept.
        if !std::path::Path::new(&cursor.path).exists() {
            return None;
        }
        Some(Self {
            source: cursor.path.clone(),
            resumes_at: cursor.end_byte.into(),
            passed_over: passed_over.into(),
        })
    }

    #[cfg_attr(not(feature = "kafka"), allow(dead_code))]
    fn of_partition(offset: &vtop_state::CommittedKafkaOffset) -> Option<Self> {
        Some(Self {
            source: format!("{}/{}", offset.topic, offset.partition),
            resumes_at: offset.end_offset.into(),
            passed_over: offset.passed_over?.into(),
        })
    }
}

/// How many sources [`warn_of_disagreements`] names one by one.
const DISAGREEMENTS_NAMED: usize = 10;

/// One WARN per source, for the first [`DISAGREEMENTS_NAMED`], and one for the
/// rest together: a clock set back under many sources must not fill the log
/// at every start.
fn warn_of_disagreements(disagreements: &[Disagreement]) {
    for d in disagreements.iter().take(DISAGREEMENTS_NAMED) {
        tracing::warn!(
            event = "ledger_order_disagrees",
            source = %d.source,
            resumes_at = %d.resumes_at,
            passed_over = %d.passed_over,
            "the ledger holds two newest rows for {}, one by the time they were created and one by \
             the order they were written in. This host's clock was set back while an earlier \
             release archived it. The engine resumes at {}, not at {}, or at the start of a file \
             that is not the one archived last: lines may be archived a second time and none is \
             skipped. It ends with the next batch committed for it. An earlier restart may have \
             resumed at the wrong one and skipped lines: the troubleshooting page has a query \
             that shows it, under 'The host's clock was set back'",
            d.source,
            d.resumes_at,
            d.passed_over,
        );
    }
    let rest = disagreements.len().saturating_sub(DISAGREEMENTS_NAMED);
    if rest > 0 {
        tracing::warn!(
            event = "ledger_order_disagrees",
            sources = rest,
            "the same holds for {rest} more sources: lines may be archived a second time and none is \
             skipped"
        );
    }
}

/// Where a drained window's seal instant comes from; see
/// [`Engine::set_seal_clock`].
type SealClock = Arc<dyn Fn() -> chrono::DateTime<Utc> + Send + Sync>;

/// An OS-level exclusive lock held for the engine's lifetime and released
/// automatically on drop or process death (#66).
///
/// The engine is SINGLE-INSTANCE per state store: without claim/lease/fencing
/// (#93, HA plan Phase 5), two engines over the same store would both list the
/// same incomplete batches, both recover them, and both commit source
/// progress — duplicate ingestion at best, double-commit at worst.
///
/// The exclusion is keyed by BOTH shared resources: the state store (the real
/// hazard — two work dirs pointing at one SQLite file must still exclude each
/// other) and the work dir (shared temp objects/manifests). It CANNOT see a
/// second engine on another host pointed at the same Postgres — that
/// configuration is warned about at startup and remains unsupported until #93.
struct InstanceLock {
    _file: std::fs::File,
}

/// Strip a case-insensitive `sqlite:`/`sqlite://` scheme prefix.
fn strip_sqlite_scheme(s: &str) -> &str {
    for p in ["sqlite://", "sqlite:"] {
        if s.len() >= p.len() && s[..p.len()].eq_ignore_ascii_case(p) {
            return &s[p.len()..];
        }
    }
    s
}

/// The lock file representing a state store's identity on THIS host, or `None`
/// when no cross-process exclusion is needed (`:memory:` is per-process).
///
/// SQLite: a sibling lock next to the (parent-canonicalized) database file, so
/// two spellings of the same path collide. Postgres: a temp-dir lock keyed by
/// the connection string's digest — same-host protection only; the cross-host
/// gap is documented and tracked in #93.
fn state_store_lock_path(state_store: &str) -> Option<std::path::PathBuf> {
    let s = state_store.trim();
    let lower = s.to_ascii_lowercase();
    if lower.starts_with("postgres") {
        let digest = vtop_core::checksum::sha256_bytes(s.as_bytes());
        return Some(std::env::temp_dir().join(format!("vtop-pg-{}.lock", &digest[..16])));
    }
    let path = strip_sqlite_scheme(s);
    if path.trim_start_matches('/').starts_with(":memory:") || path == "memory:" {
        return None;
    }
    let pb = std::path::Path::new(path);
    let canon = pb
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .and_then(|d| d.canonicalize().ok())
        .map(|d| d.join(pb.file_name().unwrap_or_default()))
        .unwrap_or_else(|| pb.to_path_buf());
    Some(std::path::PathBuf::from(format!(
        "{}.vtop.lock",
        canon.display()
    )))
}

fn acquire_lock_file(path: &std::path::Path) -> Result<InstanceLock, VtopError> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)?;
    match file.try_lock() {
        Ok(()) => Ok(InstanceLock { _file: file }),
        Err(std::fs::TryLockError::WouldBlock) => Err(VtopError::Config(format!(
            "another VTOP engine already holds {} — multi-instance operation is \
             UNSUPPORTED (single engine per state store; see #66, HA plan Phase 5/#93)",
            path.display()
        ))),
        Err(std::fs::TryLockError::Error(e)) => Err(e.into()),
    }
}

/// Acquire every exclusion lock a MUTATING engine must hold (#66).
fn acquire_instance_locks(
    config: &VtopConfig,
    state_store: &ResolvedStateStore,
) -> Result<Vec<InstanceLock>, VtopError> {
    let mut locks = Vec::new();
    // The state store is the resource whose double-use corrupts progress.
    if let Some(store_lock) = state_store_lock_path(state_store.expose_secret()) {
        locks.push(acquire_lock_file(&store_lock)?);
    }
    // The work dir holds in-flight objects/manifests; sharing it is also a
    // misconfiguration even with distinct stores.
    let work_dir = std::path::Path::new(&config.engine.work_dir);
    std::fs::create_dir_all(work_dir)?;
    locks.push(acquire_lock_file(&work_dir.join(".vtop.instance.lock"))?);
    Ok(locks)
}

/// Refuse a SQLite ledger, `-wal` or `-shm` file other users can reach
/// (#733), all of them in one message. Existing files only: a new ledger is
/// created owner-only by the store. Nothing for PostgreSQL.
pub(crate) fn check_sqlite_files(
    config: &VtopConfig,
    state_store: &vtop_core::config::ResolvedStateStore,
) -> Result<(), VtopError> {
    match vtop_core::config::sqlite_ledger_file(state_store.expose_secret()) {
        Some(database) => vtop_core::secret_file::enforce_all(
            &vtop_core::secret_file::sqlite_files(&database),
            &config.secret_policy(),
        )
        .map_err(VtopError::Config),
        None => Ok(()),
    }
}

/// Refuse a SQLite ledger whose file is not there, for a command that judges
/// or prunes what a ledger holds: opening the ledger creates it, and the
/// command would then report on the empty one. Nothing for PostgreSQL, where
/// a missing table is an error, and for an in-memory ledger.
pub(crate) fn require_ledger_file(state_store: &ResolvedStateStore) -> Result<(), VtopError> {
    let Some(file) = vtop_core::config::sqlite_ledger_file(state_store.expose_secret()) else {
        return Ok(());
    };
    // A link whose target is gone, as with a volume that is not mounted.
    let leads_to = std::fs::read_link(&file)
        .map(|target| format!(" (a link to {})", target.display()))
        .unwrap_or_default();
    match std::fs::metadata(&file) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(VtopError::Other(format!(
            "there is no ledger at {}{leads_to}. Nothing was run and no ledger was created. \
             The engine creates it when it first starts: check engine.state_store in the \
             config, and whether the file was moved",
            file.display()
        ))),
        // Another error is for the open to report, with its own message.
        _ => Ok(()),
    }
}

/// The state store, every request bounded by `engine.state_store_timeout_seconds`
/// (#556). One function for every path that opens the ledger - the engine and
/// `vtopctl prune-ledger` alike - so none can fall back to the default bound
/// while the operator configured another (review of #568), and none can open
/// a SQLite ledger other users can reach (#733).
pub(crate) async fn connect_configured_store(
    config: &VtopConfig,
    state_store: &vtop_core::config::ResolvedStateStore,
) -> Result<Box<dyn StateStore>, VtopError> {
    check_sqlite_files(config, state_store)?;
    let engine = &config.engine;
    let store = connect_state_store_with_deadline(
        state_store.expose_secret(),
        Duration::from_secs(engine.state_store_timeout_seconds),
    )
    .await?;
    // A test build puts the ledger failpoints around every transition
    // (#725); a release build has no such code.
    #[cfg(feature = "failpoints")]
    let store: Box<dyn StateStore> = Box::new(crate::failpoints::wrap::Ledger(store));
    Ok(store)
}

/// Every file the config names that holds a secret or the ledger, checked
/// together before any is read (#733), so a refusal names all of the
/// offenders at once. The readers check again, which covers a ledger named
/// through `env:` or `file:` and any path that does not come through here.
fn preflight_secret_files(config: &VtopConfig) -> Result<(), VtopError> {
    vtop_core::secret_file::enforce_all(&config.secret_files(), &config.secret_policy())
        .map_err(VtopError::Config)
}

impl Engine {
    /// Build an engine for MUTATING use (`run`, `process-once`, `replay`):
    /// refuses to start while another engine holds the same state store or
    /// work dir on this host (#66). A shared NETWORK store (Postgres) on other
    /// hosts is invisible to a file lock: warned loudly until #93 adds real
    /// claim/lease semantics.
    pub async fn new_exclusive(
        config: VtopConfig,
        streams: StreamsConfig,
    ) -> Result<Self, VtopError> {
        // Before anything is opened: an unknown point refuses to start. A
        // no-op that reads nothing in a build without the feature (#725).
        crate::failpoints::arm_from_env()?;
        config.validate()?;
        streams.validate(&config)?;
        preflight_secret_files(&config)?;
        let state_store = config.resolve_state_store()?;
        let locks = acquire_instance_locks(&config, &state_store)?;
        let cleanup = cleanup_work_dir(
            std::path::Path::new(&config.engine.work_dir),
            Duration::from_secs(config.engine.work_retention_seconds),
            config.engine.work_max_bytes,
        )?;
        if cleanup.removed_files > 0 {
            tracing::info!(
                removed_files = cleanup.removed_files,
                removed_bytes = cleanup.removed_bytes,
                retained_bytes = cleanup.retained_bytes,
                "cleaned stale work-directory artifacts"
            );
        }
        if state_store.is_postgres() {
            tracing::warn!(
                "state store is Postgres: the engine is SINGLE-INSTANCE per state \
                 store, and host-local locks cannot see engines on OTHER hosts. \
                 Do not run replicas against this database (see #66/#93)"
            );
        }
        verification_mode::announce(&config, &streams);
        let mut engine = Self::new_with_state_store(config, streams, state_store).await?;
        engine._instance_locks = locks;
        // The S3 Object Lock profile's startup check (#684), before any
        // recovery or batch can write an object.
        // And the hardened profile's versioning check (#722), so a bucket
        // that cannot keep the pinned manifest versions refuses startup
        // instead of failing every batch.
        engine.preflight_buckets().await?;
        // Reclaim multipart sessions no source will replay (#482, review):
        // a crash mid-upload leaves a *.multipart.json and a live upload id,
        // and since #668 a failed upload keeps its session for the replay.
        // The abandonment sweep frees the ones nobody resumed, under the
        // instance lock, best-effort; sessions younger than the abandon
        // window are left for the replay. It runs here and then periodically
        // from `run_until`.
        engine.sweep_abandoned_multipart().await;
        Ok(engine)
    }

    /// Build the engine from parsed config + streams, initializing the state
    /// store, the upload backend, and every enabled source adapter.
    ///
    /// Takes NO instance lock: read-only commands (`status`, `list-batches`,
    /// `discover`, `verify-manifest`) must work while the service runs — they
    /// cannot perform the recovery/commit races the lock exists to prevent.
    /// Anything that mutates goes through [`Engine::new_exclusive`].
    pub async fn new(config: VtopConfig, streams: StreamsConfig) -> Result<Self, VtopError> {
        let state_store = Self::checked(&config, &streams)?;
        Self::new_with_state_store(config, streams, state_store).await
    }

    /// [`Engine::new`], refused when the SQLite ledger's file is missing
    /// ([`require_ledger_file`]).
    pub async fn new_on_existing_ledger(
        config: VtopConfig,
        streams: StreamsConfig,
    ) -> Result<Self, VtopError> {
        let state_store = Self::checked(&config, &streams)?;
        require_ledger_file(&state_store)?;
        Self::new_with_state_store(config, streams, state_store).await
    }

    fn checked(
        config: &VtopConfig,
        streams: &StreamsConfig,
    ) -> Result<ResolvedStateStore, VtopError> {
        config.validate()?;
        streams.validate(config)?;
        preflight_secret_files(config)?;
        config.resolve_state_store()
    }

    async fn new_with_state_store(
        config: VtopConfig,
        streams: StreamsConfig,
        state_store: ResolvedStateStore,
    ) -> Result<Self, VtopError> {
        // #128: automatic pruning needs DELETE on the ledger. The documented
        // PostgreSQL runtime identity deliberately lacks it (least
        // privilege), so an enabled policy there would fail-and-retry
        // forever. Fail fast and point at the maintenance path instead.
        if config.engine.ledger_retention_days.is_some() && state_store.is_postgres() {
            return Err(VtopError::Config(
                "engine.ledger_retention_days requires DELETE on the ledger, which the \
                 PostgreSQL runtime identity deliberately lacks; unset it and schedule \
                 `vtopctl prune-ledger` with a maintenance identity instead"
                    .into(),
            ));
        }

        let manifest_keyring = Arc::new(config.resolve_manifest_keyring()?);
        let store = connect_configured_store(&config, &state_store).await?;
        let backend = vtop_upload::build_backend(&config.upload).await?;
        // `mid_object_put` sits inside the multipart upload (#725).
        #[cfg(feature = "failpoints")]
        let backend: Arc<dyn UploadBackend> = Arc::new(crate::failpoints::wrap::Backend(backend));

        let mut adapters: HashMap<SourceType, Box<dyn SourceAdapter>> = HashMap::new();
        if let Some(k) = &config.sources.kafka {
            if k.enabled {
                #[cfg(feature = "kafka")]
                {
                    let fmt = default_format_for(&streams, SourceType::Kafka);
                    adapters.insert(
                        SourceType::Kafka,
                        Box::new(KafkaSource::new(k.clone(), fmt)?),
                    );
                }
                #[cfg(not(feature = "kafka"))]
                return Err(VtopError::Config(
                    "Kafka source is enabled, but this build omits the `kafka` feature".to_owned(),
                ));
            }
        }
        if let Some(f) = &config.sources.file {
            if f.enabled {
                if f.delete_after_commit && !cfg!(unix) {
                    // Said at startup, not first when a file is due (#619).
                    // Without inode numbers no file can be proven to be the
                    // one a batch read, so none is ever deleted, whatever
                    // delete_without_open_check says (review of #689).
                    tracing::warn!(
                        "sources.file.delete_after_commit is set, but this platform has no \
                         inode numbers to prove a file is the one archived, so no file is ever \
                         deleted"
                    );
                } else if f.delete_after_commit
                    && !f.delete_without_open_check
                    && !cfg!(target_os = "linux")
                {
                    tracing::warn!(
                        "sources.file.delete_after_commit is set, but this platform has no check \
                         that no process holds a file open (the engine uses Linux write leases), \
                         so fully archived files are KEPT; set \
                         sources.file.delete_without_open_check: true to delete them on the quiet \
                         period alone"
                    );
                }
                let fmt = default_format_for(&streams, SourceType::File);
                adapters.insert(
                    SourceType::File,
                    Box::new(
                        FileSource::with_mode(
                            f.paths.clone(),
                            fmt,
                            f.delete_after_commit,
                            f.whole_file,
                        )
                        .with_delete_quiet_period(Duration::from_secs(f.delete_quiet_seconds))
                        .with_delete_without_open_check(f.delete_without_open_check),
                    ),
                );
            }
        }
        if let Some(s) = &config.sources.syslog_spool {
            if s.enabled {
                adapters.insert(
                    SourceType::SyslogSpool,
                    Box::new(SyslogSpoolSource::new(s.paths.clone())),
                );
            }
        }

        prime_source_counters(&config, &streams, adapters.keys());
        prime_multipart_counters();

        // The active transport's max_concurrency narrows the batch ceiling by
        // MINIMUM (#480): the WidthController ceiling is the RESOLVED value, so
        // an accepted upload.transports.<t>.max_concurrency actually bounds
        // object concurrency at runtime rather than being recorded and ignored.
        // Gated on the backend — only s3_native routes through the seam, so a
        // stray tuning block on a mock/localfs/command backend never alters the
        // global batch pipeline (resolved_upload_ceiling).
        let resolved_ceiling = config
            .upload
            .resolved_upload_ceiling(config.batching.max_concurrent_batches);
        let width = WidthController::under_operator_ceiling(
            resolved_ceiling,
            config.batching.adaptive_width.min_width,
            config.upload.max_concurrency_ceiling,
        );
        let upload_slots = Arc::new(tokio::sync::Semaphore::new(width.width().max(1)));
        let upload_slots_size = width.width().max(1);
        Ok(Self {
            config,
            streams,
            store: Arc::from(store),
            backend,
            adapters,
            manifest_keyring,
            versioned_buckets: Arc::default(),
            versioning_pauses: Arc::default(),
            throttles: Arc::default(),
            attempts: Arc::default(),
            width,
            provisioned_buckets: Arc::default(),
            key_notices: Arc::default(),
            row_stamps: Arc::new(crate::row_stamps::RowStamps::new(state_store.is_postgres())),
            locked_buckets: Arc::default(),
            lock_fallbacks: Arc::default(),
            active_multipart: Arc::default(),
            pending: HashMap::new(),
            cycle_had_data: false,
            cycle_had_failure: false,
            cycle_had_commit: false,
            failure_streak: 0,
            last_ledger_prune: None,
            last_multipart_sweep: None,
            unsettled: Vec::new(),
            recorded: RecordedWindows::default(),
            failed_ranges: FailedRanges::default(),
            seal_clock: Arc::new(Utc::now),
            inflight: HashMap::new(),
            upload_slots,
            upload_slots_size,
            width_seen: (0, 0),
            upload_slots_debt: Arc::new(AtomicUsize::new(0)),
            file_sources_per_pass: MAX_FILE_SOURCES_PER_PASS,
            shutting_down: false,
            catch_up: HashMap::new(),
            files_left: 0,
            sources_not_read: 0,
            read_warnings: HashMap::new(),
            lost_while_left: LostWhileLeft::default(),
            files_left_behind: 0,
            settled_before_error: Vec::new(),
            left: None,
            only: None,
            _instance_locks: Vec::new(),
        })
    }

    /// Read drained windows' seal instants, and the time their ledger rows are
    /// created at, from `clock` instead of the wall clock. For tests: a
    /// replay in a later hour is otherwise an hour's wait, and a clock that is
    /// set back needs a host of its own.
    #[doc(hidden)]
    pub fn set_seal_clock(
        &mut self,
        clock: impl Fn() -> chrono::DateTime<Utc> + Send + Sync + 'static,
    ) {
        self.seal_clock = Arc::new(clock);
    }

    /// The S3 Object Lock profile's startup check (#684).
    ///
    /// Run by [`Engine::new_exclusive`], so every mutating command (`run`,
    /// `process-once`, `replay`) refuses to start against a literal bucket
    /// without Object Lock, or a backend that does not apply the configured
    /// lock, before anything is read or written. With the profile unset it
    /// only sets `vtop_object_lock_mode{mode="off"}`.
    pub async fn preflight_object_lock(&self) -> Result<(), VtopError> {
        crate::object_lock::preflight(&self.config, self.backend.as_ref(), &self.locked_buckets)
            .await
    }

    /// Both bucket checks at startup, in their order (#722, review of #770):
    /// the Object Lock check first, so a store without Object Lock is refused
    /// for that and not for the versioning it usually lacks too, then the
    /// hardened profile's versioning check.
    pub async fn preflight_buckets(&self) -> Result<(), VtopError> {
        self.preflight_object_lock().await?;
        self.preflight_bucket_versioning().await
    }

    /// The hardened manifest profile's startup check (#722).
    ///
    /// Run by [`Engine::new_exclusive`] after the Object Lock check (so a
    /// store without Object Lock is refused for that, not for the versioning
    /// it also lacks): with `upload.require_object_versioning` set, refuses a
    /// backend that cannot address object versions, and a literal bucket the
    /// store says does not keep versions, before anything is read or
    /// written. A templated bucket, and one the store could not answer for,
    /// are checked at their first upload.
    pub async fn preflight_bucket_versioning(&self) -> Result<(), VtopError> {
        crate::bucket_versioning::preflight(
            &self.config,
            self.backend.as_ref(),
            &self.versioned_buckets,
        )
        .await
    }

    /// Batching thresholds (records / bytes / age) from config.
    fn batch_limits(&self) -> BatchLimits {
        BatchLimits {
            max_records: self.config.batching.max_records,
            max_bytes: self.config.batching.max_bytes,
            max_batch_age_seconds: self.config.batching.max_batch_age_seconds,
        }
    }

    fn owned_pipeline(&self) -> OwnedPipeline {
        OwnedPipeline {
            store: Arc::clone(&self.store),
            backend: Arc::clone(&self.backend),
            config: Arc::new(self.config.clone()),
            manifest_keyring: Arc::clone(&self.manifest_keyring),
            versioned_buckets: Arc::clone(&self.versioned_buckets),
            versioning_pauses: Arc::clone(&self.versioning_pauses),
            throttles: Arc::clone(&self.throttles),
            attempts: Arc::clone(&self.attempts),
            provisioned_buckets: Arc::clone(&self.provisioned_buckets),
            key_notices: Arc::clone(&self.key_notices),
            row_stamps: Arc::clone(&self.row_stamps),
            locked_buckets: Arc::clone(&self.locked_buckets),
            lock_fallbacks: Arc::clone(&self.lock_fallbacks),
            active_multipart: Arc::clone(&self.active_multipart),
        }
    }

    fn pipeline(&self) -> Pipeline<'_> {
        Pipeline {
            store: self.store.as_ref(),
            backend: self.backend.clone(),
            config: &self.config,
            manifest_keyring: Arc::clone(&self.manifest_keyring),
            versioned_buckets: Arc::clone(&self.versioned_buckets),
            versioning_pauses: Arc::clone(&self.versioning_pauses),
            throttles: Arc::clone(&self.throttles),
            attempts: Arc::clone(&self.attempts),
            provisioned_buckets: Arc::clone(&self.provisioned_buckets),
            key_notices: Arc::clone(&self.key_notices),
            row_stamps: Arc::clone(&self.row_stamps),
            locked_buckets: Arc::clone(&self.locked_buckets),
            lock_fallbacks: Arc::clone(&self.lock_fallbacks),
            active_multipart: Arc::clone(&self.active_multipart),
        }
    }

    /// Set how long a replay withholds a new fallback object after the last
    /// one it wrote for the same range turned out unusable (#709; five
    /// minutes otherwise). For tests: configuration does not expose it.
    #[doc(hidden)]
    pub fn set_lock_fallback_cooldown(&self, cooldown: Duration) {
        *self.lock_fallbacks.cooldown.lock().unwrap() = cooldown;
    }

    /// The upload width the next cycle will use (#102).
    pub(crate) fn upload_width(&self) -> usize {
        if self.config.batching.adaptive_width.enabled {
            self.width.width()
        } else {
            // Fixed width: the RESOLVED ceiling (#480), so the active
            // transport's max_concurrency narrows it here too — not just when
            // adaptive width is on. Backend-gated (s3_native only).
            // And under the operator's ceiling (#481), for the same reason the
            // controller is: by construction, not only by validation.
            let resolved = self
                .config
                .upload
                .resolved_upload_ceiling(self.config.batching.max_concurrent_batches);
            self.config
                .upload
                .max_concurrency_ceiling
                .map_or(resolved, |operator| resolved.min(operator))
                .max(1)
        }
    }

    /// Keys used by read-only manifest verification (#685); empty when
    /// authentication is not configured.
    pub(crate) fn manifest_keyring(&self) -> &ManifestKeyring {
        &self.manifest_keyring
    }

    /// Scrub committed `rows` against this engine's store, authenticating
    /// manifests with its keys (#628, #685). The keys stay inside the
    /// engine: a caller gets the report, never the secret it could forge
    /// manifests with. The guard below fails to compile if the key accessor is ever
    /// made public again (review of #652):
    ///
    /// ```compile_fail
    /// fn leak(engine: &vtop_cli::Engine) {
    ///     let _ = engine.manifest_keyring();
    /// }
    /// ```
    pub async fn scrub(
        &self,
        rows: Vec<crate::scrub::ScrubRow>,
        opts: &crate::scrub::ScrubOptions,
    ) -> Result<crate::scrub::ScrubReport, VtopError> {
        crate::scrub::scrub(self.backend.as_ref(), &self.manifest_keyring, rows, opts).await
    }

    /// [`Engine::scrub`] under locks the caller holds until it has published
    /// (`vtopctl scrub`, review of #652); the cursor's final position past a
    /// finding comes back pending, for the caller to commit after publishing.
    pub(crate) async fn scrub_held(
        &self,
        batches: crate::scrub::CommittedBatches<'_>,
        opts: &crate::scrub::ScrubOptions,
        held: &crate::scrub::RunLock,
    ) -> Result<crate::scrub::ScrubReport, VtopError> {
        crate::scrub::scrub_held(
            self.backend.as_ref(),
            &self.manifest_keyring,
            batches,
            opts,
            held,
        )
        .await
    }

    /// Enumerate all sources across all enabled adapters.
    pub async fn discover(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
        let mut all = Vec::new();
        for adapter in self.adapters.values() {
            match adapter.discover_sources().await {
                Ok(mut s) => all.append(&mut s),
                Err(e) => tracing::warn!(error = %e, "source discovery failed for an adapter"),
            }
        }
        Ok(all)
    }

    /// Read every source of the given type once and flush every buffer that
    /// has records. This is the single-shot entry point used by the
    /// `process-once` CLI command and the integration tests: whatever is read
    /// (plus anything already buffered) is sealed and pushed through the
    /// pipeline immediately.
    ///
    /// It makes another pass for three reasons, over those sources alone:
    ///
    /// - One read pass takes in a bounded number of files with new data
    ///   ([`MAX_FILE_SOURCES_PER_PASS`], #736). The first pass looks at every
    ///   file, and each later one reads the files the one before left for its
    ///   bound, once the batches of that one have settled. So each file is
    ///   tried once, as when one pass read them all.
    /// - A range an earlier attempt failed on is rebuilt as it was cut (#626)
    ///   and is not sealed short of its end. One read may not reach that end:
    ///   the limits were lowered since, or `run` had filled it from several
    ///   reads. It is read on until it does. A `process-once` that stopped
    ///   after one read dropped what it had, and so did every one after it.
    /// - A read that goes on into a file, past a rebuilt range or from where a
    ///   renamed file was archived to, has only what the first read left of
    ///   its budget. When that is not enough the file is read once more, with
    ///   a whole one, and that read says whether it can be read.
    ///
    /// Each pass therefore has fewer files than the one before, takes a
    /// rebuilt range further than any pass did, or reads a file on for the
    /// only time, so it ends however fast data is added.
    ///
    /// A batch that fails is reported and does not end it. A fresh
    /// `process-once` starts at the head of the list, so ending there would
    /// keep a file that fails every time in the way of every file after it.
    ///
    /// A pass that returns an error does not end it either; the first error
    /// is returned once every file has been tried, and the batches that
    /// settled are kept ([`Self::take_settled_before_error`]).
    pub async fn process_once(
        &mut self,
        source_type: SourceType,
    ) -> Result<Vec<BatchOutcome>, VtopError> {
        let mut outcomes = Vec::new();
        let mut first_err: Option<VtopError> = None;
        let mut not_read = 0;
        let mut lost = LostWhileLeft::default();
        let mut given = usize::MAX;
        // How far each rebuilt range has been read, by its buffer's name.
        let mut rebuilt: HashMap<String, i128> = HashMap::new();
        // The sources read on once more.
        let mut read_on = std::collections::HashSet::new();
        self.files_left = 0;
        self.sources_not_read = 0;
        loop {
            self.left = Some(LeftBehind::default());
            let result = self.run_source(source_type.clone(), true).await;
            not_read += self.sources_not_read;
            lost.unnamed += self.lost_while_left.unnamed;
            lost.lost += self.lost_while_left.lost;
            lost.moved += self.lost_while_left.moved;
            let mut left = self.left.take().unwrap_or_default();
            outcomes.append(&mut left.settled);
            let mut next = left.deferred;
            // A pass always takes in at least one file, so the files left get
            // fewer; if they ever do not, another pass would not help.
            let fewer = !next.is_empty() && next.len() < given;
            let mut further = false;
            for source in left.unfinished {
                if read_on.insert(source.source_name.clone()) {
                    next.push(source);
                    further = true;
                }
            }
            for ((_, name), buf) in self
                .pending
                .iter()
                .filter(|((st, _), buf)| st == &source_type && buf.rebuilding())
            {
                let end = buf.end_position().unwrap_or(i128::MIN);
                if rebuilt.get(name).is_some_and(|seen| end <= *seen) {
                    continue;
                }
                rebuilt.insert(name.clone(), end);
                further = true;
                if !next.iter().any(|s| s.source_name == buf.source.source_name) {
                    next.push(buf.source.clone());
                }
            }
            let go_on = fewer || further;
            match result {
                Ok(mut settled) => outcomes.append(&mut settled),
                Err(e) => {
                    if go_on || first_err.is_some() {
                        tracing::error!(error = %e, source_type = %source_type, "process cycle error");
                    }
                    first_err.get_or_insert(e);
                }
            }
            if !go_on {
                break;
            }
            given = next.len();
            tracing::info!(
                sources_left = given,
                "process-once: {given} source(s) with new data are still to be read; going on \
                 with the next pass"
            );
            self.only = Some(next);
        }
        self.sources_not_read = not_read;
        // Renamed before its turn to a name the run did not have in its list:
        // the next run finds it there.
        self.files_left += lost.moved;
        self.lost_while_left = lost;
        // A batch whose source commit failed in one pass is tried again after
        // the next (#624), so it may be committed by now.
        for outcome in outcomes
            .iter_mut()
            .filter(|o| o.final_state == BatchState::Verified)
        {
            if let Ok(Some(row)) = self.store.get_batch(&outcome.batch_id).await {
                outcome.committed = row.state == BatchState::SourceCommitted;
                outcome.final_state = row.state;
            }
        }
        if let Some(e) = first_err {
            self.settled_before_error = outcomes;
            return Err(e);
        }
        Ok(outcomes)
    }

    /// The batches that the last [`Self::process_once`] settled, when it
    /// ended in an error: what it archived stays archived, and the caller
    /// says so with the error.
    pub fn take_settled_before_error(&mut self) -> Vec<BatchOutcome> {
        std::mem::take(&mut self.settled_before_error)
    }

    /// How many of the [`Self::sources_not_read`] the log names at DEBUG
    /// only.
    pub fn sources_not_named(&self) -> usize {
        self.lost_while_left.unnamed
    }

    /// How many ranges of `source_type` that an earlier attempt failed on
    /// have been read again only in part (#626). They are not archived, and
    /// a process that ends now drops what it read of them.
    pub fn ranges_unfinished(&self, source_type: &SourceType) -> usize {
        self.pending
            .iter()
            .filter(|((st, _), buf)| st == source_type && buf.rebuilding())
            .count()
    }

    /// The Kafka partitions of `source_type` that the last pass over their
    /// topic did not read, because where to start in them is not known, or
    /// whether their topic is still the one a failed range was read from.
    /// Finding no records says nothing about them. Empty for a file or spool.
    pub fn partitions_waiting(&mut self, source_type: &SourceType) -> Vec<String> {
        #[cfg(feature = "kafka")]
        if let Some(kafka) = self
            .adapters
            .get_mut(source_type)
            .and_then(|adapter| adapter.as_any_mut().downcast_mut::<KafkaSource>())
        {
            return kafka.partitions_waiting();
        }
        #[cfg(not(feature = "kafka"))]
        let _ = source_type;
        Vec::new()
    }

    /// How many files or spools held more than the last read of them took in
    /// (`max_records`, `max_bytes`), after [`Self::process_once`]: it reads
    /// each once, so the rest is for the next run. 0 for Kafka, whose poll
    /// does not tell.
    pub fn sources_read_in_part(&mut self, source_type: &SourceType) -> usize {
        self.adapters
            .get_mut(source_type)
            .and_then(|adapter| bounded_pass(adapter.as_mut()))
            .map_or(0, |files| files.read_in_part())
    }

    /// How many files with new data the last file pass left for a later one
    /// (#736). [`Self::process_once`] goes on until none is left, so after it
    /// this is non-zero only if it could not, or if files were renamed before
    /// their turn to names that were not in its list.
    pub fn files_left_for_next_run(&self) -> usize {
        self.files_left
    }

    /// How many files were renamed or removed while they held bytes that are,
    /// or may be, not archived, since this engine started: found by the
    /// recovery at the start, or by a pass. No source pattern matches the
    /// names they have now. Each is logged with its path and inode.
    pub fn files_left_behind(&self) -> usize {
        self.files_left_behind
    }

    /// How many sources the last pass could not read, or every pass of the
    /// last [`Self::process_once`], which tries each source once. Each is
    /// logged at WARN with the reason. Non-zero means that finding no records
    /// says nothing about them: "could not find out" is not "there is
    /// nothing".
    pub fn sources_not_read(&self) -> usize {
        self.sources_not_read
    }

    /// Run one read+accumulate(+flush) cycle for a source type. When
    /// `force_flush` is false, only buffers that have tripped a sealing
    /// threshold (`max_records`, `max_bytes`, or `max_batch_age_seconds`) are
    /// flushed; the rest keep accumulating across cycles.
    async fn run_source(
        &mut self,
        source_type: SourceType,
        force_flush: bool,
    ) -> Result<Vec<BatchOutcome>, VtopError> {
        let Some(mut adapter) = self.adapters.remove(&source_type) else {
            return Err(VtopError::Source(format!(
                "no enabled adapter for source type {source_type}"
            )));
        };
        self.sources_not_read = 0;
        self.lost_while_left = LostWhileLeft::default();
        // Rows left uncommitted by EARLIER passes are re-checked after this
        // one (#624): after, so a held-back range is settled by the pass whose
        // re-read committed past it; only earlier ones, so a commit that has
        // just failed is not retried at once against a source that just
        // refused it.
        let earlier = self
            .unsettled
            .iter()
            .filter(|row| row.source_type == source_type)
            .count();
        let result = self
            .run_cycle(adapter.as_mut(), &source_type, force_flush)
            .await;
        if earlier > 0 {
            self.settle_verified(adapter.as_mut(), &source_type, earlier)
                .await;
        }
        self.adapters.insert(source_type, adapter);
        result
    }

    /// Re-check the VERIFIED rows of `source_type` this process left
    /// uncommitted - the first `count` of them, the ones recorded before the
    /// pass that just ran - and commit those that may commit now (#624).
    ///
    /// Recovery ran only at startup, so a VERIFIED row it held back, or one
    /// whose source commit failed, stayed VERIFIED until the next restart.
    /// That restart then committed it after newer ranges had committed past
    /// it: the Kafka group offset went backwards (#614, #617), and the file
    /// adapter's cursor - its read head too, for a range read before the
    /// restart - went back to the stale end and read everything since again.
    ///
    /// Nothing is claimed. Every row here is this process's own: created by
    /// its pipeline, or claimed by its recovery, and in both cases it still
    /// holds the fence token (VERIFIED releases none) and has finished with
    /// it - the pass that produced it committed or gave up on it before
    /// returning. So no in-flight batch, of this engine or another, is ever
    /// touched: `claim_incomplete_batches` would claim this engine's own
    /// in-flight rows. A row can outlive its lease, so the claim is renewed -
    /// fenced, in one write - before the source is touched (review of #624);
    /// a refused renewal means another engine owns the row now, and it is
    /// dropped here without moving the source; that engine's recovery
    /// commits it.
    ///
    /// - A row recovery held back waits until its source has committed past
    ///   its END - by then the re-read below it has archived and committed its
    ///   bytes again, and committing it moves no source: the Kafka adapter
    ///   skips a commit at or below its frontier (#617), the file and spool
    ///   adapters one at or below a committed point they confirmed. Committing
    ///   it any earlier could move the committed point past bytes still being
    ///   re-read, which is what the hold-back is for.
    /// - A row whose commit failed is retried as the pipeline left it: the
    ///   pipeline had already decided it may commit. A newer range committed
    ///   since makes the retry the same superseded no-op.
    async fn settle_verified(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        source_type: &SourceType,
        count: usize,
    ) {
        let mut earlier = Vec::new();
        let mut kept = Vec::new();
        for row in std::mem::take(&mut self.unsettled) {
            if &row.source_type == source_type && earlier.len() < count {
                earlier.push(row);
            } else {
                kept.push(row);
            }
        }
        for row in earlier {
            if !self.settle_one(adapter, &row).await {
                kept.push(row);
            }
        }
        self.unsettled = kept;
    }

    /// Settle one row; `true` when it needs no more attention (committed, or
    /// no longer this process's to commit).
    async fn settle_one(&mut self, adapter: &mut dyn SourceAdapter, row: &Unsettled) -> bool {
        let rec = match self.store.get_batch(&row.batch_id).await {
            Ok(Some(rec)) if rec.state == BatchState::Verified => rec,
            // Retired half-way: FAILED was written, SUPERSEDED was not.
            Ok(Some(rec)) if retired_half_way(&rec) => {
                return match self
                    .store
                    .update_batch_state(
                        &rec.batch_id,
                        BatchState::Superseded,
                        &BatchPatch::default(),
                    )
                    .await
                {
                    Ok(()) => {
                        if let Some(mx) = telemetry::metrics() {
                            mx.batches_total
                                .with_label_values(&[
                                    rec.tenant.as_str(),
                                    rec.source_type.as_str(),
                                    rec.format.extension(),
                                    BatchState::Superseded.as_str(),
                                ])
                                .inc();
                        }
                        true
                    }
                    Err(e) => {
                        let lost = e.to_string().contains("claimed by another engine")
                            || e.to_string().contains("not claimed by this engine");
                        tracing::warn!(batch_id = %rec.batch_id, error = %e, lost, "could not finish retiring a row whose range is already committed (it is FAILED, not yet SUPERSEDED); retried after the next pass unless this engine no longer holds its claim (another engine claimed it, or its parked claim was dropped)");
                        lost
                    }
                };
            }
            // Gone, or moved on: nothing left for this process to commit.
            Ok(_) => return true,
            Err(e) => {
                tracing::warn!(batch_id = %row.batch_id, error = %e, "could not re-read an uncommitted VERIFIED row; retried after the next pass");
                return false;
            }
        };
        // Nothing below a range of a recreated topic is read again, so it has
        // nothing to wait for.
        if row.held_back
            && !adapter.source_replaced(&rec.progress_end)
            && !held_row_may_settle(
                adapter.committed_through(&rec.progress_end),
                row.committed_at_hold,
                end_position(&rec.progress_end),
            )
        {
            // Said, not silent (#782): with rewinds above a held range
            // lowered to it, a row can wait here for as long as the source takes
            // to be read again from its committed point.
            if let Some(suppressed) = self.key_notices.admit("held_row_waiting", &rec.source_name) {
                let (start, end) = (
                    start_position(&rec.progress_start),
                    end_position(&rec.progress_end),
                );
                tracing::warn!(
                    batch_id = %rec.batch_id,
                    source_type = %rec.source_type,
                    source_name = %rec.source_name,
                    start,
                    end,
                    suppressed,
                    "a VERIFIED range {start}..{end} of {} is waiting for the source to commit past it; \
                     a range below it is still being read again. It is committed automatically once that \
                     has happened; nothing to do unless this repeats for hours",
                    rec.source_name,
                );
            }
            return false;
        }
        // Renew the claim, fenced, BEFORE the source is touched (review of
        // #624). The row may have been held for longer than its lease, and an
        // engine that claimed it since may be about to re-read a range below
        // it; moving the source now would clamp that re-read, or with
        // `delete_after_commit` delete the file. A refusal at the ledger write
        // afterwards comes too late to undo either. After a renewal no other
        // engine can claim the row until the new lease runs out.
        let lease_until = (Utc::now() + chrono::Duration::seconds(LEASE_TTL_SECS)).to_rfc3339();
        match self.store.renew_claim(&rec.batch_id, &lease_until).await {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!(
                    batch_id = %rec.batch_id,
                    "an uncommitted VERIFIED row is no longer this engine's (another engine claimed it); \
                     its new owner commits it"
                );
                return true;
            }
            Err(e) => {
                tracing::warn!(batch_id = %rec.batch_id, error = %e, "could not renew the claim on an uncommitted VERIFIED row; retried after the next pass");
                return false;
            }
        }
        // A row that waited may have been overtaken: a re-read of its exact
        // range, with the same bytes, can have committed another object
        // meanwhile (the `verification-failed` DR drill). Then this row is
        // retired, not committed, so the range names one object. Unknown is
        // not "no": a failed lookup leaves the row VERIFIED for the next pass.
        let copy = match self.committed_copy_of(&rec).await {
            Ok(copy) => copy,
            Err(e) => {
                tracing::warn!(batch_id = %rec.batch_id, error = %e, "could not check whether the range of an uncommitted VERIFIED row is already committed; retried after the next pass");
                return false;
            }
        };
        failpoints::hit(failpoints::BEFORE_SOURCE_COMMIT);
        // The source is committed either way, as it always was: a copy
        // committed it through the same end already, so this moves nothing,
        // and the adapter's own bookkeeping (a window's earlier ranges, a
        // file waiting for `delete_after_commit`) sees the commit it expects.
        if let Err(e) = adapter.commit_progress(&rec.progress_end).await {
            tracing::warn!(batch_id = %rec.batch_id, error = %e, "source commit still failing; retried after the next pass");
            return false;
        }
        failpoints::hit(failpoints::AFTER_SOURCE_COMMIT_BEFORE_LEDGER);
        if let Some(copy) = copy {
            return match self.retire_committed_copy(&rec, &copy).await {
                Ok(()) => true,
                Err(e) => {
                    let lost = e.to_string().contains("claimed by another engine")
                        || e.to_string().contains("not claimed by this engine");
                    tracing::warn!(
                        batch_id = %rec.batch_id,
                        error = %e,
                        lost,
                        "could not retire a VERIFIED row whose range is already committed; retried after the next pass"
                    );
                    lost
                }
            };
        }
        match self.store.mark_source_committed(&rec.batch_id).await {
            Ok(()) => {
                // A stream whose commits only land on a retry commits all the
                // same: it ends a failure streak like any other.
                self.cycle_had_commit = true;
                if let Some(mx) = telemetry::metrics() {
                    let l = [
                        rec.tenant.as_str(),
                        rec.source_type.as_str(),
                        rec.format.extension(),
                    ];
                    // A row recovery left (held back, or its commit failed)
                    // was verified by the process that crashed; count it
                    // here, as `commit_recovered` does, so commits_total never
                    // exceeds verified_total. A pipeline row's verification
                    // was counted by the pipeline (review of #624).
                    if row.count_verified {
                        mx.verified_total.with_label_values(&l).inc();
                        mx.batches_total
                            .with_label_values(&[l[0], l[1], l[2], BatchState::Verified.as_str()])
                            .inc();
                    }
                    mx.commits_total.with_label_values(&l).inc();
                    mx.batches_total
                        .with_label_values(&[
                            l[0],
                            l[1],
                            l[2],
                            BatchState::SourceCommitted.as_str(),
                        ])
                        .inc();
                }
                // A size-only verification is counted at the commit, as
                // `commit_recovered` counts it (#651): by the class `rec`,
                // read again just above, was verified with (#664), and by
                // recovery's re-check only for a row with none.
                if let Some(recheck) = row.recheck {
                    verification_mode::count_size_only_commit(recheck, &rec);
                }
                tracing::info!(
                    batch_id = %rec.batch_id,
                    held_back = row.held_back,
                    verification_class = verification_mode::class_name(&rec),
                    "source_committed (an earlier pass left it VERIFIED)"
                );
                true
            }
            Err(e) => {
                let lost = e.to_string().contains("claimed by another engine")
                    || e.to_string().contains("not claimed by this engine");
                tracing::warn!(
                    batch_id = %rec.batch_id,
                    error = %e,
                    lost,
                    "could not record the commit of an earlier VERIFIED row"
                );
                lost
            }
        }
    }

    async fn run_cycle(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        source_type: &SourceType,
        force_flush: bool,
    ) -> Result<Vec<BatchOutcome>, VtopError> {
        // Backpressure: while the batches in flight hold the byte budget, read
        // nothing more; wait for one of them to finish and act on it.
        if !force_flush && self.inflight_is_full(source_type) {
            self.wait_for_inflight(source_type, Wait::Any(None)).await;
            self.observe_width();
            // A narrower width is withdrawn from the slots here too, not only
            // once reading starts again.
            let limit = self.upload_width();
            self.resize_upload_slots(limit);
            let settled = self.settle_inflight(adapter, source_type).await;
            self.name_lost_ranges(adapter, source_type);
            return settled;
        }
        let discovery_started = Instant::now();
        // A later pass of `process-once` goes on with the list its first one
        // made, so a file gone from its path since is a read that fails and
        // is reported, as when one pass read every file.
        let only = self.only.take();
        // Whether `sources` is every live source, or a part of them.
        let listed_all = only.is_none();
        let sources = match only {
            Some(left) => left,
            None => match adapter.discover_sources().await {
                Ok(sources) => sources,
                Err(e) => {
                    // Nothing was read of any source, as when the pass fails
                    // below: one error event. The caller logs it.
                    if let Some(mx) = telemetry::metrics() {
                        mx.source_read_errors_total
                            .with_label_values(&[
                                self.config.engine.tenant.as_str(),
                                source_type.as_str(),
                            ])
                            .inc();
                    }
                    return Err(e);
                }
            },
        };
        let discovery_ms = discovery_started.elapsed().as_millis() as u64;
        // How long ONE PASS may wait for data. Whether that is paid once or
        // once per source is the adapter's business, not this loop's: the
        // Kafka adapter multiplexes every topic-partition into a single poll
        // (#96), while file and syslog-spool reads do not wait on it at all.
        // This comment used to say "paid per source, serially", which was the
        // pre-#96 truth and is the third copy of that claim to outlive the fix
        // — see `BatchingConfig::source_poll_wait_ms`.
        let max_wait = Duration::from_millis(self.config.batching.source_poll_wait_ms);

        // Bound the Kafka per-topic state: drop partition-metadata entries and
        // retention-loss bookmarks for topics that no longer exist, so a broker
        // that churns through short-lived topics does not grow either map
        // without limit. `sources` is the full live set this cycle, which is
        // exactly what pruning needs, unless this pass was given a part.
        #[cfg(feature = "kafka")]
        if *source_type == SourceType::Kafka && listed_all {
            if let Some(k) = adapter
                .as_any_mut()
                .downcast_mut::<vtop_adapters::KafkaSource>()
            {
                let live: Vec<String> = sources.iter().map(|s| s.source_name.clone()).collect();
                k.prune_partition_cache(&live);
            }
        }

        // ---- Read + accumulate -----------------------------------------
        //
        // Cycle-level accounting. Three optimisations (#94, #97) each targeted a
        // stage that turned out not to be the constraint, because the evidence
        // available was per-BATCH timing — which says nothing about how the
        // CYCLE divides between reading and waiting. These counters answer that
        // directly: how much wall-clock goes into reads that returned data
        // versus reads that returned nothing, and how many sources are in each
        // group. A cycle that is mostly `empty_read_ms` is starved by serial
        // polling, not by any downstream stage.
        let cycle_started = Instant::now();
        let mut productive_read_ms: u64 = 0;
        let mut empty_read_ms: u64 = 0;
        let mut failed_read_ms: u64 = 0;
        let mut productive_sources: usize = 0;
        let mut empty_sources: usize = 0;
        let mut failed_sources: usize = 0;
        let mut unnamed = 0;
        let mut records_read: usize = 0;
        let mut retention_lost: u64 = 0;

        // ONE call reads every source: the default trait impl walks them
        // serially (file, syslog — independent handles), while Kafka overrides
        // it to assign all topic-partitions once and pay a single poll wait for
        // the whole topic set instead of one per topic (#96 A1). The adapter
        // reports how the pass's wall-clock divided between the buckets; the
        // per-source outcomes drive the counts and the buffer routing.
        //
        // Buffers sealed early because the next read did not continue them
        // (a rotated or truncated file): flushed this cycle, below.
        let mut discontinued: Vec<PendingBuffer> = Vec::new();
        // Rebuilt windows a read carried past their recorded end (#626).
        let mut overshot: Vec<(ProgressMarker, i128)> = Vec::new();
        // Rebuilt windows whose buffer went over the cap while held (#626,
        // review of PR 3): where each starts and its recorded end. A Kafka
        // row records no uncompressed size, so the cap `bound_windows`
        // applies before the hold sees only its record count; this is where
        // its bytes are known.
        let mut too_big: Vec<(ProgressMarker, i128)> = Vec::new();
        let rebuild_cap = {
            let cap = crate::rebuild::REBUILD_CAP_FACTOR as usize;
            (
                cap.saturating_mul(self.config.batching.max_records),
                cap.saturating_mul(self.config.batching.max_bytes),
            )
        };
        // The sources that returned records, or could not be read, as far as
        // this start still catches up on them ([`CatchUp`]).
        let mut with_data = std::collections::HashSet::new();
        let mut nothing_more = std::collections::HashSet::new();
        let mut pass_failed = false;
        // Bound what this pass reads (#736): the files already buffered or in
        // flight count against it, so what a pass adds is bounded and so is
        // what passes add up to while earlier batches are still on the wire.
        let file_room = self.file_read_room(source_type);
        if let Some(files) = bounded_pass(adapter) {
            // Reads that go on filling a buffer are not new admissions: they
            // are counted in the room already (review of #1046), and take
            // only bytes of it.
            let continuing = self
                .pending
                .iter()
                .filter(|((st, _), buf)| st == source_type && !buf.is_empty())
                .map(|((_, name), _)| name.clone())
                .collect();
            files.limit_next_pass(Some(file_room), continuing);
        }
        let read_started = Instant::now();
        match adapter
            .read_all_batch_candidates(
                &sources,
                self.config.batching.max_records,
                self.config.batching.max_bytes,
                max_wait,
            )
            .await
        {
            Err(e) => {
                // The whole pass failed before any source progressed (e.g. the
                // shared consumer could not assign). One error event — the
                // metric counts error events, not sources multiplied by them.
                if let Some(mx) = telemetry::metrics() {
                    let t = self.config.engine.tenant.clone();
                    mx.source_read_errors_total
                        .with_label_values(&[t.as_str(), source_type.as_str()])
                        .inc();
                }
                failed_read_ms += read_started.elapsed().as_millis() as u64;
                failed_sources += sources.len();
                pass_failed = true;
                tracing::warn!(source_type = %source_type, error = %e, "adapter read pass failed; skipping this cycle");
            }
            Ok(report) => {
                productive_read_ms = report.productive_ms;
                empty_read_ms = report.empty_ms;
                failed_read_ms = report.failed_ms;
                retention_lost = report.retention_lost.iter().map(|l| l.records).sum();
                if let Some(mx) = telemetry::metrics() {
                    // The adapter observes loss per topic-partition, and the
                    // topic names the stream — so each entry lands on the
                    // tenant whose records were lost, resolved exactly as
                    // `source_read_errors_total` resolves it below. The topic
                    // itself stays in the adapter's warn line, not in the
                    // labels: a per-topic label would mint a series per
                    // topic, and the label set here matches the read-error
                    // counter's on purpose.
                    for loss in &report.retention_lost {
                        let t = tenant_for_source(
                            &self.streams,
                            &self.config.engine.tenant,
                            &loss.source_name,
                        );
                        mx.retention_lost_records_total
                            .with_label_values(&[t.as_str(), source_type.as_str()])
                            .inc_by(loss.records);
                    }
                }
                // Which files or spools the pass left for a later one: the
                // report does not tell these from one with nothing new.
                let left = bounded_pass(adapter).map(|files| files.deferred_last_pass());
                let left_for_later = left.unwrap_or_default();
                let warnings = self.read_warnings.entry(source_type.clone()).or_default();
                if !warnings.is_empty() {
                    // One left for a later pass, or a topic without a record,
                    // did not show that it can be read.
                    let read: std::collections::HashSet<&str> = report
                        .outcomes
                        .iter()
                        .filter(|o| match &o.result {
                            Ok(_) if left.is_some() => {
                                left_for_later.binary_search(&o.source_index).is_err()
                            }
                            Ok(reads) => !reads.is_empty(),
                            Err(_) => false,
                        })
                        .filter_map(|outcome| sources.get(outcome.source_index))
                        .map(|source| source.source_name.as_str())
                        .collect();
                    let listed: Option<std::collections::HashSet<&str>> = listed_all
                        .then(|| sources.iter().map(|s| s.source_name.as_str()).collect());
                    warnings.retain(|source| {
                        !read.contains(source)
                            && listed.as_ref().is_none_or(|listed| listed.contains(source))
                    });
                }
                // Once a minute for each source while it lasts: a pattern can
                // name many directories that this user may not list.
                let failed: Vec<(&str, &VtopError)> = report
                    .outcomes
                    .iter()
                    .filter_map(|o| Some((sources.get(o.source_index)?, o.result.as_ref().err()?)))
                    .map(|(source, e)| (source.source_name.as_str(), e))
                    .collect();
                let names: Vec<&str> = failed.iter().map(|(name, _)| *name).collect();
                let said = warnings.allow_some(&names, MAX_UNREAD_NAMED, Instant::now());
                for ((source, e), said) in failed.iter().zip(said) {
                    match said {
                        Said::Now(suppressed) => {
                            tracing::warn!(source = %source, error = %e, suppressed, "source read failed; skipping this cycle")
                        }
                        Said::Crowded => {
                            unnamed += 1;
                            tracing::debug!(source = %source, error = %e, "source read failed; skipping this cycle")
                        }
                        Said::Lately => {
                            tracing::debug!(source = %source, error = %e, "source read failed again; skipping this cycle")
                        }
                    }
                }
                for outcome in report.outcomes {
                    let Some(source) = sources.get(outcome.source_index) else {
                        debug_assert!(false, "adapter returned out-of-range source index");
                        continue;
                    };
                    // A single source failing must not abort the other sources'
                    // results: it is logged above and skipped.
                    let reads = match outcome.result {
                        Ok(r) => r,
                        Err(_) => {
                            if let Some(mx) = telemetry::metrics() {
                                // No source_name label: file/syslog source names
                                // are full paths, so a rotated file set would
                                // mint a series per file. The path is in the
                                // warning above instead. Resolve tenant the same
                                // way the pipeline does (stream override first,
                                // engine default second) so read errors line up
                                // with the batch metrics for the same source
                                // instead of always landing on the engine
                                // default.
                                let t = tenant_for_source(
                                    &self.streams,
                                    &self.config.engine.tenant,
                                    &source.source_name,
                                );
                                mx.source_read_errors_total
                                    .with_label_values(&[t.as_str(), source_type.as_str()])
                                    .inc();
                            }
                            failed_sources += 1;
                            if self
                                .catch_up
                                .get(source_type)
                                .is_some_and(|c| c.wants(&source.source_name))
                            {
                                // Sealed early once it can be read.
                                with_data.insert(source.source_name.clone());
                            }
                            continue;
                        }
                    };
                    let got: usize = reads.iter().map(|r| r.records.len()).sum();
                    // A read, or a stat, that finds nothing more is at the
                    // end too, if it is waited for.
                    if got == 0
                        && left_for_later.binary_search(&outcome.source_index).is_err()
                        && self
                            .catch_up
                            .get(source_type)
                            .is_some_and(|c| c.waiting.contains_key(&source.source_name))
                    {
                        nothing_more.insert(source.source_name.clone());
                    }
                    if got > 0 {
                        if self
                            .catch_up
                            .get(source_type)
                            .is_some_and(|c| c.wants(&source.source_name))
                        {
                            with_data.insert(source.source_name.clone());
                        }
                        productive_sources += 1;
                        records_read += got;
                    } else {
                        empty_sources += 1;
                    }

                    // One source can return SEVERAL independently committable
                    // units: a Kafka topic yields one per partition it saw.
                    // Each gets routed to its own buffer.
                    for read in reads {
                        if read.is_empty() {
                            continue;
                        }
                        // Any data at all means the loop should come straight
                        // back rather than sleeping out the idle interval — a
                        // backlog must be drained at read speed, not at timer
                        // speed.
                        self.cycle_had_data = true;
                        let limits = self.batch_limits();
                        let tenant = self.config.engine.tenant.clone();
                        // Key the buffer by the MARKER (topic + partition for
                        // Kafka) so a multiplexed read pass routes each unit to
                        // the buffer of the topic it was actually read from,
                        // and a multi-partition topic never coalesces records
                        // from different partitions into one batch.
                        let key = buffer_key(source, &read.progress_start);
                        let buf_source = source_for_marker(source, &read.progress_start);
                        // A read that does not pick up where the buffered
                        // window ended — a rotated or truncated file restarted
                        // at byte 0 — cannot join it. Merged, the batch would
                        // carry a start from one file and an end from another:
                        // a range no rewind can re-read and no audit can
                        // reconcile. Seal what is buffered and start afresh.
                        if self
                            .pending
                            .get(&key)
                            .is_some_and(|buf| !buf.continues(&read.progress_start))
                        {
                            if let Some(old) = self.pending.remove(&key) {
                                tracing::warn!(
                                    source = %old.source.source_name,
                                    "read does not continue the buffered window; sealing it before the new content"
                                );
                                discontinued.push(old);
                            }
                        }
                        // A rebuilt window that has reached its recorded end
                        // is sealed before the next read joins it (#626):
                        // the bytes after it are the next window.
                        if self
                            .pending
                            .get(&key)
                            .is_some_and(PendingBuffer::rebuild_complete)
                        {
                            if let Some(done) = self.pending.remove(&key) {
                                discontinued.push(done);
                            }
                        }
                        // A read that would take the buffered window past
                        // max_records or max_bytes starts the next window: the
                        // buffered one is sealed first, this cycle.
                        if self
                            .pending
                            .get(&key)
                            .is_some_and(|buf| buf.would_overflow(&read))
                        {
                            if let Some(full) = self.pending.remove(&key) {
                                discontinued.push(full);
                            }
                        }
                        let bounded_end = self.recorded.bounded_end(&read.progress_start);
                        let buf = self
                            .pending
                            .entry(key)
                            .or_insert_with(|| PendingBuffer::new(&tenant, buf_source, limits));
                        if buf.is_empty() {
                            buf.rebuild_end = bounded_end;
                        }
                        let held = buf.rebuild_end;
                        let window_start = read.progress_start.clone();
                        buf.append(read);
                        if held.is_some() && buf.rebuild_end.is_none() {
                            overshot.push((window_start, held.unwrap_or_default()));
                        } else if let (Some(end), Some(first)) =
                            (buf.rebuild_end, buf.batcher.first_marker())
                        {
                            if buf.rebuilding()
                                && (buf.batcher.len() > rebuild_cap.0
                                    || buf.batcher.byte_len() > rebuild_cap.1)
                            {
                                // Released: sealed by the thresholds from
                                // here, so the memory it holds stays bounded.
                                too_big.push((first.clone(), end));
                                buf.rebuild_end = None;
                            }
                        }
                    }
                }
            }
        }
        if unnamed > 0 {
            tracing::warn!(
                source_type = %source_type,
                unnamed,
                "more sources of this type could not be read than one pass names; while they \
                 cannot be read, the next lines, a minute later, name these first. A debug \
                 level log names each"
            );
        }
        self.sources_not_read = failed_sources;
        // A range handed back to a file rotated away that its re-read then had
        // to refuse (the rotated file was truncated, or no longer starts with
        // the bytes it was held for) is missing from the archive just as a
        // refused rewind is, and is counted the same way (review of #621). The
        // read error above only says a read failed.
        // On a backlog, the files this pass took in (review of #1046, S2): the
        // buffers to seal at once below.
        let mut admitted: Option<std::collections::HashSet<String>> = None;
        if let Some(files) = adapter.as_any_mut().downcast_mut::<FileSource>() {
            self.files_left_behind += files.take_left_behind();
            for path in files.take_refused_rereads() {
                self.count_refused_replay_of(source_type, &path);
            }
        }
        let mut unfinished = std::collections::HashSet::new();
        let mut at_end = std::collections::HashSet::new();
        if let Some(files) = bounded_pass(adapter) {
            unfinished = files.take_unfinished();
            at_end = files.take_at_end();
            // Their paths were read, but not the files an earlier pass had
            // found there.
            self.lost_while_left = files.take_lost_while_left();
            self.sources_not_read += self.lost_while_left.lost;
            self.files_left = files.deferred_last_pass().len();
            if let Some(left) = self.left.as_mut() {
                let deferred = files.deferred_last_pass().iter();
                left.deferred
                    .extend(deferred.filter_map(|&i| sources.get(i).cloned()));
            }
            let taken = files.take_admitted();
            if self.files_left > 0 {
                // What a bounded pass costs over a large tree, which every
                // pass pays whatever it takes in (review of #1046, N4): the
                // discovery and the stat of every matched file.
                tracing::info!(
                    source_type = %source_type,
                    discovered = sources.len(),
                    discovery_ms,
                    read_pass_ms = read_started.elapsed().as_millis() as u64,
                    taken_in = taken.len(),
                    left = self.files_left,
                    room_files = file_room.files,
                    room_bytes = file_room.bytes,
                    "file_pass_bounded: files with new data were left for a later pass"
                );
                admitted = Some(taken);
            }
        }
        at_end.extend(nothing_more);
        if let Some(catch_up) = self.catch_up.get_mut(source_type) {
            let left_none = !pass_failed && admitted.is_none();
            catch_up.after_pass(with_data, &at_end, left_none);
        }
        if let Some(left) = self.left.as_mut() {
            let of = |s: &&DiscoveredSource| unfinished.contains(&s.source_name);
            left.unfinished.extend(sources.iter().filter(of).cloned());
        }
        self.settle_refused_cuts(adapter, source_type, overshot);
        self.release_too_large(source_type, too_big);

        let read_phase_ms = cycle_started.elapsed().as_millis() as u64;
        // Logged once per cycle per source type. The ratio that matters is
        // empty_read_ms / read_phase_ms: how much of the cycle is spent waiting
        // on sources that had nothing, which is time no downstream fix recovers.
        if read_phase_ms > 0 {
            tracing::info!(
                source_type = %source_type,
                read_phase_ms,
                productive_read_ms,
                empty_read_ms,
                failed_read_ms,
                productive_sources,
                empty_sources,
                failed_sources,
                records_read,
                // Almost always zero; non-zero is records lost upstream of
                // the archive (#361), carried here so the one line operators
                // already watch is the one that says so.
                retention_lost,
                empty_wait_pct = format!(
                    "{:.1}",
                    (empty_read_ms as f64 / read_phase_ms as f64) * 100.0
                ),
                "read_cycle_profile"
            );
        }

        // Buffers accumulated but not yet sealed. A gauge that climbs without
        // bound means sealing has stalled.
        if let Some(mx) = telemetry::metrics() {
            mx.inflight_batches.set(self.pending.len() as i64);
        }

        // ---- Decide which buffers to flush -----------------------------
        // A batch's age is time that passed, not a difference of two clock
        // readings: see `AdaptiveBatcher::should_seal`.
        let now = Instant::now();
        // A file pass that left files unread for its bound (#736) seals what
        // it took in instead of waiting out `max_batch_age_seconds`: the files
        // it left wait for the room these buffers hold, so a backlog would
        // otherwise be archived one bound per age, which with the default 60 s
        // is about half the rate a backlog of small files is archived at.
        // Only the files it took in this pass (review of #1046, S2): buffers
        // it was already filling are counted in the room and keep to their
        // thresholds, so a wide live tree is not cut into small batches. A
        // pass that read every file with new data seals nothing early, but
        // for what a start found waiting ([`CatchUp`]).
        let mut flush_keys: Vec<(SourceType, String)> = Vec::new();
        let catch_up = self.catch_up.get(source_type);
        // Asked only while there is something to catch up on.
        let uncommitted = catch_up.map(|_| {
            let mut sources = self.uncommitted_sources(source_type);
            // Sealed in this pass, below.
            sources.extend(discontinued.iter().map(|b| b.source.source_name.as_str()));
            sources
        });
        // A window handed back needs no check of its own: the buffers above it
        // were dropped, and reading goes on from its start or the committed
        // point, whichever is higher. One still recorded below a buffer is
        // archived, is being read under another cut, or can no longer be read.
        let caught_up = |name: &str| {
            catch_up.is_some_and(|c| c.has_read(name))
                && uncommitted.as_ref().is_some_and(|u| !u.contains(name))
        };
        for (key, buf) in self.pending.iter() {
            if &buf.source.source_type != source_type || buf.is_empty() {
                continue;
            }
            // A window being rebuilt is sealed at its recorded end and only
            // there (#626): not by a threshold, its age, or a forced flush,
            // each of which would cut it short and name another object.
            if buf.rebuild_complete() {
                flush_keys.push(key.clone());
                continue;
            }
            if buf.rebuilding() {
                continue;
            }
            if let Some(reason) = buf.should_seal(now) {
                tracing::info!(source = %buf.source.source_name, ?reason, "batch_seal_threshold");
                flush_keys.push(key.clone());
            } else if caught_up(&key.1) {
                tracing::info!(source = %buf.source.source_name, "batch_seal_caught_up");
                flush_keys.push(key.clone());
            } else if force_flush
                || admitted
                    .as_ref()
                    .is_some_and(|taken| taken.contains(&key.1))
            {
                flush_keys.push(key.clone());
            }
        }

        // Sealed for whatever reason, or nothing was left to seal: done with.
        let over: Vec<String> = catch_up.map_or_else(Vec::new, |c| {
            let sealed: std::collections::HashSet<&str> =
                flush_keys.iter().map(|(_, name)| name.as_str()).collect();
            let mut in_use = self.recorded.sources();
            in_use.extend(uncommitted.iter().flatten().copied());
            let buffered = self.pending.iter().filter(|(_, buf)| !buf.is_empty());
            in_use.extend(buffered.map(|((_, name), _)| name.as_str()));
            c.waiting
                .iter()
                .filter(|(_, ended)| **ended)
                .map(|(name, _)| name)
                .filter(|name| sealed.contains(name.as_str()) || !in_use.contains(name.as_str()))
                .cloned()
                .collect()
        });
        if let Some(catch_up) = self.catch_up.get_mut(source_type) {
            for name in &over {
                catch_up.waiting.remove(name);
            }
            if catch_up.is_done() {
                self.catch_up.remove(source_type);
            }
        }

        // ---- Flush through the pipeline --------------------------------
        //
        // Two phases, because they have different constraints:
        //
        //   1. verify  - no adapter needed, dominated by blocking network I/O
        //                (upload + manifest + verify measured at ~64% of staged
        //                time). Run concurrently, bounded.
        //   2. commit  - needs `&mut` on the adapter, so it must be serial. It
        //                is ~1ms, so serializing it costs almost nothing.
        //
        // The invariant is untouched: each batch still reaches SOURCE_COMMITTED
        // only after IT reached VERIFIED. Concurrency is strictly across
        // batches.
        let mut work = Vec::new();
        let sealed_early = discontinued.into_iter().map(Some);
        let flushed = flush_keys.into_iter().map(|key| self.pending.remove(&key));
        for buf in sealed_early.chain(flushed).collect::<Vec<_>>() {
            let Some(mut buf) = buf else { continue };
            let Some(read) = buf.drain() else { continue };
            // A window that covers exactly a range an earlier attempt sealed
            // and handed back is that window rebuilt (#626): it is sealed at
            // the earlier attempt's instant, so it is filed under the same
            // hour and names the same key. Any other window's contents are
            // fixed here. It may then queue behind `limit` others for an
            // upload slot, so the seal instant is taken now, not when its
            // future first runs (review on #570).
            let rebuild = self.recorded.take(&read.progress_start, &read.progress_end);
            let sealed_at = rebuild
                .as_ref()
                .and_then(|w| w.sealed_at)
                .unwrap_or_else(|| (self.seal_clock)());
            let stream = self.streams.lookup(&buf.source.source_name).cloned();
            work.push((buf.source.clone(), read, stream, sealed_at, rebuild));
        }

        // The width this cycle runs at (#102): the ceiling, or the
        // controller's current width when it is on. The throttle count is
        // read before and after so the cycle's verdict is its own.
        let limit = self.upload_width();
        if let Some(mx) = telemetry::metrics() {
            mx.upload_width.set(limit as i64);
        }
        self.resize_upload_slots(limit);

        // ---- Hand the sealed windows to the pipeline -------------------
        //
        // Each window is carried to VERIFIED (or FAILED) by a task of its
        // own, which waits for one of `limit` upload slots shared by every
        // cycle. The task does NOT end the cycle: reading goes on while it is
        // on the wire, so a long round trip to the store is paid once per
        // pipeline depth rather than once per cycle. What it decides is acted
        // on by `settle_inflight`, in the order the windows were sealed.
        //
        // `work` is MOVED into the tasks rather than iterated by reference:
        // cloning each ReadResult would duplicate every payload.
        //
        // Each entry carries the marker its batch STARTED at and what the
        // window was (#626): a batch that does not reach VERIFIED hands its
        // range back to the source, and is remembered so the re-read
        // rebuilds it under the same key.
        if !work.is_empty() {
            let owned = self.owned_pipeline();
            let queue = self.inflight.entry(source_type.clone()).or_default();
            // Units whose row could not be written this pass: a later window
            // of the same unit is not recorded or started either. Its row
            // would sit above a range with none, and a crash before the
            // failure settles would leave recovery the same hole the queued
            // row exists to close (#924). It is handed back with the failed
            // one when the failure settles.
            let mut unrecorded_units: std::collections::HashSet<String> =
                std::collections::HashSet::new();
            for (source, read, stream, sealed_at, rebuild) in work {
                // Stamped here, in seal order: a task that starts after a
                // later window's must not file its row after it.
                let queued_at = (self.seal_clock)();
                let window = Box::new(RecordedWindow {
                    start: read.progress_start.clone(),
                    end: read.progress_end.clone(),
                    sealed_at: Some(sealed_at),
                    digest: rebuild.as_ref().and_then(|w| w.digest.clone()),
                    object_uri: rebuild.as_ref().and_then(|w| w.object_uri.clone()),
                    batch_id: None,
                    record_count: Some(read.records.len() as u64),
                    bounded: false,
                    above_replay: false,
                });
                let bytes = read.records.iter().map(Vec::len).sum();
                let unit = unit_key(&window.start);
                if unrecorded_units.contains(&unit) {
                    queue.push_back(InFlight {
                        unit,
                        window,
                        bytes,
                        superseded: false,
                        not_read_again: false,
                        failure_handled: false,
                        task: None,
                        result: Some(Err(VtopError::Other(
                            "an earlier window of this source unit could not be recorded in the \
                             ledger this pass; this window was not started and its range is \
                             handed back"
                                .to_owned(),
                        ))),
                    });
                    continue;
                }
                // The row is written HERE, in seal order, before any task can
                // win an upload slot (see `Pipeline::record_queued`). A write
                // that fails is the window's failure, settled like any other
                // before VERIFIED: its range is handed back to the source.
                let recorded = owned
                    .pipeline()
                    .record_queued(&source, &read, stream.as_ref(), sealed_at, queued_at)
                    .await;
                let recorded = match recorded {
                    Ok(row) => row,
                    Err(e) => {
                        unrecorded_units.insert(unit.clone());
                        queue.push_back(InFlight {
                            unit: unit_key(&window.start),
                            window,
                            bytes,
                            superseded: false,
                            not_read_again: false,
                            failure_handled: false,
                            task: None,
                            result: Some(Err(e)),
                        });
                        continue;
                    }
                };
                let owned = owned.clone();
                let slots = Arc::clone(&self.upload_slots);
                let slot_debt = Arc::clone(&self.upload_slots_debt);
                // The task carries the cycle's span and subscriber, as the
                // future polled inside the cycle did.
                let task = tokio::spawn(
                    async move {
                        let _slot = acquire_upload_slot(&slots, &slot_debt).await;
                        let pipeline = owned.pipeline();
                        let step = pipeline
                            .process_until_verified(
                                &source,
                                read,
                                stream.as_ref(),
                                sealed_at,
                                queued_at,
                                rebuild,
                                recorded,
                            )
                            .await;
                        step
                    }
                    .in_current_span()
                    .with_current_subscriber(),
                );
                queue.push_back(InFlight {
                    unit: unit_key(&window.start),
                    window,
                    bytes,
                    superseded: false,
                    not_read_again: false,
                    failure_handled: false,
                    task: Some(task),
                    result: None,
                });
            }
        }

        self.export_inflight();
        if force_flush {
            // A forced flush (`process-once`, the shutdown flush) returns
            // only once every batch of this source type has settled.
            self.wait_for_inflight(source_type, Wait::All).await;
        } else if records_read == 0 {
            // Nothing new this pass: wait for a batch to finish rather than
            // poll the source again at once, but no longer than one poll
            // wait. An empty pass is often a source between fetches, not an
            // idle one, and the batches on the wire must not hold up the next
            // read for longer than the source itself would have.
            self.wait_for_inflight(source_type, Wait::Any(Some(max_wait)))
                .await;
        }

        self.observe_width();
        let settled = self.settle_inflight(adapter, source_type).await;
        self.name_lost_ranges(adapter, source_type);
        settled
    }

    /// The width controller's verdict (#102) on every request answered since
    /// it last looked: any throttle halves the next width; none grows it by
    /// one. Batch tasks answer between cycles now, so the baseline is the
    /// last observation, not the start of this cycle: a throttle that landed
    /// while the source was polled, or during the run loop's backoff, is
    /// counted all the same. No request answered probes nothing (review):
    /// idle polling after a throttle must not walk the width back up.
    fn observe_width(&mut self) {
        let attempts = self.attempts.load(Ordering::Relaxed);
        let throttles = self.throttles.load(Ordering::Relaxed);
        let (attempts_seen, throttles_seen) = self.width_seen;
        if !self.config.batching.adaptive_width.enabled || attempts <= attempts_seen {
            return;
        }
        self.width_seen = (attempts, throttles);
        let throttled = throttles > throttles_seen;
        let before = self.width.width();
        let after = self.width.observe_cycle(throttled);
        if after != before {
            tracing::info!(
                from = before,
                to = after,
                throttled,
                "upload_width_adjusted"
            );
        }
    }

    /// Publish how many sealed batches have not settled, across source types.
    fn export_inflight(&self) {
        if let Some(mx) = telemetry::metrics() {
            let n: usize = self.inflight.values().map(VecDeque::len).sum();
            mx.sealed_batches_in_flight.set(n as i64);
        }
    }

    /// Whether the batches of `source_type` that have not settled hold the
    /// in-flight budget: `width × max_bytes` uncompressed bytes, or `2 ×
    /// width` batches. The count bounds what the bytes do not see (review):
    /// Kafka tombstones and empty values carry no payload, but each batch
    /// still holds its records, markers and a task, and behind a stalled
    /// upload the bytes alone would let the whole backlog queue up.
    fn inflight_is_full(&self, source_type: &SourceType) -> bool {
        let batches = self.inflight.get(source_type).map_or(0, VecDeque::len);
        batches >= self.upload_width().max(1).saturating_mul(2)
            || self.inflight_bytes(source_type) >= self.inflight_byte_budget()
    }

    /// What the next read pass over files or spools may take in (#736). Each
    /// source type has a room of its own, as it has an in-flight budget of its
    /// own ([`Self::inflight_is_full`]). Files: the bound
    /// less the sources of `source_type` already buffered or in flight, and
    /// at least one, so a pass always moves something on. Bytes (review of
    /// #1046, S4): the in-flight byte budget less the bytes buffered and in
    /// flight; the adapter takes the first read whatever its size, the same
    /// floor. Buffers seal on their age whether or not their files are read,
    /// and in-flight batches settle, so the room comes back. The shutdown
    /// flush takes in no new files (review of #1046, N3): it finishes what is
    /// buffered, and a new file read then would only be waited for.
    fn file_read_room(&self, source_type: &SourceType) -> PassLimit {
        let (buffered, buffered_bytes) = self
            .pending
            .iter()
            .filter(|((st, _), buf)| st == source_type && !buf.is_empty())
            .fold((0_usize, 0_usize), |(n, bytes), (_, buf)| {
                (n + 1, bytes.saturating_add(buf.batcher.byte_len()))
            });
        let in_flight = self.inflight.get(source_type).map_or(0, VecDeque::len);
        let files = if self.shutting_down {
            0
        } else {
            self.file_sources_per_pass
                .saturating_sub(buffered.saturating_add(in_flight))
                .max(1)
        };
        let bytes = self
            .inflight_byte_budget()
            .saturating_sub(buffered_bytes.saturating_add(self.inflight_bytes(source_type)));
        PassLimit { files, bytes }
    }

    /// Seal what this start finds waiting in files and spools as soon as it is
    /// read ([`CatchUp`]). Not Kafka: a poll does not tell that a partition has
    /// nothing more, and it would cost an object per partition and start. Not
    /// `whole_file`: a file still being written would become two objects.
    fn start_catch_up(&mut self) {
        let file = self.config.sources.file.as_ref();
        let whole_file = file.is_some_and(|f| f.whole_file);
        self.catch_up = [SourceType::File, SourceType::SyslogSpool]
            .into_iter()
            .filter(|source_type| self.adapters.contains_key(source_type))
            .filter(|source_type| !(whole_file && *source_type == SourceType::File))
            .map(|source_type| (source_type, CatchUp::new()))
            .collect();
    }

    /// The sources of `source_type` with a sealed window that has not
    /// committed: on the wire, or VERIFIED and held.
    fn uncommitted_sources(&self, source_type: &SourceType) -> std::collections::HashSet<&str> {
        let on_the_wire = self.inflight.get(source_type).into_iter().flatten();
        let held = self
            .unsettled
            .iter()
            .filter(|row| &row.source_type == source_type);
        on_the_wire
            .map(|batch| batch.window.source())
            .chain(held.map(|row| row.source_name.as_str()))
            .collect()
    }

    /// Bytes held by the batches of `source_type` that have not settled.
    fn inflight_bytes(&self, source_type: &SourceType) -> usize {
        self.inflight
            .get(source_type)
            .map_or(0, |q| q.iter().map(|e| e.bytes).sum())
    }

    /// How many uncompressed bytes may be between seal and settlement before
    /// the engine stops reading: one full batch per upload slot.
    fn inflight_byte_budget(&self) -> usize {
        self.upload_width()
            .max(1)
            .saturating_mul(self.config.batching.max_bytes.max(1))
    }

    /// Make `upload_slots` stand for `width` (#102: the controller can move
    /// it between cycles). Permits in use when it narrows are withdrawn as
    /// they come back.
    fn resize_upload_slots(&mut self, width: usize) {
        let width = width.max(1);
        if width > self.upload_slots_size {
            let grow = width - self.upload_slots_size;
            let repaid = repay_slot_debt(&self.upload_slots_debt, grow);
            self.upload_slots.add_permits(grow - repaid);
        } else if width < self.upload_slots_size {
            self.upload_slots_debt
                .fetch_add(self.upload_slots_size - width, Ordering::AcqRel);
        }
        self.upload_slots_size = width;
        // The free permits go now; the ones in use, and the ones a waiting
        // task is about to be handed, are withdrawn by the task that takes
        // them (`acquire_upload_slot`). The debt is claimed before the
        // permits are forgotten, so a task repaying it meanwhile cannot make
        // more be withdrawn than were owed.
        let owed = repay_slot_debt(&self.upload_slots_debt, usize::MAX);
        if owed > 0 {
            let taken = self.upload_slots.forget_permits(owed);
            self.upload_slots_debt
                .fetch_add(owed - taken, Ordering::AcqRel);
        }
    }

    /// Wait for the batch tasks of `source_type`: all of them, or until any
    /// one has finished (bounded by `Wait::Any`'s limit, if it has one).
    async fn wait_for_inflight(&mut self, source_type: &SourceType, wait: Wait) {
        match wait {
            Wait::All => {
                // Each handle stays in its entry until its task has
                // finished (review of #895): a forced flush cancelled
                // mid-wait (a second stop) must leave every running task
                // where `Drop for Engine` can abort it.
                if let Some(queue) = self.inflight.get_mut(source_type) {
                    for entry in queue.iter_mut() {
                        if let Some(task) = entry.task.as_mut() {
                            let result = task.await;
                            entry.task = None;
                            entry.result = Some(joined(result));
                        }
                    }
                }
            }
            Wait::Any(limit) => {
                // On the join handles themselves (review of #895): a
                // notification sent by the task before it returned could be
                // taken by a waiter that then found the task not yet
                // finished and waited again, for ever.
                let Some(queue) = self.inflight.get_mut(source_type) else {
                    return;
                };
                let (at, running): (Vec<usize>, Vec<_>) = queue
                    .iter_mut()
                    .enumerate()
                    .filter_map(|(i, e)| e.task.as_mut().map(|t| (i, t)))
                    .unzip();
                if running.is_empty() {
                    return;
                }
                let any = futures::future::select_all(running);
                let finished = match limit {
                    Some(limit) => tokio::time::timeout(limit, any).await.ok(),
                    None => Some(any.await),
                };
                if let Some((result, which, rest)) = finished {
                    drop(rest);
                    let entry = &mut queue[at[which]];
                    entry.task = None;
                    entry.result = Some(joined(result));
                }
            }
        }
    }

    /// Act on what the batch tasks of `source_type` have decided, in the
    /// order their windows were sealed.
    ///
    /// The commit rule, per batch: SOURCE_COMMITTED only after IT reached
    /// VERIFIED. Two more rules keep the source's committed point from
    /// passing a range that is not archived:
    ///
    /// - Commits are applied from the FRONT of the queue only. A batch that
    ///   verified waits until every batch sealed before it has settled, so
    ///   commits land in read order exactly as they did when a cycle waited
    ///   for all of its batches: the Kafka frontier and a file's restart seed
    ///   (the newest committed row) only ever move forward.
    /// - A batch that does not reach VERIFIED hands its range back to its
    ///   source at once, before the next read, and every later window of the
    ///   same unit is SUPERSEDED: it may still be uploading, but the source
    ///   reads its range again, so it must not commit. A superseded window
    ///   that verifies is held, as an in-cycle hold was (#626 PR 2), and
    ///   settles once the re-read has committed through its end; one that
    ///   fails hands nothing back, because the rewind below it already covers
    ///   it, and handing back its higher start would move the read head
    ///   forward over the range below. Only the lowest failed start of a
    ///   unit is ever rewound to.
    ///
    /// Do NOT bail on the first error: batches that verified must still be
    /// committed; the first error is reported after.
    async fn settle_inflight(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        source_type: &SourceType,
    ) -> Result<Vec<BatchOutcome>, VtopError> {
        let Some(mut queue) = self.inflight.remove(source_type) else {
            return Ok(Vec::new());
        };
        for entry in queue.iter_mut() {
            if entry.task.as_ref().is_some_and(|t| t.is_finished()) {
                if let Some(task) = entry.task.take() {
                    entry.result = Some(joined(task.await));
                }
            }
        }

        let mut outcomes = Vec::new();
        let mut first_err: Option<VtopError> = None;
        let mut rewinds: Vec<ProgressMarker> = Vec::new();
        let mut handed_back: Vec<RecordedWindow> = Vec::new();
        // Windows of a unit sealed after one of its windows failed: read
        // again with it, so recorded like it once the rewind has landed.
        let mut read_again: Vec<RecordedWindow> = Vec::new();
        // Failed windows above one that failed too: the rewind to the lowest
        // reads them again, if the source grants it.
        let mut failed_above: Vec<RecordedWindow> = Vec::new();

        // Failures first, wherever they are in the queue: the read head is
        // past them, and the next read must start at their first byte.
        for i in 0..queue.len() {
            if queue[i].failure_handled || !queue[i].failed() {
                continue;
            }
            queue[i].failure_handled = true;
            let window = &queue[i].window;
            self.failed_ranges.failed(&window.start, &window.end);
            if queue[i].not_read_again {
                self.report_not_read_again(
                    source_type,
                    &window.start,
                    window,
                    &"its source refused to hand back a failed range below it",
                );
                continue;
            }
            if queue[i].superseded {
                failed_above.push((**window).clone());
                tracing::debug!(
                    source = queue[i].window.source(),
                    range = %queue[i].window.range(),
                    "a superseded window did not reach VERIFIED; the rewind below it covers it"
                );
                continue;
            }
            // Only windows of the same unit AND content generation: a
            // same-inode replacement whose fingerprint proves it another
            // file keeps its own rewind, since the old content's rewind is
            // refused once its bytes are gone (review of #891).
            let unit = queue[i].unit.clone();
            let content = generation_of(&queue[i].window.start);
            let failed_at = start_position(&queue[i].window.start);
            for later in queue.iter_mut().skip(i + 1) {
                if later.unit == unit
                    && !proven_other(
                        content.as_ref(),
                        generation_of(&later.window.start).as_ref(),
                    )
                {
                    // Recorded once, when first superseded: its re-read is
                    // cut where it was and sealed at its instant, so if it
                    // verifies (and is held) the re-read names its object
                    // instead of cutting the range again under new keys.
                    if !later.superseded && start_position(&later.window.start) > failed_at {
                        let mut window = (*later.window).clone();
                        window.above_replay = true;
                        if let Some(Ok(VerifyStep::Verified(v))) = &later.result {
                            window.batch_id = Some(v.batch_id.clone());
                        }
                        read_again.push(window);
                    }
                    later.superseded = true;
                }
            }
            let entry = &mut queue[i];
            rewinds.push(entry.window.start.clone());
            if let Some(Ok(VerifyStep::Finished(outcome))) = &entry.result {
                // The digest of an object this attempt uploaded, as the
                // ledger recorded it: the object a rebuild of the window
                // compares itself with.
                match self.store.get_batch(&outcome.batch_id).await {
                    Ok(Some(row)) => {
                        if let Some(digest) =
                            crate::rebuild::recorded_digest(row.object_sha256.as_deref())
                        {
                            entry.window.digest = Some(digest);
                            // The key goes with its digest (#773).
                            entry.window.object_uri =
                                crate::rebuild::recorded_object_uri(row.object_uri.as_deref());
                        }
                    }
                    Ok(None) => {}
                    Err(e) => tracing::debug!(
                        batch_id = %outcome.batch_id,
                        error = %e,
                        "could not read the failed batch's row; its replay is judged on \
                         its range alone"
                    ),
                }
                entry.window.batch_id = Some(outcome.batch_id.clone());
            }
            // An error before VERIFIED (a ledger write that failed, say):
            // whether the ledger holds a row is unknown, and re-reading the
            // range costs a duplicate at worst where skipping it costs the
            // data (#627). Remembered from memory.
            handed_back.push((*entry.window).clone());
            self.recorded.remember((*entry.window).clone());
        }

        // Then commits, from the front only.
        while queue.front().is_some_and(|e| e.result.is_some()) {
            let Some(mut entry) = queue.pop_front() else {
                break;
            };
            let window = entry.window;
            match entry.result.take() {
                Some(Ok(VerifyStep::Verified(v))) if entry.superseded => {
                    self.failed_ranges.archived(&window.start, &window.end);
                    // Held VERIFIED, as recovery holds a row above a range
                    // being read again (#624): it settles once the source
                    // has committed through its end, which only the failed
                    // range's re-read can bring about.
                    let committed_at_hold = adapter.committed_through(&window.end);
                    tracing::warn!(
                        event = "commit_held_back",
                        batch_id = %v.batch_id,
                        source = window.source(),
                        range = %window.range(),
                        "batch {} of {} is VERIFIED, but an earlier range of the same source \
                         failed; its source commit is held back so the failed range is read \
                         again rather than skipped, and it is committed once that range is; \
                         nothing to do unless the earlier range keeps failing (see its error)",
                        v.batch_id,
                        window.source()
                    );
                    self.unsettled.push(Unsettled::held_in_process(
                        &v.batch_id,
                        source_type,
                        window.source(),
                        committed_at_hold,
                    ));
                    outcomes.push(Pipeline::hold_verified(v));
                }
                Some(Ok(VerifyStep::Verified(v))) => {
                    let batch_id = v.batch_id.clone();
                    self.failed_ranges.archived(&window.start, &window.end);
                    match self.pipeline().commit_verified(adapter, v).await {
                        Ok(outcome) => {
                            // The source commit failed: the row stays
                            // VERIFIED, and a later pass retries it (#624).
                            if outcome.committed {
                                self.cycle_had_commit = true;
                                // A commit in a topic that is gone moves no
                                // position, so nothing below it was read.
                                if !adapter.source_replaced(&window.end) {
                                    let through = end_position(&window.end);
                                    self.failed_ranges.committed(&window.end, through);
                                }
                            } else {
                                self.unsettled.push(Unsettled::commit_failed(
                                    &batch_id,
                                    source_type,
                                    window.source(),
                                ));
                            }
                            outcomes.push(outcome)
                        }
                        Err(e) => {
                            // Already VERIFIED and durable (the source may
                            // have committed, the ledger write did not); a
                            // later pass retries it (#624), and recovery
                            // after a restart. Keep going so the batches
                            // after it still commit.
                            tracing::error!(batch_id, error = %e, "commit failed after verify");
                            self.unsettled.push(Unsettled::commit_failed(
                                &batch_id,
                                source_type,
                                window.source(),
                            ));
                            first_err.get_or_insert(e);
                        }
                    }
                }
                Some(Ok(VerifyStep::Finished(outcome))) => outcomes.push(outcome),
                Some(Err(e)) => {
                    first_err.get_or_insert(e);
                }
                None => {}
            }
        }
        if !queue.is_empty() {
            // Batches still on the wire: come straight back for them.
            self.cycle_had_data = true;
        }
        self.inflight.insert(source_type.clone(), queue);
        self.export_inflight();

        if !rewinds.is_empty() {
            self.cycle_had_failure = true;
        }
        // One rewind per unit, to its LOWEST failed start. Two windows of one
        // unit can fail in the same pass (the buffered one sealed by
        // overflow, the new one by its threshold), and an adapter applies the
        // rewinds in turn, each setting the unit's read position: the higher
        // start, applied last, left the read head above the lower window, a
        // later window committed past it, and the restart's rewind of it was
        // clamped to that commit, so it was never archived. The rewind to the
        // lowest start re-reads the higher windows too.
        let (rewinds, _) = lowest_rewind_per_unit(rewinds);
        let mut refused_units: Vec<&ProgressMarker> = Vec::new();
        for (marker, result) in rewinds
            .iter()
            .zip(adapter.replay_from_markers(&rewinds).await)
        {
            if result.is_err() {
                refused_units.push(marker);
            }
            match result {
                Ok(()) => {
                    tracing::warn!(
                        source_type = %source_type,
                        start = ?marker,
                        "batch did not reach VERIFIED; its range was handed back to the source and will be re-read"
                    );
                    self.drop_pending_above(marker);
                }
                Err(e) => {
                    // The adapter could not rewind (a spool file that was
                    // rotated away, say). The range is NOT being re-read, so
                    // this must be loud: it is the one outcome that leaves the
                    // archive short of the source - and counted, so it can be
                    // alerted on rather than grepped for (#621). So is each
                    // failed window of the unit above it, which this rewind
                    // was to re-read, now or once it fails.
                    //
                    // The ranges of a recreated topic are named when the pass
                    // ends (`name_lost_ranges`), less what is still in hand.
                    let replaced = adapter.source_replaced(marker);
                    let failed = handed_back.iter().chain(&failed_above);
                    for window in failed.filter(|w| same_content(marker, &w.start)) {
                        // Not re-read, so nothing will rebuild it (#626).
                        self.recorded.forget(&window.start);
                        if !replaced {
                            self.report_not_read_again(source_type, marker, window, &e);
                        }
                    }
                    if !replaced {
                        self.failed_ranges.forget(marker);
                        let queue = self.inflight.get_mut(source_type);
                        for later in queue.into_iter().flatten().filter(|later| {
                            later.superseded && same_content(marker, &later.window.start)
                        }) {
                            later.not_read_again = true;
                        }
                    }
                    first_err.get_or_insert(e);
                }
            }
        }
        // The windows read again above a failed one, recorded only where the
        // rewind landed: a refused rewind re-reads none of them.
        for window in read_again {
            if !refused_units.iter().any(|refused| {
                unit_key(refused) == unit_key(&window.start)
                    && !other_topic_incarnation(refused, &window.start)
            }) {
                self.recorded.remember(window.clone());
                handed_back.push(window);
            }
        }
        // Each handed-back window is re-read up to where it ended, where the
        // source can stop there (#626).
        self.bound_windows(adapter, handed_back);
        if let Some(e) = first_err {
            if let Some(left) = self.left.as_mut() {
                left.settled = outcomes;
            }
            return Err(e);
        }
        Ok(outcomes)
    }

    /// Whether any range is still on its way to the archive: handed back and
    /// not sealed again yet, buffered, or in flight.
    fn has_outstanding(&self) -> bool {
        !self.recorded.is_empty()
            || self.pending.values().any(|buf| !buf.is_empty())
            || self.inflight.values().any(|queue| !queue.is_empty())
    }

    /// Drop the buffered windows of `rewound`'s unit that start at or above
    /// where it starts (second review of #626 PR 2): the source re-reads them
    /// from the rewind, so nothing is lost, and kept they would be flushed on
    /// their own while the range below them is still being rebuilt. Their
    /// commit would move the source's committed point past that range, and a
    /// second failure of it would be rewound only to that point. Today this
    /// is the bytes a file or spool read on after a rebuilt window in the
    /// same pass.
    fn drop_pending_above(&mut self, rewound: &ProgressMarker) {
        let (unit, from) = (unit_key(rewound), start_position(rewound));
        self.pending.retain(|_, buf| {
            let Some(first) = buf.batcher.first_marker() else {
                return true;
            };
            // Of the same log only: a recreated topic's records are not read
            // again by a rewind in the old one, nor the other way round.
            let above = unit_key(first) == unit
                && start_position(first) >= from
                && !other_topic_incarnation(first, rewound);
            if above {
                tracing::debug!(
                    source = %buf.source.source_name,
                    range = %buf
                        .latest_end
                        .as_ref()
                        .map(|last| ProgressMarker::spanning(first, last).range_token())
                        .unwrap_or_default(),
                    "a buffered window above a range handed back is dropped; the source reads it again"
                );
            }
            !above
        });
    }

    /// The tenant and format a replay of `source_name` is counted under: the
    /// stream's, when one is configured for it, else the engine's tenant and
    /// the adapter's format.
    fn replay_labels(&self, source_type: &SourceType, source_name: &str) -> (String, &'static str) {
        let tenant = tenant_for_source(&self.streams, &self.config.engine.tenant, source_name);
        let format = match self.streams.lookup(source_name) {
            Some(stream) => stream.format.extension(),
            None => default_format_for(&self.streams, source_type.clone()).extension(),
        };
        (tenant, format)
    }

    /// Ask `adapter` to stop the re-read of each handed-back window at its
    /// recorded end (#626), and record which it bounds. A window over
    /// [`crate::rebuild::REBUILD_CAP_FACTOR`] times the current limits is
    /// not offered: holding it whole could need that much memory.
    fn bound_windows(&mut self, adapter: &mut dyn SourceAdapter, windows: Vec<RecordedWindow>) {
        let limits = (
            self.config.batching.max_records,
            self.config.batching.max_bytes,
        );
        let cap = crate::rebuild::REBUILD_CAP_FACTOR;
        let mut offered = Vec::new();
        for window in windows {
            let records_over = window
                .record_count
                .is_some_and(|n| n > cap.saturating_mul(limits.0 as u64));
            let bytes_over = window
                .span_bytes()
                .is_some_and(|n| n > cap.saturating_mul(limits.1 as u64));
            if records_over || bytes_over {
                // Skipping the cut keeps memory bounded. Kafka still needs
                // the end to guard every read against a replacement topic.
                #[cfg(feature = "kafka")]
                if let Some(kafka) = adapter.as_any_mut().downcast_mut::<KafkaSource>() {
                    kafka.guard_replay_through(&window.end);
                }
                let (tenant, format) = self.replay_labels(&adapter.source_type(), window.source());
                crate::rebuild::note_too_large(
                    &window,
                    limits,
                    [tenant.as_str(), adapter.source_type().as_str(), format],
                );
                self.recorded.set_bounded(&window.start, false);
                continue;
            }
            offered.push(window);
        }
        if offered.is_empty() {
            return;
        }
        let ranges: Vec<vtop_adapters::ReplayRange> = offered
            .iter()
            .map(|w| vtop_adapters::ReplayRange {
                start: w.start.clone(),
                end: w.end.clone(),
            })
            .collect();
        for (window, bounded) in offered.iter().zip(adapter.bound_replays(&ranges)) {
            self.recorded.set_bounded(&window.start, bounded);
        }
    }

    /// Stop holding the rebuilt windows whose re-read could not stop at their
    /// recorded end (#626): those the source reported (a line crossing the
    /// end, a replaced file) and those a read carried past it. Each is
    /// counted `refused` and read on as before.
    fn settle_refused_cuts(
        &mut self,
        adapter: &mut dyn SourceAdapter,
        source_type: &SourceType,
        overshot: Vec<(ProgressMarker, i128)>,
    ) {
        let any = adapter.as_any_mut();
        let mut refused: Vec<vtop_adapters::file_source::RefusedCut> = Vec::new();
        if let Some(files) = any.downcast_mut::<FileSource>() {
            refused.extend(files.take_refused_cuts());
        } else if let Some(spools) = any.downcast_mut::<SyslogSpoolSource>() {
            refused.extend(spools.take_refused_cuts());
        }
        #[cfg(feature = "kafka")]
        if let Some(kafka) = adapter.as_any_mut().downcast_mut::<KafkaSource>() {
            refused.extend(kafka.take_refused_cuts());
        }
        let mut gone: Vec<(String, Option<i32>, u64, u64, String)> = refused
            .into_iter()
            .map(|cut| {
                (
                    cut.path,
                    cut.partition,
                    cut.start,
                    cut.end,
                    cut.reason.to_owned(),
                )
            })
            .collect();
        for (start, end) in overshot {
            let source = match &start {
                ProgressMarker::Kafka { topic, .. } => topic.clone(),
                ProgressMarker::File { path, .. } | ProgressMarker::SyslogSpool { path, .. } => {
                    path.clone()
                }
            };
            let from = u64::try_from(start_position(&start)).unwrap_or_default();
            let to = u64::try_from(end).unwrap_or_default();
            gone.push((
                source,
                crate::rebuild::partition_of(&start),
                from,
                to,
                "the source read past the recorded end".to_owned(),
            ));
        }
        self.forget_replaced_windows(&*adapter);
        for (source, partition, start, end, why) in gone {
            for buf in self.pending.values_mut() {
                // A topic's partitions are buffered apart and can rebuild
                // windows over the same offsets: release only this one's.
                let unit = buf
                    .latest_end
                    .as_ref()
                    .and_then(crate::rebuild::partition_of);
                if buf.source.source_name == source
                    && unit == partition
                    && buf.rebuild_end == Some(i128::from(end))
                {
                    buf.rebuild_end = None;
                }
            }
            if let Some(window) = self.recorded.unbind(&source, partition, start, end) {
                let (tenant, format) = self.replay_labels(source_type, &source);
                let suppressed = self.key_notices.admit("replay_bound_refused", &source);
                crate::rebuild::note_refused(
                    &window,
                    &why,
                    [tenant.as_str(), source_type.as_str(), format],
                    suppressed,
                );
            }
        }
    }

    /// Forget the windows handed back to a topic that was recreated before it
    /// read them again: nothing rebuilds them any more. A buffer that was to
    /// rebuild one is sealed as any other, with what it holds.
    fn forget_replaced_windows(&mut self, adapter: &dyn SourceAdapter) {
        let gone = self
            .recorded
            .take_where(|window| adapter.source_replaced(&window.start));
        if gone.is_empty() {
            return;
        }
        for buf in self.pending.values_mut() {
            let first = buf.batcher.first_marker();
            if first.is_some_and(|first| adapter.source_replaced(first)) {
                buf.rebuild_end = None;
            }
        }
    }

    /// Report and count, as a refused replay, each failed range of a topic
    /// that was deleted and recreated before all of the range was archived:
    /// once, and only the offsets that are not. What was read and is buffered
    /// or in flight can still be archived, and is reported if it fails.
    fn name_lost_ranges(&mut self, adapter: &dyn SourceAdapter, source_type: &SourceType) {
        if *source_type != SourceType::Kafka {
            return;
        }
        let in_flight = self.inflight.get(source_type).into_iter().flatten();
        let in_flight = in_flight
            .filter(|entry| !entry.failure_handled)
            .map(|entry| (entry.window.start.clone(), entry.window.end.clone()));
        let buffered = self.pending.values().filter_map(|buf| {
            let first = buf.batcher.first_marker()?;
            Some((first.clone(), buf.latest_end.clone()?))
        });
        let in_hand: Vec<_> = in_flight.chain(buffered).collect();
        let replaced = |marker: &ProgressMarker| adapter.source_replaced(marker);
        for lost in self.failed_ranges.take_lost(replaced, &in_hand) {
            self.count_refused_replay(source_type, &lost);
            let source = marker_source_name(&lost);
            tracing::error!(
                source_type = %source_type,
                source,
                range = %lost.range_token(),
                "a failed range of {} was to be read again, and its topic was deleted and \
                 recreated first. It will not be re-read: it is gone with the old topic, unless \
                 it was read shortly after that, when it is of the new topic, which is read from \
                 its beginning",
                source
            );
        }
    }

    /// `window` failed, and its source refused, at `rewind`, to read it again:
    /// said for each range and counted, because it is what leaves the archive
    /// short of the source.
    fn report_not_read_again(
        &self,
        source_type: &SourceType,
        rewind: &ProgressMarker,
        window: &RecordedWindow,
        error: &dyn std::fmt::Display,
    ) {
        self.count_refused_replay(source_type, &window.start);
        tracing::error!(
            source_type = %source_type,
            range = %window.range(),
            start = ?rewind,
            error = %error,
            "could not hand a failed range back to its source; it will not be re-read"
        );
    }

    /// Stop holding the rebuilt windows whose buffer went over
    /// [`crate::rebuild::REBUILD_CAP_FACTOR`] times the current limits while
    /// held (review of #626 PR 3), each counted `too_large` as the windows
    /// `bound_windows` does not offer are.
    fn release_too_large(
        &mut self,
        source_type: &SourceType,
        windows: Vec<(ProgressMarker, i128)>,
    ) {
        let limits = (
            self.config.batching.max_records,
            self.config.batching.max_bytes,
        );
        for (start, end) in windows {
            let source = match &start {
                ProgressMarker::Kafka { topic, .. } => topic.clone(),
                ProgressMarker::File { path, .. } | ProgressMarker::SyslogSpool { path, .. } => {
                    path.clone()
                }
            };
            let from = u64::try_from(start_position(&start)).unwrap_or_default();
            let to = u64::try_from(end).unwrap_or_default();
            let partition = crate::rebuild::partition_of(&start);
            if let Some(window) = self.recorded.unbind(&source, partition, from, to) {
                let (tenant, format) = self.replay_labels(source_type, &source);
                crate::rebuild::note_too_large(
                    &window,
                    limits,
                    [tenant.as_str(), source_type.as_str(), format],
                );
            }
        }
    }

    /// Drop the windows still being rebuilt when the engine stops (#626): the
    /// shutdown flush does not seal them short of their recorded end, which
    /// would write an object the next start duplicates. Their ranges were
    /// never committed, so the next start reads them again.
    fn drop_unfinished_rebuilds(&mut self) {
        let keys: Vec<_> = self
            .pending
            .iter()
            .filter(|(_, buf)| buf.rebuilding())
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            let Some(buf) = self.pending.remove(&key) else {
                continue;
            };
            let range = buf
                .batcher
                .first_marker()
                .zip(buf.latest_end.as_ref())
                .map(|(first, last)| ProgressMarker::spanning(first, last).range_token())
                .unwrap_or_default();
            let (tenant, format) =
                self.replay_labels(&buf.source.source_type, &buf.source.source_name);
            crate::rebuild::note_dropped_at_stop(
                &buf.source.source_name,
                &range,
                [tenant.as_str(), buf.source.source_type.as_str(), format],
            );
        }
    }

    /// Whether a batch the ledger calls VERIFIED still checks out against the
    /// stored bytes RIGHT NOW (#64, #69). Recovery authenticates the downloaded
    /// manifest, binds it to the ledger, then asks the backend to verify the
    /// stored object content using the manifest's algorithm. HEAD metadata and
    /// uploader-written sidecars are never sufficient for a strong result.
    async fn storage_still_verified(
        &self,
        rec: &BatchRecord,
    ) -> (Recheck, crate::scrub::BatchCheck) {
        // The check itself is shared with `vtopctl scrub` (#628), which runs
        // it on committed rows, so the two cannot drift apart. Its `Limited`
        // is exactly what this re-check calls size-only (#629): the backend
        // passed the object with `backend_limited`, having confirmed size and
        // existence but no digest. Whether that may commit, and how it is
        // logged, stays #651's decision.
        let check =
            crate::scrub::check_stored_batch(self.backend.as_ref(), &self.manifest_keyring, rec)
                .await;
        let recheck = self.judge_recheck(rec, &check);
        (recheck, check)
    }

    /// What recovery concludes from its re-check of a VERIFIED row.
    fn judge_recheck(&self, rec: &BatchRecord, check: &crate::scrub::BatchCheck) -> Recheck {
        match check.result {
            crate::scrub::ScrubResult::Ok => Recheck::Strong,
            crate::scrub::ScrubResult::UnsupportedVersion => {
                // Loud: only an engine older than the batch's writer gets
                // here (the check has proven the bytes are the writer's
                // pinned version), and the upgrade order says that should not
                // happen.
                if let Some(mx) = telemetry::metrics() {
                    mx.recovery_unsupported_manifest_total
                        .with_label_values(&[
                            rec.tenant.as_str(),
                            rec.source_type.as_str(),
                            rec.format.extension(),
                        ])
                        .inc();
                }
                tracing::error!(
                    batch_id = %rec.batch_id,
                    detail = %check.detail,
                    "recovery: a VERIFIED batch's manifest is from a newer release; it stays VERIFIED, \
                     neither committed nor replayed, until an upgraded engine recovers it - upgrade this engine"
                );
                Recheck::UnsupportedVersion
            }
            crate::scrub::ScrubResult::Limited => {
                verification_mode::recheck_size_only(&self.config, rec, &check.detail)
            }
            result => {
                // Signed with a key this engine cannot use (#685): the bytes
                // may be intact, so this is named apart from damage, with
                // the remedy for its case.
                match check.key.as_ref().and_then(|k| {
                    verification_mode::key_recheck_notice(k).map(|n| (k.key_id.as_str(), n))
                }) {
                    Some((key_id, (level, message))) if level == tracing::Level::ERROR => {
                        tracing::error!(
                        batch_id = %rec.batch_id,
                        key_id,
                        detail = %check.detail,
                        "{message}"
                        )
                    }
                    Some((key_id, (_, message))) => tracing::warn!(
                        batch_id = %rec.batch_id,
                        key_id,
                        detail = %check.detail,
                        "{message}"
                    ),
                    None => tracing::warn!(
                        batch_id = %rec.batch_id,
                        result = result.as_str(),
                        detail = %check.detail,
                        "recovery re-check: the stored batch does not check out"
                    ),
                }
                Recheck::Failed
            }
        }
    }

    /// Write the verification receipt of a VERIFIED row recovery's re-check
    /// passed, when the store has none (#671 release B, D8). The class is
    /// the one the ledger recorded (#664), or the re-check's for a row from
    /// before it; the method and the object are what the re-check verified.
    /// A receipt already there is left as it is. Never holds the commit back.
    async fn repair_receipt(
        &self,
        rec: &BatchRecord,
        recheck: Recheck,
        checked: &crate::scrub::BatchCheck,
    ) {
        let (Some(manifest_uri), Some(manifest_sha256), Some(object)) = (
            rec.manifest_uri.as_deref(),
            rec.manifest_sha256.as_deref(),
            checked.object.as_ref(),
        ) else {
            // Not expected after a passing re-check; said, never skipped
            // silently.
            tracing::warn!(
                batch_id = %rec.batch_id,
                "recovery: no verification receipt written for a VERIFIED batch: the ledger row or \
                 its re-check names no manifest or object; the batch is committed regardless, \
                 and vtopctl scrub reports the receipt missing"
            );
            return;
        };
        let class = rec
            .verification_class
            .unwrap_or(if recheck == Recheck::SizeOnly {
                vtop_state::VerificationClass::SizeOnly
            } else {
                vtop_state::VerificationClass::Strong
            });
        let facts = crate::receipts::Facts {
            batch_id: &rec.batch_id,
            tenant: &rec.tenant,
            manifest_uri,
            manifest_sha256,
            manifest_version_id: rec.manifest_version_id.as_deref(),
            object_uri: &object.uri,
            object_size_bytes: object.size_bytes,
            checksum_algorithm: &object.checksum_algorithm,
            object_checksum: &object.checksum,
            // Recovery did not write the object, so it has no version to name.
            object_version_id: None,
            class,
            method: checked.method,
            origin: vtop_core::manifest::RECEIPT_ORIGIN_RECOVERY,
        };
        match crate::receipts::repair(
            self.backend.as_ref(),
            &self.manifest_keyring,
            &self.config,
            &facts,
        )
        .await
        {
            Ok(crate::receipts::Repair::Written) => {
                crate::receipts::count(&rec.tenant, "repaired");
                tracing::info!(
                    batch_id = %rec.batch_id,
                    verification_class = class.as_str(),
                    "recovery: wrote the missing verification receipt of a VERIFIED batch"
                );
            }
            Ok(crate::receipts::Repair::AlreadyThere) => {}
            Err(why) => {
                crate::receipts::count(&rec.tenant, "failed");
                if let Some(suppressed) = self.key_notices.admit("receipt_failed", &rec.source_name)
                {
                    tracing::warn!(
                        event = "verification_receipt_failed",
                        batch_id = %rec.batch_id,
                        tenant = %rec.tenant,
                        suppressed,
                        "{}",
                        crate::receipts::recovery_failure_message(&rec.batch_id, &why)
                    );
                }
            }
        }
    }

    /// Recovery scan run at startup. Seeds adapters from committed batches and
    /// resolves incomplete batches without ever advancing source progress for
    /// unverified data.
    pub async fn recover(&mut self) -> Result<RecoverySummary, VtopError> {
        // One trace per scan (#683), a child span per row it decides on.
        let recovery_span = spans::recovery();
        // A clock behind the ledger is said at the start, not when the first
        // batch is archived (#714).
        self.row_stamps
            .check(self.store.as_ref(), (self.seal_clock)(), &self.key_notices)
            .await?;
        // Seed file/syslog/Kafka committed positions from the ledger.
        self.seed_committed_offsets().await?;

        // CLAIM, not list (#93): only batches this engine owns, never owned, or
        // whose previous owner's lease has expired. Recovery on a shared store
        // must not touch another live engine's in-flight work.
        let now = Utc::now();
        let incomplete = self
            .store
            .claim_incomplete_batches(
                &self.config.engine.name,
                &now.to_rfc3339(),
                &(now + chrono::Duration::seconds(LEASE_TTL_SECS)).to_rfc3339(),
            )
            .await?;
        recovery_span.record("rows", incomplete.len());
        let mut summary = RecoverySummary::default();
        // Rewinds are COLLECTED, not applied row by row. Each call to
        // `replay_from_marker` overwrites the adapter's read position, so with
        // several incomplete ranges for one source the last row visited used to
        // win and every earlier range was skipped (#552). Keeping the lowest
        // start per source unit and applying it once after the scan reads from
        // the first byte that is not archived, whatever order the rows came in.
        let mut rewinds = RewindPlan::default();
        // VERIFIED rows that still check out against storage. Their source
        // commits wait until every replay decision is known (see below).
        let mut verified: Vec<(BatchRecord, Recheck)> = Vec::new();
        // The windows handed back, to be re-read up to where each ended
        // (#626), once every rewind has been applied.
        let mut scanned: Vec<RecordedWindow> = Vec::new();
        // Of recreated topics: a range has a row for each attempt that failed.
        let mut lost = FailedRanges::default();
        for rec in incomplete {
            let action = next_recovery_action(rec.state);
            tracing::info!(batch_id = %rec.batch_id, state = %rec.state, ?action, "recovery_scan");
            let row = spans::recovery_row(&recovery_span, &rec, action);
            match action {
                RecoveryAction::RetrySourceCommit => {
                    // The ledger says VERIFIED, but that was true of STORAGE at
                    // verification time — an object deleted or replaced while
                    // the engine was down would still get its source progress
                    // committed, advancing past data that no longer exists as
                    // verified (#69). Re-check the store before committing;
                    // anything less trusts a stale claim about a system this
                    // process has never observed.
                    let (recheck, checked) = self.storage_still_verified(&rec).await;
                    row.record("recheck", recheck.as_str());
                    verification_mode::count_recheck(&rec, recheck);
                    if recheck == Recheck::UnsupportedVersion {
                        // Written by a newer release (#671): not stale, only
                        // unreadable here. It is neither committed nor marked
                        // for replay - the row stays VERIFIED for an upgraded
                        // engine to commit - and nothing is rewound for it.
                        if self.committed_past(&rec) {
                            // Its source has committed past it, proven as
                            // for any range #567 retires: nothing of it can be
                            // re-read and an upgraded engine's commit would be
                            // a no-op. Left VERIFIED, it was claimed,
                            // downloaded and counted pending at every restart
                            // and never pruned (review of #674). Retiring it
                            // makes no source commit.
                            self.retire_unsupported(&rec, &mut summary).await;
                            spans::decide(&row, "retired_unsupported_version");
                            continue;
                        }
                        // Held (#639) otherwise: its range is not committed,
                        // so a VERIFIED range of the same unit above it must
                        // not commit past it, and a rewind above it starts at
                        // it instead (#782).
                        count_held(&rec, "newer_manifest");
                        let (start, end) = (
                            start_position(&rec.progress_start),
                            end_position(&rec.progress_end),
                        );
                        tracing::warn!(
                            batch_id = %rec.batch_id,
                            source_type = %rec.source_type,
                            source_name = %rec.source_name,
                            start,
                            end,
                            "recovery holds batch {} (range {start}..{end} of {}): a newer release wrote it, \
                             and this one cannot read its manifest. The engine left it VERIFIED and did not \
                             hand it back on its own, and will not commit any range of the same source above it; \
                             a rewind of a range above it starts at it instead. The row waits until an \
                             upgraded engine commits it or the source has committed past it. Upgrade this engine",
                            rec.batch_id,
                            rec.source_name,
                        );
                        rewinds.hold(&rec.progress_start);
                        summary.still_pending += 1;
                        spans::decide(&row, "held_unsupported_version");
                        continue;
                    }
                    if recheck == Recheck::Failed {
                        tracing::warn!(
                            batch_id = %rec.batch_id,
                            object_uri = rec.object_uri.as_deref().unwrap_or(""),
                            verification_class = verification_mode::class_name(&rec),
                            "recovery: VERIFIED batch failed storage re-check; replaying instead of committing"
                        );
                        // The replay decision must be DURABLE before the
                        // adapter rewinds: if these transitions fail, the row
                        // stays VERIFIED and the next recovery re-checks it
                        // again — never rewind on a decision the ledger did
                        // not record (#123 review).
                        //
                        // Not rewound, but HELD (#639): its range still has to
                        // be re-read, so no VERIFIED range of the same file
                        // above it may commit in this pass. Committing one
                        // moved the committed point past it, and the next
                        // recovery's rewind for it was clamped there.
                        if let Err(e) = self
                            .store
                            .mark_failed(
                                &rec.batch_id,
                                "recovery: stale VERIFIED (storage re-check failed)",
                            )
                            .await
                        {
                            self.report_lost_decision(&rec, BatchState::Failed, &e);
                            rewinds.hold(&rec.progress_start);
                            summary.still_pending += 1;
                            spans::decide_error(&row, "held_ledger_write_failed");
                            continue;
                        }
                        if let Err(e) = self
                            .store
                            .update_batch_state(
                                &rec.batch_id,
                                BatchState::ReplayRequired,
                                &BatchPatch::default(),
                            )
                            .await
                        {
                            self.report_lost_decision(&rec, BatchState::ReplayRequired, &e);
                            rewinds.hold(&rec.progress_start);
                            summary.still_pending += 1;
                            spans::decide_error(&row, "held_ledger_write_failed");
                            continue;
                        }
                        rewinds.add_row(&rec);
                        scanned.push(RecordedWindow::from_row(&rec));
                        self.recorded.remember(RecordedWindow::from_row(&rec));
                        self.note_failed_row(&rec);
                        // Dashboards must see this refusal path like any other
                        // replay (#123 review).
                        if let Some(mx) = telemetry::metrics() {
                            let l = [
                                rec.tenant.as_str(),
                                rec.source_type.as_str(),
                                rec.format.extension(),
                            ];
                            mx.replay_required_total.with_label_values(&l).inc();
                            mx.batches_total
                                .with_label_values(&[
                                    l[0],
                                    l[1],
                                    l[2],
                                    BatchState::ReplayRequired.as_str(),
                                ])
                                .inc();
                        }
                        summary.replay_required += 1;
                        spans::decide(&row, "replay_required");
                        continue;
                    }
                    verification_mode::note_stored_class(&rec, recheck);
                    // A VERIFIED row with no receipt: written now (D8 of
                    // the #671 plan), from what this re-check proved, before
                    // the commit, as the pipeline writes one before its own.
                    if self.config.manifest.verification_receipts {
                        self.repair_receipt(&rec, recheck, &checked).await;
                    }
                    // The commit itself waits for every replay decision; see
                    // `recovery_commit` below.
                    spans::decide(&row, "recheck_passed");
                    verified.push((rec, recheck));
                }
                RecoveryAction::None => spans::decide(&row, "none"),
                _ if self.source_replaced(&rec) => {
                    // Its topic was deleted and recreated: no start can read
                    // the range again, so it is reported once and retired,
                    // not refused at every start.
                    self.retire_replaced(&rec, &mut lost, &mut summary).await;
                    spans::decide(&row, "source_replaced");
                }
                _ if self.committed_past(&rec) => {
                    // Its source has committed past it (#567): a rewind would
                    // land at or above its end and read nothing again, so
                    // the row is retired instead of being marked for replay
                    // again. Before SUPERSEDED existed it was claimed,
                    // rewritten twice and re-planned at every restart, and
                    // retention, which deletes only terminal rows, kept it.
                    // A failed write rewinds nothing: there is nothing below
                    // the committed point to read, and the next recovery
                    // decides again.
                    match self.retire_superseded(&rec).await {
                        Ok(()) => {
                            spans::decide(&row, "superseded");
                            summary.superseded += 1;
                            if let Some(mx) = telemetry::metrics() {
                                mx.batches_total
                                    .with_label_values(&[
                                        rec.tenant.as_str(),
                                        rec.source_type.as_str(),
                                        rec.format.extension(),
                                        BatchState::Superseded.as_str(),
                                    ])
                                    .inc();
                            }
                            tracing::info!(
                                batch_id = %rec.batch_id,
                                state = %rec.state,
                                "recovered: SUPERSEDED (its source has committed past it; nothing to re-read)"
                            );
                        }
                        Err(e) => {
                            tracing::error!(
                                batch_id = %rec.batch_id,
                                error = %e,
                                "recovery: could not retire a range its source has committed past; \
                                 it stays as it is, and nothing below the committed point is re-read"
                            );
                            spans::decide_error(&row, "superseded_write_failed");
                            summary.still_pending += 1;
                        }
                    }
                }
                _ => {
                    // Any other incomplete state has no durable, replayable
                    // object we can finish from in this prototype: mark for
                    // replay so the *uncommitted* source range is re-read.
                    // Source progress was never advanced, so this is safe.
                    //
                    // The replay decision must be DURABLE before the adapter
                    // rewinds, exactly as on the stale-VERIFIED path: if either
                    // transition fails the row stays as it was, no rewind is
                    // recorded, and the next recovery decides again — never
                    // rewind on a decision the ledger did not record (#123).
                    // Both writes are fenced (#557): one refused because
                    // another engine claimed the batch in between means that
                    // engine re-reads the range now, and rewinding here as
                    // well would ingest it twice (review of #569).
                    //
                    // Held, not rewound, as on the stale-VERIFIED path (#639):
                    // a VERIFIED range above it must not commit past it.
                    if let Err(e) = self
                        .store
                        .mark_failed(&rec.batch_id, "recovered: replay required")
                        .await
                    {
                        self.report_lost_decision(&rec, BatchState::Failed, &e);
                        rewinds.hold(&rec.progress_start);
                        summary.still_pending += 1;
                        spans::decide_error(&row, "held_ledger_write_failed");
                        continue;
                    }
                    if let Err(e) = self
                        .store
                        .update_batch_state(
                            &rec.batch_id,
                            BatchState::ReplayRequired,
                            &BatchPatch::default(),
                        )
                        .await
                    {
                        self.report_lost_decision(&rec, BatchState::ReplayRequired, &e);
                        rewinds.hold(&rec.progress_start);
                        summary.still_pending += 1;
                        spans::decide_error(&row, "held_ledger_write_failed");
                        continue;
                    }
                    rewinds.add_row(&rec);
                    // What the range was, read back from its row (#626): its
                    // re-read is sealed at the instant this row recorded.
                    scanned.push(RecordedWindow::from_row(&rec));
                    self.recorded.remember(RecordedWindow::from_row(&rec));
                    self.note_failed_row(&rec);
                    if let Some(mx) = telemetry::metrics() {
                        // Replay is safe by design, but a sustained rate means
                        // work is being repeated - worth seeing on a dashboard.
                        mx.replay_required_total
                            .with_label_values(&[
                                rec.tenant.as_str(),
                                rec.source_type.as_str(),
                                rec.format.extension(),
                            ])
                            .inc();
                        mx.batches_total
                            .with_label_values(&[
                                rec.tenant.as_str(),
                                rec.source_type.as_str(),
                                rec.format.extension(),
                                BatchState::ReplayRequired.as_str(),
                            ])
                            .inc();
                    }
                    summary.replay_required += 1;
                    spans::decide(&row, "replay_required");
                    tracing::warn!(batch_id = %rec.batch_id, "recovered: REPLAY_REQUIRED (source progress preserved)");
                }
            }
        }
        // Group by source type so each adapter rewinds its whole batch in one
        // call (see `SourceAdapter::replay_from_markers`).
        let mut by_source: Vec<(SourceType, Vec<ProgressMarker>)> = Vec::new();
        // A rewind above a held range is applied at the held start instead
        // (#782): see `RewindPlan::held_below`. Each is said and counted here.
        for (rewind, held_start) in rewinds.lowered() {
            let source_type = rewind.marker.source_type();
            let source_name = marker_source_name(&rewind.marker);
            let rewind_start = start_position(&rewind.marker);
            if let Some(mx) = telemetry::metrics() {
                mx.recovery_rewinds_lowered_total
                    .with_label_values(&[rewind.tenant.as_str(), source_type.as_str()])
                    .inc();
            }
            tracing::warn!(
                source_type = %source_type,
                source_name = %source_name,
                rewind_start,
                held_start,
                "recovery is rewinding {source_name} to {held_start}, not {rewind_start}: a range below \
                 it, starting at {held_start}, is held (its replay decision could not be recorded, or a \
                 newer release wrote it; see the line logged for it above). The engine reads both ranges \
                 again from the held start (some ranges may be archived twice; none is skipped), and no \
                 VERIFIED range above the held one is committed. Fix what that line names; a later start \
                 resolves the old rows"
            );
        }
        for marker in rewinds.markers() {
            match by_source
                .iter_mut()
                .find(|(source_type, _)| *source_type == marker.source_type())
            {
                Some((_, markers)) => markers.push(marker),
                None => by_source.push((marker.source_type(), vec![marker])),
            }
        }
        // First pass: rewind, only to learn where each unit's read head LANDS.
        // A rewind never goes below the source's committed point, so a stale
        // ledger row whose bytes a later batch already archived lands above its
        // own start. Counting such a row as "about to be re-read" made it hold
        // back every VERIFIED range above it for good (review of #563). Errors
        // are reported by the second pass.
        let mut landed: HashMap<String, i128> = HashMap::new();
        for (source_type, markers) in &by_source {
            if let Some(adapter) = self.adapters.get_mut(source_type) {
                let _ = adapter.replay_from_markers(markers).await;
            }
        }
        // A range handed back to a file that was rotated away is re-read from
        // where it was rotated to (#621) - and its FAILED row is rewound again
        // at every restart, so the re-read must start above what a later
        // batch already archived of that file.
        self.floor_rotated_replays().await;
        for (source_type, markers) in &by_source {
            let Some(adapter) = self.adapters.get(source_type) else {
                continue;
            };
            for marker in markers {
                if let Some(position) = adapter.read_position(marker) {
                    landed.insert(rewind_key(marker), position);
                }
            }
        }
        rewinds.rebase(&landed);
        // Commit the VERIFIED rows — unless a lower range of the same source
        // unit is about to be re-read. Committing the higher one first moves
        // the adapter's committed point past the lower one, and the rewind that
        // follows is clamped to it: the failed range would then be skipped (the
        // file adapters never rewind below their committed point). The row
        // stays VERIFIED, its object stays in the archive, and a later pass
        // commits it once the source has caught up. A lower range whose replay
        // decision could not be recorded holds it back too, though nothing
        // rewinds for it (#639).
        for (rec, recheck) in verified {
            let commit_span = spans::recovery_commit(&recovery_span, &rec, recheck.as_str());
            if rewinds.holds_back(&rec.progress_start) && !self.source_replaced(&rec) {
                spans::decide(&commit_span, "held_back");
                tracing::warn!(
                    batch_id = %rec.batch_id,
                    "recovery: not committing a VERIFIED range above a range of the same source that is \
                     being read again or is held (its replay decision could not be recorded, or a newer \
                     release wrote it); it stays VERIFIED, and is committed once the source has committed \
                     past it; nothing to do"
                );
                summary.still_pending += 1;
                let at_hold = self
                    .adapters
                    .get(&rec.source_type)
                    .and_then(|adapter| adapter.committed_through(&rec.progress_end));
                // The re-read below it runs on through its range. Recorded
                // like a window handed back, it is cut where it was cut and
                // sealed at its recorded instant, so it names the object it
                // already has. Not recorded, the thresholds cut that range
                // again into windows of their own, under new keys: a second
                // copy of a range already archived and verified (a Kafka
                // partition after a SIGKILL under pipelining, 118,318
                // records). The row itself still settles once the source has
                // committed through its end, which the rebuilt window's
                // commit brings about.
                scanned.push(RecordedWindow::held_above_replay(&rec));
                self.recorded
                    .remember(RecordedWindow::held_above_replay(&rec));
                self.failed_ranges
                    .archived(&rec.progress_start, &rec.progress_end);
                self.unsettled
                    .push(Unsettled::held_back(&rec, at_hold, recheck));
                continue;
            }
            let committed_before = summary.committed;
            self.commit_recovered(&rec, recheck, &mut summary).await?;
            if summary.committed > committed_before {
                spans::decide(&commit_span, "committed");
            } else {
                spans::decide_error(&commit_span, "not_committed");
            }
        }
        // Second pass: the commits above moved committed points up, and the
        // first pass's rewinds are not clamped to them. Rewind again so no
        // range that was just committed is read a second time.
        let mut refused: Vec<(ProgressMarker, ProgressMarker)> = Vec::new();
        for (source_type, markers) in by_source {
            let Some(adapter) = self.adapters.get_mut(&source_type) else {
                // The decision to replay is durable, but there is nothing to
                // rewind: this process has no adapter for that source type.
                tracing::error!(
                    %source_type,
                    ranges = markers.len(),
                    "recovery has no adapter for an incomplete range's source; it will not be re-read"
                );
                summary.still_pending += markers.len();
                continue;
            };
            for (marker, result) in markers
                .iter()
                .zip(adapter.replay_from_markers(&markers).await)
            {
                if let Err(e) = result {
                    // The decision to replay is already durable; what failed is
                    // the rewind itself. Swallowing this made recovery report
                    // success for a range that was never going to be re-read.
                    // The rewind was for every failed range of the unit, so
                    // each is said and counted, once however often it failed.
                    let mut ranges: Vec<String> = Vec::new();
                    for window in scanned
                        .iter()
                        .filter(|w| !w.above_replay && same_content(marker, &w.start))
                    {
                        self.recorded.forget(&window.start);
                        refused.push((window.start.clone(), window.end.clone()));
                        let range = window.range();
                        if !ranges.contains(&range) {
                            ranges.push(range);
                        }
                    }
                    if ranges.is_empty() {
                        ranges.push(marker.range_token());
                    }
                    self.recorded.forget(marker);
                    self.failed_ranges.forget(marker);
                    for range in ranges {
                        self.count_refused_replay(&source_type, marker);
                        tracing::error!(
                            range = %range,
                            start = ?marker,
                            error = %e,
                            "recovery could not hand an incomplete range back to its source; it will not be re-read"
                        );
                        summary.still_pending += 1;
                        summary.not_handed_back.push(source_type.clone());
                    }
                }
            }
        }
        // Each re-read stops at the end of the window it rebuilds, where the
        // source can stop there (#626). After the rewinds, so a window is
        // bounded from where its re-read really starts.
        let mut types: Vec<SourceType> = scanned.iter().map(|w| w.start.source_type()).collect();
        types.sort_by_key(|t| t.as_str());
        types.dedup();
        for source_type in types {
            let Some(mut adapter) = self.adapters.remove(&source_type) else {
                continue;
            };
            let windows = scanned
                .iter()
                .filter(|w| w.start.source_type() == source_type)
                .cloned()
                .collect();
            self.bound_windows(adapter.as_mut(), windows);
            self.adapters.insert(source_type, adapter);
        }
        // After the rewinds: a file with a range that is read again is read to
        // its end with it.
        if let Some(files) = self
            .adapters
            .get_mut(&SourceType::File)
            .and_then(|adapter| adapter.as_any_mut().downcast_mut::<FileSource>())
        {
            for (start, end) in &refused {
                files.range_refused(start, end);
            }
            files.report_left_behind();
            self.files_left_behind += files.take_left_behind();
        }
        recovery_span.record("committed", summary.committed);
        recovery_span.record("replay_required", summary.replay_required);
        recovery_span.record("superseded", summary.superseded);
        recovery_span.record("still_pending", summary.still_pending);
        Ok(summary)
    }

    /// Start each re-read of a rotated file (#621) above what the ledger says
    /// is already archived of that file. Failing to ask costs a duplicate of
    /// what was archived, never a skip, so it is a warning, not an error.
    async fn floor_rotated_replays(&mut self) {
        let Some(files) = self
            .adapters
            .get_mut(&SourceType::File)
            .and_then(|adapter| adapter.as_any_mut().downcast_mut::<FileSource>())
        else {
            return;
        };
        let paths = files.rotated_replay_paths();
        if paths.is_empty() {
            return;
        }
        // Only the rows of those paths are kept (#736).
        let mut archived: Vec<(String, Vec<ArchivedEnd>)> = Vec::new();
        let keep = &mut |rows: Vec<vtop_state::CommittedCursor>| {
            if paths.contains(&rows[0].path) {
                let ends = rows.iter().map(archived_end).collect();
                archived.push((rows[0].path.clone(), ends));
            }
            Ok(())
        };
        let read = self.store.for_each_committed_path(SourceType::File, keep);
        if let Err(e) = read.await {
            tracing::warn!(
                paths = ?paths,
                error = %e,
                "recovery could not read what is already archived of rotated files; their \
                 failed ranges are re-read from their start, which may archive part of them \
                 again"
            );
            return;
        }
        for (path, archived) in archived {
            files.raise_rotated_replay_floor(&path, &archived);
        }
    }

    /// A source refused to hand a failed range back (#621): counted under the
    /// tenant the range's source is charged to, like a read error.
    fn count_refused_replay(&self, source_type: &SourceType, marker: &ProgressMarker) {
        self.count_refused_replay_of(source_type, marker_source_name(marker));
    }

    /// Recovery could not record `rec`'s replay decision - the `write` to
    /// that state was refused - so the range is held, not rewound (#639).
    /// Said in full and counted (#782): the hold now also lowers every
    /// rewind above it to its start, which the operator sees as ranges
    /// archived twice.
    fn report_lost_decision(&self, rec: &BatchRecord, write: BatchState, error: &VtopError) {
        count_held(rec, "ledger_write_failed");
        let (start, end) = (
            start_position(&rec.progress_start),
            end_position(&rec.progress_end),
        );
        tracing::error!(
            batch_id = %rec.batch_id,
            source_type = %rec.source_type,
            source_name = %rec.source_name,
            start,
            end,
            write = %write,
            error = %error,
            "recovery could not record the replay decision for batch {} (range {start}..{end} of {}): \
             {error}. The engine did not hand it back on its own, and will not commit any range of the \
             same source above it until it has been read again; a rewind of a range above it starts at \
             it instead, so it is read again with that range. Check the state store (disk space, permissions, connectivity); no data is at risk, and the \
             next start records the decision",
            rec.batch_id,
            rec.source_name,
        );
    }

    fn count_refused_replay_of(&self, source_type: &SourceType, source_name: &str) {
        let Some(mx) = telemetry::metrics() else {
            return;
        };
        let tenant = tenant_for_source(&self.streams, &self.config.engine.tenant, source_name);
        mx.source_replay_refused_total
            .with_label_values(&[tenant.as_str(), source_type.as_str()])
            .inc();
    }

    /// Whether `rec`'s source has committed past the end of its range, in the
    /// same file (#567): the adapter's committed point for the unit - at
    /// startup, the ledger's newest committed row, which retention never
    /// prunes - is at or above where the range ends. A rewind to the range
    /// would then land at that point and re-read none of it.
    ///
    /// A range whose start and end name different units (a window across a
    /// rotation) is not judged: no one committed point describes both files.
    /// Nor is one whose adapter cannot say, which keeps the replay path.
    fn committed_past(&self, rec: &BatchRecord) -> bool {
        let (start, end) = (&rec.progress_start, &rec.progress_end);
        if unit_key(start) != unit_key(end) {
            return false;
        }
        let Some(adapter) = self.adapters.get(&start.source_type()) else {
            return false;
        };
        let range_end = end_position(end);
        [start, end].into_iter().all(|marker| {
            adapter
                .committed_through(marker)
                .is_some_and(|committed| committed >= range_end)
        })
    }

    /// Keep the range of `rec`, a row to be read again, for the report of what
    /// is lost, from where its source is committed.
    fn note_failed_row(&mut self, rec: &BatchRecord) {
        let (start, end) = (&rec.progress_start, &rec.progress_end);
        self.failed_ranges.failed(start, end);
        let adapter = self.adapters.get(&rec.source_type);
        if let Some(through) = adapter.and_then(|adapter| adapter.committed_through(start)) {
            self.failed_ranges.committed(start, through);
        }
    }

    /// Whether what `rec` was read from was replaced since, so that nothing
    /// of its range can be read again ([`SourceAdapter::source_replaced`]).
    fn source_replaced(&self, rec: &BatchRecord) -> bool {
        self.adapters
            .get(&rec.source_type)
            .is_some_and(|adapter| adapter.source_replaced(&rec.progress_end))
    }

    /// Retire a range that was not archived and is gone with its source:
    /// counted as a refused replay, reported, and SUPERSEDED, which
    /// `vtopctl audit-coverage` judges as a failed range. A failed write
    /// leaves the row as it was, and the next start reports it again. `said`
    /// holds the ranges reported so far.
    async fn retire_replaced(
        &self,
        rec: &BatchRecord,
        said: &mut FailedRanges,
        summary: &mut RecoverySummary,
    ) {
        for lost in said.first_seen(&rec.progress_start, &rec.progress_end) {
            self.count_refused_replay(&rec.source_type, &lost);
            summary.not_handed_back.push(rec.source_type.clone());
            let range = lost.range_token();
            tracing::error!(
                batch_id = %rec.batch_id,
                source = %rec.source_name,
                range = %range,
                "batch {} (range {range} of {}) was not archived, and its topic was deleted and \
                 recreated since. It will not be re-read: it is gone with the old topic, unless it \
                 was read shortly after that, when it is of the new topic, which is read from its \
                 beginning. A later batch can have archived it, or a part of it, before that: \
                 `vtopctl audit-coverage` lists as a hole only what is missing. The batch is \
                 retired, so this line is not repeated",
                rec.batch_id,
                rec.source_name,
            );
        }
        match self.retire_superseded(rec).await {
            Ok(()) => {
                summary.superseded += 1;
                if let Some(mx) = telemetry::metrics() {
                    mx.batches_total
                        .with_label_values(&[
                            rec.tenant.as_str(),
                            rec.source_type.as_str(),
                            rec.format.extension(),
                            BatchState::Superseded.as_str(),
                        ])
                        .inc();
                }
            }
            Err(e) => {
                tracing::error!(batch_id = %rec.batch_id, error = %e, "recovery could not retire the range; the next start reports it again");
                summary.still_pending += 1;
            }
        }
    }

    /// Retire a VERIFIED row whose manifest is from a newer release and whose
    /// source has committed past it (#671): SUPERSEDED, as the
    /// `committed_past` branch of [`Engine::recover`] retires any range. A
    /// failed write leaves it as it was, pending, and nothing is rewound.
    async fn retire_unsupported(&self, rec: &BatchRecord, summary: &mut RecoverySummary) {
        match self.retire_superseded(rec).await {
            Ok(()) => {
                summary.superseded += 1;
                if let Some(mx) = telemetry::metrics() {
                    mx.batches_total
                        .with_label_values(&[
                            rec.tenant.as_str(),
                            rec.source_type.as_str(),
                            rec.format.extension(),
                            BatchState::Superseded.as_str(),
                        ])
                        .inc();
                }
                tracing::warn!(
                    batch_id = %rec.batch_id,
                    "recovered: SUPERSEDED (its manifest is from a newer release and its source has committed past it)"
                );
            }
            Err(e) => {
                tracing::error!(
                    batch_id = %rec.batch_id,
                    error = %e,
                    "recovery: could not retire a newer-release range its source has committed past; it stays as it is"
                );
                summary.still_pending += 1;
            }
        }
    }

    /// Retire a range its source has committed past (#567): SUPERSEDED, the
    /// terminal state no claim or recovery visits again. Legal only from a
    /// handed-back range, so a row a crashed engine left in flight is
    /// recorded as FAILED first. Neither write moves any source progress.
    async fn retire_superseded(&self, rec: &BatchRecord) -> Result<(), VtopError> {
        if !matches!(rec.state, BatchState::Failed | BatchState::ReplayRequired) {
            self.store
                .mark_failed(
                    &rec.batch_id,
                    "recovered: superseded (its source committed past it)",
                )
                .await?;
        }
        self.store
            .update_batch_state(
                &rec.batch_id,
                BatchState::Superseded,
                &BatchPatch::default(),
            )
            .await
    }

    /// A committed row that already archives `rec`'s exact range, with the
    /// same bytes, in ANOTHER object; `None` when there is none, or when
    /// `rec` recorded no digest or no object to compare (then nothing can be
    /// proven, and `rec` commits as before: a duplicate at worst).
    ///
    /// The copy's ledger row says only that its object verified when it
    /// committed. So its stored batch is checked now, as `vtopctl scrub`
    /// checks a committed row: only a copy whose object and manifest still
    /// verify is returned. A copy found missing or damaged (or whose manifest
    /// this engine cannot authenticate) is not trusted with the range: `rec`,
    /// verified, commits as before. A store that cannot be read is an error,
    /// and `rec` stays VERIFIED for a later pass.
    ///
    /// Asked only of a VERIFIED row that waited (held back above a range
    /// being read again, or left by recovery), right before its commit. The
    /// `verification-failed` DR drill found the case: a window whose
    /// derived-key read-back failed during a store fault wrote its range
    /// under its attempt key, verified once the fault ended, and was held
    /// above a failed range; the re-read rebuilt the same range, reused the
    /// derived-key object and committed it; and then the held row committed
    /// too. Two committed rows over one range named two objects, so every
    /// record of the range was committed twice.
    async fn committed_copy_of(&self, rec: &BatchRecord) -> Result<Option<BatchRecord>, VtopError> {
        let (Some(digest), Some(_)) = (
            crate::rebuild::recorded_digest(rec.object_sha256.as_deref()),
            crate::rebuild::recorded_object_uri(rec.object_uri.as_deref()),
        ) else {
            return Ok(None);
        };
        let copies: Vec<BatchRecord> = self
            .store
            .committed_batches_with_digest(rec.source_type.clone(), &rec.source_name, &digest)
            .await?
            .into_iter()
            .filter(|row| is_committed_copy(rec, row))
            .collect();
        for copy in copies {
            let check = crate::scrub::check_stored_batch(
                self.backend.as_ref(),
                &self.manifest_keyring,
                &copy,
            )
            .await;
            match check.result {
                crate::scrub::ScrubResult::Ok => return Ok(Some(copy)),
                crate::scrub::ScrubResult::Unreadable => {
                    return Err(VtopError::Upload(format!(
                        "batch {} committed the same range with the same bytes, and its stored \
                         batch could not be read to confirm it still holds them: {}",
                        copy.batch_id, check.detail
                    )))
                }
                result => tracing::warn!(
                    event = "committed_copy_not_confirmed",
                    batch_id = %rec.batch_id,
                    committed_batch_id = %copy.batch_id,
                    result = ?result,
                    detail = %check.detail,
                    "batch {} committed the same range as VERIFIED batch {} with the same bytes, \
                     but its stored batch no longer checks out ({}); {} is committed as before, \
                     so the range has a committed object that verifies; run `vtopctl scrub` to \
                     see the damaged batch",
                    copy.batch_id,
                    rec.batch_id,
                    check.detail,
                    rec.batch_id,
                ),
            }
        }
        Ok(None)
    }

    /// Retire a VERIFIED row whose exact range `copy` has already committed
    /// with the same bytes in another object: FAILED, then SUPERSEDED, as
    /// [`Engine::retire_superseded`] retires a range. Committing it would name
    /// a second object for the range. Retiring it loses nothing: `copy`'s
    /// object holds the same bytes, verified, and `copy` committed the
    /// source through the same end. The row's own object is left in the
    /// store, named by no committed row, which the coverage audit reports as
    /// an unreferenced object (storage cost, not loss).
    async fn retire_committed_copy(
        &self,
        rec: &BatchRecord,
        copy: &BatchRecord,
    ) -> Result<(), VtopError> {
        self.store
            .mark_failed(
                &rec.batch_id,
                &format!(
                    "{RETIRED_AS_COPY}{} committed the same range with the same bytes in {}",
                    copy.batch_id,
                    copy.object_uri.as_deref().unwrap_or("its object"),
                ),
            )
            .await?;
        self.store
            .update_batch_state(
                &rec.batch_id,
                BatchState::Superseded,
                &BatchPatch::default(),
            )
            .await?;
        if let Some(mx) = telemetry::metrics() {
            mx.batches_total
                .with_label_values(&[
                    rec.tenant.as_str(),
                    rec.source_type.as_str(),
                    rec.format.extension(),
                    BatchState::Superseded.as_str(),
                ])
                .inc();
        }
        let range = ProgressMarker::spanning(&rec.progress_start, &rec.progress_end).range_token();
        tracing::warn!(
            event = "verified_range_already_committed",
            batch_id = %rec.batch_id,
            committed_batch_id = %copy.batch_id,
            source = %rec.source_name,
            range = %range,
            key = rec.object_uri.as_deref().unwrap_or(""),
            committed_key = copy.object_uri.as_deref().unwrap_or(""),
            "batch {} is VERIFIED, but batch {} has already committed range {range} of {} with the \
             same bytes in {}; {} is retired as SUPERSEDED rather than committed, so the range is \
             committed once, in one object. Its own object {} stays in the store, named by no \
             committed row (`vtopctl audit-coverage` reports it as unreferenced: storage, not \
             loss); nothing to do",
            rec.batch_id,
            copy.batch_id,
            rec.source_name,
            copy.object_uri.as_deref().unwrap_or("its object"),
            rec.batch_id,
            rec.object_uri.as_deref().unwrap_or("(none recorded)"),
        );
        Ok(())
    }

    /// Commit the source progress of a VERIFIED batch that was just re-checked
    /// against storage, and record it.
    async fn commit_recovered(
        &mut self,
        rec: &BatchRecord,
        recheck: Recheck,
        summary: &mut RecoverySummary,
    ) -> Result<(), VtopError> {
        // The same check as `settle_one`'s: a crash between a rebuild's
        // commit and the held row's leaves both here, the row VERIFIED and
        // its rebuild committed in another object; and two VERIFIED rows of
        // one range are committed here one after the other. A failed lookup
        // leaves the row VERIFIED, for a later pass to settle.
        let copy = match self.committed_copy_of(rec).await {
            Ok(copy) => copy,
            Err(e) => {
                tracing::error!(batch_id = %rec.batch_id, error = %e, "recovery could not check whether a VERIFIED range is already committed; it stays VERIFIED and is settled by a later pass");
                summary.still_pending += 1;
                self.unsettled
                    .push(Unsettled::recovered_commit_failed(rec, recheck));
                return Ok(());
            }
        };
        if let Some(adapter) = self.adapters.get_mut(&rec.source_type) {
            failpoints::hit(failpoints::BEFORE_SOURCE_COMMIT);
            // The end marker is of the batch's last read. The whole range
            // tells the file source that it joins the one before it.
            let range = match rec.source_type {
                SourceType::File => {
                    ProgressMarker::spanning(&rec.progress_start, &rec.progress_end)
                }
                _ => rec.progress_end.clone(),
            };
            match (adapter.commit_progress(&range).await, &copy) {
                (Ok(()), Some(copy)) => {
                    failpoints::hit(failpoints::AFTER_SOURCE_COMMIT_BEFORE_LEDGER);
                    match self.retire_committed_copy(rec, copy).await {
                        Ok(()) => summary.superseded += 1,
                        Err(e) => {
                            tracing::error!(batch_id = %rec.batch_id, error = %e, "recovery could not retire a VERIFIED range that is already committed; it stays as it is and is settled by a later pass");
                            summary.still_pending += 1;
                            self.unsettled
                                .push(Unsettled::recovered_commit_failed(rec, recheck));
                        }
                    }
                }
                (Ok(()), None) => {
                    failpoints::hit(failpoints::AFTER_SOURCE_COMMIT_BEFORE_LEDGER);
                    self.store.mark_source_committed(&rec.batch_id).await?;
                    // A restart-recovery commit is still a commit:
                    // without it, commits_total under-counts on
                    // exactly the path where the invariant is most
                    // delicate (VERIFIED but not yet committed).
                    //
                    // The verification is counted HERE TOO, even
                    // though it happened in the process that
                    // crashed. Prometheus counters are per-process
                    // and reset on restart, so counting only the
                    // commit would leave this process reporting
                    // commits_total > verified_total - which reads
                    // as "SOURCE_COMMITTED without VERIFIED", the
                    // one alarm that must never cry wolf. The state
                    // store is the authority that the batch really
                    // did reach VERIFIED, so recording both keeps
                    // the pair self-consistent and honest.
                    if let Some(mx) = telemetry::metrics() {
                        let l = [
                            rec.tenant.as_str(),
                            rec.source_type.as_str(),
                            rec.format.extension(),
                        ];
                        mx.verified_total.with_label_values(&l).inc();
                        mx.batches_total
                            .with_label_values(&[l[0], l[1], l[2], BatchState::Verified.as_str()])
                            .inc();
                        mx.commits_total.with_label_values(&l).inc();
                        mx.batches_total
                            .with_label_values(&[
                                l[0],
                                l[1],
                                l[2],
                                BatchState::SourceCommitted.as_str(),
                            ])
                            .inc();
                    }
                    // Counted at the commit, like verified_total above, not
                    // at the re-check: a held-back row passes the re-check on
                    // every restart without committing (#629 review). By the
                    // class the row was verified with, as the claim read it
                    // from the ledger (#664); by the re-check only for a row
                    // with none.
                    verification_mode::count_size_only_commit(recheck, rec);
                    summary.committed += 1;
                    tracing::info!(
                        batch_id = %rec.batch_id,
                        verification_class = verification_mode::class_name(rec),
                        recheck = recheck.as_str(),
                        "recovered: source_committed"
                    );
                }
                (Err(e), _) => {
                    tracing::error!(batch_id = %rec.batch_id, error = %e, "recovery commit failed");
                    summary.still_pending += 1;
                    self.unsettled
                        .push(Unsettled::recovered_commit_failed(rec, recheck));
                }
            }
        } else {
            summary.still_pending += 1;
        }
        Ok(())
    }

    async fn seed_committed_offsets(&mut self) -> Result<(), VtopError> {
        // The per-path cursor is computed IN THE STORE. This runs at every
        // startup and the ledger grows without bound, so materialising every
        // row here made recovery memory scale with history (#77).
        //
        // Each cursor names the inode its offset was read from, so a file
        // that was rotated while the engine was down is started at byte 0
        // instead of at the old file's high-water mark (#558) - and the
        // fingerprint of its first bytes, for a replacement that kept the
        // inode (#578), and of the bytes below the offset, for one that also
        // kept the first page (#620).
        //
        // Per FILE, not per path, for file sources (review of #621): a range
        // re-read from a rotated file commits under the path after the batches
        // of the file now there, so the path's newest row can name the rotated
        // file. The seed is then the row of the file at the path, when that
        // file is positively identified (`FileSource::seed_choice`); otherwise
        // the newest row, as before.
        //
        // Taken a path at a time, as the store reads them (#736): there is a
        // row for every file ever archived, and holding them all took several
        // times what the cursors they seed take.
        let spool_cursors = self
            .store
            .committed_cursors(SourceType::SyslogSpool)
            .await?;
        // Where the ledger's two orders of its rows name different ends
        // (#714), for one word about all of them.
        let mut disagreements: Vec<Disagreement> = Vec::new();
        if let Some(fs) = self
            .adapters
            .get_mut(&SourceType::File)
            .and_then(|adapter| adapter.as_any_mut().downcast_mut::<FileSource>())
        {
            let batching = &self.config.batching;
            self.store
                .for_each_committed_path(SourceType::File, &mut |files| {
                    disagreements.extend(seed_path(fs, files, batching));
                    Ok(())
                })
                .await?;
            // After every path's own seed (#748): a file renamed away from
            // the path it was archived under while the engine was stopped,
            // and matched under its new name, resumes at the end of what was
            // archived of it, when it is proven to be that file. So does a
            // copy of a file archived under another path (`copytruncate`),
            // when every byte below that end is proven the same. Otherwise
            // the file is read from byte 0, as before.
            //
            // The ledger is read again for that, when a file that is not empty
            // is there that no seed names, and only the rows that can be one of
            // those files are kept (#736). If a file changed since they were
            // picked, once more, for every row.
            let mut wanted = fs.wanted_rows();
            while let Some(mut picked) = wanted {
                self.store
                    .for_each_committed_path(SourceType::File, &mut |files| {
                        picked.keep(files.into_iter().map(committed_file));
                        Ok(())
                    })
                    .await?;
                (_, wanted) = fs.recognise(&picked).await;
            }
        }
        if let Some(a) = self.adapters.get_mut(&SourceType::SyslogSpool) {
            if let Some(ss) = a.as_any_mut().downcast_mut::<SyslogSpoolSource>() {
                for c in spool_cursors {
                    disagreements.extend(Disagreement::of_file(&c));
                    ss.seed_committed_from(
                        &c.path,
                        c.end_byte,
                        c.inode,
                        c.observed_size,
                        c.content_fingerprint,
                    );
                }
            }
        }
        // Kafka resumes from the LEDGER, not from the consumer group's
        // committed offset on the broker (#614). That offset is committed
        // before the fenced ledger write, with no group generation Kafka could
        // check, so an engine that lost its claim on a batch can still move it
        // - backwards, re-reading what is archived, or forwards, past a range
        // that failed its re-check. Seeded before the claim below, so the
        // recovery rewinds are clamped to the ledger's frontier too.
        #[cfg(feature = "kafka")]
        if let Some(k) = self
            .adapters
            .get_mut(&SourceType::Kafka)
            .and_then(|a| a.as_any_mut().downcast_mut::<KafkaSource>())
        {
            let committed = self.store.committed_kafka_offsets().await?;
            disagreements.extend(committed.iter().filter_map(Disagreement::of_partition));
            k.seed_committed_from_ledger(committed.iter().map(|c| {
                vtop_adapters::kafka_source::LedgerResume {
                    topic: c.topic.as_str(),
                    partition: c.partition,
                    consumer_group: c.consumer_group.as_str(),
                    topic_id: c.topic_id.as_deref(),
                    end_offset: c.end_offset,
                    newest_end: c.newest_end,
                }
            }));
            if let Some(cfg) = &self.config.sources.kafka {
                let current = |topic: &str| k.topic_id_of(topic);
                for topic in recreated_topics(&committed, &cfg.consumer_group, current) {
                    topic.report();
                }
            }
        }
        warn_of_disagreements(&disagreements);
        Ok(())
    }

    /// How often a running engine sweeps abandoned multipart sessions
    /// (#668): a quarter of `upload.multipart_abandon_after_secs`, and not
    /// more often than every 15 minutes, so a session is aborted at most a
    /// quarter-window after it becomes abandoned.
    pub fn multipart_sweep_interval(&self) -> Duration {
        Duration::from_secs(self.config.upload.multipart_abandon_after_secs / 4)
            .max(Duration::from_secs(15 * 60))
    }

    /// Abort the multipart uploads of sessions older than
    /// `upload.multipart_abandon_after_secs` and delete their files (#668):
    /// the ones no replay resumed, because the replay's bytes differed or
    /// the range was never read again. A session whose abort fails is kept
    /// for the next sweep, so its upload id is not lost. Returns how many
    /// were aborted.
    pub async fn sweep_abandoned_multipart(&mut self) -> usize {
        self.last_multipart_sweep = Some(std::time::Instant::now());
        if !self.backend.supports_multipart() {
            return 0;
        }
        let abandon = self.config.upload.multipart_abandon_after_secs;
        let mp_cfg = MultipartUploadConfig::from_upload(
            &self.config.upload,
            std::path::PathBuf::from(&self.config.engine.work_dir),
        );
        let keys = Arc::clone(&self.active_multipart);
        let claim = move |key: &str| {
            SweepingKey::claim(&keys, key).map(|held| Box::new(held) as multipart::SweepClaim)
        };
        match multipart::cleanup_abandoned_except(self.backend.as_ref(), &mp_cfg, &claim).await {
            Ok(0) => 0,
            Ok(aborted) => {
                if let Some(mx) = telemetry::metrics() {
                    mx.multipart_sessions_total
                        .with_label_values(&["swept"])
                        .inc_by(aborted as u64);
                }
                tracing::info!(
                    event = "multipart_sweep",
                    aborted,
                    abandon_after_secs = abandon,
                    "aborted {aborted} abandoned multipart upload(s) older than {abandon} s; \
                     their parts are no longer stored; nothing to do"
                );
                aborted
            }
            Err(e) => {
                tracing::warn!(
                    event = "multipart_sweep_failed",
                    error = %e,
                    "the abandoned multipart sweep failed ({e}); every session is kept and \
                     the next sweep tries again in {} s; batches are unaffected; check the \
                     work directory's permissions if this repeats",
                    self.multipart_sweep_interval().as_secs()
                );
                0
            }
        }
    }

    /// Whether [`Engine::multipart_sweep_interval`] has passed since the last
    /// sweep (#668).
    fn multipart_sweep_due(&self) -> bool {
        self.last_multipart_sweep
            .is_none_or(|at| at.elapsed() >= self.multipart_sweep_interval())
    }

    /// Run the continuous processing loop until the shutdown signal fires.
    /// #128: incremental committed-history retention. Disabled unless
    /// `engine.ledger_retention_days` is set; runs only on idle cycles, at
    /// most once a minute, one bounded batch per pass, and never touches
    /// the per-path cursor-seed rows (the store enforces that invariant).
    async fn maybe_prune_ledger(&mut self) {
        let Some(days) = self.config.engine.ledger_retention_days else {
            return;
        };
        let due = self
            .last_ledger_prune
            .map(|at| at.elapsed() >= Duration::from_secs(60))
            .unwrap_or(true);
        if !due {
            return;
        }
        self.last_ledger_prune = Some(std::time::Instant::now());
        let cutoff = (chrono::Utc::now() - chrono::Duration::days(i64::from(days))).to_rfc3339();
        // The rows go to a digest before they are deleted (#560): without it,
        // a coverage audit would read the pruned history as holes, and lose
        // the ledger's record of what each manifest was.
        let digest_dir = crate::coverage::default_digest_dir(&self.config);
        match crate::coverage::prune_with_digest(
            self.store.as_ref(),
            &cutoff,
            self.config.engine.ledger_prune_batch,
            &digest_dir,
        )
        .await
        {
            Ok((0, _)) => {}
            Ok((deleted, digest)) => {
                tracing::info!(
                    deleted,
                    digest = ?digest,
                    "ledger retention pruned committed history"
                );
            }
            Err(error) => tracing::warn!(%error, "ledger retention prune failed"),
        }
    }

    /// Run the engine until the process is asked to stop (#526).
    ///
    /// SIGINT and, on Unix, SIGTERM are both orderly stops: the source pass in
    /// progress finishes, every buffered-but-unsealed batch is force-flushed,
    /// and `run` returns `Ok` (exit 0). A flush that leaves anything
    /// unarchived (a source pass that errors, or a batch that ends FAILED)
    /// returns an error (exit 1) once every source type has been tried. A
    /// SECOND signal while that flush runs abandons it and returns an error
    /// (exit 1); [`Engine::run_until`] says why that is safe.
    ///
    /// The listeners are registered HERE, once, before recovery, and live for
    /// the whole run. The shape this replaced created a fresh `ctrl_c()`
    /// future on every loop turn, which lost any signal that landed while a
    /// cycle was busy: tokio's process-wide handler had already replaced the
    /// default disposition, and no listener existed to receive it. A loaded
    /// engine ignored Ctrl-C indefinitely, and SIGTERM had no handler at all,
    /// so `docker stop` and pod termination skipped the flush.
    pub async fn run(&mut self) -> Result<(), VtopError> {
        let shutdown = OsShutdownSignals::install();
        self.run_until(shutdown).await
    }

    /// [`Engine::run`] with stop requests taken from `shutdown` instead of
    /// the process's signals, so a test can ask for a stop at an exact point
    /// in a cycle without signalling the test process.
    ///
    /// A request is observed between source passes, never inside one:
    /// `run_source` carries a batch through read, upload, verify and commit,
    /// and cutting it off half-way would make every orderly stop a crash
    /// stop. A request that arrives mid-pass stays pending in `shutdown` and
    /// is taken before the next pass starts. That check runs before EVERY
    /// source type's pass, not once per cycle, for two reasons. A request
    /// that arrived during `recover()` must not buy a whole processing cycle
    /// first; and an engine with several adapters (a Kafka poll wait among
    /// them) stops after the pass in progress rather than after all of them.
    /// Skipping the rest of a cycle loses nothing: the shutdown flush runs
    /// every source type's pass anyway. An idle cycle checks once more before
    /// its ledger-retention prune, which can spend a state-store timeout. After
    /// the cycle, the backoff `select!` is `biased` toward a stop so a
    /// productive loop's zero backoff cannot outrun it, and an idle engine's
    /// sleep is interrupted at once.
    ///
    /// A second request during the shutdown flush abandons the flush and
    /// returns an error. It is the operator's way out when the flush itself
    /// is stuck (an unreachable object store, retrying), and it is no worse
    /// than the SIGKILL they would reach for instead: no source progress is
    /// committed before its batch verifies, so a batch cut off mid-flush is
    /// recovered or re-read on the next start exactly as after a crash.
    /// Only a request sent after the shutdown began counts as the second:
    /// every request already pending when the first is observed is drained
    /// first. Without that, a SIGINT and a SIGTERM that both land during a
    /// busy pass (separate streams, so they do not coalesce) would have the
    /// second abandon the flush before it started.
    pub async fn run_until(
        &mut self,
        mut shutdown: impl ShutdownRequests,
    ) -> Result<(), VtopError> {
        self.recover().await?;
        self.start_catch_up();
        let types: Vec<SourceType> = self.adapters.keys().cloned().collect();
        let idle = Duration::from_millis(self.config.batching.idle_poll_interval_ms);
        // Whether the cycle before this one read anything: see the idle
        // branch of the backoff below.
        let mut previous_had_data = false;
        let cause = 'run: loop {
            // Accumulate across cycles; only threshold-tripped buffers flush.
            self.cycle_had_data = false;
            self.cycle_had_failure = false;
            self.cycle_had_commit = false;
            for st in &types {
                // A stop already pending ends the run before this pass, not
                // after the whole cycle; see the doc comment for why that is
                // safe and why it also covers a stop sent during recovery.
                if let Some(cause) = shutdown.pending_request() {
                    break 'run cause;
                }
                if let Err(e) = self.run_source(st.clone(), false).await {
                    tracing::error!(error = %e, source_type = %st, "process cycle error");
                }
            }
            self.failure_streak = next_failure_streak(
                self.failure_streak,
                self.cycle_had_failure,
                self.cycle_had_commit,
                self.has_outstanding(),
            );
            // Abandoned multipart sessions are reclaimed while the engine
            // runs, busy or idle (#668): a failed upload keeps its session
            // for the replay, and one no replay resumes must not wait for a
            // restart to be aborted. Cheap when not due. When due it can
            // spend a request deadline per session against a store that does
            // not answer, so a stop, pending or arriving, wins the race.
            // Dropping the sweep half-way is safe: a session file is deleted
            // only after its upload's abort succeeded, so an interrupted one
            // is simply there for the next sweep.
            if self.multipart_sweep_due() {
                if let Some(cause) = shutdown.pending_request() {
                    break 'run cause;
                }
                tokio::select! {
                    biased;
                    cause = shutdown.next_request() => break 'run cause,
                    _ = self.sweep_abandoned_multipart() => {}
                }
            }
            // Failing cycle: wait, growing with the streak (the failed range is
            // read again, so a tight loop would hammer a store that is down).
            // Productive cycle: loop again immediately. Idle cycle: back off.
            // `Duration::ZERO` still yields to the runtime through `select!`,
            // so this never starves the executor.
            let backoff = if self.cycle_had_failure {
                failure_backoff(
                    idle,
                    self.failure_streak,
                    u64::from(Utc::now().timestamp_subsec_nanos()),
                )
            } else if self.cycle_had_data || (self.cycle_had_commit && !self.catch_up.is_empty()) {
                // A commit can be what a file's early seal waited for.
                Duration::ZERO
            } else if previous_had_data {
                // One empty pass right after a productive one is not idleness:
                // a backlog's source is often between fetches then (a Kafka
                // pass that filled its budget pauses or seeks the partition,
                // and the next pass can come back empty while the fetch
                // restarts). Sleeping the idle interval there cost every such
                // pass `idle_poll_interval_ms` of nothing: with 64 MiB
                // batches over a long link, every third pass. Read once more
                // first; two empty passes in a row are idle.
                Duration::ZERO
            } else {
                // Housekeeping can spend a state-store timeout plus digest
                // I/O; a stop that landed during the last pass must not wait
                // for it.
                if let Some(cause) = shutdown.pending_request() {
                    break 'run cause;
                }
                self.maybe_prune_ledger().await;
                idle
            };
            previous_had_data = self.cycle_had_data;
            tokio::select! {
                biased;
                cause = shutdown.next_request() => break cause,
                () = tokio::time::sleep(backoff) => {}
            }
        };

        // Everything already queued when the stop was observed belongs to
        // that same stop — the other signal kind landing in the same busy
        // pass, or an impatient repeat. Only a request sent from here on may
        // abandon the flush.
        shutdown.drain_pending();
        tracing::info!(
            signal = cause,
            "shutdown signal received; flushing and exiting"
        );
        // Force-flush any buffered-but-unsealed data so it is not left for
        // the next start to re-read. Every source type is attempted even
        // after one fails, but a failure is not a complete flush: a pass that
        // returned `Err`, or a batch that ended FAILED (which `run_source`
        // reports as `Ok` with that outcome), left data unarchived, and
        // exiting 0 would tell a supervisor otherwise. The first such failure
        // is returned once every type has been tried. A source that cannot be
        // READ is deliberately not one: `run_cycle` logs it and still flushes
        // what is buffered, and the unread data never left the source, so the
        // next start reads it like data that arrives after the flush. It
        // takes in no new files (review of #1046, N3): see `file_read_room`.
        self.shutting_down = true;
        // The flush seals all it holds; nothing is left to catch up on.
        self.catch_up.clear();
        let flush = async {
            let mut first_failure: Option<String> = None;
            for st in &types {
                match self.run_source(st.clone(), true).await {
                    Ok(outcomes) => {
                        let failed = outcomes
                            .iter()
                            .filter(|o| o.final_state == BatchState::Failed)
                            .count();
                        if failed > 0 {
                            tracing::error!(
                                source_type = %st,
                                failed,
                                "shutdown flush: batch(es) did not verify"
                            );
                            first_failure.get_or_insert_with(|| {
                                format!("{failed} {st} batch(es) did not verify")
                            });
                        }
                    }
                    Err(e) => {
                        tracing::error!(error = %e, source_type = %st, "shutdown flush error");
                        first_failure.get_or_insert_with(|| format!("{st} pass failed: {e}"));
                    }
                }
            }
            self.drop_unfinished_rebuilds();
            match first_failure {
                None => Ok(()),
                Some(cause) => Err(cause),
            }
        };
        let result = tokio::select! {
            biased;
            second = shutdown.next_request() => {
                tracing::error!(
                    signal = second,
                    "second shutdown signal during the shutdown flush; abandoning the flush \
                     (unflushed data is recovered or re-read on the next start)"
                );
                Err(VtopError::Other(format!(
                    "shutdown flush abandoned by a second signal ({second})"
                )))
            }
            flushed = flush => match flushed {
                Ok(()) => {
                    tracing::info!("shutdown flush complete; exiting");
                    Ok(())
                }
                Err(cause) => {
                    tracing::error!(
                        %cause,
                        "shutdown flush incomplete; exiting with an error \
                         (unflushed data is recovered or re-read on the next start)"
                    );
                    Err(VtopError::Other(format!("shutdown flush incomplete: {cause}")))
                }
            }
        };
        self.shutting_down = false;
        result
    }
}

/// Where [`Engine::run_until`] learns it has been asked to stop (#526).
///
/// The contract a stop depends on: a request that arrives while nobody is
/// awaiting `next_request` is NOT lost, it resolves the next call (or the
/// next `pending_request`) at once. Requests that pile up before a call may
/// coalesce into one.
#[async_trait::async_trait]
pub trait ShutdownRequests: Send {
    /// Resolve with a short name for what asked (e.g. `"SIGTERM"`) once a
    /// stop is requested. A source that can no longer deliver requests must
    /// park here forever: a closed channel is not an operator's stop.
    async fn next_request(&mut self) -> &'static str;

    /// Take a request that is already pending, without waiting: `None` means
    /// nothing has been asked yet. The same closed-is-not-a-stop rule holds.
    fn pending_request(&mut self) -> Option<&'static str>;

    /// Discard every request already pending, without waiting, so the next
    /// `next_request` resolves only for one sent after this call.
    fn drain_pending(&mut self) {
        while self.pending_request().is_some() {}
    }
}

/// The process's own stop signals: SIGINT and SIGTERM on Unix, Ctrl-C on
/// Windows.
///
/// Each is a persistent tokio signal stream registered once by
/// [`OsShutdownSignals::install`]. A stream records a delivery that lands
/// between polls and yields it on the next `recv`, which is the "not lost
/// while busy" half of the [`ShutdownRequests`] contract. Repeats of ONE kind
/// coalesce inside tokio: its handler only sets a per-signal pending flag,
/// and the driver turns that into a `watch` send, whose receiver reports
/// "changed" once however many sends it missed. SIGINT and SIGTERM are two
/// streams, though, so one of each is two requests; `run_until` drains both
/// when it observes the first.
pub struct OsShutdownSignals {
    #[cfg(unix)]
    interrupt: Option<tokio::signal::unix::Signal>,
    #[cfg(unix)]
    terminate: Option<tokio::signal::unix::Signal>,
    #[cfg(windows)]
    ctrl_c: Option<tokio::signal::windows::CtrlC>,
}

impl OsShutdownSignals {
    /// Register the handlers. One that cannot be registered is logged and
    /// left out rather than failing `run`: that signal keeps its default
    /// disposition, which still stops the process, only without the flush.
    /// `vtop-node` degrades the same way (#280).
    pub fn install() -> Self {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let register = |kind: SignalKind, name: &'static str| match signal(kind) {
                Ok(stream) => Some(stream),
                Err(error) => {
                    tracing::warn!(
                        %error,
                        signal = name,
                        "shutdown handler unavailable; this signal stops the engine without a flush"
                    );
                    None
                }
            };
            Self {
                interrupt: register(SignalKind::interrupt(), "SIGINT"),
                terminate: register(SignalKind::terminate(), "SIGTERM"),
            }
        }
        #[cfg(windows)]
        {
            let ctrl_c = match tokio::signal::windows::ctrl_c() {
                Ok(stream) => Some(stream),
                Err(error) => {
                    tracing::warn!(
                        %error,
                        "Ctrl-C handler unavailable; Ctrl-C stops the engine without a flush"
                    );
                    None
                }
            };
            Self { ctrl_c }
        }
    }
}

#[async_trait::async_trait]
impl ShutdownRequests for OsShutdownSignals {
    async fn next_request(&mut self) -> &'static str {
        #[cfg(unix)]
        {
            // A handler that was never registered, or a stream that reports
            // closed, parks instead of reading as a stop.
            async fn delivered(stream: &mut Option<tokio::signal::unix::Signal>) {
                if let Some(stream) = stream {
                    if stream.recv().await.is_some() {
                        return;
                    }
                }
                std::future::pending().await
            }
            tokio::select! {
                () = delivered(&mut self.interrupt) => "SIGINT",
                () = delivered(&mut self.terminate) => "SIGTERM",
            }
        }
        #[cfg(windows)]
        {
            if let Some(stream) = &mut self.ctrl_c {
                if stream.recv().await.is_some() {
                    return "Ctrl-C";
                }
            }
            std::future::pending().await
        }
    }

    fn pending_request(&mut self) -> Option<&'static str> {
        use futures::FutureExt;
        #[cfg(unix)]
        {
            // One poll with a no-op waker: `recv` is cancel-safe (the stream
            // keeps its notification state), so a `Pending` here loses
            // nothing and a later `recv().await` re-registers a real waker.
            fn delivered_now(stream: &mut Option<tokio::signal::unix::Signal>) -> bool {
                stream
                    .as_mut()
                    .is_some_and(|stream| stream.recv().now_or_never() == Some(Some(())))
            }
            if delivered_now(&mut self.interrupt) {
                return Some("SIGINT");
            }
            if delivered_now(&mut self.terminate) {
                return Some("SIGTERM");
            }
            None
        }
        #[cfg(windows)]
        {
            let delivered = self
                .ctrl_c
                .as_mut()
                .is_some_and(|stream| stream.recv().now_or_never() == Some(Some(())));
            delivered.then_some("Ctrl-C")
        }
    }
}

/// The lowest start position to rewind to, per source unit (one file or spool
/// file at one inode, or one Kafka topic-partition), gathered while recovery
/// scans incomplete batches. See the note at the top of [`Engine::recover`].
///
/// The inode is part of the unit: a path that was rotated has incomplete
/// ranges for the old file and for the current one, and a lower offset in the
/// old file must not hide the current file's range from the plan. The same
/// holds within one inode (#578): content proven to belong to another file -
/// a replacement at the same inode - is its own generation with its own
/// lowest start, so the replacement's rewind is attempted (and lands) even
/// though the old content's lower one is refused. Content that cannot be told
/// apart stays one generation, so one file is never rewound twice.
#[derive(Default)]
struct RewindPlan {
    /// Per unit, one rewind per proven content generation.
    lowest: HashMap<String, Vec<Rewind>>,
    /// The lowest pending start per source (a path or a topic-partition), per
    /// inode and content fingerprint, for [`RewindPlan::holds_back`].
    by_source: HashMap<String, Vec<PendingGroup>>,
    /// The same, for ranges that are HELD and not rewound: their replay
    /// decision could not be recorded (#639). See [`RewindPlan::hold`].
    held: HashMap<String, Vec<PendingGroup>>,
    added: u64,
}

/// The lowest start of one content generation of a unit.
struct Rewind {
    marker: ProgressMarker,
    /// Every fingerprint its ranges carried: what a later range is compared
    /// with to tell whether it is this content or another.
    contents: Vec<ContentFingerprint>,
    /// When it was last added. Recovery visits incomplete rows oldest first,
    /// so a higher number is a more recent file; the adapters keep one cursor
    /// per path, so the rewind applied LAST at a path decides where it
    /// resumes, and that must be the most recent file, not whichever inode
    /// sorts last as text (review of #563).
    recency: u64,
    /// The tenant of the row whose start this is, for counting the rewind
    /// when it is lowered to a held start (#782).
    tenant: String,
}

impl Rewind {
    fn proven_other(&self, content: Option<&ContentFingerprint>) -> bool {
        self.contents
            .iter()
            .any(|mine| proven_other(Some(mine), content))
    }

    /// Whether `content` is proven other than EVERY content this
    /// generation's ranges carried (#782): the test for a held range below
    /// it, biased towards lowering the rewind. "Any" is the wrong test there: a file
    /// under one page fingerprints a different length at each read, so one
    /// generation can carry several fingerprints, and a held range proven
    /// other than one of them may still be the same file as another. A
    /// generation that carried none is proven other than nothing.
    fn proven_other_than_all(&self, content: Option<&ContentFingerprint>) -> bool {
        !self.contents.is_empty()
            && self
                .contents
                .iter()
                .all(|mine| proven_other(Some(mine), content))
    }
}

/// Whether two contents are proven different: fingerprints of the same
/// length with other bytes. Content that cannot be compared (different
/// lengths, or none) is not.
pub(crate) fn proven_other(a: Option<&ContentFingerprint>, b: Option<&ContentFingerprint>) -> bool {
    a.zip(b)
        .is_some_and(|(a, b)| a.same_content(b) == Some(false))
}

/// Which generation of its unit a marker was read from: the fingerprint of the
/// file's first bytes, or the id of the Kafka topic. A topic deleted and
/// created again keeps its name and numbers its offsets from zero, as a file
/// replaced at the same inode does its bytes, so the two are told apart by one
/// rule ([`proven_other`]): two ids are of the same length and differ, and a
/// marker without an id proves nothing. No fingerprint has the length 0.
pub(crate) fn generation_of(marker: &ProgressMarker) -> Option<ContentFingerprint> {
    match marker {
        ProgressMarker::Kafka { topic_id, .. } => topic_id.as_ref().map(|id| ContentFingerprint {
            len: 0,
            sha256: id.clone(),
        }),
        _ => marker.content_fingerprint().cloned(),
    }
}

/// Which rewind a landing belongs to: the unit, and the content its marker
/// carries when it carries one - distinct per generation of a unit (see
/// [`RewindPlan`]).
fn rewind_key(marker: &ProgressMarker) -> String {
    match generation_of(marker) {
        Some(content) => format!("{}#{}:{}", unit_key(marker), content.len, content.sha256),
        None => unit_key(marker),
    }
}

/// Pending ranges of one source read from one file: one inode, one content
/// fingerprint (#578; `None` for a legacy marker or a file that was empty).
struct PendingGroup {
    inode: Option<u64>,
    content: Option<ContentFingerprint>,
    lowest: i128,
}

impl PendingGroup {
    fn is(&self, marker: &ProgressMarker) -> bool {
        self.inode == marker_inode(marker) && self.content == generation_of(marker)
    }

    /// Whether this group's content is proven to differ from `content`:
    /// fingerprints of the same length with other bytes. Content that cannot
    /// be compared (different lengths, or none) is not proven other.
    fn proven_other(&self, content: Option<&ContentFingerprint>) -> bool {
        proven_other(self.content.as_ref(), content)
    }
}

/// Note that a range starting at `start` is still to be read, in the group of
/// its source, inode and content.
fn note_pending(groups: &mut HashMap<String, Vec<PendingGroup>>, start: &ProgressMarker) {
    let position = start_position(start);
    let groups = groups.entry(source_key(start)).or_default();
    match groups.iter_mut().find(|group| group.is(start)) {
        Some(group) => group.lowest = group.lowest.min(position),
        None => groups.push(PendingGroup {
            inode: marker_inode(start),
            content: generation_of(start),
            lowest: position,
        }),
    }
}

/// The lowest start among `pending`'s groups for `marker`'s source that lies
/// below `from` and may be the file `marker` was read from: the same inode,
/// or either side has none, and content `other` does not prove to be another
/// file's. The one test behind [`RewindPlan::holds_back`] and
/// [`RewindPlan::held_below`].
fn lowest_pending_below(
    pending: &HashMap<String, Vec<PendingGroup>>,
    marker: &ProgressMarker,
    from: i128,
    other: impl Fn(&PendingGroup) -> bool,
) -> Option<i128> {
    let inode = marker_inode(marker);
    pending
        .get(&source_key(marker))?
        .iter()
        .filter(|group| inode.is_none() || group.inode.is_none() || group.inode == inode)
        .filter(|group| !other(group))
        .map(|group| group.lowest)
        .filter(|&lowest| lowest < from)
        .min()
}

impl RewindPlan {
    /// Record that `rec`'s range is being handed back to its source.
    fn add_row(&mut self, rec: &BatchRecord) {
        self.add_start(&rec.progress_start, &rec.tenant);
    }

    #[cfg(test)]
    fn add(&mut self, start: &ProgressMarker) {
        self.add_start(start, "");
    }

    /// Record that the range starting at `start` is being handed back to its
    /// source. (Only where it starts matters: see [`RewindPlan::holds_back`].)
    fn add_start(&mut self, start: &ProgressMarker, tenant: &str) {
        let position = start_position(start);
        note_pending(&mut self.by_source, start);
        self.added += 1;
        let content = generation_of(start);
        let content = content.as_ref();
        let generations = self.lowest.entry(unit_key(start)).or_default();
        match generations
            .iter_mut()
            .find(|generation| !generation.proven_other(content))
        {
            Some(generation) => {
                generation.recency = self.added;
                if let Some(content) = content {
                    if !generation.contents.contains(content) {
                        generation.contents.push(content.clone());
                    }
                }
                if position < start_position(&generation.marker) {
                    generation.marker = start.clone();
                    tenant.clone_into(&mut generation.tenant);
                }
            }
            None => generations.push(Rewind {
                marker: start.clone(),
                contents: content.into_iter().cloned().collect(),
                recency: self.added,
                tenant: tenant.to_owned(),
            }),
        }
    }

    /// Record that the range starting at `start` must still be re-read but is
    /// NOT handed back to its source now: recovery could not record the
    /// decision to replay it, and never rewinds on a decision the ledger did
    /// not record (#123). The row stays as it was and the next recovery
    /// decides it again.
    ///
    /// It holds back a VERIFIED range above it all the same (#639). Left out
    /// of the plan, it let that range commit; the commit moved the unit's
    /// committed point past it, the next recovery's rewind for it was clamped
    /// to that point, and the range was never archived.
    ///
    /// It produces no rewind ([`RewindPlan::markers`]), and [`RewindPlan::rebase`]
    /// does not move it: no rewind lands for it, so a landing at its file
    /// (another range's) says nothing about whether its bytes are archived.
    ///
    /// And it lowers every rewind above it in its unit to its start (#782):
    /// see [`RewindPlan::held_below`].
    fn hold(&mut self, start: &ProgressMarker) {
        note_pending(&mut self.held, start);
    }

    /// Replace each unit's raw start with the position its rewind actually
    /// landed on (`effective`, by [`rewind_key`] of the rewind's marker). A rewind never goes below what the
    /// source has already committed, so a stale ledger row whose range a later
    /// batch re-archived lands AT the committed point, not at its own start:
    /// nothing is about to be re-read for it, and it must not hold back a
    /// VERIFIED range above it (review of #563). A unit with no entry keeps its
    /// raw start, which is the conservative answer.
    fn rebase(&mut self, effective: &HashMap<String, i128>) {
        for rewind in self.lowest.values().flatten() {
            let marker = &rewind.marker;
            let Some(&landed) = effective.get(&rewind_key(marker)) else {
                continue;
            };
            // Every group of THAT file moves (review of #578): a file under
            // one page fingerprints a different length at each read, so one
            // file's ranges can sit in several groups, which were one before
            // groups carried content. A group proven to be other content -
            // a replacement at the same inode - does not: the landing says
            // nothing about it.
            let inode = marker_inode(marker);
            for group in self
                .by_source
                .get_mut(&source_key(marker))
                .into_iter()
                .flatten()
                .filter(|group| {
                    group.inode == inode && !rewind.proven_other(group.content.as_ref())
                })
            {
                group.lowest = group.lowest.max(landed);
            }
        }
    }

    /// Whether committing the VERIFIED range starting at `start` would strand
    /// bytes that are about to be re-read.
    ///
    /// The file adapters never rewind below their committed point, so a commit
    /// moves a source unit's frontier to the end of the committed range and
    /// everything below it is treated as archived. A VERIFIED range archives
    /// exactly `start..end`. Pending bytes at or above its end stay above the
    /// frontier and are still re-read; pending bytes inside it are archived by
    /// it. The only bytes it can strand are pending ones BELOW its start: so
    /// the commit is held back exactly when a range of the same unit that
    /// starts below it is about to be re-read.
    ///
    /// A VERIFIED range that replaces a stale row for the same bytes starts
    /// where the pending range starts, so it commits (the clamped rewind then
    /// correctly does nothing).
    ///
    /// A marker with no inode (written before inodes were recorded, or on a
    /// platform without them) cannot be told apart from any file at its path,
    /// so it is compared against every inode's pending ranges, and a pending
    /// range with no inode counts against every VERIFIED range at the path.
    ///
    /// Nor does a pending range of OTHER CONTENT at the same inode (#578): a
    /// file replaced at the same inode by the one the VERIFIED range was read
    /// from. The adapter refuses to rewind the replacement to it, so it is
    /// never re-read and cannot be stranded; holding back for it kept the
    /// replacement's VERIFIED range uncommitted on every restart (review of
    /// #578). "Other" means proven: fingerprints of the same length that
    /// differ. Content that cannot be compared - different lengths, or none -
    /// holds back as before.
    ///
    /// A HELD range ([`RewindPlan::hold`]) counts exactly like one being
    /// re-read, with the same inode and content rules.
    fn holds_back(&self, start: &ProgressMarker) -> bool {
        let from = start_position(start);
        let content = generation_of(start);
        let content = content.as_ref();
        [&self.by_source, &self.held].into_iter().any(|pending| {
            lowest_pending_below(pending, start, from, |group| group.proven_other(content))
                .is_some()
        })
    }

    /// The lowest HELD start of `rewind`'s unit below the rewind's own, if
    /// there is one: the rewind is then applied at that start instead of its
    /// own (#782).
    ///
    /// A rewind moves the read head FORWARD when its start is above the
    /// committed point (the adapters set it to `max(start, committed)`). With
    /// a held range below it, the head passed the held range, and the
    /// running pipeline's commit of the rewound range moved the committed
    /// point past it as well: nothing read it again, and with
    /// `delete_after_commit` its file could be deleted. Lowered to the held
    /// start, the rewind lands at or below the held range, and the pipeline
    /// reads it and everything above it again in order. Reads are
    /// contiguous, so no batch commits past the held range without covering
    /// it. The cost is that the ranges above it are archived twice.
    ///
    /// Lowered, not left out (review of #785): leaving it out relied on the
    /// read head starting at the committed point, and two heads do not. A
    /// file rotated away while the engine was down is read only through a
    /// rewind (#621), so without one neither range was read again; and a
    /// Kafka partition whose group never committed follows
    /// `auto.offset.reset`. The rewind does hand the held range back without
    /// its decision recorded, which costs at most a duplicate, for the
    /// reason the running engine's rewind is unconditional (#627).
    ///
    /// The same inode rules as [`RewindPlan::holds_back`]; a held range is
    /// set aside only when its content is proven other than every content
    /// the rewind's generation carried. A held start equal to the rewind's
    /// leaves it as it is. Decided when the plan is read, after the scan:
    /// rows come oldest first, so a rewind can be added before the hold
    /// below it.
    fn held_below(&self, rewind: &Rewind) -> Option<i128> {
        lowest_pending_below(
            &self.held,
            &rewind.marker,
            start_position(&rewind.marker),
            |group| rewind.proven_other_than_all(group.content.as_ref()),
        )
    }

    /// The rewinds [`RewindPlan::markers`] lowers to a held start, each with
    /// that start, in a fixed order for the log.
    fn lowered(&self) -> Vec<(&Rewind, i128)> {
        let mut lowered: Vec<(&Rewind, i128)> = self
            .lowest
            .values()
            .flatten()
            .filter_map(|rewind| self.held_below(rewind).map(|held| (rewind, held)))
            .collect();
        lowered.sort_by_cached_key(|(rewind, _)| rewind_key(&rewind.marker));
        lowered
    }

    /// The rewinds to apply, each lowered to the held start below it where
    /// there is one ([`RewindPlan::held_below`]).
    fn markers(&self) -> Vec<ProgressMarker> {
        let mut rewinds: Vec<&Rewind> = self.lowest.values().flatten().collect();
        // Grouped by source, and within a source oldest file first so the most
        // recent file's rewind is applied last. The rewind key breaks ties, so
        // the log and the tests do not depend on hash order.
        rewinds.sort_by_cached_key(|rewind| {
            (
                source_key(&rewind.marker),
                rewind.recency,
                rewind_key(&rewind.marker),
            )
        });
        rewinds
            .into_iter()
            .map(|rewind| match self.held_below(rewind) {
                Some(held) => starting_at(&rewind.marker, held),
                None => rewind.marker.clone(),
            })
            .collect()
    }
}

/// The source a marker belongs to, ignoring which file at that path it was
/// read from: a path, or a Kafka topic-partition.
fn source_key(marker: &ProgressMarker) -> String {
    match marker {
        ProgressMarker::Kafka {
            topic,
            partition,
            consumer_group,
            ..
        } => format!("kafka|{consumer_group}|{topic}#p{partition}"),
        ProgressMarker::File { path, .. } => format!("file|{path}"),
        ProgressMarker::SyslogSpool { spool_id, path, .. } => format!("spool|{spool_id}|{path}"),
    }
}

/// `marker` with its start moved to `position` within its unit (#782): the
/// same file or partition and identity, read again from there.
fn starting_at(marker: &ProgressMarker, position: i128) -> ProgressMarker {
    let mut marker = marker.clone();
    match &mut marker {
        ProgressMarker::Kafka { start_offset, .. } => {
            if let Ok(position) = i64::try_from(position) {
                *start_offset = position;
            }
        }
        ProgressMarker::File { start_byte, .. }
        | ProgressMarker::SyslogSpool { start_byte, .. } => {
            if let Ok(position) = u64::try_from(position) {
                *start_byte = position;
            }
        }
    }
    marker
}

/// The name a marker's source goes by in logs: a path, or a Kafka topic.
fn marker_source_name(marker: &ProgressMarker) -> &str {
    match marker {
        ProgressMarker::Kafka { topic, .. } => topic,
        ProgressMarker::File { path, .. } | ProgressMarker::SyslogSpool { path, .. } => path,
    }
}

/// Count a range recovery held instead of rewinding (#782), by one of
/// `telemetry::RECOVERY_HOLD_REASONS`.
fn count_held(rec: &BatchRecord, reason: &'static str) {
    if let Some(mx) = telemetry::metrics() {
        mx.recovery_held_total
            .with_label_values(&[rec.tenant.as_str(), rec.source_type.as_str(), reason])
            .inc();
    }
}

/// The inode a marker was read from, where it records one.
fn marker_inode(marker: &ProgressMarker) -> Option<u64> {
    match marker {
        ProgressMarker::Kafka { .. } => None,
        ProgressMarker::File { inode, .. } | ProgressMarker::SyslogSpool { inode, .. } => *inode,
    }
}

/// The source unit a marker belongs to: the same for a batch's start and end
/// markers, and for every batch read from the same file at the same inode.
pub(crate) fn unit_key(marker: &ProgressMarker) -> String {
    match marker_inode(marker) {
        Some(inode) => format!("{}|{inode}", source_key(marker)),
        None => format!("{}|?", source_key(marker)),
    }
}

/// A VERIFIED row this process left uncommitted (#624); see
/// [`Engine::settle_verified`].
#[derive(Debug, Clone)]
struct Unsettled {
    batch_id: String,
    source_type: SourceType,
    source_name: String,
    /// Held back by recovery above a range being read again, rather than
    /// left by a source commit that failed.
    held_back: bool,
    /// The adapter's committed point for the row when recovery held it back:
    /// the restart seed. Settling waits for the point to move past it
    /// (review of #624).
    committed_at_hold: Option<i128>,
    /// Whether settling it counts its verification too: a row recovery left
    /// was verified by the process that crashed, and this one has not counted
    /// it; a pipeline row's verification is counted already.
    count_verified: bool,
    /// What recovery's storage re-check of the row concluded (#651), for a
    /// row recovery left. A size-only verification is counted when the row
    /// commits, as `commit_recovered` counts it, never at the hold - by the
    /// class the ledger holds for the row, and by this only for a row with
    /// none (#664).
    recheck: Option<Recheck>,
}

impl Unsettled {
    fn held_back(rec: &BatchRecord, committed_at_hold: Option<i128>, recheck: Recheck) -> Self {
        Self {
            batch_id: rec.batch_id.clone(),
            source_type: rec.source_type.clone(),
            source_name: rec.source_name.clone(),
            held_back: true,
            committed_at_hold,
            count_verified: true,
            recheck: Some(recheck),
        }
    }

    /// Recovery re-checked the row and its source commit failed.
    fn recovered_commit_failed(rec: &BatchRecord, recheck: Recheck) -> Self {
        Self {
            batch_id: rec.batch_id.clone(),
            source_type: rec.source_type.clone(),
            source_name: rec.source_name.clone(),
            held_back: false,
            committed_at_hold: None,
            count_verified: true,
            recheck: Some(recheck),
        }
    }

    /// The pipeline verified the row in this process, and its commit is held
    /// back above an earlier range of its unit that failed in the same cycle
    /// (review of #626 PR 2).
    fn held_in_process(
        batch_id: &str,
        source_type: &SourceType,
        source_name: &str,
        committed_at_hold: Option<i128>,
    ) -> Self {
        Self {
            batch_id: batch_id.to_owned(),
            source_type: source_type.clone(),
            source_name: source_name.to_owned(),
            held_back: true,
            committed_at_hold,
            count_verified: false,
            recheck: None,
        }
    }

    /// The pipeline verified the row in this process and its commit failed.
    fn commit_failed(batch_id: &str, source_type: &SourceType, source_name: &str) -> Self {
        Self {
            batch_id: batch_id.to_owned(),
            source_type: source_type.clone(),
            source_name: source_name.to_owned(),
            held_back: false,
            committed_at_hold: None,
            count_verified: false,
            recheck: None,
        }
    }
}

/// Whether a VERIFIED row recovery held back may settle now (#624): its
/// source's committed point is at or past the row's end, AND has moved up
/// since the hold. At the hold that point is the restart seed; recovery holds
/// the row back because a range below it is to be read again - or is held
/// with no rewind at all (#639) - and the seed alone says nothing about
/// whether that has happened (review of #624). Only a point this process
/// moved does. A point that went down (a rotation restarted the cursor) is
/// not that either.
fn held_row_may_settle(committed: Option<i128>, at_hold: Option<i128>, end: i128) -> bool {
    committed.is_some_and(|now| now >= end && at_hold.is_none_or(|held| now > held))
}

/// How the FAILED message of a row retired by
/// [`Engine::retire_committed_copy`] starts.
const RETIRED_AS_COPY: &str = "superseded: batch ";

/// A row [`Engine::retire_committed_copy`] wrote FAILED and could not yet
/// write SUPERSEDED: `settle_one` finishes it.
fn retired_half_way(rec: &BatchRecord) -> bool {
    rec.state == BatchState::Failed
        && rec
            .error_message
            .as_deref()
            .is_some_and(|m| m.starts_with(RETIRED_AS_COPY))
}

/// Whether `row` is a committed copy of `rec`'s range (see
/// [`Engine::committed_copy_of`]): another row, SOURCE_COMMITTED, of the same
/// tenant and source unit (the file or spool file by inode, or the Kafka
/// partition under one consumer group), over exactly the same range, whose
/// content is not proven other, with the same object digest, in another
/// object. The digest is what proves the copy holds `rec`'s records: the same
/// range with other bytes (a file rewritten in place, a compression library
/// that changed its output) is not a copy, and `rec` commits as before.
fn is_committed_copy(rec: &BatchRecord, row: &BatchRecord) -> bool {
    let digest = crate::rebuild::recorded_digest(rec.object_sha256.as_deref());
    let object = crate::rebuild::recorded_object_uri(rec.object_uri.as_deref());
    let row_object = crate::rebuild::recorded_object_uri(row.object_uri.as_deref());
    row.batch_id != rec.batch_id
        && row.state == BatchState::SourceCommitted
        && row.tenant == rec.tenant
        && digest.is_some()
        && crate::rebuild::recorded_digest(row.object_sha256.as_deref()) == digest
        && object.is_some()
        && row_object.is_some()
        && row_object != object
        && unit_key(&row.progress_start) == unit_key(&rec.progress_start)
        && start_position(&row.progress_start) == start_position(&rec.progress_start)
        && end_position(&row.progress_end) == end_position(&rec.progress_end)
        && !proven_other(
            row.progress_start.content_fingerprint(),
            rec.progress_start.content_fingerprint(),
        )
        && !proven_other(
            row.progress_end.tail_fingerprint(),
            rec.progress_end.tail_fingerprint(),
        )
        && !other_topic_incarnation(&row.progress_start, &rec.progress_start)
}

/// Whether two Kafka markers are proven to be of different incarnations of
/// their topic: both carry a topic id, and the ids differ. A marker without
/// one (written before the id was recorded) proves nothing.
pub(crate) fn other_topic_incarnation(a: &ProgressMarker, b: &ProgressMarker) -> bool {
    match (a, b) {
        (
            ProgressMarker::Kafka {
                topic_id: Some(a), ..
            },
            ProgressMarker::Kafka {
                topic_id: Some(b), ..
            },
        ) => a != b,
        _ => false,
    }
}

/// Whether two markers are of the same unit, and of content that is not proven
/// to be another's: one rewind reads the ranges of both again, or neither.
fn same_content(a: &ProgressMarker, b: &ProgressMarker) -> bool {
    unit_key(a) == unit_key(b)
        && !proven_other(generation_of(a).as_ref(), generation_of(b).as_ref())
        && !other_topic_incarnation(a, b)
}

/// One past where a range ends within its unit, in the unit
/// `SourceAdapter::committed_through` answers in: a byte offset, or for
/// Kafka the offset after the last one read (`end_offset` is inclusive).
pub(crate) fn end_position(marker: &ProgressMarker) -> i128 {
    match marker {
        ProgressMarker::Kafka { end_offset, .. } => i128::from(*end_offset) + 1,
        ProgressMarker::File { end_byte, .. } | ProgressMarker::SyslogSpool { end_byte, .. } => {
            i128::from(*end_byte)
        }
    }
}

/// Where a range begins within its unit.
/// One rewind per unit and content generation: the lowest start among
/// `rewinds`, with the starts it re-reads. Units and generations stay in the
/// order they first appear, so a replacement's rewind is applied after the
/// old content's, as recovery orders them.
///
/// A generation is content not proven to be another file's (see
/// [`RewindPlan`]): a same-inode replacement whose fingerprint proves it
/// other keeps its own rewind, so the replacement is re-read even though the
/// old content's rewind is refused (review of #891). Between two starts that
/// are equal, the later window's is kept: it describes the file as it is
/// now. Each covered start comes with the index of the rewind that re-reads
/// it.
fn lowest_rewind_per_unit(
    rewinds: Vec<ProgressMarker>,
) -> (Vec<ProgressMarker>, Vec<(usize, ProgressMarker)>) {
    let mut lowest: Vec<ProgressMarker> = Vec::new();
    let mut contents: Vec<Vec<ContentFingerprint>> = Vec::new();
    let mut covered = Vec::new();
    for marker in rewinds {
        let unit = unit_key(&marker);
        let content = generation_of(&marker);
        let generation = (0..lowest.len()).find(|&i| {
            unit_key(&lowest[i]) == unit
                && !contents[i]
                    .iter()
                    .any(|seen| proven_other(Some(seen), content.as_ref()))
        });
        match generation {
            Some(i) => {
                if let Some(content) = content {
                    if !contents[i].contains(&content) {
                        contents[i].push(content);
                    }
                }
                if start_position(&marker) <= start_position(&lowest[i]) {
                    covered.push((i, std::mem::replace(&mut lowest[i], marker)));
                } else {
                    covered.push((i, marker));
                }
            }
            None => {
                lowest.push(marker);
                contents.push(content.into_iter().collect());
            }
        }
    }
    (lowest, covered)
}

pub(crate) fn start_position(marker: &ProgressMarker) -> i128 {
    match marker {
        ProgressMarker::Kafka { start_offset, .. } => i128::from(*start_offset),
        ProgressMarker::File { start_byte, .. }
        | ProgressMarker::SyslogSpool { start_byte, .. } => i128::from(*start_byte),
    }
}

/// The longest the loop waits before reading again after cycles in which a
/// batch failed.
const FAILURE_BACKOFF_CAP: Duration = Duration::from_secs(60);

/// The failure streak after one cycle of the run loop.
///
/// A batch is sent in one cycle and its outcome is seen in a later one (#892),
/// so a cycle with no failure is not by itself a clean one: while the store is
/// down, the cycles that read the failed range again and send it have none yet.
/// Ending the streak there kept it at one, and an outage was retried at the
/// idle interval for as long as it lasted, each try leaving a ledger row and,
/// when it was the verification that failed, an object.
///
/// - A commit ends the streak, because the store takes batches. When the same
///   cycle also saw a failure, a new streak starts at one. The wait stops the
///   whole loop, so a stream that keeps failing must not make the ones that
///   commit beside it wait longer each round.
/// - A failure and no commit adds one.
/// - Neither leaves the streak as it is, for as long as anything is
///   `outstanding`: handed back and not read again, buffered, or in flight.
///   With nothing outstanding there is nothing left to retry (the rewind was
///   refused, say), and a later failure is a new one.
///
/// A range handed back to a source that then went away (a deleted topic or
/// file) stays outstanding, so its streak is kept until the next commit. All
/// that costs is one longer wait, at most [`FAILURE_BACKOFF_CAP`], if another
/// failure comes before any batch commits.
fn next_failure_streak(streak: u32, failed: bool, committed: bool, outstanding: bool) -> u32 {
    match (failed, committed) {
        (true, true) => 1,
        (true, false) => streak.saturating_add(1),
        (false, true) => 0,
        (false, false) if !outstanding => 0,
        (false, false) => streak,
    }
}

/// How long to wait after the `streak`-th consecutive cycle that failed a
/// batch: the idle interval, doubling each time and capped, less up to a
/// quarter of that so that engines which failed together do not retry together.
///
/// The jitter is SUBTRACTED, not added: added past the cap it would be cut off
/// by the cap, and a long outage — exactly when many engines are retrying —
/// would put them all back in lockstep at the ceiling.
///
/// Before failed ranges were re-read, a failing store was answered by draining
/// the source into FAILED batches at read speed. Now the same range is read
/// again, so without a wait a persistent outage would be hammered in a tight
/// loop (#552). `seed` supplies the jitter; callers pass something that
/// varies between processes (the clock's sub-second part).
fn failure_backoff(base: Duration, streak: u32, seed: u64) -> Duration {
    let doublings = streak.saturating_sub(1).min(16);
    let wait = base
        .checked_mul(1u32 << doublings)
        .unwrap_or(FAILURE_BACKOFF_CAP)
        .min(FAILURE_BACKOFF_CAP);
    let spread = u64::try_from(wait.as_millis() / 4).unwrap_or(0);
    let jitter = if spread == 0 { 0 } else { seed % (spread + 1) };
    wait - Duration::from_millis(jitter)
}

/// Buffer key that isolates accumulation per source AND per Kafka partition, so
/// a multi-partition topic never coalesces records from different partitions
/// into one batch. File/syslog sources have no partition and key by name only.
///
/// For Kafka the key is derived from the MARKER's topic, not the requested
/// source: a multiplexed read pass (#96 A1) reads every topic in one call, so
/// the marker is the authority on which topic a unit actually came from. Keying
/// by the requested source would file another topic's records under the wrong
/// buffer — and its commit marker would then commit offsets for a topic the
/// buffer's records did not come from.
fn buffer_key(source: &DiscoveredSource, marker: &ProgressMarker) -> (SourceType, String) {
    match marker {
        ProgressMarker::Kafka {
            topic, partition, ..
        } => (source.source_type.clone(), format!("{topic}#p{partition}")),
        _ => (source.source_type.clone(), source.source_name.clone()),
    }
}

/// The range a drained window's object holds, for its batch id and manifest
/// (#622): the first read's start to the last read's end. Each read's end
/// marker carries that read's own start, so `progress_end` alone named only
/// the last read, and the manifest of a batch of several reads claimed less
/// than its object held. `progress_end` itself stays the commit marker and
/// the ledger's end: the file adapter settles a commit by the exact range of
/// the read it issued, and a span would match none of them.
fn window_marker(read: &ReadResult) -> ProgressMarker {
    ProgressMarker::spanning(&read.progress_start, &read.progress_end)
}

/// The source a read actually belongs to. Like [`buffer_key`], the marker is
/// authoritative for Kafka: the buffer's source drives stream lookup (tenant,
/// format) and batch metadata, so it must name the topic the records came
/// from, not the source the read was requested for.
fn source_for_marker(requested: &DiscoveredSource, marker: &ProgressMarker) -> DiscoveredSource {
    match marker {
        ProgressMarker::Kafka { topic, .. } if *topic != requested.source_name => {
            DiscoveredSource {
                source_type: requested.source_type.clone(),
                source_name: topic.clone(),
                format: requested.format.clone(),
            }
        }
        _ => requested.clone(),
    }
}

/// A topic the ledger holds committed ranges of under several ids, the current
/// one among them: it was deleted and recreated, and archived again since.
#[cfg(feature = "kafka")]
#[derive(Debug, PartialEq, Eq)]
struct RecreatedTopic {
    topic: String,
    id: String,
    /// The partitions whose ranges of the current id begin exactly where
    /// those of another id end, with that offset. A release that did not
    /// start a recreated topic from its beginning leaves this: the records
    /// below it were skipped, or are recorded under the old id.
    skipped: Vec<(i32, i64)>,
}

#[cfg(feature = "kafka")]
impl RecreatedTopic {
    /// Once per start and topic, however many partitions it has.
    fn report(&self) {
        let Self { topic, id, skipped } = self;
        if skipped.is_empty() {
            tracing::info!(
                topic,
                topic_id = %id,
                "the ledger holds ranges of the kafka topic {topic} from before it was deleted \
                 and recreated; the new topic resumes by its own. Nothing to do"
            );
            return;
        }
        const NAMED: usize = 20;
        let named: Vec<String> = skipped
            .iter()
            .take(NAMED)
            .map(|(partition, end)| format!("{partition}: 0..{end}"))
            .collect();
        tracing::warn!(
            topic,
            topic_id = %id,
            partitions = skipped.len(),
            ranges = %named.join(", "),
            "records of the kafka topic {topic} are probably missing from the archive. It was \
             deleted and recreated, and an earlier release went on in the new topic where it \
             stood in the old one: the ledger has nothing of the new topic below these offsets \
             (partition: range; the first {NAMED} partitions). A restart does not read them. \
             While the topic still holds them, read it once with a second engine: see \
             VtopKafkaTopicRecreated in the runbooks. This line stays after that, because the \
             second engine has its own ledger"
        );
    }
}

/// The topics of `group` in `committed` that were recreated and have ranges of
/// their current id, given by `current`.
#[cfg(feature = "kafka")]
fn recreated_topics(
    committed: &[vtop_state::CommittedKafkaOffset],
    group: &str,
    current: impl Fn(&str) -> Option<String>,
) -> Vec<RecreatedTopic> {
    let mut of_topic: std::collections::BTreeMap<&str, Vec<&vtop_state::CommittedKafkaOffset>> =
        std::collections::BTreeMap::new();
    for row in committed.iter().filter(|c| c.consumer_group == group) {
        of_topic.entry(row.topic.as_str()).or_default().push(row);
    }
    let mut found = Vec::new();
    for (topic, rows) in of_topic {
        let Some(id) = current(topic) else { continue };
        let (now, before): (Vec<_>, Vec<_>) = rows
            .into_iter()
            .filter(|row| row.topic_id.is_some())
            .partition(|row| row.topic_id.as_deref() == Some(id.as_str()));
        if now.is_empty() || before.is_empty() {
            continue;
        }
        let mut skipped: Vec<(i32, i64)> = now
            .iter()
            .filter_map(|row| Some((row.partition, row.first_start.filter(|start| *start > 0)?)))
            .filter(|(partition, start)| {
                before
                    .iter()
                    .any(|old| old.partition == *partition && old.end_offset + 1 == *start)
            })
            .collect();
        skipped.sort_unstable();
        found.push(RecreatedTopic {
            topic: topic.to_owned(),
            id,
            skipped,
        });
    }
    found
}

/// Seed the cursor of a path from the files that have lived there, the newest
/// first and never none, and give where its rows disagree (#714).
fn seed_path(
    fs: &mut FileSource,
    mut files: Vec<vtop_state::CommittedCursor>,
    batching: &vtop_core::config::BatchingConfig,
) -> Option<Disagreement> {
    let archived: Vec<ArchivedEnd> = files.iter().map(archived_end).collect();
    let c = files.swap_remove(FileSource::seed_choice(&files[0].path, &archived));
    let disagreement = Disagreement::of_file(&c);
    let to_the_end = read_to_the_end(&c, batching);
    fs.seed_committed_from(
        &c.path,
        c.end_byte,
        c.inode,
        c.observed_size,
        c.content_fingerprint,
        c.tail_fingerprint,
    );
    // The digest of every byte below the seed (#748), carried on by the first
    // read once the file is proven to hold them still.
    fs.seed_prefix_digest(&c.path, c.end_byte, c.prefix_digest);
    // A file archived but not yet deleted before the restart (#619): re-armed
    // only if it still has the mtime and the ctime the committed batch saw (a
    // row from before the ctime was recorded has none, and arms on the mtime
    // alone, as before).
    fs.arm_delete_from_seed(
        &c.path,
        c.observed_mtime.as_deref(),
        c.observed_ctime.as_deref(),
    );
    if !to_the_end {
        fs.seed_stopped_short(&c.path);
    }
    disagreement
}

/// Whether the last read of `c`'s batch stopped at the end of the file, and
/// not at a limit: what is above the batch is then no whole line. Judged by the
/// limits set now. Under lower ones than the batch was read with the answer is
/// no more often, which costs a warning; under higher ones a full batch can
/// pass for one that was not. So can one whose read stopped at the end of a
/// window that failed before the ledger had a row for it, and one where a line
/// was written between the end of the read and the look at the file's length.
fn read_to_the_end(
    c: &vtop_state::CommittedCursor,
    batching: &vtop_core::config::BatchingConfig,
) -> bool {
    let (Some(records), Some(from), Some(size)) = (c.batch_records, c.read_from, c.observed_size)
    else {
        return false;
    };
    if c.beside_failed {
        return false;
    }
    records < batching.max_records as u64 && size.saturating_sub(from) <= batching.max_bytes as u64
}

/// What the file source looks for a renamed or copied file in (#748).
fn committed_file(row: vtop_state::CommittedCursor) -> CommittedFile {
    CommittedFile {
        path: row.path,
        archived: ArchivedEnd {
            inode: row.inode,
            end_byte: row.end_byte,
            content: row.content_fingerprint,
            tail: row.tail_fingerprint,
        },
        observed_size: row.observed_size,
        prefix: row.prefix_digest,
    }
}

/// What the file adapter needs of a committed row to judge which file it was
/// read from (#621): its inode, end, first page and the page below its end.
fn archived_end(row: &vtop_state::CommittedCursor) -> ArchivedEnd {
    ArchivedEnd {
        inode: row.inode,
        end_byte: row.end_byte,
        content: row.content_fingerprint.clone(),
        tail: row.tail_fingerprint.clone(),
    }
}

/// A source of files, whose read pass the engine bounds (#736).
trait BoundedPass {
    fn limit_next_pass(
        &mut self,
        limit: Option<PassLimit>,
        continuing: std::collections::HashSet<String>,
    );
    fn deferred_last_pass(&self) -> &[usize];
    fn take_admitted(&mut self) -> std::collections::HashSet<String>;
    fn take_unfinished(&mut self) -> std::collections::HashSet<String>;
    fn take_at_end(&mut self) -> std::collections::HashSet<String>;
    fn take_lost_while_left(&mut self) -> LostWhileLeft;
    fn read_in_part(&self) -> usize;
}

macro_rules! bounded_pass_source {
    ($source:ty) => {
        impl BoundedPass for $source {
            fn limit_next_pass(
                &mut self,
                limit: Option<PassLimit>,
                continuing: std::collections::HashSet<String>,
            ) {
                <$source>::limit_next_pass(self, limit, continuing);
            }
            fn deferred_last_pass(&self) -> &[usize] {
                <$source>::deferred_last_pass(self)
            }
            fn take_admitted(&mut self) -> std::collections::HashSet<String> {
                <$source>::take_admitted(self)
            }
            fn take_unfinished(&mut self) -> std::collections::HashSet<String> {
                <$source>::take_unfinished(self)
            }
            fn take_at_end(&mut self) -> std::collections::HashSet<String> {
                <$source>::take_at_end(self)
            }
            fn take_lost_while_left(&mut self) -> LostWhileLeft {
                <$source>::take_lost_while_left(self)
            }
            fn read_in_part(&self) -> usize {
                <$source>::read_in_part(self)
            }
        }
    };
}
bounded_pass_source!(FileSource);
bounded_pass_source!(SyslogSpoolSource);

/// `adapter`, when its read pass can be bounded: the file and the syslog
/// spool source. `None` for Kafka, whose adapter bounds a pass per topic and
/// by its poll window.
fn bounded_pass(adapter: &mut dyn SourceAdapter) -> Option<&mut dyn BoundedPass> {
    let any = adapter.as_any_mut();
    if any.is::<FileSource>() {
        any.downcast_mut::<FileSource>()
            .map(|files| files as &mut dyn BoundedPass)
    } else {
        any.downcast_mut::<SyslogSpoolSource>()
            .map(|spools| spools as &mut dyn BoundedPass)
    }
}

/// What `process-once` says when it could not go on to the files its passes
/// left (#736).
///
/// It does not quote the line that ends a drain: a script that repeats the
/// command until its output holds that line would stop here.
pub(crate) fn files_left_note(left: usize) -> String {
    format!(
        "{left} file(s) with new data were left for the next run: they were renamed before their \
         turn, or the last pass took in none of them. Run process-once again until a run finds \
         nothing to archive, or use `run`"
    )
}

/// What `process-once` says when sources held more than one read takes in. Like
/// [`files_left_note`], it does not quote the line that ends a drain.
pub(crate) fn sources_read_in_part_note(sources: usize) -> String {
    format!(
        "{sources} source(s) hold more than one run reads of each (`max_records`, `max_bytes`), \
         and the rest is not archived yet. Run process-once again until a run finds nothing to \
         archive, or use `run`"
    )
}

/// What `process-once` says when a range that failed earlier could not be read
/// to its end. Like [`files_left_note`], it does not quote the line that ends
/// a drain.
pub(crate) fn ranges_unfinished_note(ranges: usize) -> String {
    format!(
        "{ranges} range(s) that failed earlier were read again only in part and are not archived. \
         The next run reads them again from their start. If it stops there too, see the WARN \
         for that source in the log: if a record is longer than `max_bytes`, set the limit back \
         to what it was when the range failed. If there is none and the source is Kafka, raise \
         `source_poll_wait_ms`"
    )
}

/// How many of the partitions that wait [`partitions_waiting_note`] names.
const MAX_WAITING_NAMED: usize = 20;

/// What `process-once` says when it did not read Kafka partitions, because
/// where to start in them is not known yet. Like [`files_left_note`], it does
/// not quote the line that ends a drain.
pub(crate) fn partitions_waiting_note(waiting: &[String]) -> String {
    let named = waiting.len().min(MAX_WAITING_NAMED);
    let mut names = waiting[..named].join(", ");
    if waiting.len() > named {
        names.push_str(&format!(" and {} more", waiting.len() - named));
    }
    format!(
        "{} Kafka partition(s) or recreated topic(s) are not read yet and may hold records that \
         are not archived: \
         {names}. The log says why, at WARN. Do not delete their topics. Run process-once again \
         until a run finds nothing to archive, or use `run`",
        waiting.len()
    )
}

/// What `process-once` says when files were renamed or removed while they held
/// bytes that are, or may be, not archived. Like [`files_left_note`], it does
/// not quote the line that ends a drain.
pub(crate) fn files_left_behind_note(files: usize) -> String {
    format!(
        "{files} file(s) were renamed or removed since they were last read, and hold or may hold \
         data that is not archived. The log says which, and what to do: look for \"archive\" at \
         WARN. Have a source pattern match the names files are rotated to"
    )
}

/// What `process-once` says when sources could not be read. Like
/// [`files_left_note`], it does not quote the line that ends a drain.
///
/// `unnamed` of them are in the log at DEBUG only.
pub(crate) fn sources_not_read_note(failed: usize, unnamed: usize) -> String {
    let mut note = format!(
        "{failed} source(s) could not be read and may hold data that is not archived. The log \
         says which and why: look for \"skipping this cycle\" at WARN. Fix the cause and run \
         process-once again"
    );
    if failed - unnamed.min(failed) > MAX_UNREAD_NAMED {
        note.push_str(&format!(
            ". One pass names at most {MAX_UNREAD_NAMED} of them there; a debug level log names each"
        ));
    }
    if unnamed > 0 {
        note.push_str(&format!(
            ". {unnamed} of them changed before their turn and are named at DEBUG only, as \
             \"changed before its turn\""
        ));
    }
    note
}

/// What `process-once` says when batches it made were not committed. Like
/// [`files_left_note`], it does not quote the line that ends a drain.
pub(crate) fn batches_not_committed_note(batches: usize) -> String {
    format!(
        "{batches} batch(es) were not committed (committed=false). The log says why. The next \
         run reads their ranges again if the source still has them"
    )
}

/// What `process-once` says when recovery could not hand back ranges that
/// failed earlier. Like [`files_left_note`], it does not quote the line that
/// ends a drain.
pub(crate) fn ranges_not_handed_back_note(ranges: usize) -> String {
    format!(
        "{ranges} range(s) that failed earlier could not be read again from their source and are \
         not archived. The log says which and why: look for \"will not be re-read\" at ERROR"
    )
}

/// The tenant a source's per-source metrics are charged to: the stream
/// override when the source name matches a configured stream, the engine
/// default otherwise — the same resolution the pipeline applies to batches.
/// Shared by `source_read_errors_total` and `retention_lost_records_total` so
/// a source's failures and its losses land beside its batches instead of
/// always on the engine default.
fn tenant_for_source(streams: &StreamsConfig, default_tenant: &str, source_name: &str) -> String {
    streams
        .lookup(source_name)
        .map(|s| s.tenant.clone())
        .unwrap_or_else(|| default_tenant.to_string())
}

/// Every `(tenant, source_type)` pair the engine can charge a read error or a
/// retention loss to gets its counter children at zero before the first read
/// (#454). A counter child that first appears already at N has no earlier
/// sample, so `increase()` and `rate()` over it are empty for that first — and,
/// for a one-off loss, only — step: the alert on retention loss would never
/// fire for a fresh deployment's first incident. Primed, the first loss is a
/// step from zero. The pairs are the ones `tenant_for_source` can resolve to:
/// the engine default and each configured stream's tenant, per enabled source.
fn prime_source_counters<'a>(
    config: &VtopConfig,
    streams: &StreamsConfig,
    source_types: impl Iterator<Item = &'a SourceType>,
) {
    let Some(mx) = telemetry::metrics() else {
        return;
    };
    for source_type in source_types {
        let mut tenants: Vec<&str> = vec![config.engine.tenant.as_str()];
        tenants.extend(
            streams
                .streams
                .iter()
                .filter(|s| s.source_type == *source_type)
                .map(|s| s.tenant.as_str()),
        );
        tenants.sort_unstable();
        tenants.dedup();
        for tenant in tenants {
            let labels = [tenant, source_type.as_str()];
            let _ = mx.source_read_errors_total.with_label_values(&labels);
            let _ = mx.retention_lost_records_total.with_label_values(&labels);
            let _ = mx.source_replay_refused_total.with_label_values(&labels);
        }
    }
}

/// The multipart counters' children at zero before the first upload (#668),
/// for the reason [`prime_source_counters`] gives: the alert on sessions kept
/// after failures compares them with `resumed` and `swept`, and a child that
/// does not exist yet compares as nothing rather than as zero.
fn prime_multipart_counters() {
    let Some(mx) = telemetry::metrics() else {
        return;
    };
    for result in telemetry::MULTIPART_PART_RESULTS {
        let _ = mx.multipart_parts_total.with_label_values(&[result]);
    }
    for outcome in telemetry::MULTIPART_SESSION_OUTCOMES {
        let _ = mx.multipart_sessions_total.with_label_values(&[outcome]);
    }
}

/// Default format for an adapter, taken from the first matching stream of that
/// source type, falling back to `Raw`.
fn default_format_for(
    streams: &StreamsConfig,
    st: SourceType,
) -> vtop_core::types::TelemetryFormat {
    streams
        .streams
        .iter()
        .find(|s| s.source_type == st)
        .map(|s| s.format.clone())
        .unwrap_or(vtop_core::types::TelemetryFormat::Raw)
}

#[derive(Debug, Default, Clone)]
pub struct RecoverySummary {
    pub committed: usize,
    pub replay_required: usize,
    pub still_pending: usize,
    /// Handed-back ranges whose source had already committed past them,
    /// retired as SUPERSEDED instead of rewound (#567).
    pub superseded: usize,
    /// The source type of each range that failed earlier and whose source
    /// refused to give it again, so this process will not archive it. Each is
    /// logged at ERROR and is in `still_pending` too, with ranges that only
    /// wait.
    pub not_handed_back: Vec<SourceType>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testkit::file_config;
    use std::io::Write;
    use std::sync::atomic::AtomicBool;
    use vtop_core::config::StreamsConfig;

    /// Every source through the same faults, one table.
    #[cfg(unix)]
    mod source_matrix;

    /// #559: a buffered window spans several reads; its event-time range is
    /// the earliest and latest of theirs, not the first read's start and the
    /// last read's end (producer timestamps arrive out of order).
    #[test]
    fn a_buffered_window_keeps_the_earliest_and_latest_record_time() {
        let source = DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "t".into(),
            format: vtop_core::types::TelemetryFormat::Raw,
        };
        let mut buf = PendingBuffer::new("default", source, BatchLimits::default());
        let marker = |offset: i64| ProgressMarker::Kafka {
            topic: "t".into(),
            partition: 0,
            start_offset: offset,
            end_offset: offset,
            consumer_group: "g".into(),
            topic_id: None,
        };
        let read = |offset: i64, lo: Option<&str>, hi: Option<&str>| ReadResult {
            records: vec![b"r".to_vec()],
            progress_start: marker(offset),
            progress_end: marker(offset),
            first_timestamp: lo.map(str::to_owned),
            last_timestamp: hi.map(str::to_owned),
            verbatim: false,
        };
        buf.append(read(
            0,
            Some("2026-01-01T10:00:00.000Z"),
            Some("2026-01-01T10:30:00.000Z"),
        ));
        buf.append(read(
            1,
            Some("2026-01-01T09:00:00.000Z"),
            Some("2026-01-01T09:05:00.000Z"),
        ));
        buf.append(read(2, None, None));
        let drained = buf.drain().unwrap();
        assert_eq!(
            drained.first_timestamp.as_deref(),
            Some("2026-01-01T09:00:00.000Z")
        );
        assert_eq!(
            drained.last_timestamp.as_deref(),
            Some("2026-01-01T10:30:00.000Z")
        );
    }

    /// A buffered spool window's marker carries the earliest and latest line
    /// times of all its reads, so its manifest does not describe only the
    /// last read's lines.
    #[test]
    fn a_buffered_spool_window_keeps_the_earliest_and_latest_line_time() {
        let source = DiscoveredSource {
            source_type: SourceType::SyslogSpool,
            source_name: "/spool".into(),
            format: vtop_core::types::TelemetryFormat::Syslog,
        };
        let mut buf = PendingBuffer::new("default", source, BatchLimits::default());
        let marker = |start: u64, end: u64, lo: Option<&str>, hi: Option<&str>| {
            ProgressMarker::SyslogSpool {
                spool_id: "spool".into(),
                path: "/spool".into(),
                inode: Some(7),
                start_byte: start,
                end_byte: end,
                received_time_start: lo.map(str::to_owned),
                received_time_end: hi.map(str::to_owned),
                file_size: Some(300),
                content_fingerprint: None,
            }
        };
        let read = |start: u64, end: u64, lo: Option<&str>, hi: Option<&str>| ReadResult {
            records: vec![b"r".to_vec()],
            progress_start: marker(start, start, None, None),
            progress_end: marker(start, end, lo, hi),
            first_timestamp: None,
            last_timestamp: None,
            verbatim: false,
        };
        buf.append(read(
            0,
            100,
            Some("2026-11-14T10:00:00Z"),
            Some("2026-11-14T10:30:00Z"),
        ));
        buf.append(read(
            100,
            200,
            Some("2026-11-14T09:00:00Z"),
            Some("2026-11-14T09:05:00Z"),
        ));
        buf.append(read(200, 300, None, None));
        let drained = buf.drain().unwrap();
        let window = window_marker(&drained);
        assert_eq!(window.range_token(), "b0-300");
        let ProgressMarker::SyslogSpool {
            received_time_start,
            received_time_end,
            ..
        } = window
        else {
            unreachable!()
        };
        assert_eq!(received_time_start.as_deref(), Some("2026-11-14T09:00:00Z"));
        assert_eq!(received_time_end.as_deref(), Some("2026-11-14T10:30:00Z"));
    }

    /// Only a SQLite ledger has a file to miss: PostgreSQL and an in-memory
    /// ledger are opened as ever, whatever way the config spells them.
    #[test]
    fn a_missing_ledger_file_is_refused_and_no_other_ledger_is() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("state.db");
        let check = |store: &str| {
            let cfg = crate::testkit::file_config("work", store, vec!["in.log".into()], "mock");
            require_ledger_file(&cfg.resolve_state_store().unwrap())
        };
        let refused = |store: &str| check(store).is_err();
        let spellings = [
            format!("sqlite://{}", db.display()),
            format!("sqlite:{}", db.display()),
            db.display().to_string(),
            format!("file:{}?mode=rwc", db.display()),
        ];
        for store in &spellings {
            assert!(refused(store), "{store}");
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink("gone/state.db", &db).unwrap();
            let error = check(&spellings[0]).unwrap_err().to_string();
            assert!(error.contains("(a link to gone/state.db)"), "{error}");
            std::fs::remove_file(&db).unwrap();
        }
        std::fs::write(&db, "").unwrap();
        for store in &spellings {
            assert!(!refused(store), "{store}, there");
        }
        for store in [
            "postgres://vtop:vtop@localhost:5432/vtop",
            "postgresql://localhost/vtop",
            "sqlite::memory:",
            ":memory:",
        ] {
            assert!(!refused(store), "{store}");
        }
    }

    /// #66: a mutating engine is single-instance per state store AND work dir;
    /// a second one must be refused however the collision arises, read-only
    /// construction must keep working alongside, and the locks must free when
    /// the holder goes away.
    #[tokio::test]
    async fn second_exclusive_engine_is_refused_but_read_only_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "one\n").unwrap();
        let db = dir.path().join("state.db");
        let cfg = |work: &str, store: &str| {
            crate::testkit::file_config(
                dir.path().join(work).to_str().unwrap(),
                store,
                vec![input.to_string_lossy().into_owned()],
                "mock",
            )
        };
        let store_uri = format!("sqlite://{}", db.display());

        let first =
            Engine::new_exclusive(cfg("work-a", &store_uri), StreamsConfig { streams: vec![] })
                .await
                .expect("first exclusive engine starts");

        // Same work dir → refused.
        let err = Engine::new_exclusive(
            cfg("work-a", "sqlite::memory:"),
            StreamsConfig { streams: vec![] },
        )
        .await
        .err()
        .expect("same work dir must be refused");
        assert!(matches!(err, VtopError::Config(_)), "{err:?}");
        assert!(err.to_string().contains("another VTOP engine"));

        // DIFFERENT work dir but the SAME state store → still refused. This is
        // the dangerous variant (both would recover and commit the same
        // batches); a work-dir-only lock waves it through.
        let err =
            Engine::new_exclusive(cfg("work-b", &store_uri), StreamsConfig { streams: vec![] })
                .await
                .err()
                .expect("same state store must be refused even from another work dir");
        assert!(err.to_string().contains("another VTOP engine"));

        // Read-only construction takes no lock: operators must be able to run
        // status/list-batches/verify-manifest beside the running service.
        let read_only = Engine::new(cfg("work-a", &store_uri), StreamsConfig { streams: vec![] })
            .await
            .expect("read-only engine must start alongside the exclusive one");
        drop(read_only);

        // Locks release with the engine: a successor can start.
        drop(first);
        Engine::new_exclusive(cfg("work-a", &store_uri), StreamsConfig { streams: vec![] })
            .await
            .expect("engine restarts after the previous one is gone");
    }

    /// The store lock is keyed by the store's identity, not its spelling:
    /// `sqlite:` and `sqlite://` forms of one path must collide, and
    /// `:memory:` stores (per-process by nature) must not lock at all.
    #[test]
    fn state_store_lock_path_normalizes_identity() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("s.db");
        let a = state_store_lock_path(&format!("sqlite://{}", db.display()));
        let b = state_store_lock_path(&format!("sqlite:{}", db.display()));
        assert_eq!(a, b, "scheme spelling must not change the lock identity");
        assert!(a.is_some());
        assert!(state_store_lock_path("sqlite::memory:").is_none());
        // Postgres: same conn string → same lock; different → different.
        let p1 = state_store_lock_path("postgres://u@h/db");
        let p2 = state_store_lock_path("postgres://u@h/db");
        let p3 = state_store_lock_path("postgres://u@h/other");
        assert_eq!(p1, p2);
        assert_ne!(p1, p3);
    }

    #[test]
    fn buffer_key_isolates_kafka_partitions() {
        use vtop_core::types::{ProgressMarker, TelemetryFormat};
        let topic = DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "events".into(),
            format: TelemetryFormat::Cef,
        };
        let mk = |p: i32| ProgressMarker::Kafka {
            topic: "events".into(),
            partition: p,
            start_offset: 0,
            end_offset: 0,
            consumer_group: "g".into(),
            topic_id: None,
        };
        // Same topic, different partitions -> distinct buffer keys (no mixing).
        assert_ne!(buffer_key(&topic, &mk(0)), buffer_key(&topic, &mk(1)));
        // Same partition -> same key (accumulates together).
        assert_eq!(buffer_key(&topic, &mk(0)), buffer_key(&topic, &mk(0)));
        // File sources key by name only (no partition suffix).
        let file = DiscoveredSource {
            source_type: SourceType::File,
            source_name: "/a.log".into(),
            format: TelemetryFormat::Raw,
        };
        let fm = ProgressMarker::File {
            path: "/a.log".into(),
            inode: None,
            start_byte: 0,
            end_byte: 0,
            file_size: 0,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
        };
        assert_eq!(buffer_key(&file, &fm).1, "/a.log");
    }

    /// #96 A2: a multiplexed Kafka read pass can return units for a topic other
    /// than the source the read was requested for. The MARKER must drive both
    /// the buffer key and the buffer's source — otherwise topic B's records
    /// land in topic A's buffer and B's offsets get committed against A's data.
    #[test]
    fn buffer_routing_follows_the_marker_topic_not_the_requested_source() {
        use vtop_core::types::{ProgressMarker, TelemetryFormat};
        let requested = DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "topic_a".into(),
            format: TelemetryFormat::Cef,
        };
        let marker_for_b = ProgressMarker::Kafka {
            topic: "topic_b".into(),
            partition: 3,
            start_offset: 0,
            end_offset: 0,
            consumer_group: "g".into(),
            topic_id: None,
        };
        // Key names the marker's topic and partition, not the requested source.
        assert_eq!(buffer_key(&requested, &marker_for_b).1, "topic_b#p3");
        // The buffer's source follows the marker too (drives stream lookup and
        // batch metadata), keeping everything else from the requested source.
        let routed = source_for_marker(&requested, &marker_for_b);
        assert_eq!(routed.source_name, "topic_b");
        assert_eq!(routed.source_type, SourceType::Kafka);
        assert_eq!(routed.format, TelemetryFormat::Cef);
        // Marker topic == requested source: unchanged.
        let marker_for_a = ProgressMarker::Kafka {
            topic: "topic_a".into(),
            partition: 0,
            start_offset: 0,
            end_offset: 0,
            consumer_group: "g".into(),
            topic_id: None,
        };
        assert_eq!(
            source_for_marker(&requested, &marker_for_a).source_name,
            "topic_a"
        );
    }

    /// The retention counter resolves each entry's tenant through the same
    /// stream lookup the pipeline uses (#361): the loss arrives named by
    /// topic, the topic names the stream, and the stream names the tenant.
    #[test]
    fn a_retention_loss_on_an_overridden_stream_is_charged_to_that_streams_tenant() {
        let streams = StreamsConfig {
            streams: vec![StreamConfig {
                configured_fields: Default::default(),
                source_name: "app_events".into(),
                source_type: SourceType::Kafka,
                format: vtop_core::types::TelemetryFormat::Raw,
                tenant: "acme".into(),
                s3_source_name: None,
                retention_class: None,
                checksum: None,
            }],
        };
        assert_eq!(
            tenant_for_source(&streams, "default", "app_events"),
            "acme",
            "the topic names the stream and the stream names the tenant — \
             landing this loss on the engine default would report acme's \
             lost records against a tenant that never owned them"
        );
        assert_eq!(
            tenant_for_source(&streams, "default", "unconfigured_topic"),
            "default",
            "a source with no stream override falls back to the engine \
             default, exactly where its batches land"
        );
    }

    #[tokio::test]
    async fn max_concurrency_tuning_narrows_the_upload_width() {
        // The active transport's max_concurrency actually bounds runtime object
        // concurrency (#480), not just the summary: with the default batch
        // ceiling of 8, a tuning of 2 resolves the fixed width to 2, and no
        // tuning leaves it at 8. This pins that resolved_max_concurrency is
        // WIRED into the width, closing the "recorded but not applied" gap.
        // A mock backend does NOT route through the EgressTransport seam, so a
        // stray transport tuning block must not narrow its width — it stays at
        // the batch ceiling of 8. (The s3_native narrowing itself is covered by
        // the pure resolved_upload_ceiling test in vtop-core.) This pins that
        // the engine reads the backend-gated resolved_upload_ceiling.
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "one line\n").unwrap();
        let paths = vec![input.to_string_lossy().into_owned()];

        let mut mock_with_stray_tuning = file_config(
            dir.path().join("w1").to_str().unwrap(),
            "sqlite::memory:",
            paths,
            "mock",
        );
        mock_with_stray_tuning.upload.transports.insert(
            "tcp_tls".into(),
            vtop_core::config::EgressTuning {
                max_concurrency: Some(2),
                ..Default::default()
            },
        );
        let engine = Engine::new(mock_with_stray_tuning, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        assert_eq!(
            engine.upload_width(),
            8,
            "a non-s3_native backend must not be narrowed by a transport tuning block"
        );
    }

    /// Every batch commits off the back of ITS OWN verification, with several
    /// of them admitted to the pipeline at once (#87).
    ///
    /// WHAT THIS DOES NOT PIN, stated because the test's name could be read
    /// as claiming it: this does not prove any work OVERLAPS. Every assertion
    /// below is about final outcomes, so a runtime that processed the five
    /// batches strictly serially would pass it unchanged (review). Proving
    /// overlap needs an instrumented backend that records peak in-flight work
    /// — a barrier or an atomic counter the pipeline increments — which the
    /// mock backend does not offer today.
    ///
    /// What it does pin is the property concurrency was allowed to cost, and
    /// that is worth its own test: with several batches in flight, each must
    /// reach SOURCE_COMMITTED off the back of its own verify, and none may be
    /// left verified-but-uncommitted. A batch in that state is the wedge the
    /// flush loop documents at length: the next cycle rebuilds the same
    /// batch_id, the ledger refuses the duplicate, and
    /// the source stops until a restart runs recovery.
    #[tokio::test]
    async fn concurrent_batches_each_commit_after_their_own_verify() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");

        // One file per source, so the flush loop sees several keys and the
        // concurrent path is the one under test rather than a single batch
        // taking the same code path trivially.
        let mut paths = Vec::new();
        for i in 0..5 {
            let input = dir.path().join(format!("in-{i}.log"));
            let mut f = std::fs::File::create(&input).unwrap();
            for line in 0..3 {
                writeln!(f, "source {i} line {line}").unwrap();
            }
            paths.push(input.to_string_lossy().into_owned());
        }

        let mut cfg = file_config(work.to_str().unwrap(), "sqlite::memory:", paths, "mock");
        // Above one, or the test would prove nothing about concurrency; below
        // the batch count, so the limit is actually exercised as a limit
        // rather than admitting everything at once.
        cfg.batching.max_concurrent_batches = 3;
        cfg.batching.max_batch_age_seconds = 3_600;

        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let flushed = engine.run_source(SourceType::File, true).await.unwrap();

        assert_eq!(
            flushed.len(),
            5,
            "every source must produce its batch: a concurrency limit bounds \
             how many run at once, never how many run"
        );
        for outcome in &flushed {
            assert!(
                outcome.committed,
                "batch {} verified but did not commit — a verified-but-uncommitted \
                 batch wedges its source until recovery runs",
                outcome.batch_id
            );
            assert_eq!(outcome.final_state, BatchState::SourceCommitted);
            assert_eq!(outcome.record_count, 3);
        }

        let ids: std::collections::BTreeSet<_> =
            flushed.iter().map(|o| o.batch_id.clone()).collect();
        assert_eq!(
            ids.len(),
            5,
            "each batch keeps its own identity; a shared batch_id would collide \
             in the ledger the moment two of them committed"
        );
    }

    /// Review on #570: a batch waits for an upload slot (and its first ledger
    /// write) after it leaves the buffer, and that wait can cross an hour. The
    /// partition is the hour the batch was drained in - the instant the caller
    /// passes - not the hour processing reached it.
    #[tokio::test]
    async fn a_batch_is_filed_under_the_hour_it_was_drained_not_processed() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "one\n").unwrap();
        let cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        let engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let source = DiscoveredSource {
            source_type: SourceType::File,
            source_name: "in".into(),
            format: vtop_core::types::TelemetryFormat::Raw,
        };
        let marker = ProgressMarker::File {
            path: input.to_string_lossy().into_owned(),
            inode: None,
            start_byte: 0,
            end_byte: 4,
            file_size: 4,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
        };
        let read = ReadResult {
            records: vec![b"one".to_vec()],
            progress_start: marker.clone(),
            progress_end: marker,
            first_timestamp: None,
            last_timestamp: None,
            verbatim: false,
        };
        let drained = chrono::DateTime::parse_from_rfc3339("2020-01-02T03:59:59.900Z")
            .unwrap()
            .with_timezone(&Utc);
        let step = engine
            .pipeline()
            .process_until_verified(&source, read, None, drained, Utc::now(), None, None)
            .await
            .unwrap();
        let VerifyStep::Verified(verified) = step else {
            panic!("the batch did not verify");
        };
        assert!(
            verified
                .object_uri
                .contains("year=2020/month=01/day=02/hour=03"),
            "filed under the hour processing reached it, not the hour it was \
             drained in (2020-01-02 03:59:59.900): {}",
            verified.object_uri
        );
    }

    /// Review of #895: a window's ledger row is stamped with the instant it
    /// was handed to the pipeline, not the instant its task won an upload
    /// slot. Tasks start in any order, and a restart's cursor lookups sort
    /// rows by `created_at`: two windows of one file, the later one's task
    /// running first, must still be filed in the order they were sealed.
    #[tokio::test]
    async fn a_window_is_filed_when_it_was_queued_not_when_its_task_ran() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "one\ntwo\n").unwrap();
        let cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        let engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let source = DiscoveredSource {
            source_type: SourceType::File,
            source_name: "in".into(),
            format: vtop_core::types::TelemetryFormat::Raw,
        };
        let window = |start: u64, end: u64, line: &[u8]| {
            let marker = |at: u64| ProgressMarker::File {
                path: input.to_string_lossy().into_owned(),
                inode: None,
                start_byte: at,
                end_byte: end,
                file_size: 8,
                mtime: String::new(),
                content_fingerprint: None,
                tail_fingerprint: None,
                ctime: None,
                prefix_digest: None,
            };
            ReadResult {
                records: vec![line.to_vec()],
                progress_start: marker(start),
                progress_end: marker(start),
                first_timestamp: None,
                last_timestamp: None,
                verbatim: false,
            }
        };
        let queued = |at: &str| {
            chrono::DateTime::parse_from_rfc3339(at)
                .unwrap()
                .with_timezone(&Utc)
        };
        let (first_at, second_at) = (
            queued("2026-03-04T05:00:00.000000000Z"),
            queued("2026-03-04T05:00:00.000000100Z"),
        );
        let mut queue = Vec::new();
        for (read, at) in [
            (window(0, 4, b"one"), first_at),
            (window(4, 8, b"two"), second_at),
        ] {
            let row = engine
                .pipeline()
                .record_queued(&source, &read, None, at, at)
                .await
                .unwrap();
            queue.push((read, at, row));
        }
        // The later window's task runs first.
        for (read, at, row) in queue.into_iter().rev() {
            engine
                .pipeline()
                .process_until_verified(&source, read, None, at, at, None, row)
                .await
                .unwrap();
        }
        let mut rows = engine.store.list_batches().await.unwrap();
        rows.sort_by(|a, b| a.created_at.cmp(&b.created_at));
        let order: Vec<_> = rows
            .iter()
            .map(|r| (r.created_at.clone(), r.progress_start.range_token()))
            .collect();
        assert_eq!(rows.len(), 2, "{order:?}");
        // The store keeps a fixed-width spelling of the instant.
        let stamped = |row: &BatchRecord| {
            chrono::DateTime::parse_from_rfc3339(&row.created_at)
                .unwrap()
                .with_timezone(&Utc)
        };
        assert_eq!(stamped(&rows[0]), first_at, "{order:?}");
        assert_eq!(stamped(&rows[1]), second_at, "{order:?}");
        assert!(
            rows[0].progress_start.range_token() != rows[1].progress_start.range_token(),
            "{order:?}"
        );
        assert!(
            start_position(&rows[0].progress_start) < start_position(&rows[1].progress_start),
            "the earlier window is filed first: {order:?}"
        );
    }

    /// A sub-threshold read must be buffered (not flushed) on a non-forced
    /// cycle, then sealed and committed when the cycle forces a flush — proving
    /// `AdaptiveBatcher`/`BatchLimits` is actually driving runtime batching.
    #[tokio::test]
    async fn run_source_holds_subthreshold_data_until_forced() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let input = dir.path().join("in.log");
        {
            let mut f = std::fs::File::create(&input).unwrap();
            writeln!(f, "only-one-line").unwrap();
        }

        let mut cfg = file_config(
            work.to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        // Thresholds high enough that one short line trips none of them during
        // the test (records, bytes, and a long age window).
        cfg.batching.max_records = 10_000;
        cfg.batching.max_bytes = 104_857_600;
        cfg.batching.max_batch_age_seconds = 3_600;

        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();

        // Non-forced cycle: the lone record is buffered, not flushed.
        let held = engine.run_source(SourceType::File, false).await.unwrap();
        assert!(
            held.is_empty(),
            "sub-threshold data must be held, not flushed eagerly"
        );

        // Forced cycle (e.g. process-once / shutdown): the buffer is sealed.
        let flushed = engine.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(flushed.len(), 1, "force flush seals the buffered batch");
        assert_eq!(flushed[0].record_count, 1);
        assert!(
            flushed[0].committed,
            "flushed batch must commit after verify"
        );
    }

    /// A batch is sealed by the time that passed since its first record, not
    /// by the host's clock (#714): a clock set back an hour under a source that
    /// has gone quiet does not keep its last records waiting for an hour, and
    /// one set forward does not cut a batch short.
    ///
    /// The clock set here is the engine's own (`set_seal_clock`), so this fails
    /// if the decision reads that one. It cannot move `Utc::now()`: that the
    /// age is no difference of two of those is held by the types,
    /// `AdaptiveBatcher::should_seal` takes an `Instant` and nothing else.
    #[tokio::test]
    async fn a_batch_is_sealed_at_its_age_whatever_the_hosts_clock_does() {
        for (max_age, step_hours, sealed) in [(1, -1, true), (3_600, 2, false)] {
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("in.log");
            std::fs::write(&input, "the last line for now\n").unwrap();
            let mut cfg = file_config(
                dir.path().join("work").to_str().unwrap(),
                "sqlite::memory:",
                vec![input.to_string_lossy().into_owned()],
                "mock",
            );
            cfg.batching.max_batch_age_seconds = max_age;
            let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            let first = engine.run_source(SourceType::File, false).await.unwrap();
            assert!(first.is_empty(), "sealed at once: {first:?}");
            engine.set_seal_clock(move || Utc::now() + chrono::Duration::hours(step_hours));

            let started = Instant::now();
            let mut committed = 0;
            while committed == 0 && started.elapsed() < Duration::from_secs(4) {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let outcomes = engine.run_source(SourceType::File, false).await.unwrap();
                committed += outcomes.iter().filter(|o| o.committed).count();
            }
            assert_eq!(
                committed > 0,
                sealed,
                "max_batch_age_seconds {max_age}, clock moved by {step_hours} h, after {:?}",
                started.elapsed()
            );
        }
    }

    /// The sample count of `vtop_stage_duration_seconds` for one tenant and
    /// stage, read back from the registry as a scrape would.
    fn stage_samples(tenant: &str, stage: &str) -> u64 {
        let mx = telemetry::init().unwrap();
        mx.registry
            .gather()
            .iter()
            .filter(|f| f.name().ends_with("stage_duration_seconds"))
            .flat_map(|f| f.get_metric().iter())
            .filter(|m| {
                let has = |name: &str, value: &str| {
                    m.get_label()
                        .iter()
                        .any(|l| l.name() == name && l.value() == value)
                };
                has("tenant", tenant) && has("stage", stage)
            })
            .map(|m| m.get_histogram().get_sample_count())
            .sum()
    }

    /// `run` keeps no outcomes, so the per-stage timings of a batch it commits
    /// reach an operator only through the `batch_metrics` line and the
    /// `vtop_stage_duration_seconds` histograms. That line carried the total
    /// and the ledger-write time and none of the stages, so a `run` engine's
    /// stage timings read as absent where `process-once` printed them. The
    /// cycle here is `run`'s own (`force_flush` false, the batch sealed by a
    /// threshold, not by a forced flush), and the line must name every stage
    /// with the value the batch measured.
    #[tokio::test]
    async fn run_cycle_logs_and_exports_the_stage_timings_of_a_committed_batch() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let input = dir.path().join("in.log");
        // Enough incompressible-ish text that compression, the checksum and
        // the verify read each take well over the 1 ms the timings resolve.
        const LINES: usize = 2_000;
        {
            let mut f = std::fs::File::create(&input).unwrap();
            let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
            for _ in 0..LINES {
                let mut line = String::with_capacity(4_096);
                while line.len() < 4_095 {
                    x = x
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    line.push_str(&format!("{x:016x}"));
                }
                writeln!(f, "{line}").unwrap();
            }
        }
        let mut cfg = file_config(
            work.to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.engine.tenant = "stage-timings-run".into();
        cfg.batching.max_records = LINES;
        cfg.batching.max_bytes = 104_857_600;
        cfg.batching.max_batch_age_seconds = 3_600;

        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let stages = [
            "compress",
            "checksum",
            "object_upload",
            "manifest_upload",
            "verify",
            "commit",
            "state_write",
        ];
        let before: Vec<u64> = stages
            .iter()
            .map(|s| stage_samples("stage-timings-run", s))
            .collect();

        let (logs, _guard) = CapturedLogs::start_at(tracing::Level::INFO);
        let outcomes = run_until_settled(&mut engine, SourceType::File).await;
        assert_eq!(outcomes.len(), 1, "the threshold sealed one batch");
        let outcome = &outcomes[0];
        assert!(outcome.committed, "the batch committed");
        let m = outcome
            .metrics
            .as_ref()
            .expect("a committed batch has metrics");

        let line = logs.line("batch_metrics");
        let field = |name: &str| -> u64 {
            let key = format!("{name}=");
            let at = line
                .find(&key)
                .unwrap_or_else(|| panic!("batch_metrics names no {name}: {line}"));
            line[at + key.len()..]
                .chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse()
                .unwrap_or_else(|_| panic!("{name} is not a number: {line}"))
        };
        let measured = [
            ("compress_ms", m.compress_ms),
            ("checksum_ms", m.checksum_ms),
            ("object_upload_ms", m.object_upload_ms),
            ("manifest_upload_ms", m.manifest_upload_ms),
            ("verify_ms", m.verify_ms),
            ("commit_ms", m.commit_ms),
            ("state_write_ms", m.state_write_ms),
            ("total_ms", m.total_ms),
        ];
        for (name, ms) in measured {
            assert_eq!(
                field(name),
                ms,
                "batch_metrics reports {name} as the batch measured it: {line}"
            );
        }
        for (name, ms) in [
            ("compress_ms", m.compress_ms),
            ("checksum_ms", m.checksum_ms),
            ("verify_ms", m.verify_ms),
            ("total_ms", m.total_ms),
        ] {
            assert!(
                ms > 0,
                "{name} is 0 although the stage ran over {LINES} lines of 4 KiB: {line}"
            );
        }

        for (stage, before) in stages.iter().zip(before) {
            assert_eq!(
                stage_samples("stage-timings-run", stage),
                before + 1,
                "one vtop_stage_duration_seconds sample for stage {stage} per committed batch"
            );
        }
    }

    /// #102: a throttle is counted apart from other upload failures, and the
    /// batch fails without committing exactly as any failed upload does — the
    /// classification changes what an operator sees, not what the engine
    /// does with the batch.
    /// The throttle counter is process-wide, so tests that throttle the mock
    /// and read deltas of it run one at a time.
    static THROTTLE_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// A counter whose first sample is already the loss shows no increase
    /// (#454, review): building the engine primes both per-source counters at
    /// zero for every tenant/source pair it can charge, read back here through
    /// the registry as a scrape would.
    #[tokio::test]
    async fn source_counters_are_primed_at_zero_before_the_first_read() {
        let mx = telemetry::init().unwrap();
        fn primed(family: &str, tenant: &str) -> Option<u64> {
            let mx = telemetry::init().unwrap();
            mx.registry
                .gather()
                .iter()
                .filter(|f| f.name().ends_with(family))
                .flat_map(|f| f.get_metric().iter())
                .find(|m| {
                    let labels = m.get_label();
                    labels
                        .iter()
                        .any(|l| l.name() == "tenant" && l.value() == tenant)
                        && labels
                            .iter()
                            .any(|l| l.name() == "source_type" && l.value() == "file")
                })
                .map(|m| m.get_counter().get_value() as u64)
        }
        let _ = mx;
        assert!(
            primed("retention_lost_records_total", "primed-default").is_none(),
            "nothing is charged before an engine exists"
        );

        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let input = dir.path().join("in.log");
        std::fs::write(&input, "a line\n").unwrap();
        let mut cfg = file_config(
            work.to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.engine.tenant = "primed-default".into();
        let streams = StreamsConfig { streams: vec![] };
        let _engine = Engine::new(cfg, streams).await.unwrap();

        assert_eq!(
            primed("retention_lost_records_total", "primed-default"),
            Some(0),
            "the default tenant's loss counter exists at zero before any read"
        );
        assert_eq!(
            primed("source_read_errors_total", "primed-default"),
            Some(0),
            "and so does its read-error counter"
        );
    }

    #[tokio::test]
    async fn a_throttled_upload_is_counted_apart_and_the_batch_is_not_committed() {
        let _serial = THROTTLE_TESTS.lock().await;
        // Read back through the registry, as a scrape would: the family
        // name is the exported one and the stage is the label.
        fn throttled_so_far(stage: &str) -> u64 {
            let mx = telemetry::init().unwrap();
            mx.registry
                .gather()
                .iter()
                .filter(|family| family.name().ends_with("upload_throttled_total"))
                .flat_map(|family| family.get_metric().iter())
                .filter(|metric| {
                    metric
                        .get_label()
                        .iter()
                        .any(|label| label.name() == "stage" && label.value() == stage)
                })
                .map(|metric| metric.get_counter().get_value() as u64)
                .sum()
        }

        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let input = dir.path().join("in.log");
        std::fs::write(&input, "a line\n").unwrap();
        let mut cfg = file_config(
            work.to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let mock = Arc::new(vtop_upload::MockBackend::new().with_throttled_puts(1));
        engine.backend = mock.clone();

        let object_before = throttled_so_far("object_upload");
        let manifest_before = throttled_so_far("manifest_upload");
        let outcomes = engine.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(
            outcomes[0].final_state,
            BatchState::Failed,
            "a throttled put fails the batch the way any failed put does"
        );
        assert!(
            !outcomes[0].committed,
            "nothing verified, nothing committed"
        );
        assert_eq!(
            throttled_so_far("object_upload") - object_before,
            1,
            "the throttle is counted apart, on the stage that saw it"
        );
        assert_eq!(
            throttled_so_far("manifest_upload") - manifest_before,
            0,
            "the manifest was never attempted"
        );

        // The manifest stage has its own accounting, so it needs its own
        // throttle (review): the object put lands, the manifest put is
        // refused, and only `manifest_upload` moves. Same test function on
        // purpose — the registry is process-wide, and two tests reading
        // deltas of the same counter in parallel would race each other.
        let input = dir.path().join("in-manifest.log");
        std::fs::write(&input, "another line\n").unwrap();
        let mut cfg = file_config(
            dir.path().join("work-manifest").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
        let object_before = throttled_so_far("object_upload");
        let manifest_before = throttled_so_far("manifest_upload");
        let outcomes = engine.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].final_state, BatchState::Failed);
        assert!(!outcomes[0].committed);
        assert_eq!(
            throttled_so_far("object_upload") - object_before,
            0,
            "the object put landed"
        );
        assert_eq!(
            throttled_so_far("manifest_upload") - manifest_before,
            1,
            "the manifest stage counts its own throttle"
        );
    }

    /// The width controller alone (#102): halves on a throttle, never below
    /// the floor; grows by one on a clean cycle, never above the ceiling;
    /// and recovers all the way back once the store goes quiet.
    #[test]
    fn a_store_request_is_an_attempt_and_a_throttled_one_is_a_throttle() {
        let attempts = AtomicU64::new(0);
        let throttles = AtomicU64::new(0);
        let labels = ["t", "file", "csv"];
        assert!(note_store_request(Ok(()), "ensure_bucket", labels, &attempts, &throttles).is_ok());
        assert!(note_store_request::<()>(
            Err(VtopError::UploadThrottled("slow down".into())),
            "bucket_versioning",
            labels,
            &attempts,
            &throttles
        )
        .is_err());
        assert!(note_store_request::<()>(
            Err(VtopError::Config("not a throttle".into())),
            "manifest_readback",
            labels,
            &attempts,
            &throttles
        )
        .is_err());
        assert_eq!(
            attempts.load(Ordering::Relaxed),
            3,
            "every request is an attempt"
        );
        assert_eq!(
            throttles.load(Ordering::Relaxed),
            1,
            "only the throttled one is a throttle"
        );
    }

    #[test]
    fn the_width_controller_halves_on_throttle_and_climbs_back_to_the_ceiling() {
        let mut width = WidthController::new(8, 1);
        assert_eq!(width.width(), 8, "starts at the ceiling");
        assert_eq!(width.observe_cycle(true), 4);
        assert_eq!(width.observe_cycle(true), 2);
        assert_eq!(width.observe_cycle(true), 1);
        assert_eq!(width.observe_cycle(true), 1, "the floor holds");
        let climb: Vec<usize> = (0..9).map(|_| width.observe_cycle(false)).collect();
        assert_eq!(
            climb,
            vec![2, 3, 4, 5, 6, 7, 8, 8, 8],
            "one per clean cycle, then the ceiling"
        );
        // A ceiling at the top of the type (review): climbing must saturate.
        let mut unbounded = WidthController::new(usize::MAX, 1);
        assert_eq!(unbounded.observe_cycle(false), usize::MAX);

        let mut floored = WidthController::new(8, 3);
        assert_eq!(floored.observe_cycle(true), 4);
        assert_eq!(floored.observe_cycle(true), 3, "a floor of three");
        assert_eq!(
            WidthController::new(0, 0).width(),
            1,
            "a ceiling of zero is one"
        );
        assert_eq!(
            WidthController::new(2, 9).width(),
            2,
            "a floor above the ceiling is the ceiling"
        );
    }

    #[tokio::test]
    async fn an_engine_configured_without_either_ceiling_builds_todays_controller() {
        // The default is unset (#481), asserted on the constructed engine
        // rather than on the parts: the controller it holds is the one
        // `WidthController::new` built before the operator ceiling existed,
        // and the fixed width is the resolved batch ceiling. (That no shaper is
        // in the upload path is pinned beside the shaper, in vtop-upload.)
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "one line\n").unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_concurrent_batches = 12;
        cfg.batching.adaptive_width.min_width = 3;
        assert_eq!(cfg.upload.max_concurrency_ceiling, None);
        assert_eq!(cfg.upload.max_egress_bytes_per_second, None);
        let engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        assert_eq!(
            engine.width,
            WidthController::new(12, 3),
            "no operator ceiling must mean no clamp on the controller"
        );
        assert_eq!(engine.upload_width(), 12);
    }

    #[test]
    fn the_operator_ceiling_clamps_the_controllers_ceiling_and_its_floor() {
        // No operator ceiling is exactly today's controller (#481).
        assert_eq!(
            WidthController::under_operator_ceiling(8, 3, None),
            WidthController::new(8, 3),
            "an unset ceiling must construct the controller it always did"
        );
        // A ceiling below the configured one wins, and climbing stops there.
        let mut width = WidthController::under_operator_ceiling(8, 1, Some(5));
        assert_eq!(
            width.width(),
            5,
            "the width starts at the OPERATOR's ceiling"
        );
        assert_eq!(width.observe_cycle(true), 2);
        let climb: Vec<usize> = (0..5).map(|_| width.observe_cycle(false)).collect();
        assert_eq!(
            climb,
            vec![3, 4, 5, 5, 5],
            "clean cycles climb to the operator ceiling, never past it"
        );
        // The floor cannot defeat it: a floor of 6 under a ceiling of 4 is 4,
        // so even a store that throttles every cycle leaves the width at 4.
        let mut floored = WidthController::under_operator_ceiling(8, 6, Some(4));
        assert_eq!(floored.observe_cycle(true), 4);
        assert_eq!(
            floored.observe_cycle(false),
            4,
            "a floor above the operator ceiling must not hold the width above it"
        );
        // An operator ceiling ABOVE the configured one changes nothing: it is
        // a maximum, not a target.
        assert_eq!(
            WidthController::under_operator_ceiling(8, 1, Some(32)),
            WidthController::new(8, 1)
        );
    }

    /// The controller in the engine (#102): a throttled cycle halves the
    /// next cycle's width, clean cycles climb it back to the ceiling, and
    /// with the knob off the width is the ceiling whatever the store said.
    #[tokio::test]
    async fn the_engine_backs_its_upload_width_off_a_throttle_and_recovers() {
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap();
        let mut cfg = file_config(
            work.to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.batching.max_concurrent_batches = 4;
        cfg.batching.adaptive_width.enabled = true;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let mock = Arc::new(vtop_upload::MockBackend::new().with_throttled_puts(1));
        engine.backend = mock.clone();
        assert_eq!(
            engine.upload_width(),
            4,
            "the ceiling, until the store says otherwise"
        );

        let append = |n: u32| {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&input)
                .unwrap();
            writeln!(file, "line {n}").unwrap();
        };
        // Cycle 1: the one throttled put — the width halves for the next.
        let outcomes = engine.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(outcomes[0].final_state, BatchState::Failed);
        assert_eq!(engine.upload_width(), 2, "halved after a throttled cycle");
        // The failed range is handed back to the source (#552), so the next
        // cycle is NOT idle: it re-reads line 1, reaches the store, and its
        // clean verdict walks the width back up. This used to assert an idle
        // cycle here — "nothing to flush" — which was the bug: line 1 had
        // been read, failed, and would never be read again.
        let retry = engine.run_source(SourceType::File, true).await.unwrap();
        assert!(
            retry[0].committed,
            "the failed range is re-read and now commits"
        );
        assert_eq!(engine.upload_width(), 3, "a clean retry climbs one");
        // A genuinely idle cycle probes nothing and moves nothing (review).
        let idle = engine.run_source(SourceType::File, true).await.unwrap();
        assert!(idle.is_empty(), "nothing to flush");
        assert_eq!(
            engine.upload_width(),
            3,
            "idle polling must not walk the width back up"
        );
        // Clean cycles climb back one at a time, and stop at the ceiling.
        for (n, want) in [(2, 4), (3, 4), (4, 4)] {
            append(n);
            let outcomes = engine.run_source(SourceType::File, true).await.unwrap();
            assert!(outcomes[0].committed, "a clean cycle commits");
            assert_eq!(engine.upload_width(), want, "after clean cycle {n}");
        }

        // The knob off: the ceiling, whatever the store said.
        let mut cfg = file_config(
            dir.path().join("work-fixed").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.batching.max_concurrent_batches = 4;
        let mut fixed = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        fixed.backend = Arc::new(vtop_upload::MockBackend::new().with_throttled_puts(1));
        let _ = fixed.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(
            fixed.upload_width(),
            4,
            "with the knob off the width is the configured one"
        );
    }

    /// #552: a batch that fails must hand its range back to the source. The
    /// adapters advance their read position when they READ, so without the
    /// rewind the next cycle read on from the end of the failed range and the
    /// first later batch to verify committed past it: the failed bytes were
    /// never archived, and no restart repaired that because the file adapter
    /// clamps a replay to the committed point.
    #[tokio::test]
    async fn a_failed_range_is_read_again_and_a_later_range_cannot_commit_past_it() {
        // A throttled put moves a process-wide counter that another test reads
        // as a delta, so the throttle tests take turns.
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        // The store refuses exactly one put, then recovers.
        engine.backend = Arc::new(vtop_upload::MockBackend::new().with_throttled_puts(1));

        let first = engine.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(first[0].final_state, BatchState::Failed);

        // The file keeps growing while the store is unhappy.
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&input)
                .unwrap();
            writeln!(f, "line 2").unwrap();
        }
        let second = engine.run_source(SourceType::File, true).await.unwrap();
        assert!(
            !second.is_empty() && second.iter().all(|o| o.committed),
            "the retry commits: {second:?}"
        );

        // The failed range [0, 7) was handed back, not skipped, and rebuilt
        // as first cut (#626): line 1 alone, then line 2 as the next window.
        // Both lines are archived, the ranges tile to the end of the file.
        use std::os::unix::fs::MetadataExt;
        let len = std::fs::metadata(&input).unwrap().len();
        let inode = std::fs::metadata(&input).unwrap().ino();
        assert_eq!(
            committed_file_ranges(&engine).await,
            vec![(Some(inode), 0, 7, Some(1)), (Some(inode), 7, len, Some(1))],
            "the failed range is archived as first cut, and nothing is skipped"
        );
    }

    /// A mock store whose object puts can be held at a gate, and refused
    /// once, by a piece of the object key (a range token such as `b0-14`):
    /// several batches of one file are then in flight at once, and settle in
    /// the order a test chooses.
    struct GatedObjects {
        inner: Arc<vtop_upload::MockBackend>,
        gates: std::sync::Mutex<Vec<(String, Arc<tokio::sync::Semaphore>)>>,
        /// The same, for manifest puts (by a piece of the manifest key, which
        /// carries the batch id and so the range token): a batch is then
        /// held at OBJECT_UPLOADED, its object stored and its row naming it.
        manifest_gates: std::sync::Mutex<Vec<(String, Arc<tokio::sync::Semaphore>)>>,
        refused: std::sync::Mutex<Vec<String>>,
        /// Read-backs to fail, by a piece of the object key: each entry
        /// fails that many more verifications of a data object whose key
        /// contains it, the way a faulty gateway's altered body fails the
        /// checksum the store sent with it (the `verification-failed` DR
        /// drill, readback leg).
        bad_reads: std::sync::Mutex<Vec<(String, usize)>>,
        /// How long a read-back that fails takes to answer.
        bad_read_delay: std::sync::Mutex<Duration>,
    }

    impl GatedObjects {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: Arc::new(vtop_upload::MockBackend::new()),
                gates: std::sync::Mutex::new(Vec::new()),
                manifest_gates: std::sync::Mutex::new(Vec::new()),
                refused: std::sync::Mutex::new(Vec::new()),
                bad_reads: std::sync::Mutex::new(Vec::new()),
                bad_read_delay: std::sync::Mutex::new(Duration::ZERO),
            })
        }

        /// Fail the next `n` verifications of a data object whose key
        /// contains `part`, whatever the object holds.
        fn fail_reads(&self, part: &str, n: usize) {
            self.bad_reads.lock().unwrap().push((part.to_owned(), n));
        }

        /// Whether this verification of `uri` is one to fail.
        fn read_fails(&self, uri: &str) -> bool {
            if uri.ends_with(".manifest.json") || uri.ends_with(".receipt.json") {
                return false;
            }
            let mut bad = self.bad_reads.lock().unwrap();
            match bad
                .iter_mut()
                .find(|(part, left)| *left > 0 && uri.contains(part.as_str()))
            {
                Some((_, left)) => {
                    *left -= 1;
                    true
                }
                None => false,
            }
        }

        /// Hold every manifest put whose key contains `part` until the gate
        /// returned is opened.
        fn gate_manifest(&self, part: &str) -> Arc<tokio::sync::Semaphore> {
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            self.manifest_gates
                .lock()
                .unwrap()
                .push((part.to_owned(), Arc::clone(&gate)));
            gate
        }

        /// The data objects the store holds (not manifests or receipts).
        fn data_objects(&self) -> Vec<String> {
            self.inner
                .object_uris()
                .into_iter()
                .filter(|uri| !uri.ends_with(".manifest.json") && !uri.ends_with(".receipt.json"))
                .collect()
        }

        /// Hold every object put whose key contains `part` until the gate
        /// returned is opened (`add_permits`).
        fn gate(&self, part: &str) -> Arc<tokio::sync::Semaphore> {
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            self.gates
                .lock()
                .unwrap()
                .push((part.to_owned(), Arc::clone(&gate)));
            gate
        }

        /// Refuse the next object put whose key contains `part`.
        fn refuse_once(&self, part: &str) {
            self.refused.lock().unwrap().push(part.to_owned());
        }
    }

    #[async_trait::async_trait]
    impl UploadBackend for GatedObjects {
        async fn put_object(
            &self,
            local_path: &std::path::Path,
            object_uri: &str,
            checksum: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::StoredObject, VtopError> {
            let gate = self
                .gates
                .lock()
                .unwrap()
                .iter()
                .find(|(part, _)| object_uri.contains(part.as_str()))
                .map(|(_, gate)| Arc::clone(gate));
            if let Some(gate) = gate {
                drop(gate.acquire().await.unwrap());
            }
            let refuse = {
                let mut refused = self.refused.lock().unwrap();
                match refused.iter().position(|p| object_uri.contains(p.as_str())) {
                    Some(i) => {
                        refused.remove(i);
                        true
                    }
                    None => false,
                }
            };
            if refuse {
                return Err(VtopError::Upload(format!(
                    "test: put of {object_uri} refused"
                )));
            }
            self.inner
                .put_object(local_path, object_uri, checksum)
                .await
        }
        async fn put_manifest(
            &self,
            local_path: &std::path::Path,
            manifest_uri: &str,
            checksum: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::StoredManifest, VtopError> {
            let gate = self
                .manifest_gates
                .lock()
                .unwrap()
                .iter()
                .find(|(part, _)| manifest_uri.contains(part.as_str()))
                .map(|(_, gate)| Arc::clone(gate));
            if let Some(gate) = gate {
                drop(gate.acquire().await.unwrap());
            }
            self.inner
                .put_manifest(local_path, manifest_uri, checksum)
                .await
        }
        // The pinned reads recovery's re-check of a VERIFIED row makes: the
        // mock pins a manifest version, and the defaults fail closed.
        async fn get_manifest_pinned(
            &self,
            uri: &str,
            version_id: &str,
            max_bytes: usize,
        ) -> Result<Vec<u8>, VtopError> {
            self.inner
                .get_manifest_pinned(uri, version_id, max_bytes)
                .await
        }
        async fn get_object_pinned(
            &self,
            uri: &str,
            version_id: &str,
            max_bytes: usize,
        ) -> Result<Vec<u8>, VtopError> {
            self.inner
                .get_object_pinned(uri, version_id, max_bytes)
                .await
        }
        async fn head_object(&self, uri: &str) -> Result<vtop_upload::ObjectHead, VtopError> {
            self.inner.head_object(uri).await
        }
        async fn get_object(&self, uri: &str) -> Result<Vec<u8>, VtopError> {
            self.inner.get_object(uri).await
        }
        async fn get_object_bounded(&self, uri: &str, max: usize) -> Result<Vec<u8>, VtopError> {
            self.inner.get_object_bounded(uri, max).await
        }
        async fn verify_object(
            &self,
            uri: &str,
            size: u64,
            expected: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::VerificationResult, VtopError> {
            if self.read_fails(uri) {
                let delay = *self.bad_read_delay.lock().unwrap();
                tokio::time::sleep(delay).await;
                return Ok(vtop_upload::VerificationResult::failed(
                    "stored content failed the checksum the store sent with it while it was \
                     read back: io error: streaming error (test)",
                ));
            }
            self.inner.verify_object(uri, size, expected).await
        }
        async fn delete_object(&self, uri: &str) -> Result<(), VtopError> {
            self.inner.delete_object(uri).await
        }
        fn backend_name(&self) -> &'static str {
            "gated"
        }
        fn supports_checksum_verification(&self) -> bool {
            true
        }
        fn supports_multipart(&self) -> bool {
            false
        }
        fn reports_absent_objects(&self) -> bool {
            true
        }
    }

    /// A file of `lines` lines of seven bytes ("line N\n", N < 10), read two
    /// lines per batch, by an engine on a [`GatedObjects`] store.
    async fn pipelined_file_engine(
        dir: &std::path::Path,
        lines: usize,
    ) -> (Engine, Arc<GatedObjects>, std::path::PathBuf) {
        let input = dir.join("in.log");
        let body: String = (1..=lines).map(|n| format!("line {n}\n")).collect();
        std::fs::write(&input, body).unwrap();
        let mut cfg = file_config(
            dir.join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_records = 2;
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.batching.idle_poll_interval_ms = 20;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let store = GatedObjects::new();
        engine.backend = store.clone();
        (engine, store, input)
    }

    /// Unforced passes until every batch they sealed has settled: a pass
    /// returns what settled in it, and a batch sealed by one settles in a
    /// later one once its task is done. Errors are passed over, as the run
    /// loop does.
    async fn run_until_settled(engine: &mut Engine, source_type: SourceType) -> Vec<BatchOutcome> {
        let mut outcomes = Vec::new();
        for _ in 0..500 {
            if let Ok(mut settled) = engine.run_source(source_type.clone(), false).await {
                outcomes.append(&mut settled);
            }
            if engine.inflight.values().all(VecDeque::is_empty) {
                return outcomes;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        panic!("batches still in flight after 500 passes: {outcomes:?}");
    }

    /// Review of #895: batches whose records carry no payload (Kafka
    /// tombstones, empty values) add nothing to the in-flight bytes, so behind
    /// a stalled upload the byte budget alone would let the whole backlog
    /// queue up. The count bound stops reading at twice the width.
    #[tokio::test]
    async fn sealed_batches_stop_reading_at_twice_the_width_whatever_their_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, store, _input) = pipelined_file_engine(dir.path(), 9).await;
        engine.config.batching.max_concurrent_batches = 2;
        engine.config.batching.max_records = 1;
        // Every object put waits: nothing settles while the passes run.
        let gate = store.gate("");
        // A full queue makes the next pass wait for a batch to finish, which
        // never happens here: stop at the bound rather than wait.
        for _ in 0..8 {
            if engine.inflight_is_full(&SourceType::File) {
                break;
            }
            engine.run_source(SourceType::File, false).await.unwrap();
        }
        let queued = engine
            .inflight
            .get(&SourceType::File)
            .map_or(0, VecDeque::len);
        assert_eq!(
            queued, 4,
            "sealed batches kept queueing behind a stalled upload: {queued} with a width of 2"
        );
        gate.add_permits(1_000);
        engine.run_source(SourceType::File, true).await.unwrap();
        for _ in 0..20 {
            let _ = engine.run_source(SourceType::File, true).await;
        }
        let len = std::fs::metadata(dir.path().join("in.log")).unwrap().len() as i128;
        assert_committed_without_a_gap("after the stall", &engine, len).await;
    }

    /// `cfg`, whose file source's paths are read by the source `of` instead.
    fn reading(of: &SourceType, mut cfg: VtopConfig) -> VtopConfig {
        if *of == SourceType::SyslogSpool {
            let paths = cfg.sources.file.take().unwrap().paths;
            cfg.sources.syslog_spool = Some(vtop_core::config::SyslogSpoolConfig {
                enabled: true,
                paths,
            });
        }
        cfg
    }

    /// The tests of the bounded read pass (#736), each over files and over
    /// syslog spools.
    macro_rules! over_files_and_spools {
        ($($name:ident),* $(,)?) => {
            mod over_files {
                $(#[tokio::test]
                async fn $name() {
                    super::$name(super::SourceType::File).await;
                })*
            }
            mod over_spools {
                $(#[tokio::test]
                async fn $name() {
                    super::$name(super::SourceType::SyslogSpool).await;
                })*
            }
        };
    }
    over_files_and_spools!(
        a_pass_holds_at_most_its_bound_of_files_and_later_passes_archive_the_rest,
        fresh_engines_on_one_ledger_each_archive_a_full_bound_of_new_files,
        a_buffered_file_is_read_on_whatever_the_room_left,
        a_pass_that_left_files_unread_seals_what_it_read_without_waiting_for_its_age,
        files_that_never_return_records_do_not_keep_new_files_out,
        a_backlog_seals_only_the_files_its_pass_took_in,
        a_stop_mid_backlog_archives_every_file_once_after_the_restart,
        one_process_once_takes_in_a_backlog_of_several_passes,
        a_source_that_cannot_be_read_is_named_once_a_minute_through_a_backlog,
        many_sources_that_cannot_be_read_are_named_up_to_a_limit,
        a_source_that_was_read_is_named_at_once_when_it_fails_again,
        a_batch_that_fails_does_not_keep_the_files_of_later_passes_out,
        with_the_store_down_every_file_is_tried_once_and_no_records_are_kept,
        a_run_reads_the_files_its_first_pass_left_as_they_are_then_and_no_others,
        a_run_that_ends_in_an_error_still_says_what_it_archived,
        a_commit_that_lands_after_a_later_pass_is_reported_as_committed,
        a_run_whose_passes_take_nothing_in_ends_and_says_what_is_left,
        a_pass_holds_at_most_its_budget_of_bytes,
    );

    /// #736, in bytes: a backlog of files larger than `max_bytes`, so that
    /// every read is a full batch. What a pass takes in, with what is
    /// buffered and on the wire, stays within the in-flight budget, and the
    /// runs after it archive the rest.
    async fn a_pass_holds_at_most_its_budget_of_bytes(of: SourceType) {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, store, src) = backlog_engine(&of, dir.path(), 0, |cfg| {
            cfg.batching.max_bytes = 1_000;
            cfg.batching.max_concurrent_batches = 3;
        })
        .await;
        engine.file_sources_per_pass = 1_000;
        for n in 0..12 {
            let line = format!("{n:099}\n");
            std::fs::write(src.join(format!("f{n:02}.log")), line.repeat(20)).unwrap();
        }
        let gate = store.gate("");
        engine.run_source(of.clone(), false).await.unwrap();
        let buffered: usize = engine
            .pending
            .values()
            .map(|buf| buf.batcher.byte_len())
            .sum();
        let held = engine.inflight_bytes(&of) + buffered;
        assert!(
            (1..=3_000).contains(&held),
            "one pass over 24,000 bytes held {held}, with a budget of 3 batches of 1,000"
        );
        gate.add_permits(1_000);
        // A run reads each file once, up to `max_bytes`.
        for _ in 0..2 {
            engine.process_once(of.clone()).await.unwrap();
        }
        let mut twice = [names(0..12), names(0..12)].concat();
        twice.sort_unstable();
        assert_eq!(committed_names(&engine).await, twice, "two batches a file");
    }

    /// #736: one pass read every file with new data and sealed each into a
    /// batch with a task of its own, whatever was already in flight: the
    /// in-flight bound is checked only before a pass. A backlog of many small
    /// files was then held in memory all at once, and a million 4 KiB files
    /// were killed for memory on a 16 GiB host before any committed. A pass
    /// now holds at most `file_sources_per_pass` files, buffered and in
    /// flight together, and later passes archive the rest.
    async fn a_pass_holds_at_most_its_bound_of_files_and_later_passes_archive_the_rest(
        of: SourceType,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir(&src).unwrap();
        for n in 0..12 {
            std::fs::write(src.join(format!("f{n:02}.log")), format!("line {n}\n")).unwrap();
        }
        let cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![src.join("*.log").to_string_lossy().into_owned()],
            "mock",
        );
        let mut cfg = reading(&of, cfg);
        // Each file's one line seals its own batch at once.
        cfg.batching.max_records = 1;
        cfg.batching.max_batch_age_seconds = 3_600;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let store = GatedObjects::new();
        engine.backend = store.clone();
        engine.file_sources_per_pass = 4;
        // Every object put waits: nothing settles while the pass runs, and
        // the width (8) leaves the in-flight bound (16 batches) out of it.
        let gate = store.gate("");
        engine.run_source(of.clone(), false).await.unwrap();
        let in_flight = engine.inflight.get(&of).map_or(0, VecDeque::len);
        let buffered = engine.pending.values().filter(|b| !b.is_empty()).count();
        assert_eq!(
            in_flight + buffered,
            4,
            "one pass over 12 new files held {in_flight} in flight and {buffered} buffered, with a \
             bound of 4"
        );
        gate.add_permits(1_000);
        for _ in 0..20 {
            let _ = engine.run_source(of.clone(), true).await;
        }
        let committed: std::collections::BTreeSet<String> = engine
            .store
            .list_batches()
            .await
            .unwrap()
            .into_iter()
            .filter(|b| b.state == BatchState::SourceCommitted)
            .map(|b| b.source_name)
            .collect();
        assert_eq!(
            committed.len(),
            12,
            "later passes must archive every file the bound left: committed {committed:?}"
        );
    }

    /// Review of #1046: a restart builds a fresh engine, whose recovery
    /// seeds each archived file's cursor without an mtime, so the file is
    /// read once to check it is the same file. Those reads counted against
    /// the bound, and the resume point does not outlive the process, so each
    /// first pass spent the bound on the files the last ones archived. A read
    /// of a file whose length is where its cursor reads can return nothing and
    /// is no longer counted: each first pass archives a full bound of new files.
    async fn fresh_engines_on_one_ledger_each_archive_a_full_bound_of_new_files(of: SourceType) {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir(&src).unwrap();
        for n in 0..12 {
            std::fs::write(src.join(format!("f{n:02}.log")), format!("line {n}\n")).unwrap();
        }
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        for run in 1..=3 {
            let cfg = file_config(
                dir.path().join(format!("work-{run}")).to_str().unwrap(),
                &url,
                vec![src.join("*.log").to_string_lossy().into_owned()],
                "mock",
            );
            let cfg = reading(&of, cfg);
            let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            engine.file_sources_per_pass = 4;
            engine.recover().await.unwrap();
            engine.run_source(of.clone(), true).await.unwrap();
            let committed: std::collections::BTreeSet<String> = engine
                .store
                .list_batches()
                .await
                .unwrap()
                .into_iter()
                .filter(|b| b.state == BatchState::SourceCommitted)
                .map(|b| b.source_name)
                .collect();
            assert_eq!(
                committed.len(),
                4 * run,
                "the first pass of engine {run} with a bound of 4 over 12 files: committed \
                 {committed:?}"
            );
        }
    }

    /// Review of #1046: the files whose buffers are counted in the room were
    /// also counted again when read, so with the room used up a pass read
    /// one file, and buffers that were filling up stopped. Reads that go on
    /// filling a buffer are not new admissions: they take no file of the
    /// bound, only bytes.
    async fn a_buffered_file_is_read_on_whatever_the_room_left(of: SourceType) {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir(&src).unwrap();
        let paths: Vec<std::path::PathBuf> =
            (0..4).map(|n| src.join(format!("f{n:02}.log"))).collect();
        for path in &paths {
            std::fs::write(path, "first\n").unwrap();
        }
        let cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![src.join("*.log").to_string_lossy().into_owned()],
            "mock",
        );
        let mut cfg = reading(&of, cfg);
        // No threshold trips: the buffers wait for an age an hour away.
        cfg.batching.max_batch_age_seconds = 3_600;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.file_sources_per_pass = 4;
        engine.run_source(of.clone(), false).await.unwrap();
        for path in &paths {
            let mut f = std::fs::OpenOptions::new().append(true).open(path).unwrap();
            writeln!(f, "second").unwrap();
        }
        // The four buffers fill the room: only continuing reads are left.
        engine.run_source(of.clone(), false).await.unwrap();
        let mut held: Vec<usize> = engine
            .pending
            .values()
            .filter(|b| !b.is_empty())
            .map(|b| b.batcher.len())
            .collect();
        held.sort_unstable();
        assert_eq!(
            held,
            vec![2, 2, 2, 2],
            "each buffered file read on into its buffer (records per buffer)"
        );
        assert_eq!(
            engine.inflight.get(&of).map_or(0, VecDeque::len),
            0,
            "nothing sealed early: no file was left unread"
        );
    }

    /// #736: a pass that left files unread for its bound seals what it read
    /// at once. Held for its age instead, it would hold the room the files it
    /// left are waiting for, and a backlog would be archived one bound per
    /// `max_batch_age_seconds`. A pass that read every file leaves its
    /// buffers to the age, as before.
    async fn a_pass_that_left_files_unread_seals_what_it_read_without_waiting_for_its_age(
        of: SourceType,
    ) {
        for (bound, in_flight_after, buffered_after) in [(4, 4, 0), (100, 0, 12)] {
            let dir = tempfile::tempdir().unwrap();
            let src = dir.path().join("src");
            std::fs::create_dir(&src).unwrap();
            for n in 0..12 {
                std::fs::write(src.join(format!("f{n:02}.log")), format!("line {n}\n")).unwrap();
            }
            let cfg = file_config(
                dir.path().join("work").to_str().unwrap(),
                "sqlite::memory:",
                vec![src.join("*.log").to_string_lossy().into_owned()],
                "mock",
            );
            let mut cfg = reading(&of, cfg);
            // No threshold trips: only the age would seal, an hour away.
            cfg.batching.max_batch_age_seconds = 3_600;
            let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            let store = GatedObjects::new();
            engine.backend = store.clone();
            engine.file_sources_per_pass = bound;
            let _gate = store.gate("");
            engine.run_source(of.clone(), false).await.unwrap();
            let in_flight = engine.inflight.get(&of).map_or(0, VecDeque::len);
            let buffered = engine.pending.values().filter(|b| !b.is_empty()).count();
            assert_eq!(
                (in_flight, buffered),
                (in_flight_after, buffered_after),
                "a pass over 12 new files with a bound of {bound}: (in flight, buffered)"
            );
        }
    }

    /// The source names committed so far, in the ledger of `engine`.
    async fn committed_sources(engine: &Engine) -> std::collections::BTreeSet<String> {
        engine
            .store
            .list_batches()
            .await
            .unwrap()
            .into_iter()
            .filter(|b| b.state == BatchState::SourceCommitted)
            .map(|b| b.source_name)
            .collect()
    }

    /// Review of #1046 (B1): a read took its slot before it was made, and
    /// files that are read on every pass but never return records kept it: a
    /// file whose last line has no newline, a `whole_file` file over
    /// `max_bytes`, a file the read fails on. `process-once` starts each run
    /// at the head of the list, so a tree with a bound's worth of such files
    /// ahead of new ones archived none of the new ones, on any run, and said
    /// "no records available". A read that returns nothing now gives its
    /// slot back.
    async fn files_that_never_return_records_do_not_keep_new_files_out(of: SourceType) {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir(&src).unwrap();
        for n in 0..8 {
            // No newline: the cursor stops before the partial line for ever.
            std::fs::write(src.join(format!("a{n:02}.log")), format!("partial {n}")).unwrap();
        }
        let new: std::collections::BTreeSet<String> = (0..4)
            .map(|n| {
                let path = src.join(format!("n{n:02}.log"));
                std::fs::write(&path, format!("line {n}\n")).unwrap();
                path.to_string_lossy().into_owned()
            })
            .collect();
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        for run in 1..=2 {
            let cfg = file_config(
                dir.path().join(format!("work-{run}")).to_str().unwrap(),
                &url,
                vec![src.join("*.log").to_string_lossy().into_owned()],
                "mock",
            );
            let cfg = reading(&of, cfg);
            let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            engine.file_sources_per_pass = 4;
            engine.recover().await.unwrap();
            engine.process_once(of.clone()).await.unwrap();
            assert_eq!(
                committed_sources(&engine).await,
                new,
                "run {run} of process-once with a bound of 4, 8 unterminated files ahead of 4 \
                 new ones"
            );
            assert_eq!(
                engine.files_left_for_next_run(),
                0,
                "run {run}: no file with new data was left"
            );
        }
    }

    /// Review of #1046 (S2): a pass that left files unread sealed every
    /// buffer of the type, so buffers that were filling from live files were
    /// cut into a batch each time a burst of new files outran the bound, and
    /// for good on a tree wider than the bound. Only the files the pass took
    /// in are sealed at once; buffers it went on filling keep to their
    /// thresholds, as they are counted in the room already.
    async fn a_backlog_seals_only_the_files_its_pass_took_in(of: SourceType) {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir(&src).unwrap();
        let live: Vec<std::path::PathBuf> =
            (0..4).map(|n| src.join(format!("a{n:02}.log"))).collect();
        for path in &live {
            std::fs::write(path, "first\n").unwrap();
        }
        let cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![src.join("*.log").to_string_lossy().into_owned()],
            "mock",
        );
        let mut cfg = reading(&of, cfg);
        // No threshold trips: the buffers wait for an age an hour away.
        cfg.batching.max_batch_age_seconds = 3_600;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let store = GatedObjects::new();
        engine.backend = store.clone();
        engine.file_sources_per_pass = 6;
        let _gate = store.gate("");
        engine.run_source(of.clone(), false).await.unwrap();
        for path in &live {
            let mut f = std::fs::OpenOptions::new().append(true).open(path).unwrap();
            writeln!(f, "second").unwrap();
        }
        for n in 0..4 {
            std::fs::write(src.join(format!("n{n:02}.log")), format!("line {n}\n")).unwrap();
        }
        // Room for 2 of the 4 new files: the pass leaves 2 and seals what it
        // took in.
        engine.run_source(of.clone(), false).await.unwrap();
        assert_eq!(engine.files_left_for_next_run(), 2);
        let mut held: Vec<(String, usize)> = engine
            .pending
            .iter()
            .filter(|(_, b)| !b.is_empty())
            .map(|((_, name), b)| (name.clone(), b.batcher.len()))
            .collect();
        held.sort_unstable();
        let expected: Vec<(String, usize)> = live
            .iter()
            .map(|p| (p.to_string_lossy().into_owned(), 2))
            .collect();
        assert_eq!(
            held, expected,
            "the live buffers went on filling and were not sealed"
        );
        assert_eq!(
            engine.inflight.get(&of).map_or(0, VecDeque::len),
            2,
            "the 2 new files the pass took in were sealed at once"
        );
    }

    /// Review of #1046 (S3), with the fault between two steps: the process
    /// stops mid-backlog, with a bound's worth of batches on the wire and
    /// the rest of the files never read. The restart recovers the batches it
    /// left and archives every file once, from its start to its end: the
    /// deferral moved no cursor and wrote no row, so nothing is skipped and
    /// nothing is archived twice.
    async fn a_stop_mid_backlog_archives_every_file_once_after_the_restart(of: SourceType) {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir(&src).unwrap();
        let mut lengths = std::collections::BTreeMap::new();
        for n in 0..12 {
            let path = src.join(format!("f{n:02}.log"));
            std::fs::write(&path, format!("line {n}\nmore {n}\n")).unwrap();
            let len = std::fs::metadata(&path).unwrap().len() as i128;
            lengths.insert(path.to_string_lossy().into_owned(), len);
        }
        let cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            &format!("sqlite://{}", dir.path().join("state.db").display()),
            vec![src.join("*.log").to_string_lossy().into_owned()],
            "mock",
        );
        let cfg = reading(&of, cfg);
        let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let store = GatedObjects::new();
        engine.backend = store.clone();
        engine.file_sources_per_pass = 4;
        let gate = store.gate("");
        engine.run_source(of.clone(), false).await.unwrap();
        assert_eq!(
            (
                engine.inflight.get(&of).map_or(0, VecDeque::len),
                engine.files_left_for_next_run()
            ),
            (4, 8),
            "(in flight, left) when the process stops"
        );
        drop(engine);

        gate.add_permits(1_000);
        let mut restarted = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        restarted.backend = store.clone();
        restarted.file_sources_per_pass = 4;
        restarted.recover().await.unwrap();
        restarted.process_once(of.clone()).await.unwrap();
        let mut ranges: std::collections::BTreeMap<String, Vec<(i128, i128)>> = Default::default();
        for row in restarted.store.list_batches().await.unwrap() {
            if row.state == BatchState::SourceCommitted {
                ranges
                    .entry(row.source_name.clone())
                    .or_default()
                    .push(unit_range(&row));
            }
        }
        for (path, len) in &lengths {
            let mut file_ranges = ranges.remove(path).unwrap_or_default();
            file_ranges.sort_unstable();
            let mut covered = 0;
            for &(start, end) in &file_ranges {
                assert_eq!(
                    start, covered,
                    "{path}: committed ranges must tile the file once: {file_ranges:?}"
                );
                covered = end;
            }
            assert_eq!(
                covered, *len,
                "{path}: the committed ranges stop short of its end: {file_ranges:?}"
            );
        }
        assert!(ranges.is_empty(), "rows for unknown sources: {ranges:?}");
    }

    /// `count` files under `dir`/src, a pass's bound of 4, and a store the
    /// test controls. Every file is one line; `f00` is 11 bytes, the only one
    /// of that length, so the store can tell its object by `b0-11`.
    async fn backlog_engine(
        of: &SourceType,
        dir: &std::path::Path,
        count: usize,
        adjust: impl FnOnce(&mut VtopConfig),
    ) -> (Engine, Arc<GatedObjects>, std::path::PathBuf) {
        let src = dir.join("src");
        std::fs::create_dir(&src).unwrap();
        for n in 0..count {
            let text = if n == 0 {
                format!("{}\n", "x".repeat(10))
            } else {
                format!("line {n:02}\n")
            };
            std::fs::write(src.join(format!("f{n:02}.log")), text).unwrap();
        }
        let cfg = file_config(
            dir.join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![src.join("*.log").to_string_lossy().into_owned()],
            "mock",
        );
        let mut cfg = reading(of, cfg);
        adjust(&mut cfg);
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let store = GatedObjects::new();
        engine.backend = store.clone();
        engine.file_sources_per_pass = 4;
        (engine, store, src)
    }

    /// The file names, without their directory, of the batches that
    /// committed, in name order: one entry per batch.
    async fn committed_names(engine: &Engine) -> Vec<String> {
        let mut names: Vec<String> = engine
            .store
            .list_batches()
            .await
            .unwrap()
            .into_iter()
            .filter(|row| row.state == BatchState::SourceCommitted)
            .map(|row| row.source_name.rsplit('/').next().unwrap().to_owned())
            .collect();
        names.sort_unstable();
        names
    }

    fn names(of: std::ops::Range<usize>) -> Vec<String> {
        of.map(|n| format!("f{n:02}.log")).collect()
    }

    /// Run `process_once` with every object held at the store, do `between`
    /// once the first pass has read its bound of files and nothing else, and
    /// let the store go on.
    async fn once_with_a_change_after_the_first_read(
        of: SourceType,
        engine: &mut Engine,
        store: &GatedObjects,
        between: impl FnOnce(),
    ) -> Vec<BatchOutcome> {
        let (gate, ledger) = (store.gate(""), engine.store.clone());
        let change = async {
            while ledger.list_batches().await.unwrap().len() < 4 {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            between();
            gate.add_permits(1_000);
        };
        let run = async { tokio::join!(engine.process_once(of), change).0 };
        tokio::time::timeout(Duration::from_secs(60), run)
            .await
            .expect("process_once did not end")
            .unwrap()
    }

    /// One `process_once` takes in a backlog of several passes, as it did when
    /// one pass read every file: 11 files are 3 passes with a bound of 4. A
    /// file it cannot read is counted once, whatever the number of passes.
    async fn one_process_once_takes_in_a_backlog_of_several_passes(of: SourceType) {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, _store, src) =
            backlog_engine(&of, dir.path(), 11, |cfg| cfg.batching.max_bytes = 100).await;
        std::fs::write(src.join("a.log"), format!("{}\n", "x".repeat(200))).unwrap();
        let outcomes = engine.process_once(of.clone()).await.unwrap();
        assert_eq!(committed_names(&engine).await, names(0..11));
        assert_eq!(outcomes.iter().filter(|o| o.committed).count(), 11);
        assert_eq!(
            (engine.files_left_for_next_run(), engine.sources_not_read()),
            (0, 1),
            "(left, not read)"
        );
        assert!(engine.process_once(of.clone()).await.unwrap().is_empty());
    }

    /// The lines of `logs` about a source that could not be read.
    fn unread_lines(logs: &CapturedLogs) -> Vec<String> {
        let mut lines = logs.lines();
        lines.retain(|line| line.contains("source read failed"));
        lines
    }

    /// While a backlog lasts, a pass can leave a file that cannot be read for
    /// a later one, which says nothing about it: the line stays one a minute.
    /// A directory that cannot be listed waits for no turn, and nothing is
    /// lost when it is opened.
    async fn a_source_that_cannot_be_read_is_named_once_a_minute_through_a_backlog(of: SourceType) {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &std::path::Path, mode| {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        let dir = tempfile::tempdir().unwrap();
        let closed = dir.path().join("closed");
        std::fs::create_dir(&closed).unwrap();
        std::fs::write(closed.join("in.log"), "line\n").unwrap();
        let (mut engine, _store, src) = backlog_engine(&of, dir.path(), 30, |cfg| {
            let pattern = closed.join("*.log").to_string_lossy().into_owned();
            match (&mut cfg.sources.file, &mut cfg.sources.syslog_spool) {
                (Some(file), _) => file.paths.push(pattern),
                (_, Some(spool)) => spool.paths.push(pattern),
                _ => unreachable!("one of the two is configured"),
            }
        })
        .await;
        let unreadable = src.join("f00.log");
        mode(&unreadable, 0o000);
        mode(&closed, 0o000);
        if std::fs::read(&unreadable).is_ok() {
            return; // root reads everything
        }
        let (logs, _guard) = CapturedLogs::start();
        for _ in 0..3 {
            engine.run_source(of.clone(), true).await.unwrap();
        }
        assert!(engine.files_left > 0, "the backlog is not worked off yet");
        let named = |path: &std::path::Path| {
            let path = path.to_string_lossy().into_owned();
            let lines = unread_lines(&logs);
            lines.iter().filter(|line| line.contains(&path)).count()
        };
        assert_eq!(named(&closed), 1, "{:?}", logs.lines());
        mode(&closed, 0o755);
        for _ in 0..20 {
            engine.run_source(of.clone(), true).await.unwrap();
        }
        let mut expected = names(1..30);
        expected.push("in.log".into());
        assert_eq!(committed_names(&engine).await, expected);
        assert_eq!(
            (named(&unreadable), named(&closed)),
            (1, 1),
            "{:?}",
            logs.lines()
        );
        assert!(
            !logs.lines().iter().any(|l| l.contains("before its turn")),
            "{:?}",
            logs.lines()
        );
    }

    /// One pass names 100 of the sources it could not read, and gives the
    /// number of the others.
    async fn many_sources_that_cannot_be_read_are_named_up_to_a_limit(of: SourceType) {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, _store, src) = backlog_engine(&of, dir.path(), 1, |_| {}).await;
        for n in 0..150 {
            let path = src.join(format!("n{n:03}.log"));
            std::fs::write(&path, "line\n").unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
            if std::fs::read(&path).is_ok() {
                return; // root reads everything
            }
        }
        let (logs, _guard) = CapturedLogs::start();
        for _ in 0..3 {
            engine.run_source(of.clone(), true).await.unwrap();
            assert_eq!(engine.sources_not_read(), 150);
        }
        assert_eq!(unread_lines(&logs).len(), 100);
        let rest = logs.line("more sources of this type could not be read");
        assert!(rest.contains("unnamed=50"), "{rest}");
    }

    /// A read that finds no whole line is a good read too: the next failure is
    /// a new one, and is logged at once.
    async fn a_source_that_was_read_is_named_at_once_when_it_fails_again(of: SourceType) {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, _store, src) = backlog_engine(&of, dir.path(), 1, |_| {}).await;
        let part = src.join("part.log");
        let mode = |mode| {
            std::fs::set_permissions(&part, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        let (logs, _guard) = CapturedLogs::start();
        for text in ["a line still", "a line still being written"] {
            std::fs::write(&part, text).unwrap();
            mode(0o000);
            if std::fs::read(&part).is_ok() {
                return; // root reads everything
            }
            for _ in 0..2 {
                engine.run_source(of.clone(), true).await.unwrap();
                assert_eq!(engine.sources_not_read(), 1);
            }
            mode(0o644);
            engine.run_source(of.clone(), true).await.unwrap();
            assert_eq!(engine.sources_not_read(), 0);
        }
        assert_eq!(unread_lines(&logs).len(), 2, "{:?}", logs.lines());
    }

    /// A batch that fails is reported as failed and does not end the run: a
    /// fresh `process-once` starts at the head of the list, so a file that
    /// fails every time would otherwise keep every file after its pass from
    /// being archived, on every run.
    async fn a_batch_that_fails_does_not_keep_the_files_of_later_passes_out(of: SourceType) {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, store, _src) = backlog_engine(&of, dir.path(), 11, |_| {}).await;
        store.refuse_once("b0-11");
        let outcomes = engine.process_once(of.clone()).await.unwrap();
        let failed: Vec<_> = outcomes.iter().filter(|o| !o.committed).collect();
        assert_eq!((outcomes.len(), failed.len()), (11, 1), "{outcomes:?}");
        assert_eq!(failed[0].final_state, BatchState::Failed);
        assert_eq!(committed_names(&engine).await, names(1..11));

        let outcomes = engine.process_once(of.clone()).await.unwrap();
        assert_eq!(outcomes.len(), 1, "the failed file is read again");
        assert_eq!(committed_names(&engine).await, names(0..11));
    }

    /// With the store down every file is tried once and no more, and nothing
    /// that holds records outlives its pass: a failed batch keeps its outcome
    /// and what is needed to rebuild it, not its bytes.
    async fn with_the_store_down_every_file_is_tried_once_and_no_records_are_kept(of: SourceType) {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, store, _src) = backlog_engine(&of, dir.path(), 11, |_| {}).await;
        for _ in 0..100 {
            store.refuse_once("");
        }
        let outcomes = engine.process_once(of.clone()).await.unwrap();
        assert_eq!(outcomes.len(), 11, "{outcomes:?}");
        assert!(outcomes
            .iter()
            .all(|o| !o.committed && o.final_state == BatchState::Failed));
        assert_eq!(
            store.refused.lock().unwrap().len(),
            89,
            "one put for each file"
        );
        assert_eq!(engine.inflight_bytes(&of), 0);
        assert!(engine.pending.values().all(PendingBuffer::is_empty));
        assert_eq!(committed_names(&engine).await, names(0..0));
    }

    /// The files change while the first pass is at the store. One the pass
    /// left that is gone from its path when its turn comes is a source that
    /// could not be read, as a file gone between the listing and its read
    /// always was. One replaced, or cut and written again, is read as it is
    /// now, and the log names the path: what it held before may be under a
    /// name no pattern matches, and nothing else would tell. What came after
    /// the start (a file grown past its read, new files) waits for the next
    /// run, so writers cannot keep this one going.
    async fn a_run_reads_the_files_its_first_pass_left_as_they_are_then_and_no_others(
        of: SourceType,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, store, src) = backlog_engine(&of, dir.path(), 11, |_| {}).await;
        let (logs, _guard) = CapturedLogs::start();
        let outcomes =
            once_with_a_change_after_the_first_read(of.clone(), &mut engine, &store, || {
                std::fs::remove_file(src.join("f08.log")).unwrap();
                std::fs::rename(src.join("f09.log"), src.join("moved.log")).unwrap();
                std::fs::write(src.join("f10.log"), "a\nb\n").unwrap();
                // As log rotation does it, to a name the pattern does not match.
                std::fs::rename(src.join("f07.log"), src.join("f07.log.1")).unwrap();
                std::fs::write(src.join("f07.log"), "a new file\n").unwrap();
                // And to one it does match: the next run reads it there.
                std::fs::rename(src.join("f06.log"), src.join("rotated.log")).unwrap();
                std::fs::write(src.join("f06.log"), "a new file\n").unwrap();
                let mut grown = std::fs::OpenOptions::new()
                    .append(true)
                    .open(src.join("f00.log"))
                    .unwrap();
                writeln!(grown, "more").unwrap();
                for n in 0..9 {
                    std::fs::write(src.join(format!("n{n}.log")), "new\n").unwrap();
                }
            })
            .await;
        let mut expected = names(0..8);
        expected.push("f10.log".into());
        assert_eq!(committed_names(&engine).await, expected);
        assert_eq!(
            (engine.files_left_for_next_run(), engine.sources_not_read()),
            (1, 4),
            "(left, not read): rotated.log; the deleted, the renamed, the replaced and the cut \
             file"
        );
        let named = |name: &str| {
            let path = src.join(name).to_string_lossy().into_owned();
            logs.lines()
                .iter()
                .filter(|line| {
                    line.contains("WARN")
                        && line.contains("skipping this cycle")
                        && line.contains(&path)
                })
                .count()
        };
        for (name, times) in [
            ("f07.log", 1),
            ("f08.log", 1),
            ("f09.log", 1),
            ("f10.log", 1),
            ("f06.log", 0),
        ] {
            assert_eq!(named(name), times, "{name}: {:?}", logs.lines());
        }
        let records: usize = outcomes.iter().map(|o| o.record_count).sum();
        assert_eq!(records, 8 + 2, "f10.log as it was when it was read");

        engine.process_once(of.clone()).await.unwrap();
        expected.extend(["f00.log", "moved.log", "rotated.log"].map(String::from));
        expected.extend((0..9).map(|n| format!("n{n}.log")));
        expected.sort_unstable();
        assert_eq!(committed_names(&engine).await, expected);
        assert_eq!(
            (engine.files_left_for_next_run(), engine.sources_not_read()),
            (0, 0)
        );
    }

    /// A pass that ends in an error does not take with it what it archived,
    /// nor what the passes after it did: the command prints that before the
    /// error. Here one batch fails and its range cannot be handed back.
    async fn a_run_that_ends_in_an_error_still_says_what_it_archived(of: SourceType) {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, store, _src) = backlog_engine(&of, dir.path(), 11, |_| {}).await;
        let inner = engine.adapters.remove(&of).unwrap();
        engine.adapters.insert(
            of.clone(),
            Box::new(FailingCommits {
                inner,
                failures: 0,
                no_rewinds: true,
            }),
        );
        store.refuse_once("b0-11");
        let err = engine.process_once(of.clone()).await.unwrap_err();
        assert!(err.to_string().contains("rewind refused"), "{err}");
        let settled = engine.take_settled_before_error();
        let committed = settled.iter().filter(|o| o.committed).count();
        assert_eq!((settled.len(), committed), (11, 10), "{settled:?}");
        assert_eq!(committed_names(&engine).await, names(1..11));
        assert!(engine.take_settled_before_error().is_empty(), "once");
    }

    /// With `delete_after_commit`, a file archived by the first pass and
    /// written again before the last: the write is not deleted with it, and
    /// the next run archives it.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_file_written_again_after_its_pass_is_not_deleted_with_what_it_held() {
        for quiet in [0, 3_600] {
            let dir = tempfile::tempdir().unwrap();
            let (mut engine, store, src) =
                backlog_engine(&SourceType::File, dir.path(), 11, |cfg| {
                    let file = cfg.sources.file.as_mut().unwrap();
                    file.delete_after_commit = true;
                    file.delete_quiet_seconds = quiet;
                })
                .await;
            // The last file of the last pass, held until the first pass is
            // committed and its files are written again.
            std::fs::write(src.join("f10.log"), format!("{}\n", "z".repeat(20))).unwrap();
            let (gate, ledger) = (store.gate("b0-21"), engine.store.clone());
            let late = src.join("f00.log");
            let write = async {
                while ledger.list_batches().await.unwrap().len() < 11 {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                let mut file = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&late)
                    .unwrap();
                writeln!(file, "late").unwrap();
                gate.add_permits(1_000);
            };
            let run = async { tokio::join!(engine.process_once(SourceType::File), write).0 };
            let first = tokio::time::timeout(Duration::from_secs(60), run)
                .await
                .expect("process_once did not end")
                .unwrap();
            assert_eq!(first.len(), 11, "quiet {quiet}");
            let kept = std::fs::read_to_string(&late).unwrap();
            assert!(kept.ends_with("late\n"), "quiet {quiet}: {kept:?}");

            let second = engine.process_once(SourceType::File).await.unwrap();
            let read: Vec<_> = second
                .iter()
                .map(|o| (o.record_count, o.committed))
                .collect();
            assert_eq!(read, [(1, true)], "quiet {quiet}: the late line, once");
        }
    }

    /// A batch whose source commit fails is tried again after the next pass
    /// (#624). When that commits it, the run reports it as committed.
    async fn a_commit_that_lands_after_a_later_pass_is_reported_as_committed(of: SourceType) {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, _store, _src) = backlog_engine(&of, dir.path(), 11, |_| {}).await;
        let inner = engine.adapters.remove(&of).unwrap();
        engine.adapters.insert(
            of.clone(),
            Box::new(FailingCommits {
                inner,
                failures: 1,
                no_rewinds: false,
            }),
        );
        let outcomes = engine.process_once(of.clone()).await.unwrap();
        assert_eq!(committed_names(&engine).await, names(0..11));
        assert_eq!(outcomes.len(), 11);
        assert!(
            outcomes
                .iter()
                .all(|o| o.committed && o.final_state == BatchState::SourceCommitted),
            "{outcomes:?}"
        );
    }

    /// Should a pass take in none of the files it was given, the run ends and
    /// says how many are left: another pass would not do better.
    async fn a_run_whose_passes_take_nothing_in_ends_and_says_what_is_left(of: SourceType) {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, _store, _src) = backlog_engine(&of, dir.path(), 11, |_| {}).await;
        // The one state in which a pass has no room for even one file.
        engine.shutting_down = true;
        let run = engine.process_once(of.clone());
        let outcomes = tokio::time::timeout(Duration::from_secs(60), run)
            .await
            .expect("process_once did not end")
            .unwrap();
        assert!(outcomes.is_empty(), "{outcomes:?}");
        assert_eq!(engine.files_left_for_next_run(), 11);
    }

    /// Review of #895: batch tasks answer between cycles, so a throttle can
    /// land while the source is polled or the run loop backs off. The width
    /// controller judges everything answered since it last looked (#102),
    /// not only what a cycle saw between two of its own reads.
    #[tokio::test]
    async fn a_throttle_answered_between_cycles_still_narrows_the_width() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, _store, _input) = pipelined_file_engine(dir.path(), 0).await;
        engine.config.batching.adaptive_width.enabled = true;
        engine.config.batching.adaptive_width.min_width = 1;
        let before = engine.upload_width();
        // A batch task's request was answered with a throttle after the last
        // cycle ended.
        engine.attempts.fetch_add(1, Ordering::Relaxed);
        engine.throttles.fetch_add(1, Ordering::Relaxed);
        engine.run_source(SourceType::File, false).await.unwrap();
        assert!(
            engine.upload_width() < before,
            "a throttle answered between cycles left the width at {} (was {before})",
            engine.upload_width()
        );
    }

    /// Review of #895: a wait for any batch to finish returns when one has,
    /// on a multi-threaded runtime too. Waiting on a notification the task
    /// sent before it returned could miss the completion and wait for ever;
    /// the wait is on the join handles now. Many rounds, each with tasks that
    /// finish while the engine is already waiting.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn waiting_for_any_batch_returns_once_one_has_finished() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, _store, input) = pipelined_file_engine(dir.path(), 0).await;
        let marker = ProgressMarker::File {
            path: input.to_string_lossy().into_owned(),
            inode: None,
            start_byte: 0,
            end_byte: 1,
            file_size: 1,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
        };
        for round in 0..200u64 {
            let task = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_micros(round % 7 * 50)).await;
                Ok(VerifyStep::Finished(BatchOutcome {
                    batch_id: format!("b{round}"),
                    final_state: BatchState::Discovered,
                    committed: false,
                    record_count: 0,
                    object_uri: None,
                    metrics: None,
                }))
            });
            engine
                .inflight
                .entry(SourceType::File)
                .or_default()
                .push_back(InFlight {
                    unit: unit_key(&marker),
                    window: Box::new(RecordedWindow {
                        start: marker.clone(),
                        end: marker.clone(),
                        sealed_at: None,
                        digest: None,
                        object_uri: None,
                        batch_id: None,
                        record_count: Some(0),
                        bounded: false,
                        above_replay: false,
                    }),
                    bytes: 0,
                    superseded: false,
                    not_read_again: false,
                    failure_handled: false,
                    task: Some(task),
                    result: None,
                });
            tokio::time::timeout(
                Duration::from_secs(5),
                engine.wait_for_inflight(&SourceType::File, Wait::Any(None)),
            )
            .await
            .unwrap_or_else(|_| panic!("round {round}: a finished batch was never seen"));
            engine.inflight.get_mut(&SourceType::File).unwrap().clear();
        }
    }

    /// Review of #895: a forced flush cancelled while it waits on a batch (a
    /// second stop abandons the shutdown flush) leaves the batch's task in
    /// its entry, so dropping the engine still aborts it. Taken out of the
    /// entry before the wait, the task was detached and went on writing after
    /// the engine was gone.
    #[tokio::test]
    async fn a_cancelled_flush_leaves_its_batches_for_the_engine_to_abort() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, store, _input) = pipelined_file_engine(dir.path(), 2).await;
        let _gate = store.gate("");
        let flush = engine.run_source(SourceType::File, true);
        assert!(
            tokio::time::timeout(Duration::from_millis(300), flush)
                .await
                .is_err(),
            "the flush waits on the held upload"
        );
        assert!(
            Arc::strong_count(&store) > 2,
            "the batch task holds the store"
        );
        drop(engine);
        for _ in 0..100 {
            if Arc::strong_count(&store) == 1 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!(
            "a batch task outlived its engine after the flush was cancelled: the store \
             still has {} owners",
            Arc::strong_count(&store)
        );
    }

    /// Review of #895: the abandoned-multipart sweep can run while a batch
    /// is still uploading, so a session whose upload is live in this process
    /// is never swept, however old its file says it is.
    #[tokio::test]
    async fn the_multipart_sweep_skips_a_session_whose_upload_is_live() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let input = dir.path().join("idle.log");
        std::fs::write(&input, "").unwrap();
        let cfg = file_config(
            work.to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let backend = Arc::new(vtop_upload::MockBackend::new().with_part_fault(
            2,
            vtop_upload::PartFault::Reset,
            usize::MAX,
        ));
        engine.backend = backend.clone();
        let mut mp_cfg = MultipartUploadConfig::from_upload(&cfg.upload, work.clone());
        mp_cfg.part_size_bytes = 1_000;
        mp_cfg.part_attempts = 1;
        let data = vec![7_u8; 3_000];
        let file = dir.path().join("live");
        std::fs::write(&file, &data).unwrap();
        let digest = vtop_core::checksum::sha256_bytes(&data);
        let fence = MultipartFence {
            expected_segment_generation: 0,
            fencing_epoch: 0,
            content_digest_hex: digest.clone(),
            content_digest_algorithm: "sha256".into(),
            byte_length: 3_000,
        };
        let uri = "s3://telemetry-data/live.raw".to_owned();
        multipart::upload_resumable(
            backend.as_ref(),
            &mp_cfg,
            &file,
            &uri,
            Some(ObjectChecksum::new("sha256", &digest)),
            fence.clone(),
        )
        .await
        .expect_err("part 2 fails");
        let path = work.join(multipart::session_file_name(&uri, &fence));
        let mut session = multipart::load_session(&path).unwrap();
        session.updated_at_unix_secs = 1;
        multipart::save_session(&path, &session).unwrap();

        // As old as a session gets, but its upload is live in this process.
        let live = LiveMultipart::start(&engine.active_multipart, &uri).await;
        assert_eq!(engine.sweep_abandoned_multipart().await, 0);
        assert!(path.exists(), "a live upload's session was swept");
        assert!(backend.has_pending_multipart(&session.object_uri, &session.upload_id));

        drop(live);
        assert_eq!(engine.sweep_abandoned_multipart().await, 1);
        assert!(
            !path.exists(),
            "an abandoned session was kept once its upload ended"
        );
    }

    /// Review of #895: the sweep holds a key from the moment it finds it not
    /// live until its session is aborted and deleted. An upload of that key
    /// waits for it rather than resuming the session under the abort, and a
    /// live upload is never claimed.
    #[tokio::test]
    async fn an_upload_waits_for_a_key_the_sweep_holds() {
        let keys = ActiveMultipart::default();
        let uri = "s3://bucket/key.segment";

        let live = LiveMultipart::start(&keys, uri).await;
        assert!(
            SweepingKey::claim(&keys, uri).is_none(),
            "a live upload's key was claimed by the sweep"
        );
        drop(live);

        let held = SweepingKey::claim(&keys, uri).expect("a key no upload holds");
        let waiting = {
            let keys = Arc::clone(&keys);
            tokio::spawn(async move {
                let _live = LiveMultipart::start(&keys, uri).await;
            })
        };
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            !waiting.is_finished(),
            "an upload started on a key the sweep was aborting"
        );
        drop(held);
        tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .expect("the upload went on once the sweep let go")
            .unwrap();
        assert!(keys.lock().unwrap().live.is_empty());
    }

    /// Review of #892: a key has one uploader at a time. A second upload of it
    /// (the replay of a superseded window, which names the same derived key)
    /// waits until the first lets go, and different keys do not wait.
    #[tokio::test]
    async fn a_second_upload_of_a_live_key_waits_for_the_first() {
        let keys = ActiveMultipart::default();
        let uri = "s3://bucket/key.segment";
        let first = LiveMultipart::start(&keys, uri).await;
        drop(LiveMultipart::start(&keys, "s3://bucket/other.segment").await);
        let second = {
            let keys = Arc::clone(&keys);
            tokio::spawn(async move { drop(LiveMultipart::start(&keys, uri).await) })
        };
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            !second.is_finished(),
            "two uploads of one key were live at once"
        );
        drop(first);
        tokio::time::timeout(Duration::from_secs(5), second)
            .await
            .expect("the second upload went on once the first ended")
            .unwrap();
        assert!(keys.lock().unwrap().live.is_empty());
    }

    /// The upload slots follow the width the controller chooses (#102). A
    /// narrower width withdraws permits as they come back, so batches
    /// already holding a slot are never cut off and never exceed the old
    /// width; a wider one adds them at once.
    #[tokio::test]
    async fn the_upload_slots_follow_the_width_held_permits_included() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "").unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_concurrent_batches = 4;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let slots = Arc::clone(&engine.upload_slots);
        assert_eq!(slots.available_permits(), 4);

        // Three batches hold a slot when the width drops to two.
        let held = Arc::clone(&slots).acquire_many_owned(3).await.unwrap();
        engine.resize_upload_slots(2);
        assert_eq!(
            slots.available_permits(),
            0,
            "a narrower width must not leave a free slot while three are held"
        );
        drop(held);
        // The next cycle withdraws what came back above the new width.
        engine.resize_upload_slots(2);
        assert_eq!(slots.available_permits(), 2);

        engine.resize_upload_slots(5);
        assert_eq!(slots.available_permits(), 5);
        engine.resize_upload_slots(1);
        assert_eq!(slots.available_permits(), 1);
    }

    /// Review of #895: permits that come back while batches are queued behind
    /// the slots go to the waiting tasks, so a narrower width has to be
    /// enforced where they take them. Four batches hold the slots and four
    /// wait; the width drops to one; as the four finish, one waiting batch
    /// runs at a time, not four.
    #[tokio::test]
    async fn a_narrower_width_holds_for_batches_already_waiting_for_a_slot() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "").unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_concurrent_batches = 4;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let slots = Arc::clone(&engine.upload_slots);
        let debt = Arc::clone(&engine.upload_slots_debt);
        let held = Arc::clone(&slots).acquire_many_owned(4).await.unwrap();
        let running = Arc::new(AtomicUsize::new(0));
        let mut waiting = Vec::new();
        for _ in 0..4 {
            let (slots, debt, running) =
                (Arc::clone(&slots), Arc::clone(&debt), Arc::clone(&running));
            waiting.push(tokio::spawn(async move {
                let _slot = acquire_upload_slot(&slots, &debt).await;
                running.fetch_add(1, Ordering::SeqCst);
                // Holds its slot until the test ends.
                tokio::time::sleep(Duration::from_secs(30)).await;
            }));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(running.load(Ordering::SeqCst), 0);

        engine.resize_upload_slots(1);
        drop(held);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            running.load(Ordering::SeqCst),
            1,
            "the queued batches ran at the old width"
        );
        for task in waiting {
            task.abort();
        }
    }

    /// Review of #924: a window's ledger row is written when the window is
    /// handed to the pipeline, in seal order, not when its task first runs.
    /// Tasks start in any order, so with one upload slot the later window's
    /// can win it and verify while the earlier one has no row; a crash then
    /// leaves recovery a VERIFIED range and nothing recording the range
    /// below it, and it commits the source past that range. Here every slot
    /// is held, so no task can start: both rows must exist all the same.
    #[tokio::test]
    async fn a_window_has_its_ledger_row_before_its_task_has_an_upload_slot() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, _store, _input) = pipelined_file_engine(dir.path(), 4).await;
        let held = Arc::clone(&engine.upload_slots)
            .acquire_many_owned(engine.upload_slots_size as u32)
            .await
            .unwrap();
        for _ in 0..500 {
            engine.run_source(SourceType::File, false).await.unwrap();
            if engine.inflight.values().map(VecDeque::len).sum::<usize>() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let queued: usize = engine.inflight.values().map(VecDeque::len).sum();
        assert!(queued >= 2, "two windows are waiting for a slot: {queued}");
        let rows = engine.store.list_incomplete_batches().await.unwrap();
        assert_eq!(
            rows.len(),
            queued,
            "every window waiting for an upload slot has a ledger row"
        );
        assert!(
            rows.iter().all(|row| row.state == BatchState::Batching),
            "{:?}",
            rows.iter().map(|row| row.state).collect::<Vec<_>>()
        );
        // Released, the windows run to the end on the rows they have.
        drop(held);
        let outcomes = run_until_settled(&mut engine, SourceType::File).await;
        assert!(
            !outcomes.is_empty() && outcomes.iter().all(|o| o.committed),
            "{outcomes:?}"
        );
        assert!(engine
            .store
            .list_incomplete_batches()
            .await
            .unwrap()
            .is_empty());
    }

    /// A batch task does not outlive its engine: dropping the engine (a test,
    /// or a run abandoned mid-flush) aborts the tasks, which then release
    /// what they held, as dropping the engine's future did when batches were
    /// polled inside the cycle. A restart recovers them as after a crash.
    #[tokio::test]
    async fn dropping_the_engine_aborts_its_batch_tasks() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, store, _input) = pipelined_file_engine(dir.path(), 2).await;
        let _gate = store.gate("b0-14");
        engine.run_source(SourceType::File, false).await.unwrap();
        assert!(
            engine.inflight.values().any(|q| !q.is_empty()),
            "the window waits at the gate"
        );
        let held_by_tasks = Arc::strong_count(&store);
        assert!(
            held_by_tasks > 2,
            "the batch task holds the store: {held_by_tasks}"
        );
        drop(engine);
        for _ in 0..100 {
            if Arc::strong_count(&store) == 1 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!(
            "the batch task outlived its engine: the store still has {} owners",
            Arc::strong_count(&store)
        );
    }

    /// The ledger states of the file batches that start at `start`.
    async fn states_of_range(engine: &Engine, start: u64) -> Vec<BatchState> {
        engine
            .store
            .list_batches()
            .await
            .unwrap()
            .into_iter()
            .filter(|b| {
                matches!(b.progress_start, ProgressMarker::File { start_byte, .. } if start_byte == start)
            })
            .map(|b| b.state)
            .collect()
    }

    /// Runs passes of `source_type` until the ledger holds `n` batches that
    /// did not reach VERIFIED, and returns them: a window sealed in one pass
    /// stays in flight across cycles, and settles in a later one.
    async fn passes_until_failed(
        engine: &mut Engine,
        source_type: &SourceType,
        n: usize,
    ) -> Vec<BatchRecord> {
        for _ in 0..200 {
            let failed: Vec<_> = engine
                .store
                .list_batches()
                .await
                .unwrap()
                .into_iter()
                .filter(|b| matches!(b.state, BatchState::Failed | BatchState::ReplayRequired))
                .collect();
            if failed.len() >= n {
                return failed;
            }
            let _ = engine.run_source(source_type.clone(), false).await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("{n} batches never failed");
    }

    /// Run passes until the batch at `start` reaches `state` (the batch
    /// tasks run between passes), or fail after a bound.
    async fn pass_until(engine: &mut Engine, start: u64, state: BatchState) {
        for _ in 0..200 {
            if states_of_range(engine, start).await.contains(&state) {
                return;
            }
            let _ = engine.run_source(SourceType::File, false).await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!(
            "the batch at byte {start} never reached {state:?}: {:?}",
            states_of_range(engine, start).await
        );
    }

    /// Pipelining: a batch on the wire does not stop the engine reading,
    /// sealing and uploading the windows after it; but a window that
    /// verifies first does NOT commit before the one sealed before it.
    #[tokio::test]
    async fn a_window_verified_while_an_earlier_one_is_on_the_wire_commits_after_it() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, store, input) = pipelined_file_engine(dir.path(), 6).await;
        let first = store.gate("b0-14");

        // The first window waits at the gate; the second and third are read,
        // sealed, uploaded and verified behind it.
        pass_until(&mut engine, 14, BatchState::Verified).await;
        pass_until(&mut engine, 28, BatchState::Verified).await;
        engine.run_source(SourceType::File, false).await.unwrap();
        assert!(
            committed_file_ranges(&engine).await.is_empty(),
            "nothing may commit while the window below it is still on the wire"
        );
        let below = states_of_range(&engine, 0).await;
        assert!(
            below.len() == 1
                && !matches!(below[0], BatchState::Verified | BatchState::SourceCommitted),
            "the first window is still on the wire: {below:?}"
        );

        first.add_permits(1_000);
        engine.run_source(SourceType::File, true).await.unwrap();
        let inode = std::fs::metadata(&input).unwrap().ino();
        assert_eq!(
            committed_file_ranges(&engine).await,
            vec![
                (Some(inode), 0, 14, Some(2)),
                (Some(inode), 14, 28, Some(2)),
                (Some(inode), 28, 42, Some(2)),
            ],
            "every window commits, each once, in read order"
        );
    }

    /// A window that fails AFTER the windows read behind it verified: they
    /// are held, the failed range is read again, and nothing is skipped.
    #[tokio::test]
    async fn an_earlier_window_failing_behind_verified_ones_holds_them_and_loses_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, store, input) = pipelined_file_engine(dir.path(), 6).await;
        let first = store.gate("b0-14");
        store.refuse_once("b0-14");
        pass_until(&mut engine, 14, BatchState::Verified).await;
        pass_until(&mut engine, 28, BatchState::Verified).await;

        first.add_permits(1_000);
        for _ in 0..6 {
            let _ = engine.run_source(SourceType::File, true).await;
        }
        let len = std::fs::metadata(&input).unwrap().len() as i128;
        assert_committed_without_a_gap("earlier window failed last", &engine, len).await;
        assert!(
            engine.inflight.values().all(VecDeque::is_empty),
            "every batch settled"
        );
    }

    /// An instant in hour `h` of one day, for a seal clock: the first
    /// attempts are sealed in one hour and the re-read in the next, so a
    /// window cut again, rather than rebuilt at its recorded instant, names
    /// another key.
    fn in_hour(h: u32) -> chrono::DateTime<Utc> {
        chrono::DateTime::parse_from_rfc3339(&format!("2026-03-04T{h:02}:30:00+00:00"))
            .unwrap()
            .with_timezone(&Utc)
    }

    /// The SOURCE_COMMITTED rows whose range overlaps `[from, to)`.
    async fn committed_over(engine: &Engine, from: i128, to: i128) -> Vec<BatchRecord> {
        engine
            .store
            .list_batches()
            .await
            .unwrap()
            .into_iter()
            .filter(|b| b.state == BatchState::SourceCommitted)
            .filter(|b| {
                let (start, end) = unit_range(b);
                start < to && end > from
            })
            .collect()
    }

    /// What a held VERIFIED window above a re-read must come to: the ranges
    /// tile the file, every committed row over `[14, 28)` is that range and
    /// names `held`'s object, the held row itself committed (it is not left
    /// waiting), the object was put once, and nothing is left in flight or
    /// unsettled.
    async fn assert_held_window_rebuilt(
        case: &str,
        engine: &Engine,
        store: &GatedObjects,
        held: &BatchRecord,
        len: i128,
    ) {
        assert_committed_without_a_gap(case, engine, len).await;
        let uri = held
            .object_uri
            .clone()
            .expect("the held window recorded its object");
        let over = committed_over(engine, 14, 28).await;
        assert!(
            over.iter().any(|r| r.batch_id == held.batch_id),
            "{case}: the held VERIFIED row committed, not left waiting: {over:?}"
        );
        for row in &over {
            assert_eq!(
                (unit_range(row), row.object_uri.as_deref()),
                ((14, 28), Some(uri.as_str())),
                "{case}: the range above the replay was rebuilt as first cut and names the \
                 object it already had, not cut again into a new object: {over:?}"
            );
        }
        assert_eq!(
            over.len(),
            2,
            "{case}: the held row and its rebuild, one object between them: {over:?}"
        );
        assert!(
            store
                .inner
                .get_object_pinned(&uri, "v2", 1 << 20)
                .await
                .is_err(),
            "{case}: {uri} was reused, not put again"
        );
        assert!(
            engine.unsettled.is_empty(),
            "{case}: no VERIFIED row is left uncommitted"
        );
        assert!(
            engine.inflight.values().all(VecDeque::is_empty),
            "{case}: every batch settled"
        );
    }

    fn append_lines(input: &std::path::Path, lines: std::ops::RangeInclusive<usize>) {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(input)
            .unwrap();
        for n in lines {
            writeln!(f, "line {n}").unwrap();
        }
    }

    /// The sequence a SIGKILL left in a Kafka run with pipelined archiving
    /// (v0.11.1): the lower window of a partition at OBJECT_UPLOADED, the
    /// window above it VERIFIED. Recovery replays the lower one and holds the
    /// VERIFIED one above it. The re-read rebuilt the lower window as first
    /// cut, then ran on through the held range and cut it again by the
    /// thresholds, under new keys: 118,318 records archived a second time
    /// beside an object already verified. The held window is now recorded
    /// like a window handed back, so its re-read is cut where it was and
    /// sealed at its recorded instant, and reuses its object; the held row
    /// then commits once the source has committed through its end.
    ///
    /// The re-read here runs under other limits, in a later hour and over a
    /// file that has grown: cut again, the range above would name another
    /// key (both a longer range and another hour).
    #[tokio::test]
    async fn a_verified_window_above_a_replayed_one_reuses_its_object_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "").unwrap();
        append_lines(&input, 1..=4);
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            &format!("sqlite://{}", dir.path().join("state.db").display()),
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_records = 2;
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.batching.idle_poll_interval_ms = 20;
        let store = GatedObjects::new();

        let held = {
            let mut first = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            first.backend = store.clone();
            first.set_seal_clock(|| in_hour(5));
            // [0, 14): its object lands, its manifest put never returns.
            let lower = store.gate_manifest("b0-14");
            pass_until(&mut first, 0, BatchState::ObjectUploaded).await;
            // [14, 28): VERIFIED behind it, and cannot commit before it.
            pass_until(&mut first, 14, BatchState::Verified).await;
            assert_eq!(
                states_of_range(&first, 0).await,
                vec![BatchState::ObjectUploaded],
                "the lower window is uploaded, not verified"
            );
            assert!(committed_file_ranges(&first).await.is_empty());
            let held = row_at(&first, 14).await;
            // The kill: dropping the engine aborts its batch tasks.
            drop(first);
            lower.add_permits(1_000);
            held
        };
        let before = store.data_objects();

        cfg.batching.max_records = 4;
        append_lines(&input, 5..=6);
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = store.clone();
        engine.set_seal_clock(|| in_hour(6));
        let summary = engine.recover().await.unwrap();
        assert_eq!(
            (summary.replay_required, summary.committed),
            (1, 0),
            "the lower window is replayed and the VERIFIED one above it held: {summary:?}"
        );
        for _ in 0..6 {
            let _ = engine.run_source(SourceType::File, true).await;
        }

        let len = std::fs::metadata(&input).unwrap().len() as i128;
        assert_held_window_rebuilt("after a restart", &engine, &store, &held, len).await;
        let new: Vec<String> = store
            .data_objects()
            .into_iter()
            .filter(|uri| !before.contains(uri))
            .collect();
        assert!(
            new.len() == 1 && new[0].contains("-b28-42-"),
            "only the appended lines are a new object; the lower window reused the object it \
             uploaded and the held one its own: {new:?}"
        );
    }

    /// The same, while the engine runs: the lower window fails after the
    /// window above it verified. The window above is held (`commit_held_back`)
    /// and is now recorded too, so the re-read rebuilds it as first cut and
    /// reuses its object, rather than cutting its range again under a new
    /// key.
    #[tokio::test]
    async fn a_verified_window_above_a_failed_one_reuses_its_object_in_process() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, store, input) = pipelined_file_engine(dir.path(), 4).await;
        engine.set_seal_clock(|| in_hour(5));
        let lower = store.gate("b0-14");
        store.refuse_once("b0-14");
        pass_until(&mut engine, 14, BatchState::Verified).await;
        let held = row_at(&engine, 14).await;
        let before = store.data_objects();

        engine.config.batching.max_records = 4;
        engine.set_seal_clock(|| in_hour(6));
        append_lines(&input, 5..=6);
        lower.add_permits(1_000);
        for _ in 0..8 {
            let _ = engine.run_source(SourceType::File, true).await;
        }

        let len = std::fs::metadata(&input).unwrap().len() as i128;
        assert_held_window_rebuilt("in process", &engine, &store, &held, len).await;
        let new: Vec<String> = store
            .data_objects()
            .into_iter()
            .filter(|uri| !before.contains(uri))
            .collect();
        // The failed window's put was refused, so its rebuild is its first
        // object; the appended lines are read for the first time. Neither
        // overlaps the held range.
        assert!(
            new.len() == 2
                && new.iter().any(|uri| uri.contains("-b0-14-"))
                && new.iter().any(|uri| uri.contains("-b28-42-")),
            "only the failed window and the appended lines are new objects: {new:?}"
        );
    }

    /// The invariant the `verification-failed` DR drill checks from the
    /// objects: one range has one committed object. Every SOURCE_COMMITTED row
    /// over the same range of the same unit names the same object (a held row
    /// and its rebuild may both commit, naming one object between them), so
    /// no record of the range is committed twice.
    async fn assert_one_object_per_range(case: &str, engine: &Engine) {
        // Per (unit, start, end): each committed row's batch id and object.
        type Committed = Vec<(String, Option<String>)>;
        let mut by_range: HashMap<(String, i128, i128), Committed> = HashMap::new();
        for row in engine.store.list_batches().await.unwrap() {
            if row.state != BatchState::SourceCommitted {
                continue;
            }
            let (start, end) = unit_range(&row);
            by_range
                .entry((unit_key(&row.progress_start), start, end))
                .or_default()
                .push((row.batch_id.clone(), row.object_uri.clone()));
        }
        for ((unit, start, end), rows) in &by_range {
            let objects: std::collections::BTreeSet<_> =
                rows.iter().map(|(_, object)| object.clone()).collect();
            assert_eq!(
                objects.len(),
                1,
                "{case}: range [{start}, {end}) of {unit} has {} committed row(s) naming {} \
                 objects, so each of its records is committed {} times; one object is wanted: \
                 {rows:?}",
                rows.len(),
                objects.len(),
                objects.len(),
            );
        }
    }

    /// The rows over `[14, 28)` in `state`.
    async fn rows_over_second_window(engine: &Engine, state: BatchState) -> Vec<BatchRecord> {
        engine
            .store
            .list_batches()
            .await
            .unwrap()
            .into_iter()
            .filter(|b| b.state == state && unit_range(b) == (14, 28))
            .collect()
    }

    /// Drives a file of two windows, `[0, 14)` and `[14, 28)`, into the
    /// state the `verification-failed` DR drill met (readback leg, 2026-11-28
    /// and 2026-12-07), by what the ledger shows rather than by counting
    /// passes, and returns the held row:
    ///
    /// 1. `[0, 14)` is kept on the wire (its put waits at a gate) while
    ///    `[14, 28)` is read behind it. `[14, 28)` is put under its derived
    ///    key and its read-back fails, as a faulty gateway's altered body
    ///    fails the checksum the store sent with it: it fails and is read
    ///    again.
    /// 2. Its rebuild finds the derived-key object and reads it back to reuse
    ///    it; that read-back fails too ("exists but its bytes differ"), so it
    ///    is written under its attempt key, a second object with the same
    ///    bytes. The fault has ended for it, and it verifies behind `[0, 14)`.
    /// 3. `[0, 14)`'s put goes through and its read-back fails: `[14, 28)` is
    ///    held VERIFIED above the failed range (`commit_held_back`).
    ///
    /// The re-read then rebuilds both windows, finds both derived-key objects
    /// good, reuses them and commits them: the held row's range is committed
    /// in another object with the same bytes.
    ///
    /// Unforced passes: a pass reads at most one window here
    /// (`max_records: 2`), and a forced pass settles it before the next is
    /// read, so only a window kept on the wire lets the one above it verify
    /// first.
    async fn hold_a_window_above_a_failed_range(
        engine: &mut Engine,
        store: &GatedObjects,
    ) -> BatchRecord {
        let lower = store.gate("b0-14");
        // `[14, 28)`: its first read-back (1) and its rebuild's probe (2).
        store.fail_reads("b14-28", 2);
        pass_until(engine, 14, BatchState::Verified).await;
        let held = rows_over_second_window(engine, BatchState::Verified).await;
        assert!(
            held.len() == 1
                && held[0]
                    .object_uri
                    .as_deref()
                    .is_some_and(|uri| uri.contains(&held[0].batch_id)),
            "[14, 28) verified under its attempt key, the read-back of its derived key having \
             failed: {held:?}"
        );
        // `[0, 14)`: its read-back, once its put goes through.
        store.fail_reads("b0-14", 1);
        lower.add_permits(1_000);
        for _ in 0..200 {
            if engine.unsettled.iter().any(|row| row.held_back) {
                break;
            }
            let _ = engine.run_source(SourceType::File, false).await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            engine.unsettled.len() == 1
                && engine.unsettled[0].held_back
                && engine.unsettled[0].batch_id == held[0].batch_id,
            "the window above the failed range is held: {:?}",
            engine.unsettled
        );
        held.into_iter().next().unwrap()
    }

    /// The `verification-failed` DR drill, readback leg: "no record is
    /// committed twice (got 20, want 0)". A window held VERIFIED above a
    /// failed range had written its range under its attempt key; the re-read
    /// committed the same range, with the same bytes, under the derived key;
    /// and `settle_one` then committed the held row as well. The held row is
    /// now retired as SUPERSEDED instead: the range is committed once, in one
    /// object, and nothing is lost.
    #[tokio::test]
    async fn a_held_window_whose_range_was_committed_in_another_object_is_retired_not_committed() {
        held_window_beside_a_committed_copy(false).await;
    }

    /// The same, with the SUPERSEDED write of the retirement failing after
    /// its FAILED write: the next pass finishes the retirement, rather than
    /// dropping the row as moved on and leaving it FAILED.
    #[tokio::test]
    async fn a_retirement_whose_superseded_write_failed_is_finished_on_the_next_pass() {
        held_window_beside_a_committed_copy(true).await;
    }

    async fn held_window_beside_a_committed_copy(superseded_write_fails: bool) {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, store, input) = pipelined_file_engine(dir.path(), 4).await;
        engine.set_seal_clock(|| in_hour(5));
        let held = hold_a_window_above_a_failed_range(&mut engine, &store).await;
        if superseded_write_fails {
            // The only SUPERSEDED write this engine makes in process is the
            // retirement's.
            FaultyLedger::install(&mut engine, &[LedgerWrite::To(BatchState::Superseded)]).await;
        }
        for _ in 0..40 {
            let _ = engine.run_source(SourceType::File, true).await;
            if engine.unsettled.is_empty()
                && engine.inflight.values().all(VecDeque::is_empty)
                && !rows_over_second_window(&engine, BatchState::SourceCommitted)
                    .await
                    .is_empty()
            {
                break;
            }
        }

        assert_one_object_per_range("held row above a failed range", &engine).await;
        let len = std::fs::metadata(&input).unwrap().len() as i128;
        assert_committed_without_a_gap("held row above a failed range", &engine, len).await;
        // The drill's sequence was reached: the held row named its attempt
        // key, the rebuild the derived key, with the same bytes.
        let committed = rows_over_second_window(&engine, BatchState::SourceCommitted).await;
        let retired = rows_over_second_window(&engine, BatchState::Superseded).await;
        assert!(
            committed.len() == 1 && retired.len() == 1,
            "the rebuild committed and the held row was retired: committed {committed:?}, \
             retired {retired:?}"
        );
        assert_eq!(
            retired[0].batch_id, held.batch_id,
            "the retired row is the held one"
        );
        assert!(
            committed[0]
                .object_uri
                .as_deref()
                .is_some_and(|uri| !uri.contains(&committed[0].batch_id)),
            "the rebuild reused the derived-key object: {committed:?}"
        );
        assert_ne!(
            committed[0].object_uri, retired[0].object_uri,
            "the held row wrote its own object"
        );
        assert_eq!(
            committed[0].object_sha256, retired[0].object_sha256,
            "with the same bytes as the rebuild's"
        );
        assert!(
            retired[0]
                .error_message
                .as_deref()
                .is_some_and(|m| m.contains(&committed[0].batch_id)),
            "the retired row names the row that committed its range: {:?}",
            retired[0].error_message
        );
        assert!(
            engine.unsettled.is_empty(),
            "no VERIFIED row is left uncommitted"
        );
    }

    /// The same sequence, with a crash between the rebuild's commit and the
    /// held row's settling: the held row is still VERIFIED at the restart,
    /// and its rebuild is committed in another object. Recovery retries a
    /// VERIFIED row's commit; it now finds the committed copy first and
    /// retires the row instead.
    #[tokio::test]
    async fn a_verified_row_whose_range_was_committed_in_another_object_is_retired_by_recovery() {
        verified_row_beside_a_committed_copy_after_a_restart(false).await;
    }

    /// The same, with the committed copy's object gone by the restart: its
    /// row says only that it verified when it committed. The copy is checked
    /// against the store before it is trusted with the range, so the held
    /// row, whose object still verifies, is committed rather than retired in
    /// favour of an object that is not there.
    #[tokio::test]
    async fn a_verified_row_is_committed_when_its_committed_copy_is_gone() {
        verified_row_beside_a_committed_copy_after_a_restart(true).await;
    }

    async fn verified_row_beside_a_committed_copy_after_a_restart(copy_gone: bool) {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "").unwrap();
        append_lines(&input, 1..=4);
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            &format!("sqlite://{}", dir.path().join("state.db").display()),
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_records = 2;
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.batching.idle_poll_interval_ms = 20;
        let store = GatedObjects::new();

        let (held, copy) = {
            let mut first = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            first.backend = store.clone();
            first.set_seal_clock(|| in_hour(5));
            let held = hold_a_window_above_a_failed_range(&mut first, &store).await;
            // The process dies before the held row's fate is recorded: the
            // next FAILED write fails, and the retirement is the only one
            // left to make. (Before this fix nothing was written FAILED:
            // the held row committed here, beside its rebuild.)
            FaultyLedger::install(&mut first, &[LedgerWrite::To(BatchState::Failed)]).await;
            pass_until(&mut first, 14, BatchState::SourceCommitted).await;
            let copy = rows_over_second_window(&first, BatchState::SourceCommitted).await;
            assert_eq!(copy.len(), 1, "the rebuild committed: {copy:?}");
            (held, copy.into_iter().next().unwrap())
        };
        if copy_gone {
            let uri = copy
                .object_uri
                .as_deref()
                .expect("the copy names its object");
            store.inner.delete_object(uri).await.unwrap();
        }

        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = store.clone();
        engine.set_seal_clock(|| in_hour(5));
        let summary = engine.recover().await.unwrap();
        for _ in 0..6 {
            let _ = engine.run_source(SourceType::File, true).await;
        }

        let case = if copy_gone {
            "after a restart, the copy gone"
        } else {
            "after a restart"
        };
        let len = std::fs::metadata(&input).unwrap().len() as i128;
        assert_committed_without_a_gap(case, &engine, len).await;
        let state = engine
            .store
            .get_batch(&held.batch_id)
            .await
            .unwrap()
            .unwrap()
            .state;
        if copy_gone {
            assert_eq!(
                state,
                BatchState::SourceCommitted,
                "{case}: the held row, whose object verifies, is committed: {summary:?}"
            );
        } else {
            assert_one_object_per_range(case, &engine).await;
            assert_eq!(
                state,
                BatchState::Superseded,
                "{case}: the held row is retired, not committed: {summary:?}"
            );
            assert_eq!(
                summary.committed, 0,
                "{case}: recovery committed nothing a second time: {summary:?}"
            );
        }
        assert!(
            engine.unsettled.is_empty(),
            "{case}: no VERIFIED row is left uncommitted"
        );
    }

    /// What counts as a committed copy of a VERIFIED row's range: the same
    /// unit and exact range, the same digest, another object; anything else
    /// is not, and the row commits as before (a duplicate at worst, never a
    /// loss).
    #[test]
    fn a_committed_copy_is_the_same_range_with_the_same_bytes_in_another_object() {
        let marker = |inode: u64, at: u64| ProgressMarker::File {
            path: "/in.log".into(),
            inode: Some(inode),
            start_byte: at,
            end_byte: at,
            file_size: 28,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
        };
        let row = |id: &str, state: BatchState, object: &str, digest: &str| {
            let mut r = vtop_state::test_battery::sample_record(id);
            r.source_type = SourceType::File;
            r.source_name = "/in.log".into();
            r.state = state;
            r.progress_start = marker(9, 14);
            r.progress_end = marker(9, 28);
            r.object_uri = Some(object.into());
            r.object_sha256 = Some(digest.into());
            r
        };
        let held = row("held", BatchState::Verified, "s3://b/attempt", "d1");
        let copy = row(
            "rebuild",
            BatchState::SourceCommitted,
            "s3://b/derived",
            "d1",
        );
        assert!(is_committed_copy(&held, &copy));

        let differs = |change: &dyn Fn(&mut BatchRecord), why: &str| {
            let mut other = copy.clone();
            change(&mut other);
            assert!(!is_committed_copy(&held, &other), "{why}");
        };
        differs(
            &|r: &mut BatchRecord| r.object_uri = held.object_uri.clone(),
            "the same object: committing the row names no second object",
        );
        differs(
            &|r: &mut BatchRecord| r.object_sha256 = Some("d2".into()),
            "other bytes: the copy may not hold the row's records",
        );
        differs(
            &|r: &mut BatchRecord| r.object_sha256 = None,
            "no digest proves nothing",
        );
        differs(
            &|r: &mut BatchRecord| r.object_uri = None,
            "no object to compare",
        );
        differs(
            &|r: &mut BatchRecord| r.state = BatchState::Verified,
            "a row that has not committed",
        );
        differs(
            &|r: &mut BatchRecord| r.batch_id = "held".into(),
            "the row itself",
        );
        differs(
            &|r: &mut BatchRecord| r.tenant = "other".into(),
            "another tenant",
        );
        differs(
            &|r: &mut BatchRecord| r.progress_start = marker(9, 0),
            "a wider range: not the same range",
        );
        differs(
            &|r: &mut BatchRecord| r.progress_end = marker(9, 21),
            "a shorter range: not the same range",
        );
        differs(
            &|r: &mut BatchRecord| {
                r.progress_start = marker(10, 14);
                r.progress_end = marker(10, 28);
            },
            "another file at the path",
        );
        let mut unrecorded = held.clone();
        unrecorded.object_sha256 = None;
        assert!(
            !is_committed_copy(&unrecorded, &copy),
            "a row with no digest of its own cannot be proven the same"
        );
        let mut no_object = held.clone();
        no_object.object_uri = Some(String::new());
        assert!(
            !is_committed_copy(&no_object, &copy),
            "a row with no object of its own"
        );
    }

    /// The later window fails first, and is handed back; then the earlier
    /// one fails. The read head must land at the EARLIER start: rewinding
    /// to the later one last would skip the range between them.
    #[tokio::test]
    async fn two_windows_of_one_file_failing_out_of_order_rewind_to_the_lower_start() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, store, input) = pipelined_file_engine(dir.path(), 6).await;
        let first = store.gate("b0-14");
        store.refuse_once("b0-14");
        store.refuse_once("b14-28");
        pass_until(&mut engine, 14, BatchState::ReplayRequired).await;

        first.add_permits(1_000);
        for _ in 0..8 {
            let _ = engine.run_source(SourceType::File, true).await;
        }
        let len = std::fs::metadata(&input).unwrap().len() as i128;
        assert_committed_without_a_gap("later window failed first", &engine, len).await;
    }

    /// Two windows of one unit sealed in the same pass (the buffered one by
    /// overflow, the new one by its threshold), and both fail. The read head
    /// must be handed back to the LOWER start: handing back each start in
    /// turn left it at the higher one, the next pass committed past the
    /// lower range, and the restart's rewind of it was clamped to that
    /// commit. `spool` runs it on a syslog spool, else on a file.
    async fn two_failed_windows_of_one_unit_in_one_pass(spool: bool) {
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        let source_type = if spool {
            cfg.sources.file = None;
            cfg.sources.syslog_spool = Some(vtop_core::config::SyslogSpoolConfig {
                enabled: true,
                paths: vec![input.to_string_lossy().into_owned()],
            });
            SourceType::SyslogSpool
        } else {
            SourceType::File
        };
        cfg.batching.max_records = 2;
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.batching.idle_poll_interval_ms = 20;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = Arc::new(vtop_upload::MockBackend::new().with_throttled_puts(2));
        // One line, below the threshold: buffered.
        let _ = engine.run_source(source_type.clone(), false).await;
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&input)
                .unwrap();
            write!(f, "line 2\nline 3\n").unwrap();
        }
        // This pass seals [0, 7) and [7, 21), and the store refuses both.
        // They stay in flight across cycles, so they settle in a later pass.
        let failed = passes_until_failed(&mut engine, &source_type, 2).await;
        assert_eq!(
            failed.len(),
            2,
            "both windows of the pass failed: {failed:?}"
        );
        for _ in 0..10 {
            let _ = engine.run_source(source_type.clone(), false).await;
        }
        let len = std::fs::metadata(&input).unwrap().len() as i128;
        assert_committed_without_a_gap("two failures in one pass", &engine, len).await;
    }

    #[tokio::test]
    async fn two_windows_of_one_file_failing_in_one_pass_rewind_to_the_lower_start() {
        two_failed_windows_of_one_unit_in_one_pass(false).await;
    }

    #[tokio::test]
    async fn two_windows_of_one_spool_failing_in_one_pass_rewind_to_the_lower_start() {
        two_failed_windows_of_one_unit_in_one_pass(true).await;
    }

    /// Review of #891: the buffered window of a file and a full window of the
    /// content that replaced it at the same inode are sealed in one pass, both
    /// start at byte 0, and both fail. The replacement's fingerprint proves it
    /// another file, so it keeps its own rewind: the old content's rewind is
    /// refused (its bytes are gone), and the replacement's must still be
    /// attempted, or the read head stays past it and a later commit skips it.
    #[tokio::test]
    async fn a_replacement_failing_with_the_old_content_it_replaced_is_still_read_again() {
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        // Lines over a fingerprint's length, so old and new content are
        // proven different, not merely of other lengths.
        let line = |c: char| format!("{}\n", c.to_string().repeat(5_000));
        std::fs::write(&input, line('a')).unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_records = 2;
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.batching.idle_poll_interval_ms = 20;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = Arc::new(vtop_upload::MockBackend::new().with_throttled_puts(2));
        // The old content, below the threshold: buffered.
        let _ = engine.run_source(SourceType::File, false).await;
        // Rewritten in place: the same inode, other bytes, two lines.
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(&input)
                .unwrap();
            write!(f, "{}{}", line('b'), line('c')).unwrap();
        }
        // The old content's rewind is refused (its bytes are gone), so a
        // pass reports an error; what matters is what the ledger holds. The
        // windows stay in flight across cycles and settle in a later pass.
        let failed = passes_until_failed(&mut engine, &SourceType::File, 2).await;
        assert_eq!(
            failed.len(),
            2,
            "the old window and the replacement's both failed: {failed:?}"
        );
        for _ in 0..10 {
            let _ = engine.run_source(SourceType::File, false).await;
        }
        let len = std::fs::metadata(&input).unwrap().len() as i128;
        assert_committed_without_a_gap("a replacement failing with the old content", &engine, len)
            .await;
    }

    /// The engine's half on its own: one rewind per unit, the lowest, and the
    /// starts it covers; units kept apart and in first-seen order.
    #[test]
    fn the_rewind_of_a_unit_is_its_lowest_failed_start() {
        let k = |partition: i32, start: i64| ProgressMarker::Kafka {
            topic: "t".into(),
            partition,
            start_offset: start,
            end_offset: start + 9,
            consumer_group: "g".into(),
            topic_id: None,
        };
        let (lowest, covered) = lowest_rewind_per_unit(vec![k(0, 40), k(1, 5), k(0, 30), k(0, 50)]);
        assert_eq!(lowest, vec![k(0, 30), k(1, 5)]);
        assert_eq!(covered, vec![(0, k(0, 40)), (0, k(0, 50))]);
    }

    fn kafka_range(id: Option<&str>, start: i64, end: i64) -> ProgressMarker {
        ProgressMarker::Kafka {
            topic: "t".into(),
            partition: 0,
            start_offset: start,
            end_offset: end,
            consumer_group: "g".into(),
            topic_id: id.map(str::to_owned),
        }
    }

    /// The ranges of a deleted topic and of the one created in its place are
    /// two units: the old one's rewind is refused, and one rewind for both
    /// would go to the wrong offset or be refused with it.
    #[test]
    fn a_recreated_topic_has_a_rewind_of_its_own() {
        let old = |start| kafka_range(Some("old"), start, start + 9);
        let new = |start| kafka_range(Some("new"), start, start + 9);
        let (lowest, covered) =
            lowest_rewind_per_unit(vec![old(40), new(20), old(30), new(10), new(50)]);
        assert_eq!(lowest, vec![old(30), new(10)]);
        assert_eq!(covered.len(), 3, "{covered:?}");

        let mut plan = RewindPlan::default();
        plan.add(&old(0));
        assert_eq!(plan.markers(), vec![old(0)]);
        assert!(
            !plan.holds_back(&new(10)),
            "nothing below the new topic's range is read again"
        );
        assert!(plan.holds_back(&old(10)));
        assert!(
            plan.holds_back(&kafka_range(None, 10, 19)),
            "a range without an id can be the old topic's"
        );
    }

    #[cfg(feature = "kafka")]
    fn committed_kafka(
        topic: &str,
        partition: i32,
        id: Option<&str>,
        (first_start, end_offset): (i64, i64),
    ) -> vtop_state::CommittedKafkaOffset {
        vtop_state::CommittedKafkaOffset {
            topic: topic.into(),
            partition,
            consumer_group: "g".into(),
            topic_id: id.map(str::to_owned),
            end_offset,
            newest_end: Some(end_offset),
            first_start: Some(first_start),
            passed_over: None,
        }
    }

    /// What a start says about a topic the ledger holds under two ids: that
    /// records are probably missing only where the new topic's ranges begin
    /// exactly where the old one's end. Retention, or a consumer that began
    /// later, leaves another offset and proves nothing.
    #[cfg(feature = "kafka")]
    #[test]
    fn a_ledger_with_a_skipped_beginning_is_named_and_another_is_not() {
        let row = committed_kafka;
        let ledger = [
            row("skipped", 0, Some("old"), (0, 59)),
            row("skipped", 0, Some("new"), (60, 79)),
            row("skipped", 1, Some("old"), (0, 9)),
            row("skipped", 1, Some("new"), (0, 79)),
            row("whole", 0, Some("old"), (0, 59)),
            row("whole", 0, Some("new"), (0, 99)),
            row("expired", 0, Some("old"), (0, 59)),
            row("expired", 0, Some("new"), (70, 99)),
            row("once", 0, Some("new"), (5, 99)),
            row("unread", 0, Some("old"), (0, 59)),
            row("legacy", 0, None, (0, 59)),
            row("legacy", 0, Some("new"), (60, 99)),
            row("unknown", 0, Some("old"), (0, 59)),
            row("unknown", 0, Some("new"), (60, 99)),
        ];
        let current = |topic: &str| (topic != "unknown").then(|| "new".to_string());
        let found = recreated_topics(&ledger, "g", current);
        let named: Vec<(&str, &[(i32, i64)])> = found
            .iter()
            .map(|t| (t.topic.as_str(), t.skipped.as_slice()))
            .collect();
        assert_eq!(
            named,
            vec![
                ("expired", &[][..]),
                ("skipped", &[(0, 60)][..]),
                ("whole", &[][..]),
            ]
        );
        assert!(recreated_topics(&ledger, "another", current).is_empty());
    }

    /// Every committed file batch as (inode, start byte, end byte, records).
    async fn committed_file_ranges(engine: &Engine) -> Vec<(Option<u64>, u64, u64, Option<i64>)> {
        let mut got: Vec<_> = engine
            .store
            .list_batches()
            .await
            .unwrap()
            .into_iter()
            .filter(|b| b.state == BatchState::SourceCommitted)
            .map(|b| {
                let (
                    ProgressMarker::File {
                        inode, start_byte, ..
                    },
                    ProgressMarker::File { end_byte, .. },
                ) = (&b.progress_start, &b.progress_end)
                else {
                    panic!("a file batch carries file markers");
                };
                (*inode, *start_byte, *end_byte, b.record_count)
            })
            .collect();
        got.sort();
        got
    }

    /// #621: a batch fails and its range is handed back while the file is
    /// still at its path - then logrotate renames it, compresses it and
    /// removes the original before the re-read. The next read found another
    /// inode at the path and restarted on the new file; the failed range was
    /// never archived and nothing said so. It is now re-read through the
    /// descriptor the adapter kept on the old file, under the old inode, and
    /// the new file is archived from its first byte.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_failed_range_whose_file_is_rotated_before_the_re_read_is_archived_from_the_old_file()
    {
        use std::os::unix::fs::MetadataExt;
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("app.log");
        std::fs::write(&input, "old 1\nold 2\n").unwrap(); // 12 bytes
        let old_inode = std::fs::metadata(&input).unwrap().ino();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = Arc::new(vtop_upload::MockBackend::new().with_throttled_puts(1));
        let first = engine.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(first[0].final_state, BatchState::Failed);

        let rotated = dir.path().join("app.log.1");
        std::fs::rename(&input, &rotated).unwrap();
        std::fs::write(&input, "new 1\n").unwrap(); // 6 bytes
        std::fs::remove_file(&rotated).unwrap();
        let new_inode = std::fs::metadata(&input).unwrap().ino();

        for _ in 0..3 {
            engine.run_source(SourceType::File, true).await.unwrap();
        }
        assert_eq!(
            committed_file_ranges(&engine).await,
            {
                let mut want = vec![
                    (Some(old_inode), 0, 12, Some(2)),
                    (Some(new_inode), 0, 6, Some(1)),
                ];
                want.sort();
                want
            },
            "the failed range once, from the old file, and the new file whole"
        );
    }

    /// #621 across a restart: the batch failed, the engine stopped before the
    /// re-read, and the file was rotated by rename while it was down. Recovery
    /// refused the rewind at every start and the range was never archived. It
    /// now finds the rotated file beside the path (same inode, same first
    /// bytes) and re-reads the range from it - once: a later restart, which
    /// still sees the old FAILED row, finds the range archived and does not
    /// archive it again.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_failed_range_rotated_away_while_the_engine_was_down_is_archived_once_by_recovery() {
        use std::os::unix::fs::MetadataExt;
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("app.log");
        std::fs::write(&input, "old 1\nold 2\n").unwrap(); // 12 bytes
        let old_inode = std::fs::metadata(&input).unwrap().ino();
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let config = |work: &str| {
            let mut cfg = file_config(
                dir.path().join(work).to_str().unwrap(),
                &url,
                vec![input.to_string_lossy().into_owned()],
                "mock",
            );
            cfg.batching.max_batch_age_seconds = 3_600;
            cfg
        };

        {
            let mut first = Engine::new(config("work-1"), StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            first.backend = Arc::new(vtop_upload::MockBackend::new().with_throttled_puts(1));
            let done = first.run_source(SourceType::File, true).await.unwrap();
            assert_eq!(done[0].final_state, BatchState::Failed);
        } // the engine stops before the re-read

        std::fs::rename(&input, dir.path().join("app.log.1")).unwrap();
        std::fs::write(&input, "new 1\n").unwrap(); // 6 bytes
        let new_inode = std::fs::metadata(&input).unwrap().ino();

        let want = {
            let mut want = vec![
                (Some(old_inode), 0, 12, Some(2)),
                (Some(new_inode), 0, 6, Some(1)),
            ];
            want.sort();
            want
        };
        {
            let mut second = Engine::new(config("work-2"), StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            let summary = second.recover().await.unwrap();
            assert_eq!(summary.still_pending, 0, "{summary:?}");
            for _ in 0..3 {
                second.run_source(SourceType::File, true).await.unwrap();
            }
            assert_eq!(
                committed_file_ranges(&second).await,
                want,
                "the failed range from the rotated file, and the new file whole"
            );
        }
        let mut third = Engine::new(config("work-3"), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        third.recover().await.unwrap();
        for _ in 0..3 {
            third.run_source(SourceType::File, true).await.unwrap();
        }
        assert_eq!(
            committed_file_ranges(&third).await,
            want,
            "a later restart finds the range archived and archives nothing again"
        );
    }

    /// A batch of several reads is VERIFIED and not committed when the engine
    /// stops, and its file is renamed. The batch's end marker names its last
    /// read alone; from that the start took the batch not to join the one
    /// before it, and said of all its bytes that they are not archived.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_recovered_batch_of_several_reads_is_counted_from_its_first_byte() {
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("app.log");
        let config = || {
            let mut cfg = file_config(
                dir.path().join("work").to_str().unwrap(),
                &format!("sqlite://{}", dir.path().join("state.db").display()),
                vec![input.to_string_lossy().into_owned()],
                "mock",
            );
            cfg.batching.max_batch_age_seconds = 3_600;
            cfg
        };
        let streams = || StreamsConfig { streams: vec![] };
        let backend: Arc<dyn UploadBackend> = Arc::new(vtop_upload::MockBackend::new());
        {
            let mut first = Engine::new(config(), streams()).await.unwrap();
            first.backend = Arc::clone(&backend);
            std::fs::write(&input, "one\n").unwrap();
            first.run_source(SourceType::File, true).await.unwrap();
            append_line(&input, "two");
            first.run_source(SourceType::File, false).await.unwrap();
            append_line(&input, "three");
            let to = LedgerWrite::To(BatchState::SourceCommitted);
            FaultyLedger::install(&mut first, &[to]).await;
            let refused = first.run_source(SourceType::File, true).await;
            assert!(refused.is_err(), "the control: not committed");
            let rows = first.store.list_batches().await.unwrap();
            let held: Vec<_> = rows
                .iter()
                .filter(|row| row.state == BatchState::Verified)
                .collect();
            assert_eq!(held.len(), 1, "{rows:?}");
            assert_eq!(file_range(held[0]), (4, 14), "the control: one batch");
            assert_eq!(start_position(&held[0].progress_end), 8, "of two reads");
        } // the engine stops

        std::fs::rename(&input, dir.path().join("app.log.1")).unwrap();
        std::fs::write(&input, "fresh\n").unwrap();
        let mut second = Engine::new(config(), streams()).await.unwrap();
        second.backend = backend;
        let summary = second.recover().await.unwrap();
        assert_eq!(summary.committed, 1, "{summary:?}");
        assert_eq!(second.files_left_behind(), 0, "all of it is archived");
    }

    /// A file that is gone was longer than what is archived of it. After a
    /// batch that a limit cut, whole lines are missing; after one that read to
    /// the end of the file, only a last line without a newline is, and that
    /// is no warning at every start.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_start_tells_a_full_batch_from_one_that_read_to_the_end() {
        for (text, archived, behind) in [("a\nb\nc\n", 4, 1), ("a\npart", 2, 0)] {
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("app-0101.log");
            let config = || {
                let mut cfg = file_config(
                    dir.path().join("work").to_str().unwrap(),
                    &format!("sqlite://{}", dir.path().join("state.db").display()),
                    vec![input.to_string_lossy().into_owned()],
                    "mock",
                );
                cfg.batching.max_records = 2;
                cfg
            };
            let streams = || StreamsConfig { streams: vec![] };
            std::fs::write(&input, text).unwrap();
            {
                let mut first = Engine::new(config(), streams()).await.unwrap();
                first.run_source(SourceType::File, true).await.unwrap();
                let rows = first.store.list_batches().await.unwrap();
                let ranges: Vec<_> = rows.iter().map(file_range).collect();
                assert_eq!(ranges, [(0, archived)], "{text:?}: the control");
            }
            std::fs::remove_file(&input).unwrap();
            for start in 1..3 {
                let mut next = Engine::new(config(), streams()).await.unwrap();
                next.recover().await.unwrap();
                assert_eq!(next.files_left_behind(), behind, "{text:?}, start {start}");
            }
        }
    }

    /// A window fails, and is rebuilt as it was. What the same pass then reads
    /// after it has only what the window left of the limits: fewer records
    /// than a batch may have, and yet the read did not get to the end of the
    /// file. The failed row beside the batch says so, and the whole line after
    /// it is said to be missing.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_start_does_not_take_a_read_after_a_rebuilt_window_for_one_to_the_end() {
        use std::io::Write as _;
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("app-0101.log");
        let config = || {
            let mut cfg = file_config(
                dir.path().join("work").to_str().unwrap(),
                &format!("sqlite://{}", dir.path().join("state.db").display()),
                vec![input.to_string_lossy().into_owned()],
                "mock",
            );
            cfg.batching.max_records = 3;
            cfg
        };
        let streams = || StreamsConfig { streams: vec![] };
        std::fs::write(&input, "a\nb\n").unwrap();
        {
            let mut first = Engine::new(config(), streams()).await.unwrap();
            first.backend = Arc::new(vtop_upload::MockBackend::new().with_throttled_puts(1));
            first.run_source(SourceType::File, true).await.unwrap();
            assert!(committed_file_ranges(&first).await.is_empty(), "it fails");
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&input)
                .unwrap();
            file.write_all(b"c\nd\n").unwrap();
            first.run_source(SourceType::File, true).await.unwrap();
            let got: Vec<_> = committed_file_ranges(&first)
                .await
                .into_iter()
                .map(|(_, start, end, records)| (start, end, records))
                .collect();
            assert_eq!(got, [(0, 4, Some(2)), (4, 6, Some(1))], "the control");
        }
        std::fs::remove_file(&input).unwrap();
        for start in 1..3 {
            let mut next = Engine::new(config(), streams()).await.unwrap();
            next.recover().await.unwrap();
            assert_eq!(next.files_left_behind(), 1, "start {start}");
        }
    }

    /// Review of #621 (Codex): a re-read of a rotated file must not become the
    /// path's restart position. One cycle sees the rotation: the old file's
    /// buffered window is sealed and fails, and the new file's window commits.
    /// The old range is then re-read from the rotated file and commits, after
    /// the new file's batch. The restart seed was the newest committed row of
    /// the path, by creation, so it named the rotated file. The restart then
    /// took the new file for a rotation and archived it again from byte 0.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_re_read_of_a_rotated_file_does_not_take_over_the_paths_restart_position() {
        use std::os::unix::fs::MetadataExt;
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("app.log");
        std::fs::write(&input, "old 1\nold 2\n").unwrap(); // 12 bytes
        let old_inode = std::fs::metadata(&input).unwrap().ino();
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let config = |work: &str| {
            let mut cfg = file_config(
                dir.path().join(work).to_str().unwrap(),
                &url,
                vec![input.to_string_lossy().into_owned()],
                "mock",
            );
            cfg.batching.max_records = 10_000;
            cfg.batching.max_bytes = 104_857_600;
            cfg.batching.max_batch_age_seconds = 3_600;
            // One upload at a time, in the order the windows were sealed: the
            // old file's window goes first, so the one throttled put below is
            // its upload, whatever the pipeline does between puts.
            cfg.batching.max_concurrent_batches = 1;
            cfg
        };
        let new_inode;
        {
            let mut first = Engine::new(config("work-1"), StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            let held = first.run_source(SourceType::File, false).await.unwrap();
            assert!(
                held.is_empty(),
                "the old file's window is buffered, not flushed"
            );

            std::fs::rename(&input, dir.path().join("app.log.1")).unwrap();
            std::fs::write(&input, "new 1\nnew 2\nnew 3\n").unwrap(); // 18 bytes
            new_inode = std::fs::metadata(&input).unwrap().ino();

            // One cycle: the rotation seals the old window, the new file is
            // read and flushed. The old window's upload is throttled; the new
            // one's goes through.
            first.backend = Arc::new(vtop_upload::MockBackend::new().with_throttled_puts(1));
            let rotated = first.run_source(SourceType::File, true).await.unwrap();
            let failed: Vec<_> = rotated
                .iter()
                .filter(|o| o.final_state == BatchState::Failed)
                .collect();
            assert_eq!(failed.len(), 1, "the old window fails: {rotated:?}");
            assert_eq!(
                committed_file_ranges(&first).await,
                vec![(Some(new_inode), 0, 18, Some(3))],
                "and the new file's window commits in the same cycle"
            );
            // The old range is re-read from the rotated file and commits
            // later, under the same path.
            for _ in 0..3 {
                first.run_source(SourceType::File, true).await.unwrap();
            }
            let mut want = vec![
                (Some(old_inode), 0, 12, Some(2)),
                (Some(new_inode), 0, 18, Some(3)),
            ];
            want.sort();
            assert_eq!(committed_file_ranges(&first).await, want);
        } // the engine stops

        let mut second = Engine::new(config("work-2"), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        second.recover().await.unwrap();
        for _ in 0..3 {
            second.run_source(SourceType::File, true).await.unwrap();
        }
        let new_batches: Vec<_> = committed_file_ranges(&second)
            .await
            .into_iter()
            .filter(|(inode, ..)| *inode == Some(new_inode))
            .collect();
        assert_eq!(
            new_batches,
            vec![(Some(new_inode), 0, 18, Some(3))],
            "the new file resumes at its committed 18 after the restart; it is not \
             archived again from byte 0"
        );

        // And it resumes there: a line appended now is archived on its own.
        std::fs::OpenOptions::new()
            .append(true)
            .open(&input)
            .unwrap()
            .write_all(b"new 4\n")
            .unwrap();
        second.run_source(SourceType::File, true).await.unwrap();
        assert!(
            committed_file_ranges(&second)
                .await
                .contains(&(Some(new_inode), 18, 24, Some(1))),
            "the restart position kept: {:?}",
            committed_file_ranges(&second).await
        );
    }

    /// `vtop_source_replay_refused_total` for one tenant's file sources, read
    /// back through the registry as a scrape would.
    fn refused_so_far(tenant: &str) -> u64 {
        refused_replays(tenant, "file")
    }

    /// The same for the sources of one type.
    fn refused_replays(tenant: &str, source_type: &str) -> u64 {
        let mx = telemetry::init().unwrap();
        mx.registry
            .gather()
            .iter()
            .filter(|f| f.name().ends_with("source_replay_refused_total"))
            .flat_map(|f| f.get_metric().iter())
            .find(|m| {
                let labels = m.get_label();
                labels
                    .iter()
                    .any(|l| l.name() == "tenant" && l.value() == tenant)
                    && labels
                        .iter()
                        .any(|l| l.name() == "source_type" && l.value() == source_type)
            })
            .map_or(0, |m| m.get_counter().get_value() as u64)
    }

    /// #621 (review): the batch fails, its range is handed back, the file is
    /// rotated away - and the rotated file is then truncated above its first
    /// page, so its fingerprint still matches. The re-read through the held
    /// descriptor archived the shortened prefix as though it were the range.
    /// It is refused instead, and counted like any refused rewind.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rotated_file_truncated_before_its_re_read_is_refused_and_counted() {
        use std::os::unix::fs::MetadataExt;
        let _serial = THROTTLE_TESTS.lock().await;
        let tenant = "truncated-621";
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("app.log");
        let old: String = (0..200)
            .map(|i| format!("line {i:04} of the old file\n"))
            .collect();
        std::fs::write(&input, &old).unwrap();
        let old_inode = std::fs::metadata(&input).unwrap().ino();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.engine.tenant = tenant.into();
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = Arc::new(vtop_upload::MockBackend::new().with_throttled_puts(1));
        let first = engine.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(first[0].final_state, BatchState::Failed);

        let rotated = dir.path().join("app.log.1");
        std::fs::rename(&input, &rotated).unwrap();
        std::fs::write(&input, "new 1\n").unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&rotated)
            .unwrap()
            .set_len(4_500)
            .unwrap();

        let before = refused_so_far(tenant);
        for _ in 0..3 {
            engine.run_source(SourceType::File, true).await.unwrap();
        }
        assert_eq!(
            refused_so_far(tenant) - before,
            1,
            "the refused re-read is counted under the engine's tenant"
        );
        let committed = committed_file_ranges(&engine).await;
        assert!(
            committed
                .iter()
                .all(|(inode, ..)| *inode != Some(old_inode)),
            "nothing of the shortened file is archived as the range: {committed:?}"
        );
        assert_eq!(committed.len(), 1, "the new file is: {committed:?}");
    }

    /// #621: when the rotated file is gone (compressed and removed while the
    /// engine was down), the range cannot be re-read. That stays loud - and is
    /// counted, not only logged, so it can be alerted on.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_range_whose_file_is_gone_is_refused_and_counted() {
        let _serial = THROTTLE_TESTS.lock().await;
        let tenant = "refused-621";
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("app.log");
        std::fs::write(&input, "old 1\nold 2\n").unwrap();
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let config = |work: &str| {
            let mut cfg = file_config(
                dir.path().join(work).to_str().unwrap(),
                &url,
                vec![input.to_string_lossy().into_owned()],
                "mock",
            );
            cfg.batching.max_batch_age_seconds = 3_600;
            cfg.engine.tenant = tenant.into();
            cfg
        };
        {
            let mut first = Engine::new(config("work-1"), StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            first.backend = Arc::new(vtop_upload::MockBackend::new().with_throttled_puts(1));
            let done = first.run_source(SourceType::File, true).await.unwrap();
            assert_eq!(done[0].final_state, BatchState::Failed);
        }
        std::fs::rename(&input, dir.path().join("app.log.1")).unwrap();
        std::fs::write(&input, "new 1\n").unwrap();
        std::fs::remove_file(dir.path().join("app.log.1")).unwrap();

        let before = refused_so_far(tenant);
        let mut second = Engine::new(config("work-2"), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let summary = second.recover().await.unwrap();
        assert_eq!(summary.still_pending, 1, "{summary:?}");
        assert_eq!(
            refused_so_far(tenant) - before,
            1,
            "the refused rewind is counted under the engine's tenant"
        );
    }

    /// The same of a file that is archived in part, line by line and as a whole
    /// file: the range is one refused rewind, and not a file left behind as
    /// well. What the failed read saw above the range is.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_lost_range_of_a_renamed_file_is_counted_once() {
        use std::io::Write as _;
        let _serial = THROTTLE_TESTS.lock().await;
        for (whole, text, behind) in [
            (false, "two\n", 0),
            (true, "two\n", 0),
            (false, "two\nthree", 1),
        ] {
            let case = format!("whole file: {whole}, {text:?}");
            let tenant = format!("lost-once-{whole}-{behind}");
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("app.log");
            let config = |work: &str| {
                let mut cfg = file_config(
                    dir.path().join(work).to_str().unwrap(),
                    &format!("sqlite://{}", dir.path().join("state.db").display()),
                    vec![input.to_string_lossy().into_owned()],
                    "mock",
                );
                cfg.engine.tenant = tenant.clone();
                cfg.sources.file.as_mut().unwrap().whole_file = whole;
                cfg
            };
            let streams = || StreamsConfig { streams: vec![] };
            std::fs::write(&input, "one\n").unwrap();
            {
                let mut first = Engine::new(config("work-1"), streams()).await.unwrap();
                first.run_source(SourceType::File, true).await.unwrap();
                let mut file = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&input)
                    .unwrap();
                file.write_all(text.as_bytes()).unwrap();
                first.backend = Arc::new(vtop_upload::MockBackend::new().with_throttled_puts(1));
                let done = first.run_source(SourceType::File, true).await.unwrap();
                assert_eq!(done[0].final_state, BatchState::Failed, "{case}");
                let got = committed_file_ranges(&first).await;
                assert_eq!(got.len(), 1, "{case}: {got:?}");
            }
            // Rotated, compressed and deleted; made first, the new file has
            // another inode.
            let next = dir.path().join("next");
            std::fs::write(&next, "fresh\n").unwrap();
            std::fs::remove_file(&input).unwrap();
            std::fs::rename(&next, &input).unwrap();

            let before = refused_so_far(&tenant);
            let mut second = Engine::new(config("work-2"), streams()).await.unwrap();
            second.recover().await.unwrap();
            for _ in 0..3 {
                second.run_source(SourceType::File, true).await.unwrap();
            }
            assert_eq!(refused_so_far(&tenant) - before, 1, "{case}: the range");
            assert_eq!(second.files_left_behind(), behind, "{case}: the file");
        }
    }

    /// #736: a restart keeps the committed rows that a new file can have come
    /// from, picked for the file as it was when they were read. A file that has
    /// changed since is decided on every row: the only row that proves it, or
    /// the second that forbids to choose, may not have been kept.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_new_file_that_changes_while_the_ledger_is_read_is_decided_on_every_row() {
        struct Case {
            name: &'static str,
            /// Archived, then gone, each from a path of its own.
            originals: &'static [&'static str],
            /// The new file when the rows are picked, if there is one.
            new: Option<&'static str>,
            /// Whether an empty one is there too.
            empty: bool,
            /// Written to its end after that.
            appended: &'static str,
            /// Renamed over it after that: the first original, with a line more.
            renamed_over: bool,
            reads: usize,
            resumes_at: Option<u64>,
        }
        let case = Case {
            name: "",
            originals: &["one\ntwo\n"],
            new: Some("one\ntwo\nthree\n"),
            empty: false,
            appended: "",
            renamed_over: false,
            reads: 2,
            resumes_at: Some(8),
        };
        let cases = [
            Case {
                name: "no new file",
                new: None,
                reads: 1,
                resumes_at: None,
                ..case
            },
            Case {
                name: "an empty new file",
                new: Some(""),
                reads: 1,
                resumes_at: None,
                ..case
            },
            Case {
                name: "a copy",
                ..case
            },
            Case {
                name: "a copy, and an empty file",
                empty: true,
                ..case
            },
            Case {
                name: "a copy of one of two",
                originals: &["one\n", "one\ntwo\n"],
                resumes_at: Some(0),
                ..case
            },
            Case {
                name: "a copy still being written: its original was not kept",
                new: Some("on"),
                appended: "e\ntwo\nthree\n",
                reads: 3,
                ..case
            },
            Case {
                name: "a copy still being written: one of two originals was not kept",
                originals: &["one\n", "one\ntwo\n"],
                new: Some("one\n"),
                appended: "two\nthree\n",
                reads: 3,
                resumes_at: Some(0),
                ..case
            },
            Case {
                name: "a renamed file that came since",
                new: Some("another\n"),
                renamed_over: true,
                reads: 3,
                ..case
            },
        ];
        for case in cases {
            let name = case.name;
            let dir = tempfile::tempdir().unwrap();
            let (spool, gone) = (dir.path().join("spool"), dir.path().join("gone"));
            std::fs::create_dir(&spool).unwrap();
            std::fs::create_dir(&gone).unwrap();
            let config = || {
                file_config(
                    dir.path().join("work").to_str().unwrap(),
                    &format!("sqlite://{}", dir.path().join("state.db").display()),
                    vec![spool.join("*.log").to_string_lossy().into_owned()],
                    "mock",
                )
            };
            let streams = || StreamsConfig { streams: vec![] };
            for (n, text) in case.originals.iter().enumerate() {
                std::fs::write(spool.join(format!("app{n}.log")), text).unwrap();
            }
            {
                let mut engine = Engine::new(config(), streams()).await.unwrap();
                engine.run_source(SourceType::File, true).await.unwrap();
                let archived = committed_file_ranges(&engine).await;
                assert_eq!(archived.len(), case.originals.len(), "{name}: {archived:?}");
            }
            // Out of the pattern's sight, so that no new file gets the inode.
            for n in 0..case.originals.len() {
                let file = format!("app{n}.log");
                std::fs::rename(spool.join(&file), gone.join(&file)).unwrap();
            }
            let new = spool.join("new.log");
            if let Some(text) = case.new {
                std::fs::write(&new, text).unwrap();
            }
            if case.empty {
                std::fs::write(spool.join("empty.log"), "").unwrap();
            }

            let mut engine = Engine::new(config(), streams()).await.unwrap();
            let ledger = FaultyLedger::install(&mut engine, &[]).await;
            let (at, from) = (new.clone(), gone.join("app0.log"));
            *ledger.after_second.lock().unwrap() = Some(Box::new(move || {
                if case.renamed_over {
                    append_line(&from, "three");
                    std::fs::rename(&from, &at).unwrap();
                }
                let mut file = std::fs::OpenOptions::new().append(true).open(&at).unwrap();
                file.write_all(case.appended.as_bytes()).unwrap();
            }));
            engine.recover().await.unwrap();
            let reads = ledger.paths_read.load(std::sync::atomic::Ordering::Relaxed);
            assert_eq!(reads, case.reads, "{name}: reads of the ledger");

            engine.run_source(SourceType::File, true).await.unwrap();
            let new = new.to_string_lossy();
            let ranges: Vec<(u64, u64)> = engine
                .store
                .list_batches()
                .await
                .unwrap()
                .iter()
                .filter(|row| row.source_name == new)
                .map(file_range)
                .collect();
            let want: Vec<(u64, u64)> =
                case.resumes_at.map(|from| (from, 14)).into_iter().collect();
            assert_eq!(ranges, want, "{name}");
        }
    }

    /// A ledger write [`FaultyLedger`] can refuse: a row's insert, or a
    /// transition to the named state. `mark_failed`, `mark_verified` and
    /// `mark_source_committed` count as transitions to theirs.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum LedgerWrite {
        Insert,
        To(BatchState),
    }

    /// Delegates to a real store, except that each armed write is refused
    /// once: the ledger of a full disk or an unreachable PostgreSQL, for one
    /// write (#627).
    struct FaultyLedger {
        inner: Arc<dyn StateStore>,
        armed: std::sync::Mutex<Vec<LedgerWrite>>,
        /// How often the committed files were read path by path, and what to
        /// do at the end of the second time (#736).
        paths_read: std::sync::atomic::AtomicUsize,
        after_second: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }

    impl FaultyLedger {
        /// Put `engine`'s own store behind a ledger that refuses `writes`.
        async fn install(engine: &mut Engine, writes: &[LedgerWrite]) -> Arc<Self> {
            let stand_in = vtop_state::connect_state_store("sqlite::memory:")
                .await
                .unwrap();
            let inner = std::mem::replace(&mut engine.store, Arc::from(stand_in));
            let ledger = Arc::new(FaultyLedger {
                inner,
                armed: std::sync::Mutex::new(writes.to_vec()),
                paths_read: Default::default(),
                after_second: Default::default(),
            });
            engine.store = ledger.clone();
            ledger
        }

        fn refuse(&self, write: LedgerWrite) -> Result<(), VtopError> {
            let mut armed = self.armed.lock().unwrap();
            match armed.iter().position(|w| *w == write) {
                Some(i) => {
                    armed.remove(i);
                    Err(VtopError::State(format!(
                        "test: ledger write {write:?} refused"
                    )))
                }
                None => Ok(()),
            }
        }
    }

    #[async_trait::async_trait]
    impl StateStore for FaultyLedger {
        async fn save_batch_state(&self, rec: &BatchRecord) -> Result<(), VtopError> {
            self.refuse(LedgerWrite::Insert)?;
            self.inner.save_batch_state(rec).await
        }
        async fn update_batch_state(
            &self,
            batch_id: &str,
            to: BatchState,
            patch: &BatchPatch,
        ) -> Result<(), VtopError> {
            self.refuse(LedgerWrite::To(to))?;
            self.inner.update_batch_state(batch_id, to, patch).await
        }
        async fn get_batch(&self, batch_id: &str) -> Result<Option<BatchRecord>, VtopError> {
            self.inner.get_batch(batch_id).await
        }
        async fn claim_incomplete_batches(
            &self,
            owner: &str,
            now: &str,
            lease_until: &str,
        ) -> Result<Vec<BatchRecord>, VtopError> {
            self.inner
                .claim_incomplete_batches(owner, now, lease_until)
                .await
        }
        async fn renew_claim(&self, batch_id: &str, lease_until: &str) -> Result<bool, VtopError> {
            self.inner.renew_claim(batch_id, lease_until).await
        }
        async fn max_committed_end_bytes(
            &self,
            source_type: SourceType,
        ) -> Result<Vec<(String, u64)>, VtopError> {
            self.inner.max_committed_end_bytes(source_type).await
        }
        async fn committed_cursors(
            &self,
            source_type: SourceType,
        ) -> Result<Vec<vtop_state::CommittedCursor>, VtopError> {
            self.inner.committed_cursors(source_type).await
        }
        async fn committed_cursors_by_file(
            &self,
            source_type: SourceType,
        ) -> Result<Vec<vtop_state::CommittedCursor>, VtopError> {
            self.inner.committed_cursors_by_file(source_type).await
        }
        async fn for_each_committed_path(
            &self,
            source_type: SourceType,
            visit: &mut vtop_state::CommittedPathVisitor<'_>,
        ) -> Result<(), VtopError> {
            self.inner
                .for_each_committed_path(source_type, visit)
                .await?;
            let before = self
                .paths_read
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let after_second = self.after_second.lock().unwrap().take_if(|_| before == 1);
            if let Some(change) = after_second {
                change();
            }
            Ok(())
        }
        async fn committed_kafka_offsets(
            &self,
        ) -> Result<Vec<vtop_state::CommittedKafkaOffset>, VtopError> {
            self.inner.committed_kafka_offsets().await
        }
        async fn newest_created_at(
            &self,
        ) -> Result<Option<chrono::DateTime<chrono::Utc>>, VtopError> {
            self.inner.newest_created_at().await
        }
        async fn list_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
            self.inner.list_batches().await
        }
        async fn for_each_batch(
            &self,
            visit: &mut vtop_state::BatchVisitor<'_>,
        ) -> Result<(), VtopError> {
            self.inner.for_each_batch(visit).await
        }
        async fn batch_ids_newest_first(&self) -> Result<Vec<String>, VtopError> {
            self.inner.batch_ids_newest_first().await
        }
        async fn batches_by_ids(
            &self,
            batch_ids: &[String],
        ) -> Result<Vec<BatchRecord>, VtopError> {
            self.inner.batches_by_ids(batch_ids).await
        }
        async fn list_incomplete_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
            self.inner.list_incomplete_batches().await
        }
        async fn list_failed_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
            self.inner.list_failed_batches().await
        }
        async fn mark_failed(&self, batch_id: &str, message: &str) -> Result<(), VtopError> {
            self.refuse(LedgerWrite::To(BatchState::Failed))?;
            self.inner.mark_failed(batch_id, message).await
        }
        async fn mark_verified(
            &self,
            batch_id: &str,
            class: vtop_state::VerificationClass,
        ) -> Result<(), VtopError> {
            self.refuse(LedgerWrite::To(BatchState::Verified))?;
            self.inner.mark_verified(batch_id, class).await
        }
        async fn mark_source_committed(&self, batch_id: &str) -> Result<(), VtopError> {
            self.refuse(LedgerWrite::To(BatchState::SourceCommitted))?;
            self.inner.mark_source_committed(batch_id).await
        }
        async fn prune_committed_history(
            &self,
            older_than: &str,
            limit: u32,
        ) -> Result<u64, VtopError> {
            self.inner.prune_committed_history(older_than, limit).await
        }
        async fn prune_candidates(
            &self,
            older_than: &str,
            limit: u32,
        ) -> Result<Vec<BatchRecord>, VtopError> {
            self.inner.prune_candidates(older_than, limit).await
        }
        async fn prune_listed(
            &self,
            older_than: &str,
            batch_ids: &[String],
        ) -> Result<u64, VtopError> {
            self.inner.prune_listed(older_than, batch_ids).await
        }
    }

    /// The byte range a file batch covers.
    fn file_range(row: &BatchRecord) -> (u64, u64) {
        let (ProgressMarker::File { start_byte, .. }, ProgressMarker::File { end_byte, .. }) =
            (&row.progress_start, &row.progress_end)
        else {
            panic!("a file batch carries file markers: {row:?}");
        };
        (*start_byte, *end_byte)
    }

    /// The ranges the ledger says are in the archive (VERIFIED or
    /// SOURCE_COMMITTED), in file order.
    async fn archived_ranges(engine: &Engine) -> Vec<(u64, u64)> {
        let mut ranges: Vec<_> = engine
            .store
            .list_batches()
            .await
            .unwrap()
            .iter()
            .filter(|b| matches!(b.state, BatchState::Verified | BatchState::SourceCommitted))
            .map(file_range)
            .collect();
        ranges.sort_unstable();
        ranges
    }

    /// Asserts the archive holds `[0, len)` with no gap and no byte twice.
    fn assert_gap_free(case: &str, ranges: &[(u64, u64)], len: u64) {
        let mut next = 0;
        for &(start, end) in ranges {
            assert_eq!(
                start, next,
                "{case}: the archive skips or repeats bytes at {next}: {ranges:?}"
            );
            next = end;
        }
        assert_eq!(next, len, "{case}: the archive stops short: {ranges:?}");
    }

    fn append_line(path: &std::path::Path, line: &str) {
        let mut f = std::fs::OpenOptions::new().append(true).open(path).unwrap();
        writeln!(f, "{line}").unwrap();
    }

    /// #627: while the engine runs, a batch whose pipeline breaks at ANY
    /// ledger write is handed back to its source, even when the write that
    /// would have recorded the decision is the one that broke. The range is
    /// read again by the next cycle and the archive ends up gap-free.
    #[tokio::test]
    async fn a_failure_at_any_ledger_write_while_running_never_leaves_a_gap() {
        // Throttled puts move a process-wide counter (see THROTTLE_TESTS).
        let _serial = THROTTLE_TESTS.lock().await;
        use BatchState::*;
        use LedgerWrite::{Insert, To};
        // (case, refused writes, object put throttled, cycle 1 returns Err,
        //  ledger state of the first attempt's row after cycle 2 — `None`
        //  when the attempt left no row).
        type Case = (
            &'static str,
            &'static [LedgerWrite],
            bool,
            bool,
            Option<BatchState>,
        );
        let cases: &[Case] = &[
            ("insert", &[Insert], false, true, None),
            ("SEALED", &[To(Sealed)], false, true, Some(Batching)),
            ("COMPRESSED", &[To(Compressed)], false, true, Some(Sealed)),
            (
                "CHECKSUMMED",
                &[To(Checksummed)],
                false,
                true,
                Some(Compressed),
            ),
            (
                "OBJECT_UPLOADED",
                &[To(ObjectUploaded)],
                false,
                true,
                Some(Checksummed),
            ),
            (
                "MANIFEST_UPLOADED",
                &[To(ManifestUploaded)],
                false,
                true,
                Some(ObjectUploaded),
            ),
            (
                "VERIFIED",
                &[To(Verified)],
                false,
                true,
                Some(ManifestUploaded),
            ),
            // The batch fails at its upload and both decision writes land:
            // the ledger records what recovery would.
            ("a failed upload", &[], true, false, Some(ReplayRequired)),
            // FAILED itself cannot be written: the row stays where the
            // pipeline left it, and the range is handed back regardless.
            (
                "a failed upload whose FAILED write fails",
                &[To(Failed)],
                true,
                true,
                Some(Checksummed),
            ),
            (
                "a failed upload whose REPLAY_REQUIRED write fails",
                &[To(ReplayRequired)],
                true,
                false,
                Some(Failed),
            ),
            // After VERIFIED nothing is handed back: the range is archived,
            // the row stays VERIFIED, and the next pass retries the commit
            // (#624) - superseded by then, so the source does not move back.
            (
                "SOURCE_COMMITTED",
                &[To(SourceCommitted)],
                false,
                true,
                Some(SourceCommitted),
            ),
        ];
        for &(case, refused, throttled, first_errs, first_row) in cases {
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("in.log");
            std::fs::write(&input, "line 1\n").unwrap();
            let mut cfg = file_config(
                dir.path().join("work").to_str().unwrap(),
                "sqlite::memory:",
                vec![input.to_string_lossy().into_owned()],
                "mock",
            );
            cfg.batching.max_batch_age_seconds = 3_600;
            let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            engine.backend = Arc::new(
                vtop_upload::MockBackend::new().with_throttled_puts(usize::from(throttled)),
            );
            FaultyLedger::install(&mut engine, refused).await;

            let first = engine.run_source(SourceType::File, true).await;
            assert_eq!(first.is_err(), first_errs, "{case}: cycle 1 gave {first:?}");
            let attempt: Vec<_> = engine.store.list_batches().await.unwrap();

            append_line(&input, "line 2");
            let second = engine.run_source(SourceType::File, true).await.unwrap();
            assert!(
                second.iter().any(|o| o.committed),
                "{case}: the next cycle commits: {second:?}"
            );

            let len = std::fs::metadata(&input).unwrap().len();
            assert_gap_free(case, &archived_ranges(&engine).await, len);

            let rows = engine.store.list_batches().await.unwrap();
            match first_row {
                None => assert!(attempt.is_empty(), "{case}: no row was inserted"),
                Some(state) => {
                    assert_eq!(attempt.len(), 1, "{case}: one row after cycle 1");
                    let row = rows
                        .iter()
                        .find(|b| b.batch_id == attempt[0].batch_id)
                        .unwrap();
                    assert_eq!(row.state, state, "{case}: the first attempt's row");
                }
            }
        }
    }

    /// #627, end to end: the FAILED write of a batch that failed after its
    /// object landed fails too. The range is handed back anyway, and since
    /// #626 it is rebuilt as first cut from memory, so it resolves to the
    /// object the failed attempt left: no duplicate, never a gap. (Before, the
    /// re-read ran to the new end of the file, and line 1 was archived a
    /// second time with line 2.) The stale row the restart then finds
    /// re-reads nothing: its source has committed past it, so recovery
    /// retires it as SUPERSEDED (#567) instead of planning a rewind the
    /// committed point would clamp to nothing.
    #[tokio::test]
    async fn a_failed_failed_write_costs_no_duplicate_object_and_no_gap() {
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap();
        let store = format!("sqlite://{}", dir.path().join("state.db").display());
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            &store,
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;

        let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        // The object lands; the manifest put is refused; so is FAILED.
        let mock = Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
        engine.backend = mock.clone();
        FaultyLedger::install(&mut engine, &[LedgerWrite::To(BatchState::Failed)]).await;

        assert!(engine.run_source(SourceType::File, true).await.is_err());
        let stale = engine.store.list_batches().await.unwrap().remove(0);
        assert_eq!(
            stale.state,
            BatchState::ObjectUploaded,
            "the decision was never recorded"
        );
        let orphan = stale.object_uri.clone().expect("the object was recorded");
        assert!(mock.contains(&orphan), "the failed attempt's object landed");

        let n = std::fs::metadata(&input).unwrap().len();
        append_line(&input, "line 2");
        let second = engine.run_source(SourceType::File, true).await.unwrap();
        assert!(second.iter().all(|o| o.committed), "{second:?}");
        let len = std::fs::metadata(&input).unwrap().len();
        assert_eq!(
            archived_ranges(&engine).await,
            vec![(0, n), (n, len)],
            "line 1 is rebuilt as first cut, then line 2: no byte twice"
        );
        assert_eq!(
            second[0].object_uri.as_deref(),
            Some(orphan.as_str()),
            "the rebuilt range resolves to the object the failed attempt left"
        );
        assert_eq!(mock.version_count(&orphan), 1, "and does not put it again");
        let objects = mock
            .object_uris()
            .into_iter()
            .filter(|uri| !uri.ends_with(".manifest.json"))
            .count();
        assert_eq!(objects, 2, "one object per range, no duplicate");
        drop(engine);

        // The restart finds the stale row below the committed point and
        // retires it: nothing is read again.
        let mut restarted = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let summary = restarted.recover().await.unwrap();
        assert_eq!(
            (summary.superseded, summary.replay_required),
            (1, 0),
            "{summary:?}"
        );
        let row = restarted
            .store
            .get_batch(&stale.batch_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.state, BatchState::Superseded);
        let after = restarted.run_source(SourceType::File, true).await.unwrap();
        assert!(after.is_empty(), "nothing is re-archived: {after:?}");
        assert_eq!(archived_ranges(&restarted).await, vec![(0, n), (n, len)]);
    }

    /// Review of #626 PR 2: a rebuilt window and the bytes appended after
    /// it are two windows of one file in the same cycle. When the rebuilt
    /// window fails again and the next one verifies, the next one must not
    /// commit: its commit would move the file's committed point past the
    /// failed range, the rewind would clamp to that point, and the failed
    /// bytes would never be archived. It is held VERIFIED until the failed
    /// range has been read again and committed, then settles.
    #[tokio::test]
    async fn a_window_after_a_rebuilt_window_that_fails_again_is_held_not_committed() {
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        // Every put of the range [0, 7) fails: its object and its manifest.
        let mock = Arc::new(vtop_upload::MockBackend::new());
        mock.set_failing_put_containing(Some("-b0-7-"));
        engine.backend = mock.clone();
        let _ = engine.run_source(SourceType::File, true).await;
        let n = std::fs::metadata(&input).unwrap().len();
        assert_eq!(n, 7);

        // The file grows; [0, 7) is rebuilt and fails again; [7, len)
        // verifies in the same cycle.
        append_line(&input, "line 2");
        let second = engine.run_source(SourceType::File, true).await;
        let second = second.unwrap_or_default();
        assert!(
            second.iter().all(|o| !o.committed),
            "nothing commits past the failed range: {second:?}"
        );

        // The store recovers; the failed range is read again.
        mock.set_failing_put_containing(None);
        for _ in 0..3 {
            let _ = engine.run_source(SourceType::File, true).await;
        }
        let len = std::fs::metadata(&input).unwrap().len();
        let mut committed: Vec<(u64, u64)> = engine
            .store
            .list_batches()
            .await
            .unwrap()
            .iter()
            .filter(|b| b.state == BatchState::SourceCommitted)
            .map(file_range)
            .collect();
        committed.sort_unstable();
        committed.dedup();
        assert_eq!(
            committed,
            vec![(0, n), (n, len)],
            "the failed range is archived, nothing is skipped"
        );
        let verified: Vec<_> = engine
            .store
            .list_batches()
            .await
            .unwrap()
            .into_iter()
            .filter(|b| b.state == BatchState::Verified)
            .collect();
        assert!(verified.is_empty(), "the held row settled: {verified:?}");
    }

    /// Second review of #626 PR 2: a rebuild that takes two passes, a
    /// rebuilt window that fails again, and the bytes after it left buffered
    /// across passes. The buffered tail must not survive the rewind: if it
    /// did, the next pass's re-read would displace it into a flush of its
    /// own while the prefix is still being rebuilt, it would commit, and a
    /// second failure of the prefix would then be rewound only to the tail's
    /// end, so the prefix would never be archived.
    #[tokio::test]
    async fn a_tail_buffered_across_passes_is_dropped_when_the_window_before_it_fails_again() {
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        let lines = |range: std::ops::Range<u32>| -> String {
            range.map(|i| format!("line {i:02}\n")).collect()
        };
        std::fs::write(&input, lines(0..15)).unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.batching.max_records = 15;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        // Every put of the 15-record window [0, 120) fails.
        let mock = Arc::new(vtop_upload::MockBackend::new());
        mock.set_failing_put_containing(Some("-b0-120-"));
        engine.backend = mock.clone();
        let first = engine.run_source(SourceType::File, false).await;
        assert!(
            first
                .as_ref()
                .map_or(true, |o| o.iter().all(|o| !o.committed)),
            "{first:?}"
        );

        // The limits are lowered, so the rebuild takes two passes, and five
        // lines are appended after the window.
        engine.config.batching.max_records = 10;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&input)
            .unwrap();
        f.write_all(lines(15..20).as_bytes()).unwrap();
        drop(f);
        async fn committed_rows(engine: &Engine) -> Vec<(u64, u64)> {
            let mut rows: Vec<(u64, u64)> = engine
                .store
                .list_batches()
                .await
                .unwrap()
                .iter()
                .filter(|b| b.state == BatchState::SourceCommitted)
                .map(file_range)
                .collect();
            rows.sort_unstable();
            rows.dedup();
            rows
        }
        // Pass 1 holds ten records of the window; pass 2 completes it, which
        // fails again, and reads the tail on; passes 3 and 4 rebuild the
        // window again, which fails again.
        for pass in 1..=4 {
            let _ = engine.run_source(SourceType::File, false).await;
            assert_eq!(
                committed_rows(&engine).await,
                vec![],
                "pass {pass}: nothing commits above the failed window"
            );
        }

        // The store recovers.
        mock.set_failing_put_containing(None);
        for _ in 0..3 {
            let _ = engine.run_source(SourceType::File, false).await;
        }
        let _ = engine.run_source(SourceType::File, true).await;
        let len = std::fs::metadata(&input).unwrap().len();
        assert_eq!(
            committed_rows(&engine).await,
            vec![(0, 120), (120, len)],
            "the window is archived as first cut, then the tail; nothing skipped"
        );
    }

    /// A seal instant for [`Engine::set_seal_clock`].
    fn sealed_at(rfc3339: &str) -> chrono::DateTime<Utc> {
        chrono::DateTime::parse_from_rfc3339(rfc3339)
            .unwrap()
            .with_timezone(&Utc)
    }

    /// #626: the object put lands and the OBJECT_UPLOADED write that would
    /// name it fails, as it does when the process dies between the two. The
    /// row records no object, but it records the instant the window was
    /// sealed, so the restarted engine's replay in a later hour names the key
    /// the put wrote and reuses the object instead of writing a second one.
    #[tokio::test]
    async fn an_object_whose_ledger_write_was_lost_is_reused_by_a_replay_in_a_later_hour() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\nline 2\n").unwrap();
        let store = format!("sqlite://{}", dir.path().join("state.db").display());
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            &store,
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;
        let mock = Arc::new(vtop_upload::MockBackend::new());
        {
            let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            engine.backend = mock.clone();
            engine.set_seal_clock(|| sealed_at("2026-03-04T05:59:59.900Z"));
            FaultyLedger::install(&mut engine, &[LedgerWrite::To(BatchState::ObjectUploaded)])
                .await;
            assert!(engine.run_source(SourceType::File, true).await.is_err());
        }
        let put = mock.object_uris();
        assert_eq!(put.len(), 1, "the object landed, nothing else: {put:?}");
        assert!(put[0].contains("hour=05"), "{put:?}");

        let mut restarted = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        restarted.backend = mock.clone();
        restarted.set_seal_clock(|| sealed_at("2026-03-04T06:00:30Z"));
        let lost = restarted.store.list_batches().await.unwrap().remove(0);
        assert_eq!(lost.state, BatchState::Checksummed, "{lost:?}");
        assert_eq!(lost.object_uri, None, "the row names no object");
        assert!(lost.sealed_at.is_some(), "but it records the seal instant");
        let summary = restarted.recover().await.unwrap();
        assert_eq!(summary.replay_required, 1, "{summary:?}");
        let out = restarted.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(out.len(), 1, "{out:?}");
        assert!(out[0].committed, "{out:?}");
        assert_eq!(
            out[0].object_uri.as_deref(),
            Some(put[0].as_str()),
            "the replay in hour 06 names the hour-05 key the lost write would have recorded"
        );
        assert_eq!(
            mock.version_count(&put[0]),
            1,
            "the object was reused, not put again"
        );
        let objects: Vec<_> = mock
            .object_uris()
            .into_iter()
            .filter(|uri| !uri.ends_with(".manifest.json"))
            .collect();
        assert_eq!(objects, put, "no second object");
    }

    /// The count of `result` on `vtop_replay_rebuilds_total` for file
    /// batches of `tenant`.
    fn rebuilds(tenant: &str, result: &str) -> u64 {
        telemetry::init()
            .unwrap()
            .replay_rebuilds_total
            .with_label_values(&[tenant, "file", "raw", result])
            .get()
    }

    /// #626: a window sealed by its age fails after its object landed; the
    /// file grows. The re-read is sealed at the recorded end, not by its age,
    /// so it resolves to the failed attempt's object, and the appended line
    /// is the next window, sealed by its own age in the same cycle.
    #[tokio::test]
    async fn a_window_sealed_by_age_is_rebuilt_as_first_cut() {
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\nline 2\n").unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 0;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let mock = Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
        engine.backend = mock.clone();
        let first = run_until_settled(&mut engine, SourceType::File).await;
        assert_eq!(first.len(), 1, "sealed by its age: {first:?}");
        assert_eq!(first[0].final_state, BatchState::Failed);
        let orphan = engine
            .store
            .get_batch(&first[0].batch_id)
            .await
            .unwrap()
            .unwrap()
            .object_uri
            .unwrap();
        let n = std::fs::metadata(&input).unwrap().len();
        append_line(&input, "line 3");
        let second = run_until_settled(&mut engine, SourceType::File).await;
        assert_eq!(second.len(), 2, "{second:?}");
        assert!(second.iter().all(|o| o.committed), "{second:?}");
        assert_eq!(second[0].object_uri.as_deref(), Some(orphan.as_str()));
        assert_eq!(mock.version_count(&orphan), 1);
        let len = std::fs::metadata(&input).unwrap().len();
        assert_eq!(archived_ranges(&engine).await, vec![(0, n), (n, len)]);
    }

    /// #626: the engine stops in the middle of a rebuild (it needs two passes
    /// and has read one). The partial window is dropped, not flushed: a flush
    /// would name another object, which the next start would duplicate. It is
    /// counted `dropped_at_stop`, and the restart rebuilds the window whole,
    /// resolving to the failed attempt's object, with nothing lost.
    #[tokio::test]
    async fn a_stop_inside_a_rebuild_drops_the_partial_window_and_the_restart_rebuilds_it() {
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        let lines: String = (0..20).map(|i| format!("line {i}\n")).collect();
        std::fs::write(&input, lines).unwrap();
        let store = format!("sqlite://{}", dir.path().join("state.db").display());
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            &store,
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.engine.tenant = "stop-626".into();
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.batching.max_records = 20;
        let mock = Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
        let orphan = {
            let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            engine.backend = mock.clone();
            let first = engine.run_source(SourceType::File, true).await.unwrap();
            assert_eq!(first[0].final_state, BatchState::Failed);
            let orphan = engine
                .store
                .get_batch(&first[0].batch_id)
                .await
                .unwrap()
                .unwrap()
                .object_uri
                .unwrap();
            engine.config.batching.max_records = 10;
            let half = engine.run_source(SourceType::File, true).await.unwrap();
            assert!(half.is_empty(), "half the window is held: {half:?}");
            let before = rebuilds("stop-626", "dropped_at_stop");
            // The stop path: what `run_until` does after its shutdown flush.
            engine.drop_unfinished_rebuilds();
            assert_eq!(rebuilds("stop-626", "dropped_at_stop"), before + 1);
            assert!(
                engine.pending.is_empty(),
                "nothing partial is left to flush"
            );
            orphan
        };
        cfg.batching.max_records = 10;
        let mut restarted = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        restarted.backend = mock.clone();
        restarted.recover().await.unwrap();
        let mut committed = Vec::new();
        for _ in 0..3 {
            committed.extend(restarted.run_source(SourceType::File, true).await.unwrap());
        }
        assert_eq!(committed.len(), 1, "{committed:?}");
        assert_eq!(committed[0].object_uri.as_deref(), Some(orphan.as_str()));
        assert_eq!(mock.version_count(&orphan), 1);
        let len = std::fs::metadata(&input).unwrap().len();
        assert_eq!(
            archived_ranges(&restarted).await,
            vec![(0, len)],
            "nothing lost"
        );
    }

    /// `pattern` as the one file or spool source of a config whose ledger
    /// outlives an engine, and whose age threshold seals nothing in a test.
    fn restart_config(
        dir: &std::path::Path,
        pattern: &std::path::Path,
        of: &SourceType,
    ) -> VtopConfig {
        let ledger = format!("sqlite://{}", dir.join("state.db").display());
        let paths = vec![pattern.to_string_lossy().into_owned()];
        let mut cfg = file_config(
            dir.join("work").to_str().unwrap(),
            &ledger,
            paths.clone(),
            "mock",
        );
        if *of == SourceType::SyslogSpool {
            cfg.sources.file = None;
            cfg.sources.syslog_spool = Some(vtop_core::config::SyslogSpoolConfig {
                enabled: true,
                paths,
            });
        }
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg
    }

    /// An engine as `run_until` has it when its first pass begins.
    async fn just_started(cfg: &VtopConfig, store: Arc<dyn UploadBackend>) -> Engine {
        let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = store;
        engine.recover().await.unwrap();
        engine.start_catch_up();
        engine
    }

    /// The ranges that committed, in order: one entry per batch.
    async fn committed_ranges(engine: &Engine) -> Vec<(i128, i128)> {
        let mut ranges: Vec<_> = engine
            .store
            .list_batches()
            .await
            .unwrap()
            .iter()
            .filter(|row| row.state == BatchState::SourceCommitted)
            .map(unit_range)
            .collect();
        ranges.sort_unstable();
        ranges
    }

    /// Unforced passes, as the run loop makes them, until exactly `expected`
    /// has committed and nothing is on the wire.
    async fn passes_until_committed(
        case: &str,
        engine: &mut Engine,
        of: &SourceType,
        expected: &[(i128, i128)],
    ) {
        for _ in 0..500 {
            let _ = engine.run_source(of.clone(), false).await;
            if engine.inflight.values().all(VecDeque::is_empty)
                && committed_ranges(engine).await == expected
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        panic!(
            "{case}: after 500 passes {:?} had committed, not {expected:?}, and {} buffer(s) were held",
            committed_ranges(engine).await,
            engine.pending.len(),
        );
    }

    /// Three more passes seal nothing: what they read waits in `held` buffers.
    async fn nothing_more_is_sealed(case: &str, engine: &mut Engine, of: &SourceType, held: usize) {
        nothing_more_is_sealed_in(3, case, engine, of, held).await;
    }

    async fn nothing_more_is_sealed_in(
        passes: usize,
        case: &str,
        engine: &mut Engine,
        of: &SourceType,
        held: usize,
    ) {
        let before = engine.store.list_batches().await.unwrap().len();
        for _ in 0..passes {
            engine.run_source(of.clone(), false).await.unwrap();
        }
        assert_eq!(
            engine.store.list_batches().await.unwrap().len(),
            before,
            "{case}: sealed before a threshold"
        );
        let waiting = engine.pending.values().filter(|b| !b.is_empty()).count();
        assert_eq!(waiting, held, "{case}: buffers held");
    }

    fn file_len(path: &std::path::Path) -> i128 {
        i128::from(std::fs::metadata(path).unwrap().len())
    }

    /// The data objects in `store`, without their manifests, each of which
    /// must have been written once.
    fn objects_written_once(case: &str, store: &vtop_upload::MockBackend) -> Vec<String> {
        let objects: Vec<String> = store
            .object_uris()
            .into_iter()
            .filter(|uri| !uri.ends_with(".manifest.json"))
            .collect();
        for uri in &objects {
            assert_eq!(store.version_count(uri), 1, "{case}: {uri} written again");
        }
        objects
    }

    /// #736: what waited in a file or a spool when the engine started is
    /// archived as soon as it is read, and not after `max_batch_age_seconds`
    /// more. What is written later waits for the thresholds as before.
    #[tokio::test]
    async fn what_a_start_finds_waiting_is_sealed_when_it_is_read() {
        for of in [SourceType::File, SourceType::SyslogSpool] {
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("in.log");
            std::fs::write(&input, "line 1\nline 2\n").unwrap();
            let cfg = restart_config(dir.path(), &input, &of);
            let mut engine = just_started(&cfg, Arc::new(vtop_upload::MockBackend::new())).await;
            let case = of.to_string();
            passes_until_committed(&case, &mut engine, &of, &[(0, 14)]).await;
            append_line(&input, "line 3");
            nothing_more_is_sealed(&case, &mut engine, &of, 1).await;
        }
    }

    /// The same through [`Engine::run_until`] itself, stopped only once the
    /// manifest is in the store.
    #[tokio::test]
    async fn run_archives_what_it_finds_waiting_before_any_threshold_or_stop() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "waiting when the engine started\n").unwrap();
        let cfg = restart_config(dir.path(), &input, &SourceType::File);
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let store = Arc::new(vtop_upload::MockBackend::new());
        engine.backend = store.clone();
        let (stop, requests) = tokio::sync::mpsc::unbounded_channel();
        let driver = async {
            while !store
                .object_uris()
                .iter()
                .any(|uri| uri.ends_with(".manifest.json"))
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            stop.send("test-stop").unwrap();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::join!(engine.run_until(ChannelShutdown(requests)), driver)
        })
        .await
        .expect("nothing was archived in 20 s: the first window waited for its age");
        result.unwrap();
        assert_eq!(committed_ranges(&engine).await.len(), 1);
    }

    /// What a start seals early of a file that was renamed or copied while the
    /// engine was stopped begins where the file was archived to, also when the
    /// ledger had to be read a second and a third time to know that (#736).
    #[tokio::test]
    async fn a_file_recognised_at_a_start_is_sealed_early_from_where_it_was_archived() {
        let dir = tempfile::tempdir().unwrap();
        let (src, gone) = (dir.path().join("src"), dir.path().join("gone"));
        std::fs::create_dir(&src).unwrap();
        std::fs::create_dir(&gone).unwrap();
        std::fs::write(src.join("a.log"), "line 1\nline 2\n").unwrap();
        std::fs::write(src.join("b.log"), "one\ntwo\n").unwrap();
        let cfg = restart_config(dir.path(), &src.join("*.log"), &SourceType::File);
        let store = Arc::new(vtop_upload::MockBackend::new());
        {
            let mut first = just_started(&cfg, store.clone()).await;
            let done = first.run_source(SourceType::File, true).await.unwrap();
            assert!(
                done.len() == 2 && done.iter().all(|b| b.committed),
                "{done:?}"
            );
        }
        std::fs::rename(src.join("a.log"), src.join("a-renamed.log")).unwrap();
        append_line(&src.join("a-renamed.log"), "line 3");
        std::fs::rename(src.join("b.log"), gone.join("b.log")).unwrap();
        // Still being written when the rows are picked.
        let copy = src.join("b-copy.log");
        std::fs::write(&copy, "o").unwrap();

        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = store.clone();
        let ledger = FaultyLedger::install(&mut engine, &[]).await;
        *ledger.after_second.lock().unwrap() = Some(Box::new(move || {
            let mut file = std::fs::OpenOptions::new().append(true).open(copy).unwrap();
            file.write_all(b"ne\ntwo\nthree\n").unwrap();
        }));
        let (stop, requests) = tokio::sync::mpsc::unbounded_channel();
        let driver = async {
            let manifests = || {
                let uris = store.object_uris().into_iter();
                uris.filter(|uri| uri.ends_with(".manifest.json")).count()
            };
            while manifests() < 4 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            stop.send("test-stop").unwrap();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::join!(engine.run_until(ChannelShutdown(requests)), driver)
        })
        .await
        .expect("nothing was archived in 20 s: the files waited for their age");
        result.unwrap();
        let reads = ledger.paths_read.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(reads, 3, "reads of the ledger");
        let mut ranges: Vec<_> = engine
            .store
            .list_batches()
            .await
            .unwrap()
            .iter()
            .map(|row| {
                let name = row.source_name.rsplit('/').next().unwrap().to_string();
                (name, file_range(row), row.state)
            })
            .collect();
        ranges.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let done = BatchState::SourceCommitted;
        let want = [
            ("a-renamed.log", (14, 21), done),
            ("a.log", (0, 14), done),
            ("b-copy.log", (8, 14), done),
            ("b.log", (0, 8), done),
        ];
        assert_eq!(
            ranges,
            want.map(|(name, range, state)| (name.to_string(), range, state))
        );
    }

    /// A file with nothing new when the engine started, and one that appears
    /// later, are sealed by the thresholds: otherwise each new file would
    /// cost an object more.
    #[tokio::test]
    async fn only_what_waited_at_the_start_is_sealed_early() {
        let of = SourceType::File;
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir(&src).unwrap();
        std::fs::write(src.join("a.log"), "line 1\n").unwrap();
        let cfg = restart_config(dir.path(), &src.join("*.log"), &of);
        let store = Arc::new(vtop_upload::MockBackend::new());
        {
            let mut first = just_started(&cfg, store.clone()).await;
            let done = first.run_source(of.clone(), true).await.unwrap();
            assert!(done.len() == 1 && done[0].committed, "{done:?}");
        }
        let mut engine = just_started(&cfg, store).await;
        nothing_more_is_sealed("nothing new", &mut engine, &of, 0).await;
        append_line(&src.join("a.log"), "line 2");
        nothing_more_is_sealed("a line in an old file", &mut engine, &of, 1).await;
        std::fs::write(src.join("b.log"), "line 1\n").unwrap();
        nothing_more_is_sealed("a new file", &mut engine, &of, 2).await;
    }

    /// More than one window waited: full windows by size, then the rest at
    /// once, and not cut short where a pass stopped reading.
    #[tokio::test]
    async fn a_file_of_several_windows_is_sealed_by_size_and_its_rest_at_once() {
        for of in [SourceType::File, SourceType::SyslogSpool] {
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("in.log");
            // 25 lines of 8 bytes.
            let lines: String = (0..25).map(|n| format!("line {n:02}\n")).collect();
            std::fs::write(&input, lines).unwrap();
            let mut cfg = restart_config(dir.path(), &input, &of);
            cfg.batching.max_records = 10;
            let mut engine = just_started(&cfg, Arc::new(vtop_upload::MockBackend::new())).await;
            let case = of.to_string();
            let expected = [(0, 80), (80, 160), (160, 200)];
            passes_until_committed(&case, &mut engine, &of, &expected).await;
            append_line(&input, "line 25");
            nothing_more_is_sealed(&case, &mut engine, &of, 1).await;
        }
    }

    /// A pass that stops at a limit has not read the file to its end, so what
    /// it read is held for the next one and not cut short there.
    #[tokio::test]
    async fn a_read_that_stops_at_a_limit_is_not_the_end_of_the_file() {
        let of = SourceType::File;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        // Six lines of 15 bytes fit in a read of 100, and are not a window.
        let lines: String = (0..20).map(|n| format!("a line, no {n:03}\n")).collect();
        assert_eq!(lines.len(), 300);
        std::fs::write(&input, lines).unwrap();
        let mut cfg = restart_config(dir.path(), &input, &of);
        cfg.batching.max_bytes = 100;
        let mut engine = just_started(&cfg, Arc::new(vtop_upload::MockBackend::new())).await;
        nothing_more_is_sealed_in(1, "stopped at the limit", &mut engine, &of, 1).await;
        for _ in 0..500 {
            let _ = engine.run_source(of.clone(), false).await;
            if committed_ranges(&engine).await.last().map(|r| r.1) == Some(300) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_committed_without_a_gap("read to its end", &engine, 300).await;
    }

    /// The end of the file does not cut short a window that is being rebuilt
    /// (#626): that is sealed at its recorded end and nowhere else.
    #[tokio::test]
    async fn a_window_being_rebuilt_is_held_at_the_end_of_the_file() {
        let of = SourceType::File;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap();
        let cfg = restart_config(dir.path(), &input, &of);
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = Arc::new(vtop_upload::MockBackend::new());
        engine.run_source(of.clone(), false).await.unwrap();
        for buf in engine.pending.values_mut() {
            buf.rebuild_end = Some(1_000);
        }
        engine.start_catch_up();
        append_line(&input, "line 2");
        nothing_more_is_sealed("held for its recorded end", &mut engine, &of, 1).await;
        let read = engine.catch_up[&of].has_read(&input.to_string_lossy());
        assert!(read, "the file was read to its end");
    }

    /// A backlog wider than a pass may hold: the pass that reads the last of
    /// it seals like the ones before, also when passes were skipped while the
    /// uploads were full.
    #[tokio::test]
    async fn the_last_pass_over_a_backlog_seals_what_it_read() {
        for (of, width) in [
            (SourceType::File, 8),
            (SourceType::File, 1),
            (SourceType::SyslogSpool, 8),
            (SourceType::SyslogSpool, 1),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (mut engine, _store, src) = backlog_engine(&of, dir.path(), 11, |cfg| {
                cfg.batching.max_batch_age_seconds = 3_600;
                cfg.batching.max_concurrent_batches = width;
            })
            .await;
            engine.start_catch_up();
            engine.run_source(of.clone(), false).await.unwrap();
            assert!(
                engine.catch_up[&of].first_passes && engine.files_left_for_next_run() >= 7,
                "{of} {width}: the start is over when no file is left for a later pass"
            );
            for _ in 0..500 {
                engine.run_source(of.clone(), false).await.unwrap();
                if committed_names(&engine).await.len() >= 11 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            assert_eq!(committed_names(&engine).await, names(0..11), "{of} {width}");
            append_line(&src.join("f01.log"), "later");
            nothing_more_is_sealed("a later line", &mut engine, &of, 1).await;
        }
    }

    /// A file read in part and then left for a later pass has not been read
    /// to its end: what is held of it waits for the rest and is not cut short.
    #[tokio::test]
    async fn a_file_left_for_a_later_pass_is_not_at_its_end() {
        for of in [SourceType::File, SourceType::SyslogSpool] {
            let dir = tempfile::tempdir().unwrap();
            // Six lines of 15 bytes fit in a read of 100, and are not a window.
            let lines: String = (0..20).map(|n| format!("a line, no {n:03}\n")).collect();
            for name in ["a.log", "b.log"] {
                std::fs::write(dir.path().join(name), &lines).unwrap();
            }
            let mut cfg = restart_config(dir.path(), &dir.path().join("*.log"), &of);
            cfg.batching.max_bytes = 100;
            cfg.batching.max_concurrent_batches = 2;
            let mut engine = just_started(&cfg, Arc::new(vtop_upload::MockBackend::new())).await;
            let case = of.to_string();
            nothing_more_is_sealed_in(1, &case, &mut engine, &of, 2).await;
            // The two buffers fill this room, so the pass reads on in one file.
            engine.config.batching.max_concurrent_batches = 1;
            engine.run_source(of.clone(), false).await.unwrap();
            assert_eq!(engine.files_left_for_next_run(), 1, "{case}");
            let b = dir.path().join("b.log").to_string_lossy().into_owned();
            assert!(!engine.catch_up[&of].has_read(&b), "{case}");
            let held = &engine.pending[&(of.clone(), b.clone())];
            assert_eq!(held.batcher.len(), 6, "{case}");
            let sealed = engine.store.list_batches().await.unwrap();
            assert!(sealed.iter().all(|row| row.source_name != b), "{case}");
            for _ in 0..500 {
                let _ = engine.run_source(of.clone(), false).await;
                if committed_ranges(&engine)
                    .await
                    .iter()
                    .filter(|r| r.1 == 300)
                    .count()
                    == 2
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            let ranges = committed_ranges(&engine).await;
            let bytes: i128 = ranges.iter().map(|(start, end)| end - start).sum();
            assert_eq!(bytes, 600, "{case}: each line once: {ranges:?}");
        }
    }

    /// The complete lines are archived; a last line still being written stays
    /// in the file, and is not the reason for another early object.
    #[tokio::test]
    async fn an_unfinished_last_line_does_not_hold_the_lines_before_it() {
        for (of, max_bytes) in [
            (SourceType::File, 1_000),
            (SourceType::File, 16),
            (SourceType::SyslogSpool, 1_000),
            (SourceType::SyslogSpool, 16),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("in.log");
            std::fs::write(&input, "line 1\nline 2\nlin").unwrap();
            let mut cfg = restart_config(dir.path(), &input, &of);
            // 14 of the 17 bytes: the first read stops at this limit, and the
            // next one finds no complete line.
            cfg.batching.max_bytes = max_bytes;
            let mut engine = just_started(&cfg, Arc::new(vtop_upload::MockBackend::new())).await;
            let case = of.to_string();
            passes_until_committed(&case, &mut engine, &of, &[(0, 14)]).await;
            append_line(&input, "e 3");
            nothing_more_is_sealed(&case, &mut engine, &of, 1).await;
        }
    }

    /// #626 and #736 together: a window that failed before the restart is
    /// rebuilt as first cut, also when that takes two passes, and only what
    /// was written after it is a second object.
    #[tokio::test]
    async fn a_failed_window_is_rebuilt_as_first_cut_before_the_rest_is_sealed_early() {
        let of = SourceType::File;
        for max_records in [10_000, 10] {
            let case = format!("max_records {max_records}");
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("in.log");
            std::fs::write(&input, "").unwrap();
            append_lines(&input, 1..=20);
            let first_cut = file_len(&input);
            let mut cfg = restart_config(dir.path(), &input, &of);
            let store = Arc::new(vtop_upload::MockBackend::new());
            store.set_failing_put_suffix(Some(".manifest.json"));
            {
                let mut before = just_started(&cfg, store.clone()).await;
                let failed = before.run_source(of.clone(), true).await.unwrap();
                assert_eq!(failed[0].final_state, BatchState::Failed, "{case}");
            }
            let first = objects_written_once(&case, &store);
            assert_eq!(first.len(), 1, "{case}: {first:?}");
            append_line(&input, "line 21");
            store.set_failing_put_suffix(None);
            cfg.batching.max_records = max_records;
            let mut engine = just_started(&cfg, store.clone()).await;
            let expected = [(0, first_cut), (first_cut, file_len(&input))];
            passes_until_committed(&case, &mut engine, &of, &expected).await;
            let objects = objects_written_once(&case, &store);
            assert_eq!(objects.len(), 2, "{case}: {objects:?}");
            assert!(objects.contains(&first[0]), "{case}: {objects:?}");
        }
    }

    /// Passes until `rows` rows are in the ledger, then a few more: the rows.
    async fn rows_after(rows: usize, engine: &mut Engine, of: &SourceType) -> Vec<BatchRecord> {
        for _ in 0..500 {
            let _ = engine.run_source(of.clone(), false).await;
            if engine.store.list_batches().await.unwrap().len() >= rows {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        for _ in 0..5 {
            let _ = engine.run_source(of.clone(), false).await;
        }
        engine.store.list_batches().await.unwrap()
    }

    /// A store in front of `inner` whose uploads hang, as in an outage.
    fn hangs(inner: &Arc<vtop_upload::MockBackend>) -> Arc<GatedObjects> {
        let mut store = GatedObjects::new();
        Arc::get_mut(&mut store).unwrap().inner = inner.clone();
        // Never opened. The manifest's too: an object that is there already is
        // not put again.
        let _ = (store.gate(""), store.gate_manifest(""));
        store
    }

    /// Two starts in a row whose store fails while the early window is
    /// uploaded, with a line added between them. The second start does not
    /// seal that line beside a window that has not committed. The third
    /// archives the window under its first key and the rest as a second
    /// object, both without waiting for the age; no third.
    #[tokio::test]
    async fn two_starts_that_fail_to_upload_leave_no_object_more() {
        let of = SourceType::File;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\nline 2\n").unwrap();
        let mut cfg = restart_config(dir.path(), &input, &of);
        cfg.batching.source_poll_wait_ms = 10;
        let store = Arc::new(vtop_upload::MockBackend::new());
        store.set_failing_put_suffix(Some(".manifest.json"));
        let mut seen = 0;
        for start in 1..=2 {
            let mut engine = just_started(&cfg, store.clone()).await;
            // The window is tried, fails, and is tried again.
            let rows = rows_after(seen + 2, &mut engine, &of).await;
            assert!(rows.len() >= seen + 2, "start {start}: {rows:?}");
            for row in &rows {
                assert_eq!(unit_range(row), (0, 14), "start {start}: {row:?}");
            }
            assert!(committed_ranges(&engine).await.is_empty());
            seen = rows.len();
            drop(engine);
            if start == 1 {
                append_line(&input, "line 3");
            }
        }
        let tried = objects_written_once("two failed starts", &store);
        assert_eq!(tried.len(), 1, "{tried:?}");
        store.set_failing_put_suffix(None);
        let mut engine = just_started(&cfg, store.clone()).await;
        passes_until_committed("third start", &mut engine, &of, &[(0, 14), (14, 21)]).await;
        let objects = objects_written_once("third start", &store);
        assert_eq!(objects.len(), 2, "{objects:?}");
        assert!(objects.contains(&tried[0]), "{objects:?}");
    }

    /// An engine that is killed again and again while its uploads hang, over a
    /// file that grows. Each start writes ONE ledger row, for the one window
    /// it rebuilds; the rest is sealed only once that has committed. Then
    /// every byte is archived once, in two objects.
    #[tokio::test]
    async fn ten_starts_killed_while_uploading_archive_every_byte_once() {
        let of = SourceType::File;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "").unwrap();
        let mut cfg = restart_config(dir.path(), &input, &of);
        cfg.batching.source_poll_wait_ms = 10;
        let store = Arc::new(vtop_upload::MockBackend::new());
        for life in 1..=10 {
            append_lines(&input, life..=life);
            let mut engine = just_started(&cfg, hangs(&store)).await;
            let rows = rows_after(life, &mut engine, &of).await;
            assert_eq!(rows.len(), life, "one row for each start: {rows:?}");
        }
        assert!(store.object_uris().is_empty(), "every upload hung");
        let mut engine = just_started(&cfg, store.clone()).await;
        let expected = [(0, 7), (7, file_len(&input))];
        passes_until_committed("the store is back", &mut engine, &of, &expected).await;
        assert_eq!(objects_written_once("the store is back", &store).len(), 2);
        assert_eq!(engine.store.list_batches().await.unwrap().len(), 12);
    }

    /// A row that is VERIFIED and held counts as an earlier window too: the
    /// rest of the file is sealed when it has settled.
    #[tokio::test]
    async fn the_early_seal_waits_for_a_verified_row_that_is_held() {
        let of = SourceType::File;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap();
        let cfg = restart_config(dir.path(), &input, &of);
        let mut engine = just_started(&cfg, Arc::new(vtop_upload::MockBackend::new())).await;
        // It is gone from the ledger, so the end of the first pass settles it.
        engine.unsettled.push(Unsettled::commit_failed(
            "held",
            &of,
            &input.to_string_lossy(),
        ));
        nothing_more_is_sealed_in(1, "a row is held", &mut engine, &of, 1).await;
        assert!(engine.unsettled.is_empty(), "the row has settled");
        passes_until_committed("settled", &mut engine, &of, &[(0, 7)]).await;
    }

    /// An attempt failed, its retry was VERIFIED, and the engine was killed
    /// before the commit. Recovery commits the retry, so the failed attempt is
    /// no earlier window to wait for, though it is still recorded.
    #[tokio::test]
    async fn the_early_seal_does_not_wait_for_an_attempt_whose_retry_committed() {
        for of in [SourceType::File, SourceType::SyslogSpool] {
            let case = of.to_string();
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("in.log");
            std::fs::write(&input, "line 1\n").unwrap();
            let cfg = restart_config(dir.path(), &input, &of);
            let store = Arc::new(vtop_upload::MockBackend::new());
            store.set_failing_put_suffix(Some(".manifest.json"));
            {
                let mut before = just_started(&cfg, store.clone()).await;
                let inner = before.adapters.remove(&of).unwrap();
                let no_commits = FailingCommits {
                    inner,
                    failures: usize::MAX,
                    no_rewinds: false,
                };
                before.adapters.insert(of.clone(), Box::new(no_commits));
                let failed = before.run_source(of.clone(), true).await.unwrap();
                assert_eq!(failed[0].final_state, BatchState::Failed, "{case}");
                store.set_failing_put_suffix(None);
                let retried = before.run_source(of.clone(), true).await.unwrap();
                assert!(!retried[0].committed, "{case}: {retried:?}");
                let rows = before.store.list_batches().await.unwrap();
                let verified = rows.iter().filter(|r| r.state == BatchState::Verified);
                assert_eq!((rows.len(), verified.count()), (2, 1), "{case}: {rows:?}");
            }
            append_line(&input, "line 2");
            let mut engine = just_started(&cfg, store.clone()).await;
            assert_eq!(committed_ranges(&engine).await, [(0, 7)], "{case}");
            assert_eq!(engine.recorded.len(), 1, "{case}: the failed attempt");
            passes_until_committed(&case, &mut engine, &of, &[(0, 7), (7, 14)]).await;
            assert_eq!(objects_written_once(&case, &store).len(), 2);
        }
    }

    /// The same over a file with a failed window at the start, sealed by the
    /// shutdown flush. This held before there was an early seal (v0.12.7):
    /// one row for each start, and no more.
    #[tokio::test]
    async fn a_start_over_a_failed_window_adds_one_ledger_row() {
        let of = SourceType::File;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 0\n").unwrap();
        let mut cfg = restart_config(dir.path(), &input, &of);
        cfg.batching.source_poll_wait_ms = 10;
        let store = Arc::new(vtop_upload::MockBackend::new());
        store.set_failing_put_suffix(Some(".manifest.json"));
        {
            let mut before = just_started(&cfg, store.clone()).await;
            let failed = before.run_source(of.clone(), true).await.unwrap();
            assert_eq!(failed[0].final_state, BatchState::Failed);
        }
        store.set_failing_put_suffix(None);
        for life in 1..=10 {
            append_lines(&input, life..=life);
            let mut engine = just_started(&cfg, hangs(&store)).await;
            let rows = rows_after(1 + life, &mut engine, &of).await;
            assert_eq!(rows.len(), 1 + life, "{rows:?}");
        }
    }

    /// `whole_file` keeps one object for one file: what is there of a file
    /// still being written at the start waits for the rest, as before.
    #[tokio::test]
    async fn a_whole_file_still_being_written_at_a_start_stays_one_object() {
        let of = SourceType::File;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.bin");
        std::fs::write(&input, "the first half, ").unwrap();
        let mut cfg = restart_config(dir.path(), &input, &of);
        cfg.sources.file.as_mut().unwrap().whole_file = true;
        let store = Arc::new(vtop_upload::MockBackend::new());
        let mut engine = just_started(&cfg, store.clone()).await;
        nothing_more_is_sealed("half written", &mut engine, &of, 1).await;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&input)
            .unwrap();
        f.write_all(b"and the second").unwrap();
        nothing_more_is_sealed("written", &mut engine, &of, 1).await;
        engine.run_source(of.clone(), true).await.unwrap();
        assert_eq!(committed_ranges(&engine).await, [(0, file_len(&input))]);
        assert_eq!(objects_written_once("whole", &store).len(), 1);
    }

    /// A file copied and truncated, before the start or between two of its
    /// first passes: the new content is archived at once too, from its byte 0.
    #[tokio::test]
    async fn a_truncated_file_is_sealed_early_from_its_new_start() {
        let of = SourceType::File;
        for before_the_start in [true, false] {
            let case = format!("truncated before the start: {before_the_start}");
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("in.log");
            std::fs::write(&input, "line 1\nline 2\nline 3\n").unwrap();
            let mut cfg = restart_config(dir.path(), &input, &of);
            cfg.batching.max_records = 2;
            let store = Arc::new(vtop_upload::MockBackend::new());
            let mut engine = just_started(&cfg, store.clone()).await;
            // The first pass reads two of the three lines.
            engine
                .run_source(of.clone(), before_the_start)
                .await
                .unwrap();
            if before_the_start {
                assert_eq!(committed_ranges(&engine).await, [(0, 14)], "{case}");
                drop(engine);
                std::fs::write(&input, "new\n").unwrap();
                engine = just_started(&cfg, store).await;
            } else {
                std::fs::write(&input, "new\n").unwrap();
            }
            passes_until_committed(&case, &mut engine, &of, &[(0, 4), (0, 14)]).await;
        }
    }

    /// A first pass that fails has read nothing, so the next one still counts
    /// as the first.
    #[tokio::test]
    async fn a_failed_first_pass_does_not_use_up_the_early_seal() {
        let of = SourceType::File;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\nline 2\n").unwrap();
        let cfg = restart_config(dir.path(), &input, &of);
        let mut engine = just_started(&cfg, Arc::new(vtop_upload::MockBackend::new())).await;
        let files = engine.adapters.remove(&of).unwrap();
        let none = FileSource::new(
            vec![input.to_string_lossy().into_owned()],
            vtop_core::types::TelemetryFormat::Raw,
            false,
        );
        engine
            .adapters
            .insert(of.clone(), Box::new(FailsItsPass(Box::new(none))));
        for _ in 0..2 {
            let _ = engine.run_source(of.clone(), false).await;
        }
        assert!(engine.pending.is_empty());
        engine.adapters.insert(of.clone(), files);
        passes_until_committed("after two failed passes", &mut engine, &of, &[(0, 14)]).await;
    }

    /// Delegates to the real adapter, but the first `failures` reads of the
    /// source whose name ends in `name` fail, as an open can when the process
    /// is short of descriptors.
    struct FailsFirstReads {
        inner: Box<dyn SourceAdapter>,
        name: &'static str,
        failures: usize,
    }

    #[async_trait::async_trait]
    impl SourceAdapter for FailsFirstReads {
        async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
            self.inner.discover_sources().await
        }
        async fn read_batch_candidates(
            &mut self,
            source: &DiscoveredSource,
            max_records: usize,
            max_bytes: usize,
            max_wait: Duration,
        ) -> Result<Vec<ReadResult>, VtopError> {
            if self.failures > 0 && source.source_name.ends_with(self.name) {
                self.failures -= 1;
                return Err(VtopError::Source("test: too many open files".into()));
            }
            self.inner
                .read_batch_candidates(source, max_records, max_bytes, max_wait)
                .await
        }
        async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.inner.commit_progress(marker).await
        }
        async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.inner.replay_from_marker(marker).await
        }
        fn source_type(&self) -> SourceType {
            self.inner.source_type()
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self.inner.as_any_mut()
        }
    }

    /// A file with nothing new whose first read fails is not waited for once a
    /// read has found that out: its next line keeps to the thresholds.
    #[tokio::test]
    async fn an_archived_file_that_cannot_be_read_at_first_is_not_sealed_early() {
        let of = SourceType::File;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap();
        let cfg = restart_config(dir.path(), &input, &of);
        let store = Arc::new(vtop_upload::MockBackend::new());
        {
            let mut first = just_started(&cfg, store.clone()).await;
            first.run_source(of.clone(), true).await.unwrap();
        }
        let mut engine = just_started(&cfg, store).await;
        let inner = engine.adapters.remove(&of).unwrap();
        engine.adapters.insert(
            of.clone(),
            Box::new(FailsFirstReads {
                inner,
                name: "in.log",
                failures: 1,
            }),
        );
        nothing_more_is_sealed("nothing new", &mut engine, &of, 0).await;
        assert!(engine.catch_up.is_empty(), "still waited for");
        append_line(&input, "line 2");
        nothing_more_is_sealed("a later line", &mut engine, &of, 1).await;
        assert_eq!(committed_ranges(&engine).await, [(0, 7)]);
    }

    /// The same for one file: the others are archived meanwhile, and it is
    /// when it can be read.
    #[tokio::test]
    async fn a_file_that_cannot_be_read_at_first_is_sealed_when_it_is() {
        let of = SourceType::File;
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir(&src).unwrap();
        std::fs::write(src.join("a.log"), "line 1\n").unwrap();
        std::fs::write(src.join("b.log"), "line 1\nline 2\n").unwrap();
        let cfg = restart_config(dir.path(), &src.join("*.log"), &of);
        let mut engine = just_started(&cfg, Arc::new(vtop_upload::MockBackend::new())).await;
        let inner = engine.adapters.remove(&of).unwrap();
        engine.adapters.insert(
            of.clone(),
            Box::new(FailsFirstReads {
                inner,
                name: "b.log",
                failures: 2,
            }),
        );
        passes_until_committed("b.log fails twice", &mut engine, &of, &[(0, 7), (0, 14)]).await;
    }

    /// A file or spool that a pass found nothing more in is at its end, also
    /// when no read that returned records went there: the first read stopped at
    /// the record limit before a line still being written, or failed.
    #[tokio::test]
    async fn a_start_is_over_once_nothing_more_is_found_in_what_it_waited_for() {
        for of in [SourceType::File, SourceType::SyslogSpool] {
            for (case, text, then, end) in [
                (
                    "two whole lines and a part",
                    "line 1\nline 2\nlin",
                    None,
                    14,
                ),
                (
                    "a line that no read may return, then nothing",
                    "a line of more bytes than that\n",
                    Some(""),
                    0,
                ),
            ] {
                let case = &format!("{of}, {case}");
                let dir = tempfile::tempdir().unwrap();
                let input = dir.path().join("in.log");
                std::fs::write(&input, text).unwrap();
                let mut cfg = restart_config(dir.path(), &input, &of);
                cfg.batching.max_records = 2;
                cfg.batching.max_bytes = 20;
                let store = Arc::new(vtop_upload::MockBackend::new());
                let mut engine = just_started(&cfg, store).await;
                engine.run_source(of.clone(), false).await.unwrap();
                assert!(engine.catch_up.contains_key(&of), "{case}: over too soon");
                if let Some(text) = then {
                    std::fs::write(&input, text).unwrap();
                }
                for _ in 0..500 {
                    engine.run_source(of.clone(), false).await.unwrap();
                    if engine.catch_up.is_empty() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                assert!(engine.catch_up.is_empty(), "{case}: still waited for");
                append_line(&input, "e 3");
                nothing_more_is_sealed(case, &mut engine, &of, 1).await;
                let committed: Vec<_> = (end > 0).then_some((0, end)).into_iter().collect();
                assert_eq!(committed_ranges(&engine).await, committed, "{case}");
            }
        }
    }

    /// A file rotated away, with nothing new at its path, is at its end once
    /// the re-read of the range handed back has found nothing more in it. The
    /// line above that range is archived then, not when its age is up.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_start_is_over_once_a_file_rotated_away_is_read_to_its_end() {
        let of = SourceType::File;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\nline 2\nline 3\n").unwrap();
        let mut cfg = restart_config(dir.path(), &input, &of);
        cfg.batching.max_records = 2;
        let store = Arc::new(vtop_upload::MockBackend::new());
        store.set_failing_put_suffix(Some(".manifest.json"));
        let mut engine = just_started(&cfg, store.clone()).await;
        let failed = engine.run_source(of.clone(), true).await.unwrap();
        assert_eq!(failed[0].final_state, BatchState::Failed);
        assert!(engine.catch_up.contains_key(&of), "a line is still unread");
        std::fs::rename(&input, dir.path().join("away.1")).unwrap();
        store.set_failing_put_suffix(None);
        passes_until_committed("rotated away", &mut engine, &of, &[(0, 14), (14, 21)]).await;
        assert!(engine.catch_up.is_empty(), "still waited for");
    }

    /// A file or spool that a pass left for a later one was not looked at: that
    /// the pass gives no records of it does not mean that it has none.
    #[tokio::test]
    async fn a_file_not_looked_at_yet_is_not_at_its_end() {
        for of in [SourceType::File, SourceType::SyslogSpool] {
            let dir = tempfile::tempdir().unwrap();
            let src = dir.path().join("src");
            std::fs::create_dir(&src).unwrap();
            for name in ["a.log", "b.log"] {
                let lines = "line 1\nline 2\nline 3\nline 4\nline 5\n";
                std::fs::write(src.join(name), lines).unwrap();
            }
            let mut cfg = restart_config(dir.path(), &src.join("*.log"), &of);
            cfg.batching.max_records = 2;
            let mut engine = just_started(&cfg, Arc::new(vtop_upload::MockBackend::new())).await;
            engine.file_sources_per_pass = 1;
            let waiting = |engine: &Engine| {
                ["a.log", "b.log"].map(|name| {
                    let path = src.join(name).to_string_lossy().into_owned();
                    engine.catch_up[&of].waiting.get(&path).copied()
                })
            };
            // Each pass reads two lines of one and leaves the other. Files take
            // turns; a spool that was read before may go first once more.
            engine.run_source(of.clone(), false).await.unwrap();
            assert_eq!(waiting(&engine), [Some(false), None], "{of}, pass 1");
            engine.run_source(of.clone(), false).await.unwrap();
            let [a, b] = waiting(&engine);
            assert!(a == Some(false) && b != Some(true), "{of}, pass 2: {b:?}");
            engine.run_source(of.clone(), false).await.unwrap();
            assert_eq!(waiting(&engine), [Some(false); 2], "{of}, pass 3");
            let ranges = [(0, 14), (0, 14), (14, 28), (14, 28), (28, 35), (28, 35)];
            passes_until_committed("both", &mut engine, &of, &ranges).await;
            nothing_more_is_sealed("all archived", &mut engine, &of, 0).await;
            assert!(engine.catch_up.is_empty(), "{of}: still waited for");
        }
    }

    /// The line about each pass counts every file or spool once: those that
    /// gave records, those that could not be read, and all others, also the
    /// ones left for a later pass.
    #[tokio::test]
    async fn the_profile_of_a_pass_counts_every_source() {
        for of in [SourceType::File, SourceType::SyslogSpool] {
            let dir = tempfile::tempdir().unwrap();
            let src = dir.path().join("src");
            std::fs::create_dir(&src).unwrap();
            // So many that the pass takes the millisecond below which it is
            // not logged.
            for n in 0..400 {
                std::fs::write(src.join(format!("empty-{n:03}.log")), "").unwrap();
            }
            for name in ["a.log", "f.log", "g.log"] {
                std::fs::write(src.join(name), "line 1\nline 2\n").unwrap();
            }
            std::fs::write(src.join("b.log"), "a line of more bytes than that\n").unwrap();
            let mut cfg = restart_config(dir.path(), &src.join("*.log"), &of);
            cfg.batching.max_bytes = 20;
            let mut engine = just_started(&cfg, Arc::new(vtop_upload::MockBackend::new())).await;
            engine.file_sources_per_pass = 2;
            let (logs, _guard) = CapturedLogs::start_at(tracing::Level::INFO);
            engine.run_source(of.clone(), false).await.unwrap();
            let line = logs.line("read_cycle_profile");
            for count in [
                "productive_sources=2",
                "empty_sources=401",
                "failed_sources=1",
                "records_read=4",
            ] {
                assert!(line.contains(count), "{of}: {count} is not in: {line}");
            }
        }
    }

    /// A stop, and a second one, while the early window is on its way: the
    /// object is stored, its manifest is not. As for a window the shutdown
    /// flush sealed, nothing commits that was not verified, a stop that left
    /// it uncommitted is an error, and the next start archives it under the
    /// key it has.
    #[tokio::test]
    async fn a_stop_while_the_early_window_uploads_commits_it_verified_or_not_at_all() {
        let of = SourceType::File;
        for case in ["the upload ends", "the upload fails", "a second stop"] {
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("in.log");
            std::fs::write(&input, "line 1\nline 2\n").unwrap();
            let cfg = restart_config(dir.path(), &input, &of);
            let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            let store = GatedObjects::new();
            let manifest = store.gate_manifest("");
            engine.backend = store.clone();
            let inner = engine.adapters.remove(&of).unwrap();
            let (arrived, mut arrivals) = tokio::sync::mpsc::unbounded_channel();
            let permits = Arc::new(tokio::sync::Semaphore::new(0));
            engine.adapters.insert(
                of.clone(),
                Box::new(GatedAdapter {
                    inner,
                    arrived,
                    permits: permits.clone(),
                }),
            );
            let (stop, requests) = tokio::sync::mpsc::unbounded_channel();
            let driver = async {
                // The first pass seals; the stop is seen right after it.
                arrivals.recv().await.expect("the first pass starts");
                stop.send("first-stop").unwrap();
                permits.add_permits(1);
                arrivals.recv().await.expect("the shutdown flush starts");
                while store.data_objects().is_empty() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                permits.add_permits(1);
                match case {
                    "the upload ends" => manifest.add_permits(100),
                    "the upload fails" => {
                        store.inner.set_failing_put_suffix(Some(".manifest.json"));
                        manifest.add_permits(100);
                    }
                    _ => stop.send("second-stop").unwrap(),
                }
                std::future::pending::<()>().await
            };
            let result = tokio::time::timeout(Duration::from_secs(20), async {
                tokio::select! {
                    result = engine.run_until(ChannelShutdown(requests)) => result,
                    () = driver => unreachable!("the driver never finishes"),
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{case}: the stop did not end the run"));

            let first = store.data_objects();
            assert_eq!(first.len(), 1, "{case}: {first:?}");
            let committed = committed_ranges(&engine).await;
            if case == "the upload ends" {
                assert!(result.is_ok(), "{case}: {result:?}");
                assert_eq!(committed, [(0, 14)], "{case}");
            } else {
                let error = result.expect_err(case).to_string();
                let cause = match case {
                    "a second stop" => "second-stop",
                    _ => "shutdown flush incomplete",
                };
                assert!(error.contains(cause), "{case}: {error}");
                assert!(committed.is_empty(), "{case}: {committed:?}");
            }
            drop(engine);

            store.inner.set_failing_put_suffix(None);
            append_line(&input, "line 3");
            let mut engine = just_started(&cfg, store.inner.clone()).await;
            passes_until_committed(case, &mut engine, &of, &[(0, 14), (14, 21)]).await;
            let objects = objects_written_once(case, &store.inner);
            assert_eq!(objects.len(), 2, "{case}: {objects:?}");
            assert!(objects.contains(&first[0]), "{case}: {objects:?}");
        }
    }

    /// Only files and spools: a Kafka poll does not say that a partition has
    /// nothing more, and it would cost an object per partition and start.
    #[tokio::test]
    async fn a_kafka_source_is_not_sealed_early_at_a_start() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        let cfg = restart_config(dir.path(), &input, &SourceType::File);
        let mut engine = just_started(&cfg, Arc::new(vtop_upload::MockBackend::new())).await;
        assert!(engine.catch_up.contains_key(&SourceType::File));
        let adapter = engine.adapters.remove(&SourceType::File).unwrap();
        engine.adapters.insert(SourceType::Kafka, adapter);
        engine.start_catch_up();
        assert!(engine.catch_up.is_empty());
    }

    #[test]
    fn catching_up_waits_for_each_file_that_had_data_to_reach_its_end() {
        let set = |names: &[&str]| -> std::collections::HashSet<String> {
            names.iter().map(|name| name.to_string()).collect()
        };
        let mut state = CatchUp::new();
        // `b` was stopped by a limit, and files were left for a later pass.
        state.after_pass(set(&["a", "b"]), &set(&["a"]), false);
        assert!(state.has_read("a") && !state.has_read("b"));
        assert!(state.wants("anything"), "the first passes go on");
        // The last of the first passes. `idle` returned no records.
        state.after_pass(set(&["b", "c"]), &set(&["c", "idle"]), true);
        assert!(state.has_read("a") && !state.has_read("b") && state.has_read("c"));
        assert!(!state.has_read("idle") && !state.wants("idle"));
        // Read again from below, after a window failed: not at its end now.
        state.after_pass(set(&["c"]), &set(&["b"]), true);
        assert!(state.has_read("b") && !state.has_read("c"));
        for name in ["a", "b", "c"] {
            assert!(!state.is_done());
            state.waiting.remove(name);
        }
        assert!(state.is_done());
    }

    /// An adapter whose whole read pass fails, as a Kafka consumer's does when
    /// it cannot assign.
    struct FailsItsPass(Box<dyn SourceAdapter>);

    #[async_trait::async_trait]
    impl SourceAdapter for FailsItsPass {
        async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
            self.0.discover_sources().await
        }
        async fn read_batch_candidates(
            &mut self,
            source: &DiscoveredSource,
            max_records: usize,
            max_bytes: usize,
            max_wait: Duration,
        ) -> Result<Vec<ReadResult>, VtopError> {
            self.0
                .read_batch_candidates(source, max_records, max_bytes, max_wait)
                .await
        }
        async fn read_all_batch_candidates(
            &mut self,
            _sources: &[DiscoveredSource],
            _max_records: usize,
            _max_bytes: usize,
            _max_wait: Duration,
        ) -> Result<vtop_adapters::base::AdapterReadReport, VtopError> {
            Err(VtopError::Source("the pass cannot start".into()))
        }
        async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.0.commit_progress(marker).await
        }
        async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.0.replay_from_marker(marker).await
        }
        fn source_type(&self) -> SourceType {
            self.0.source_type()
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self.0.as_any_mut()
        }
    }

    /// The sources a run could not read are counted for `process-once`,
    /// whether one source's read failed or a whole pass did, and the count
    /// is the last run's: one that reads every source clears it.
    #[tokio::test]
    async fn the_sources_a_pass_could_not_read_are_counted_and_cleared_by_the_next() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir(&src).unwrap();
        for n in 0..3 {
            std::fs::write(src.join(format!("f{n}.log")), format!("line {n}\n")).unwrap();
        }
        // One record longer than max_bytes: refused on every pass.
        let long = src.join("long.log");
        std::fs::write(&long, format!("{}\n", "x".repeat(200))).unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![src.join("*.log").to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_bytes = 100;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        assert_eq!(engine.sources_not_read(), 0, "before any pass");
        let first = engine.process_once(SourceType::File).await.unwrap();
        assert_eq!((first.len(), engine.sources_not_read()), (3, 1));
        let second = engine.process_once(SourceType::File).await.unwrap();
        assert_eq!((second.len(), engine.sources_not_read()), (0, 1));

        std::fs::remove_file(&long).unwrap();
        engine.process_once(SourceType::File).await.unwrap();
        assert_eq!(engine.sources_not_read(), 0, "every source read");

        let real = engine.adapters.remove(&SourceType::File).unwrap();
        engine
            .adapters
            .insert(SourceType::File, Box::new(FailsItsPass(real)));
        engine.process_once(SourceType::File).await.unwrap();
        assert_eq!(
            engine.sources_not_read(),
            3,
            "a pass that failed as a whole read none of the 3 sources"
        );
    }

    /// A pass reads on into a file after the end of a range it rebuilds
    /// (#626), or from where a renamed file was archived to (#748). When that
    /// read failed it was only logged at DEBUG: the source's first read had
    /// succeeded, so the pass counted the source as read, and `process-once`
    /// could say that nothing was left.
    #[tokio::test]
    async fn a_failed_read_on_into_a_file_counts_as_a_source_not_read() {
        for case in ["file, after a rebuilt range", "spool, after one", "renamed"] {
            let dir = tempfile::tempdir().unwrap();
            let src = dir.path().join("src");
            std::fs::create_dir(&src).unwrap();
            let input = src.join("a.log");
            std::fs::write(&input, "short\n").unwrap();
            let paths = vec![src.join("*.log").to_string_lossy().into_owned()];
            let mut cfg = file_config(
                dir.path().join("work").to_str().unwrap(),
                "sqlite::memory:",
                paths.clone(),
                "mock",
            );
            cfg.batching.max_bytes = 100;
            let mut of = SourceType::File;
            if case.starts_with("spool") {
                of = SourceType::SyslogSpool;
                cfg.sources.file = None;
                cfg.sources.syslog_spool = Some(vtop_core::config::SyslogSpoolConfig {
                    enabled: true,
                    paths,
                });
            }
            let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            let store = GatedObjects::new();
            engine.backend = store.clone();
            let renamed = case == "renamed";
            if !renamed {
                store.refuse_once("");
            }
            let first = engine.process_once(of.clone()).await.unwrap();
            assert_eq!(first[0].committed, renamed, "{case}: {first:?}");

            // One record longer than `max_bytes`: refused on every read.
            append_line(&input, &"x".repeat(200));
            if renamed {
                std::fs::rename(&input, src.join("b.log")).unwrap();
            }
            engine.process_once(of.clone()).await.unwrap();
            assert_eq!(engine.sources_not_read(), 1, "{case}");
            assert!(
                engine.process_once(of).await.unwrap().is_empty(),
                "{case}: what came before it is archived"
            );
        }
    }

    /// A read on past a rebuilt range has only the bytes the range left of
    /// the budget. A line that does not fit them, but fits a whole read, is
    /// not a file that cannot be read: it is archived by the same run.
    #[tokio::test]
    async fn a_line_too_long_for_what_a_rebuilt_range_left_is_archived_by_the_same_run() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("a.log");
        std::fs::write(&input, "short\n").unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_bytes = 100;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let store = GatedObjects::new();
        engine.backend = store.clone();
        store.refuse_once("");
        engine.process_once(SourceType::File).await.unwrap();
        append_line(&input, &"x".repeat(97));
        let outcomes = engine.process_once(SourceType::File).await.unwrap();
        assert_eq!(engine.sources_not_read(), 0);
        assert_eq!(outcomes.len(), 2, "{outcomes:?}");
        assert!(outcomes.iter().all(|o| o.committed), "{outcomes:?}");
    }

    /// A script that drains a backlog repeats `process-once` until its output
    /// holds "no records available". The lines that say the backlog is NOT
    /// drained must not hold it, or the script stops at the first run.
    #[test]
    fn the_lines_that_say_a_backlog_is_not_drained_do_not_hold_the_line_that_says_it_is() {
        let waiting = |n| -> String {
            let names: Vec<String> = (0..n).map(|p| format!("t[{p}]")).collect();
            partitions_waiting_note(&names)
        };
        for note in [
            files_left_note(7),
            files_left_behind_note(7),
            sources_not_read_note(7, 0),
            sources_not_read_note(7, 3),
            ranges_not_handed_back_note(7),
            ranges_unfinished_note(7),
            waiting(7),
            sources_read_in_part_note(7),
            batches_not_committed_note(7),
        ] {
            assert!(note.starts_with("7 "), "{note}");
            assert!(!note.contains("no records available"), "{note}");
        }
        assert!(ranges_unfinished_note(7).contains("raise `source_poll_wait_ms`"));
        assert!(waiting(2).contains("archived: t[0], t[1]. The log"));
        assert!(waiting(20).contains("t[19]. The log"));
        assert!(waiting(21).contains("t[19] and 1 more. The log"));
        assert!(!sources_not_read_note(7, 0).contains("DEBUG"));
        assert!(sources_not_read_note(7, 3).contains("3 of them"));
        assert!(!sources_not_read_note(100, 0).contains("at most"));
        assert!(!sources_not_read_note(101, 1).contains("at most"));
        assert!(sources_not_read_note(101, 0).contains("at most 100 of them"));
    }

    /// Delegates to the real adapter but never rewinds: the running engine as
    /// it would behave under recovery's rule, which withholds the rewind when
    /// the decision could not be recorded.
    struct WithholdsRewind(Box<dyn SourceAdapter>);

    #[async_trait::async_trait]
    impl SourceAdapter for WithholdsRewind {
        async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
            self.0.discover_sources().await
        }
        async fn read_batch_candidates(
            &mut self,
            source: &DiscoveredSource,
            max_records: usize,
            max_bytes: usize,
            max_wait: Duration,
        ) -> Result<Vec<ReadResult>, VtopError> {
            self.0
                .read_batch_candidates(source, max_records, max_bytes, max_wait)
                .await
        }
        async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.0.commit_progress(marker).await
        }
        async fn replay_from_marker(&mut self, _marker: &ProgressMarker) -> Result<(), VtopError> {
            Ok(())
        }
        fn source_type(&self) -> SourceType {
            self.0.source_type()
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self.0.as_any_mut()
        }
    }

    /// #624 (review): a held-back row settles only on a committed point this
    /// process has moved since it held the row back, and only one at or past
    /// the row's end. The point at the hold is the restart seed - and when a
    /// held range (#639) lies below it, the seed alone is no evidence the
    /// re-read has passed anything.
    #[test]
    fn a_held_back_row_settles_only_once_the_committed_point_has_moved_past_it() {
        // Nothing known, or below the end: wait.
        assert!(!held_row_may_settle(None, None, 20));
        assert!(!held_row_may_settle(Some(15), Some(10), 20));
        // At or past the end, having moved since the hold: settle.
        assert!(held_row_may_settle(Some(20), Some(10), 20));
        assert!(held_row_may_settle(Some(40), None, 20));
        // At or past the end only because the seed already was: wait.
        assert!(!held_row_may_settle(Some(30), Some(30), 20));
        // A committed point that went DOWN since (a rotation restarted the
        // cursor) is not progress either.
        assert!(!held_row_may_settle(Some(25), Some(30), 20));
    }

    /// #624 (review): a VERIFIED row whose source commit failed during
    /// recovery was verified by the process that crashed, so this process
    /// has not counted it. Settling it later counts the verification with
    /// the commit, as `commit_recovered` does - or commits_total runs ahead
    /// of verified_total, the one alarm that must not cry wolf.
    #[tokio::test]
    async fn settling_a_row_whose_recovered_commit_failed_counts_its_verification() {
        let tenant = "settle-counts-624";
        let counter = |family: &str| -> u64 {
            let mx = telemetry::init().unwrap();
            mx.registry
                .gather()
                .iter()
                .filter(|f| f.name().ends_with(family))
                .flat_map(|f| f.get_metric().iter())
                .filter(|m| {
                    m.get_label()
                        .iter()
                        .any(|l| l.name() == "tenant" && l.value() == tenant)
                })
                .map(|m| m.get_counter().get_value() as u64)
                .sum()
        };
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap();
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let backend = Arc::new(vtop_upload::MockBackend::new());
        let engine = |work: &str| {
            let mut cfg = file_config(
                dir.path().join(work).to_str().unwrap(),
                &url,
                vec![input.to_string_lossy().into_owned()],
                "mock",
            );
            cfg.engine.tenant = tenant.into();
            let backend = backend.clone();
            async move {
                let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                    .await
                    .unwrap();
                engine.backend = backend;
                engine
            }
        };
        let fail_commits = |engine: &mut Engine, failures: usize| {
            let inner = engine.adapters.remove(&SourceType::File).unwrap();
            engine.adapters.insert(
                SourceType::File,
                Box::new(FailingCommits {
                    inner,
                    failures,
                    no_rewinds: false,
                }),
            );
        };

        // A process verifies the batch, cannot commit it, and crashes.
        let mut first = engine("work-1").await;
        fail_commits(&mut first, usize::MAX);
        let outcomes = first.process_once(SourceType::File).await.unwrap();
        assert!(!outcomes[0].committed, "{outcomes:?}");
        drop(first);

        // The restart re-checks it, and its commit fails once more.
        let mut second = engine("work-2").await;
        fail_commits(&mut second, 1);
        let verified_before = counter("verified_total");
        let commits_before = counter("commits_total");
        let summary = second.recover().await.unwrap();
        assert_eq!(
            (summary.committed, summary.still_pending),
            (0, 1),
            "{summary:?}"
        );
        // A later pass settles it.
        second.process_once(SourceType::File).await.unwrap();
        let rows = second.store.list_batches().await.unwrap();
        assert!(
            rows.iter().all(|r| r.state == BatchState::SourceCommitted),
            "{rows:?}"
        );
        // Every commit this process made is matched by a verification it
        // counted - the re-read's batch and the settled row alike.
        let commits = counter("commits_total") - commits_before;
        assert!(commits >= 1, "nothing was committed");
        assert_eq!(
            counter("verified_total") - verified_before,
            commits,
            "commits_total ran ahead of verified_total: the settled row's verification was not counted"
        );
    }

    /// Counts the source commits that reach the real adapter.
    struct CountsCommits {
        inner: Box<dyn SourceAdapter>,
        failures: usize,
        reached: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl SourceAdapter for CountsCommits {
        async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
            self.inner.discover_sources().await
        }
        async fn read_batch_candidates(
            &mut self,
            source: &DiscoveredSource,
            max_records: usize,
            max_bytes: usize,
            max_wait: Duration,
        ) -> Result<Vec<ReadResult>, VtopError> {
            self.inner
                .read_batch_candidates(source, max_records, max_bytes, max_wait)
                .await
        }
        async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            if self.failures > 0 {
                self.failures -= 1;
                return Err(VtopError::Source("source commit refused".into()));
            }
            self.reached.fetch_add(1, Ordering::SeqCst);
            self.inner.commit_progress(marker).await
        }
        async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.inner.replay_from_marker(marker).await
        }
        fn committed_through(&self, marker: &ProgressMarker) -> Option<i128> {
            self.inner.committed_through(marker)
        }
        fn source_type(&self) -> SourceType {
            self.inner.source_type()
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self.inner.as_any_mut()
        }
    }

    /// #624 (review, P1): a row this process left uncommitted can be claimed
    /// by another engine once its lease runs out - and that engine may be
    /// about to re-read a range below it. Settling must not move the source
    /// for it: a commit moves the committed point, and with
    /// `delete_after_commit` can delete the file. Detecting the lost claim at
    /// the ledger write afterwards is too late, so the claim is renewed,
    /// fenced, BEFORE the source is touched; a refused renewal drops the row.
    #[tokio::test]
    async fn a_row_another_engine_has_claimed_is_never_committed_to_its_source() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap();
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            &url,
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let reached = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let inner = engine.adapters.remove(&SourceType::File).unwrap();
        engine.adapters.insert(
            SourceType::File,
            Box::new(CountsCommits {
                inner,
                failures: 1,
                reached: reached.clone(),
            }),
        );
        let first = engine.run_source(SourceType::File, true).await.unwrap();
        assert!(!first[0].committed, "{first:?}");

        // The lease runs out and another engine claims the row.
        let other = vtop_state::SqliteStateStore::connect(&url).await.unwrap();
        let later = Utc::now() + chrono::Duration::days(1);
        let claimed = other
            .claim_incomplete_batches(
                "engine-b",
                &later.to_rfc3339(),
                &(later + chrono::Duration::days(1)).to_rfc3339(),
            )
            .await
            .unwrap();
        assert!(claimed.iter().any(|r| r.batch_id == first[0].batch_id));

        engine.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(
            reached.load(Ordering::SeqCst),
            0,
            "the source was committed for a row another engine has claimed"
        );
        assert_eq!(
            engine
                .store
                .get_batch(&first[0].batch_id)
                .await
                .unwrap()
                .unwrap()
                .state,
            BatchState::Verified,
            "the new owner's row"
        );
        assert!(
            engine.unsettled.is_empty(),
            "a row claimed away is dropped, not retried for ever"
        );
    }

    /// Delegates to the real adapter, but its next `failures` source commits
    /// fail (a Kafka coordinator that is unavailable, say), and with
    /// `no_rewinds` it takes no failed range back.
    struct FailingCommits {
        inner: Box<dyn SourceAdapter>,
        failures: usize,
        no_rewinds: bool,
    }

    #[async_trait::async_trait]
    impl SourceAdapter for FailingCommits {
        async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
            self.inner.discover_sources().await
        }
        async fn read_batch_candidates(
            &mut self,
            source: &DiscoveredSource,
            max_records: usize,
            max_bytes: usize,
            max_wait: Duration,
        ) -> Result<Vec<ReadResult>, VtopError> {
            self.inner
                .read_batch_candidates(source, max_records, max_bytes, max_wait)
                .await
        }
        async fn read_all_batch_candidates(
            &mut self,
            sources: &[DiscoveredSource],
            max_records: usize,
            max_bytes: usize,
            max_wait: Duration,
        ) -> Result<vtop_adapters::base::AdapterReadReport, VtopError> {
            self.inner
                .read_all_batch_candidates(sources, max_records, max_bytes, max_wait)
                .await
        }
        async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            if self.failures > 0 {
                self.failures -= 1;
                return Err(VtopError::Source("source commit refused".into()));
            }
            self.inner.commit_progress(marker).await
        }
        async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            if self.no_rewinds {
                return Err(VtopError::Source("rewind refused".into()));
            }
            self.inner.replay_from_marker(marker).await
        }
        fn read_position(&self, marker: &ProgressMarker) -> Option<i128> {
            self.inner.read_position(marker)
        }
        fn committed_through(&self, marker: &ProgressMarker) -> Option<i128> {
            self.inner.committed_through(marker)
        }
        fn source_type(&self) -> SourceType {
            self.inner.source_type()
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self.inner.as_any_mut()
        }
    }

    /// #624: a batch whose source commit failed after VERIFIED stayed
    /// VERIFIED until the next restart: nothing in the running loop looked
    /// at it again. It is retried after a later pass of its source - and,
    /// because a newer range has committed past it by then, retried without
    /// moving the committed point back.
    #[tokio::test]
    async fn a_verified_batch_whose_commit_failed_is_committed_on_a_later_pass() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap();
        let store = format!("sqlite://{}", dir.path().join("state.db").display());
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            &store,
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let inner = engine.adapters.remove(&SourceType::File).unwrap();
        engine.adapters.insert(
            SourceType::File,
            Box::new(FailingCommits {
                inner,
                failures: 1,
                no_rewinds: false,
            }),
        );

        let first = engine.run_source(SourceType::File, true).await.unwrap();
        assert!(!first[0].committed, "{first:?}");
        let stuck = first[0].batch_id.clone();
        assert_eq!(
            engine.store.get_batch(&stuck).await.unwrap().unwrap().state,
            BatchState::Verified
        );

        append_line(&input, "line 2");
        let second = engine.run_source(SourceType::File, true).await.unwrap();
        assert!(second.iter().all(|o| o.committed), "{second:?}");
        let newer = engine
            .store
            .get_batch(&second[0].batch_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            engine.store.get_batch(&stuck).await.unwrap().unwrap().state,
            BatchState::SourceCommitted,
            "the batch whose commit failed is committed by a later pass, without a restart"
        );
        let len = std::fs::metadata(&input).unwrap().len();
        assert_eq!(
            engine.adapters[&SourceType::File].committed_through(&newer.progress_end),
            Some(i128::from(len)),
            "committing the older range moved the committed point back"
        );
        assert_gap_free("commit retried", &archived_ranges(&engine).await, len);
        let after = engine.run_source(SourceType::File, true).await.unwrap();
        assert!(after.is_empty(), "nothing is read again: {after:?}");
    }

    /// #627, the other direction, and why it is not taken: had the running
    /// engine followed recovery's rule and withheld the rewind when FAILED
    /// could not be written, the range it had already read past would be
    /// lost for good. The next cycle reads on, a later batch commits past the
    /// range, and at the restart its rewind would be clamped to that commit -
    /// so recovery retires the row as SUPERSEDED (#567). That is no cover
    /// for the loss: the coverage audit still names the row in the hole.
    #[tokio::test]
    async fn withholding_the_rewind_on_an_unrecorded_failure_would_lose_the_range() {
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap();
        let store = format!("sqlite://{}", dir.path().join("state.db").display());
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            &store,
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;

        let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = Arc::new(vtop_upload::MockBackend::new().with_throttled_puts(1));
        FaultyLedger::install(&mut engine, &[LedgerWrite::To(BatchState::Failed)]).await;
        let inner = engine.adapters.remove(&SourceType::File).unwrap();
        engine
            .adapters
            .insert(SourceType::File, Box::new(WithholdsRewind(inner)));

        assert!(engine.run_source(SourceType::File, true).await.is_err());
        append_line(&input, "line 2");
        let second = engine.run_source(SourceType::File, true).await.unwrap();
        assert!(second[0].committed);
        let len = std::fs::metadata(&input).unwrap().len();
        let line_1 = "line 1\n".len() as u64;
        assert_eq!(
            archived_ranges(&engine).await,
            vec![(line_1, len)],
            "the next batch read on from the end of the failed range"
        );
        drop(engine);

        let mut restarted = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let summary = restarted.recover().await.unwrap();
        assert_eq!(
            (summary.superseded, summary.replay_required),
            (1, 0),
            "the source committed past the range: nothing could re-read it ({summary:?})"
        );
        let after = restarted.run_source(SourceType::File, true).await.unwrap();
        assert!(after.is_empty(), "nothing is read again: {after:?}");
        assert_eq!(
            archived_ranges(&restarted).await,
            vec![(line_1, len)],
            "line 1 is never archived"
        );
        let rows = restarted.store.list_batches().await.unwrap();
        let retired: Vec<String> = rows
            .iter()
            .filter(|row| row.state == BatchState::Superseded)
            .map(|row| row.batch_id.clone())
            .collect();
        let holes: Vec<_> = crate::coverage::audit(rows)
            .into_iter()
            .flat_map(|report| report.failed_holes)
            .collect();
        assert_eq!(
            holes
                .iter()
                .map(|hole| (hole.start, hole.end))
                .collect::<Vec<_>>(),
            vec![(0, line_1)],
            "the audit still reports the lost range: {holes:?}"
        );
        assert_eq!(
            holes[0].failed_batches, retired,
            "and names the retired row"
        );
    }

    /// The adapters keep one cursor per path, so when a path has incomplete
    /// rows for an old and a current file, the rewind applied LAST decides where
    /// the path resumes. It must be the most recent file's, whatever the inodes
    /// look like as text (inode 9 sorts after inode 10).
    #[test]
    fn the_most_recent_file_at_a_path_is_rewound_last() {
        let file = |inode: u64, start: u64| ProgressMarker::File {
            path: "/a".into(),
            inode: Some(inode),
            start_byte: start,
            end_byte: start + 10,
            file_size: 0,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
        };
        let inodes = |plan: &RewindPlan| -> Vec<Option<u64>> {
            plan.markers().iter().map(marker_inode).collect()
        };
        // Recovery visits rows oldest first: inode 10 is the older file.
        let mut plan = RewindPlan::default();
        plan.add(&file(10, 500));
        plan.add(&file(9, 40));
        assert_eq!(inodes(&plan), vec![Some(10), Some(9)]);
        // And the other way round: the lexically smaller inode is the older.
        let mut plan = RewindPlan::default();
        plan.add(&file(9, 40));
        plan.add(&file(10, 500));
        assert_eq!(inodes(&plan), vec![Some(9), Some(10)]);
        // A later row of an already-planned file makes it the most recent.
        plan.add(&file(9, 60));
        assert_eq!(inodes(&plan), vec![Some(10), Some(9)]);
    }

    /// Several incomplete ranges of one source: recovery used to apply each
    /// rewind in turn, so the last row visited decided where the source
    /// resumed. The plan keeps the lowest start per unit, and keeps units apart
    /// — including two inodes of one path.
    #[test]
    fn a_rewind_plan_keeps_the_lowest_start_per_unit_whatever_the_order() {
        let file = |path: &str, inode: Option<u64>, start: u64| ProgressMarker::File {
            path: path.into(),
            inode,
            start_byte: start,
            end_byte: start + 10,
            file_size: 0,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
        };
        let kafka = |partition: i32, start: i64| ProgressMarker::Kafka {
            topic: "t".into(),
            partition,
            start_offset: start,
            end_offset: start + 9,
            consumer_group: "g".into(),
            topic_id: None,
        };
        for order in [[0usize, 1, 2], [2, 1, 0], [1, 2, 0]] {
            let candidates = [
                file("/a", Some(1), 100),
                file("/a", Some(1), 20),
                file("/a", Some(1), 60),
            ];
            let mut plan = RewindPlan::default();
            for i in order {
                plan.add(&candidates[i]);
            }
            // The current file at the same path, at a HIGHER offset than the
            // old one's lowest: it must not be hidden by it.
            let add = |plan: &mut RewindPlan, m: ProgressMarker| plan.add(&m);
            add(&mut plan, file("/a", Some(2), 500));
            add(&mut plan, file("/b", None, 5));
            add(&mut plan, kafka(0, 50));
            add(&mut plan, kafka(0, 10));
            add(&mut plan, kafka(1, 99));
            let got: Vec<(String, i128)> = plan
                .markers()
                .iter()
                .map(|m| (unit_key(m), start_position(m)))
                .collect();
            assert_eq!(
                got,
                vec![
                    ("file|/a|1".to_string(), 20),
                    ("file|/a|2".to_string(), 500),
                    ("file|/b|?".to_string(), 5),
                    ("kafka|g|t#p0|?".to_string(), 10),
                    ("kafka|g|t#p1|?".to_string(), 99),
                ],
                "order {order:?}"
            );
        }
    }

    /// A stale ledger row whose bytes a later batch already archived rewinds to
    /// the committed point, not to its own start. The plan must follow where
    /// the rewind landed, or the stale row holds back every VERIFIED range above
    /// it for ever (review of #563).
    #[test]
    fn a_rebased_plan_stops_a_covered_row_from_holding_back_a_verified_range() {
        let file = |start: u64, end: u64| ProgressMarker::File {
            path: "/a".into(),
            inode: Some(1),
            start_byte: start,
            end_byte: end,
            file_size: 0,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
        };
        let mut plan = RewindPlan::default();
        plan.add(&file(0, 100));
        assert!(plan.holds_back(&file(100, 200)), "raw start 0 is below 100");
        // The rewind landed at 100: [0, 100) was already archived.
        let landed = HashMap::from([(unit_key(&file(0, 100)), 100)]);
        plan.rebase(&landed);
        assert!(!plan.holds_back(&file(100, 200)));
        // A rewind that landed BELOW the VERIFIED range still holds it back.
        let mut plan = RewindPlan::default();
        plan.add(&file(0, 100));
        plan.rebase(&HashMap::from([(unit_key(&file(0, 100)), 0)]));
        assert!(plan.holds_back(&file(100, 200)));
        // A unit the adapter could not place keeps its raw start.
        let mut plan = RewindPlan::default();
        plan.add(&file(0, 100));
        plan.rebase(&HashMap::new());
        assert!(plan.holds_back(&file(100, 200)));
    }

    /// Committing a VERIFIED range moves its unit's frontier to the end of that
    /// range, and the file adapters never rewind below the frontier. A
    /// VERIFIED range archives exactly its own bytes, so the only bytes a
    /// commit can strand are pending ones BELOW its start.
    #[test]
    fn a_verified_range_is_held_back_only_by_a_pending_range_that_starts_below_it() {
        let file = |path: &str, inode: u64, start: u64, end: u64| ProgressMarker::File {
            path: path.into(),
            inode: Some(inode),
            start_byte: start,
            end_byte: end,
            file_size: 0,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
        };
        let mut plan = RewindPlan::default();
        plan.add(&file("/a", 1, 100, 150));
        // Starts above the pending range: its commit would strand bytes 100..
        assert!(plan.holds_back(&file("/a", 1, 150, 200)));
        assert!(
            plan.holds_back(&file("/a", 1, 120, 200)),
            "starts inside it"
        );
        // The same start (the object that replaced a stale row for these
        // bytes), or lower: nothing pending is left below its start.
        assert!(!plan.holds_back(&file("/a", 1, 100, 150)));
        assert!(!plan.holds_back(&file("/a", 1, 90, 200)));
        assert!(
            !plan.holds_back(&file("/a", 1, 90, 101)),
            "pending 101.. stays above the frontier"
        );
        assert!(!plan.holds_back(&file("/a", 1, 50, 100)));
        assert!(!plan.holds_back(&file("/a", 1, 0, 40)));
        // Another inode of the path, another path: unaffected.
        assert!(!plan.holds_back(&file("/a", 2, 150, 200)));
        assert!(!plan.holds_back(&file("/b", 1, 150, 200)));
        // The LOWEST pending start decides, however many there are.
        plan.add(&file("/a", 1, 300, 320));
        plan.add(&file("/a", 1, 60, 80));
        assert!(plan.holds_back(&file("/a", 1, 90, 200)), "60 is below 90");
        assert!(!plan.holds_back(&file("/a", 1, 60, 400)));
        // Kafka offsets are inclusive: the pending range 10..=19.
        let kafka = |start: i64, end: i64| ProgressMarker::Kafka {
            topic: "t".into(),
            partition: 0,
            start_offset: start,
            end_offset: end,
            consumer_group: "g".into(),
            topic_id: None,
        };
        let mut plan = RewindPlan::default();
        plan.add(&kafka(10, 19));
        assert!(
            plan.holds_back(&kafka(15, 25)),
            "starts above the pending offset"
        );
        assert!(!plan.holds_back(&kafka(10, 19)), "the same offsets");
        assert!(!plan.holds_back(&kafka(0, 12)), "starts below it");
    }

    /// A marker with no inode (written before inodes were recorded) cannot be
    /// told apart from any file at its path: it must not slip past a pending
    /// range that has one, nor hide one from a VERIFIED range that has one.
    #[test]
    fn a_marker_without_an_inode_is_compared_against_every_inode_at_its_path() {
        let spool = |inode: Option<u64>, start: u64, end: u64| ProgressMarker::SyslogSpool {
            spool_id: "s".into(),
            path: "/spool".into(),
            inode,
            start_byte: start,
            end_byte: end,
            received_time_start: None,
            received_time_end: None,
            file_size: None,
            content_fingerprint: None,
        };
        // Pending range with an inode, VERIFIED range from a legacy marker.
        let mut plan = RewindPlan::default();
        plan.add(&spool(Some(7), 100, 150));
        assert!(plan.holds_back(&spool(None, 150, 200)));
        assert!(!plan.holds_back(&spool(None, 100, 150)), "same start");
        // Legacy pending range, VERIFIED range with an inode.
        let mut plan = RewindPlan::default();
        plan.add(&spool(None, 100, 150));
        assert!(plan.holds_back(&spool(Some(7), 150, 200)));
        assert!(plan.holds_back(&spool(Some(9), 150, 200)));
        // Two KNOWN, different inodes stay apart.
        let mut plan = RewindPlan::default();
        plan.add(&spool(Some(7), 100, 150));
        assert!(!plan.holds_back(&spool(Some(9), 150, 200)));
    }

    /// Review of #578 (Codex): content A was replaced by B at the same inode.
    /// A's incomplete range can never be re-read - the adapter refuses to
    /// rewind B to it - so it must not hold back B's VERIFIED range above it,
    /// or that range stays VERIFIED on every restart while B's bytes are read
    /// again behind it. Content proven different is another file; content
    /// that cannot be compared (fingerprints of different lengths, or none)
    /// holds back as before.
    #[test]
    fn a_pending_range_of_replaced_content_does_not_hold_back_the_replacement() {
        let page = |tag: u8| ContentFingerprint::of(&[tag; 5_000]);
        let file = |start: u64, content: Option<ContentFingerprint>| ProgressMarker::File {
            path: "/a".into(),
            inode: Some(1),
            start_byte: start,
            end_byte: start + 100,
            file_size: 8_192,
            mtime: String::new(),
            content_fingerprint: content,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
        };
        let spool = |start: u64, content: Option<ContentFingerprint>| ProgressMarker::SyslogSpool {
            spool_id: "s".into(),
            path: "/s".into(),
            inode: Some(1),
            start_byte: start,
            end_byte: start + 100,
            received_time_start: None,
            received_time_end: None,
            file_size: Some(8_192),
            content_fingerprint: content,
        };
        for marker in [file, spool] {
            let mut plan = RewindPlan::default();
            plan.add(&marker(0, page(b'A')));
            assert!(
                !plan.holds_back(&marker(100, page(b'B'))),
                "A's pending [0,100) cannot strand bytes of B, which replaced it"
            );
            // The same content, or content that cannot be compared, still
            // holds back - and so does a pending range of B's own.
            assert!(plan.holds_back(&marker(100, page(b'A'))));
            assert!(plan.holds_back(&marker(100, None)));
            assert!(plan.holds_back(&marker(100, ContentFingerprint::of(b"short"))));
            plan.add(&marker(50, page(b'B')));
            assert!(
                plan.holds_back(&marker(100, page(b'B'))),
                "B's own pending [50,150) is below B's VERIFIED range"
            );
        }
    }

    /// Review of #578 (Codex): a file under one page fingerprints a different
    /// length at each read, so its pending ranges fall into several groups.
    /// When the unit's rewind lands above all of them (a later batch already
    /// re-archived them), every group of that file must move with it - before
    /// the groups were split they were one, and a group left at its raw start
    /// held back the VERIFIED range above it on every restart. A group of
    /// content proven to be another file's does not move.
    #[test]
    fn a_landed_rewind_rebases_every_group_of_the_same_file() {
        let text: Vec<u8> = (0..40)
            .flat_map(|i| format!("line {i:03}\n").into_bytes())
            .collect();
        let file = |start: u64, content: Option<ContentFingerprint>| ProgressMarker::File {
            path: "/a".into(),
            inode: Some(1),
            start_byte: start,
            end_byte: start + 100,
            file_size: 300,
            mtime: String::new(),
            content_fingerprint: content,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
        };
        let mut plan = RewindPlan::default();
        plan.add(&file(0, ContentFingerprint::of(&text[..100])));
        plan.add(&file(100, ContentFingerprint::of(&text[..200])));
        plan.rebase(&HashMap::from([(
            rewind_key(&file(0, ContentFingerprint::of(&text[..100]))),
            200,
        )]));
        assert!(
            !plan.holds_back(&file(200, ContentFingerprint::of(&text[..300]))),
            "both pending ranges were re-archived through 200; the [100,200) group must \
             not stay at its raw start"
        );

        let page = |tag: u8| ContentFingerprint::of(&[tag; 5_000]);
        let mut plan = RewindPlan::default();
        plan.add(&file(0, page(b'A')));
        plan.add(&file(50, page(b'B')));
        plan.rebase(&HashMap::from([(rewind_key(&file(0, page(b'A'))), 300)]));
        assert!(
            plan.holds_back(&file(100, page(b'B'))),
            "a landing in A's content says nothing about B's pending range"
        );
    }

    /// Review of #578 (Codex): pending ranges of old content A (from 0) and of
    /// its same-inode replacement B (from 100). One rewind per inode went to
    /// A's start, which the adapter refuses, so B never landed and its stale
    /// start held back B's VERIFIED range on every restart. Each proven
    /// content generation now gets its own rewind, the newest applied last;
    /// content that cannot be told apart stays one rewind, so a growing
    /// small file is never rewound twice.
    #[test]
    fn each_proven_content_generation_gets_its_own_rewind() {
        let page = |tag: u8| ContentFingerprint::of(&[tag; 5_000]);
        let file = |start: u64, content: Option<ContentFingerprint>| ProgressMarker::File {
            path: "/a".into(),
            inode: Some(1),
            start_byte: start,
            end_byte: start + 100,
            file_size: 8_192,
            mtime: String::new(),
            content_fingerprint: content,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
        };
        let mut plan = RewindPlan::default();
        plan.add(&file(0, page(b'A')));
        plan.add(&file(100, page(b'B')));
        let markers = plan.markers();
        assert_eq!(
            markers.iter().map(start_position).collect::<Vec<_>>(),
            [0, 100],
            "A's rewind, then B's - the most recent content applied last"
        );
        // A's rewind is refused (no landing); B's lands at 300, where a later
        // batch has already committed B through.
        plan.rebase(&HashMap::from([(rewind_key(&markers[1]), 300)]));
        assert!(
            !plan.holds_back(&file(300, page(b'B'))),
            "B's re-archived pending range must not hold back B's VERIFIED [300,400)"
        );

        let text: Vec<u8> = (0..40)
            .flat_map(|i| format!("line {i:03}\n").into_bytes())
            .collect();
        let mut plan = RewindPlan::default();
        plan.add(&file(0, ContentFingerprint::of(&text[..100])));
        plan.add(&file(100, ContentFingerprint::of(&text[..200])));
        plan.add(&file(150, None));
        assert_eq!(
            plan.markers()
                .iter()
                .map(start_position)
                .collect::<Vec<_>>(),
            [0],
            "one file whose fingerprints cannot be compared is one rewind, to its lowest start"
        );
    }

    #[test]
    fn the_failure_backoff_doubles_is_capped_and_keeps_its_jitter_at_the_cap() {
        let base = Duration::from_secs(2);
        let top = |streak| failure_backoff(base, streak, 0);
        assert_eq!(top(1), Duration::from_secs(2));
        assert_eq!(top(2), Duration::from_secs(4));
        assert_eq!(top(3), Duration::from_secs(8));
        assert_eq!(top(6), FAILURE_BACKOFF_CAP, "capped");
        assert_eq!(
            top(10_000),
            FAILURE_BACKOFF_CAP,
            "a long outage stays capped"
        );
        // Jitter only ever shortens, by at most a quarter, and it must still
        // spread engines out when they are AT the cap.
        for streak in [1u32, 3, 6, 10_000] {
            let full = top(streak);
            let spread = Duration::from_millis(u64::try_from(full.as_millis() / 4).unwrap());
            let samples: Vec<Duration> = [0u64, 1, 499, 500, 7_777, u64::MAX]
                .iter()
                .map(|seed| failure_backoff(base, streak, *seed))
                .collect();
            for got in &samples {
                assert!(
                    *got <= full && *got >= full - spread,
                    "streak {streak}: {got:?}"
                );
            }
            assert!(
                samples
                    .iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    > 1,
                "streak {streak}: jitter produced one value for every seed"
            );
        }
        // A zero streak (no failure yet) and a zero base cannot divide or panic.
        assert_eq!(failure_backoff(base, 0, 0), Duration::from_secs(2));
        assert_eq!(failure_backoff(Duration::ZERO, 3, 7), Duration::ZERO);
    }

    /// #102 (review on #391): with `create_bucket` set, provisioning ran
    /// inside `process_until_verified`, so every batch of a soak paid a live
    /// CreateBucket round trip against the very store whose absorption
    /// capacity the soak measures. Provisioning is cached the way the
    /// versioning preflight is: once per bucket per process — per bucket,
    /// not at startup, because the bucket name is templated per batch.
    #[tokio::test]
    async fn bucket_provisioning_runs_once_per_bucket_not_once_per_batch() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let input_a = dir.path().join("in-a.log");
        let input_b = dir.path().join("in-b.log");
        std::fs::write(&input_a, "a line 1\n").unwrap();
        std::fs::write(&input_b, "b line 1\n").unwrap();

        let mut cfg = file_config(
            work.to_str().unwrap(),
            "sqlite::memory:",
            vec![
                input_a.to_string_lossy().into_owned(),
                input_b.to_string_lossy().into_owned(),
            ],
            "mock",
        );
        cfg.upload.create_bucket = true;
        // One bucket per source, so a single engine covers both cache
        // verdicts: two sources must provision two buckets, while a later
        // batch from a source whose bucket already exists must provision
        // nothing.
        cfg.upload.bucket = "telemetry-{source}".into();
        cfg.batching.max_batch_age_seconds = 3_600;

        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        // `Engine::new` builds its backend from the config string; counting
        // calls needs a handle the test keeps, so swap in one of its own.
        let mock = Arc::new(vtop_upload::MockBackend::new());
        engine.backend = mock.clone();

        let first = engine.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(first.len(), 2, "both sources must flush a batch");
        assert!(
            first.iter().all(|o| o.committed),
            "provisioning through the cache must leave batches able to verify \
             and commit"
        );
        assert_eq!(
            mock.ensure_bucket_calls(),
            2,
            "distinct buckets are distinct provisioning targets: caching one \
             must not suppress creating the other"
        );

        // A second batch from source A resolves to the bucket provisioned
        // above.
        {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&input_a)
                .unwrap();
            writeln!(f, "a line 2").unwrap();
        }
        let second = engine.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(
            second.len(),
            1,
            "only the appended source has new data to flush"
        );
        assert!(
            second[0].committed,
            "the cached skip must be invisible to the batch: a bucket marked \
             provisioned still has to verify and commit exactly as the first one did"
        );
        assert_eq!(
            mock.ensure_bucket_calls(),
            2,
            "a bucket provisioned earlier in this process must not be \
             re-provisioned per batch — that per-batch round trip is exactly \
             the unmeasured store load #102's soak was absorbing"
        );
    }

    /// The cache is only a cache once a provisioning completes; before that,
    /// width-many first batches race through `buffer_unordered`, and a
    /// check-then-insert released around the `ensure_bucket` await let every
    /// one of them observe the bucket absent. The guard held across the
    /// await is what makes "once per bucket" true at any width.
    #[tokio::test]
    async fn two_concurrent_first_batches_provision_their_shared_bucket_once() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let input_a = dir.path().join("in-a.log");
        let input_b = dir.path().join("in-b.log");
        std::fs::write(&input_a, "a line 1\n").unwrap();
        std::fs::write(&input_b, "b line 1\n").unwrap();

        let mut cfg = file_config(
            work.to_str().unwrap(),
            "sqlite::memory:",
            vec![
                input_a.to_string_lossy().into_owned(),
                input_b.to_string_lossy().into_owned(),
            ],
            "mock",
        );
        cfg.upload.create_bucket = true;
        // ONE bucket, TWO sources, width two: both first batches are in
        // flight together and both resolve the same provisioning target.
        cfg.upload.bucket = "telemetry-shared".into();
        cfg.batching.max_concurrent_batches = 2;
        cfg.batching.max_batch_age_seconds = 3_600;

        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let mock = Arc::new(vtop_upload::MockBackend::new());
        engine.backend = mock.clone();

        let outcomes = engine.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(outcomes.len(), 2, "both sources must flush a batch");
        assert!(
            outcomes.iter().all(|o| o.committed),
            "serialized provisioning must be invisible to the batches: both \
             still verify and commit"
        );
        assert_eq!(
            mock.ensure_bucket_calls(),
            1,
            "two concurrent first batches must provision their shared bucket \
             exactly once: width-many CreateBucket calls against the measured \
             store is the race the awaited guard exists to close"
        );
    }

    /// #558: a file rotated while a batch is still buffered. The buffered
    /// window belongs to the old file; the next read restarts the path at byte
    /// 0. Merged into one batch it carried a start from one file and an end
    /// from the other. It must be sealed as its own batch first.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rotation_seals_the_buffered_window_instead_of_merging_two_files() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("app.log");
        std::fs::write(&input, "old 1\nold 2\n").unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        // Nothing seals on its own: the first cycle only buffers.
        cfg.batching.max_records = 10_000;
        cfg.batching.max_bytes = 104_857_600;
        cfg.batching.max_batch_age_seconds = 3_600;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();

        let held = engine.run_source(SourceType::File, false).await.unwrap();
        assert!(held.is_empty(), "buffered, not flushed");

        // Rotate: the old file keeps its inode under another name.
        std::fs::rename(&input, dir.path().join("app.log.1")).unwrap();
        let fresh: String = (0..30).map(|i| format!("new {i}\n")).collect();
        std::fs::write(&input, &fresh).unwrap();

        let outcomes = engine.run_source(SourceType::File, true).await.unwrap();
        assert!(
            outcomes.iter().all(|o| o.committed),
            "both windows commit: {outcomes:?}"
        );
        let mut committed: Vec<_> = engine
            .store
            .list_batches()
            .await
            .unwrap()
            .into_iter()
            .filter(|b| b.state == BatchState::SourceCommitted)
            .collect();
        committed.sort_by_key(|b| b.record_count);
        assert_eq!(committed.len(), 2, "two files, two batches: {committed:?}");
        assert_eq!(committed[0].record_count, Some(2), "the old file's window");
        assert_eq!(committed[1].record_count, Some(30), "the new file, whole");
        for b in &committed {
            let (
                ProgressMarker::File {
                    inode: si,
                    start_byte,
                    ..
                },
                ProgressMarker::File { inode: ei, .. },
            ) = (&b.progress_start, &b.progress_end)
            else {
                panic!("file markers");
            };
            assert_eq!(si, ei, "one batch describes ONE file");
            assert_eq!(*start_byte, 0);
        }
        assert_ne!(
            committed[0].progress_end, committed[1].progress_end,
            "and the two are different files"
        );
    }

    /// `run` keeps a window buffered across passes until a threshold seals
    /// it. A file read stops at `max_bytes` counting each line's newline and
    /// the batcher counts records without it, so one full read stayed just
    /// under the threshold and the next full read was appended: batches came
    /// out at about twice `max_bytes` (73,417,507 bytes at a 16 MiB setting
    /// were cut into batches of 33,554,257). A read that would take the window
    /// past `max_bytes` now seals it first.
    #[tokio::test]
    async fn run_mode_batches_stay_within_max_bytes_across_passes() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("app.log");
        // 1,000 lines of 9 bytes ("line 0000" is 9 bytes, then the newline
        // makes 10): a read at max_bytes 1000 takes 100 lines, whose records
        // hold 900 bytes, under the threshold on their own.
        let body: String = (0..1000).map(|i| format!("line {i:04}\n")).collect();
        std::fs::write(&input, &body).unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_records = 1_000_000;
        cfg.batching.max_bytes = 1_000;
        cfg.batching.max_batch_age_seconds = 3_600;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();

        for _ in 0..15 {
            engine.run_source(SourceType::File, false).await.unwrap();
        }
        engine.run_source(SourceType::File, true).await.unwrap();

        let committed: Vec<_> = engine
            .store
            .list_batches()
            .await
            .unwrap()
            .into_iter()
            .filter(|b| b.state == BatchState::SourceCommitted)
            .collect();
        let total: i64 = committed.iter().map(|b| b.record_count.unwrap_or(0)).sum();
        assert_eq!(total, 1000, "every line archived once: {committed:?}");
        for b in &committed {
            let records = b.record_count.unwrap_or(0);
            assert!(
                records * 9 <= 1_000,
                "a batch of {records} records holds {} bytes of records, over max_bytes 1000",
                records * 9
            );
        }
        assert!(
            committed.len() >= 10,
            "1,000 lines of 9 bytes at max_bytes 1000 make at least 10 batches, not about 5: \
             {} batches",
            committed.len()
        );
    }

    /// Records every read the wrapped adapter hands out and every marker the
    /// engine commits through it, so a test can hold the commit to exactly
    /// what was read.
    struct RecordingAdapter {
        inner: Box<dyn SourceAdapter>,
        reads: Arc<std::sync::Mutex<Vec<ProgressMarker>>>,
        commits: Arc<std::sync::Mutex<Vec<ProgressMarker>>>,
    }

    #[async_trait::async_trait]
    impl SourceAdapter for RecordingAdapter {
        async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
            self.inner.discover_sources().await
        }
        async fn read_batch_candidates(
            &mut self,
            source: &DiscoveredSource,
            max_records: usize,
            max_bytes: usize,
            max_wait: Duration,
        ) -> Result<Vec<ReadResult>, VtopError> {
            let reads = self
                .inner
                .read_batch_candidates(source, max_records, max_bytes, max_wait)
                .await?;
            self.reads.lock().unwrap().extend(
                reads
                    .iter()
                    .filter(|r| !r.is_empty())
                    .map(|r| r.progress_end.clone()),
            );
            Ok(reads)
        }
        async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.commits.lock().unwrap().push(marker.clone());
            self.inner.commit_progress(marker).await
        }
        async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.inner.replay_from_marker(marker).await
        }
        fn source_type(&self) -> SourceType {
            self.inner.source_type()
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self.inner.as_any_mut()
        }
    }

    /// #622: a batch buffered from three reads holds bytes `0..total`, and
    /// its manifest and batch id must say so. They used to carry the LAST
    /// read's range (`b<l1+l2>-<total>`), so an audit from manifests alone
    /// saw a hole at `0..l1+l2` and could not place the first records. The
    /// ledger row and the adapter commit keep the last read's marker: the
    /// file adapter settles a commit by that read's exact range.
    #[tokio::test]
    async fn a_window_of_several_reads_names_its_whole_range_in_its_manifest_and_batch_id() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("app.log");
        let lines = ["one\n", "two two\n", "three three three\n"];
        std::fs::write(&input, lines[0]).unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        // Nothing seals on its own: only the forced cycle flushes.
        cfg.batching.max_records = 10_000;
        cfg.batching.max_bytes = 104_857_600;
        cfg.batching.max_batch_age_seconds = 3_600;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let reads = Arc::new(std::sync::Mutex::new(Vec::new()));
        let commits = Arc::new(std::sync::Mutex::new(Vec::new()));
        let inner = engine.adapters.remove(&SourceType::File).unwrap();
        engine.adapters.insert(
            SourceType::File,
            Box::new(RecordingAdapter {
                inner,
                reads: reads.clone(),
                commits: commits.clone(),
            }),
        );

        let append = |line: &str| {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&input)
                .unwrap();
            f.write_all(line.as_bytes()).unwrap();
        };
        assert!(engine
            .run_source(SourceType::File, false)
            .await
            .unwrap()
            .is_empty());
        append(lines[1]);
        assert!(engine
            .run_source(SourceType::File, false)
            .await
            .unwrap()
            .is_empty());
        append(lines[2]);
        let done = engine.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(done.len(), 1, "three reads, one window: {done:?}");
        assert!(done[0].committed, "{done:?}");
        assert_eq!(done[0].record_count, 3);

        let total: u64 = lines.iter().map(|l| l.len() as u64).sum();
        let last_read_start = (lines[0].len() + lines[1].len()) as u64;
        let reads = reads.lock().unwrap().clone();
        assert_eq!(reads.len(), 3, "the window was built from three reads");

        let rows = engine.store.list_batches().await.unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        let bytes = engine
            .backend
            .get_object(row.manifest_uri.as_deref().unwrap())
            .await
            .unwrap();
        let parsed = ParsedManifest::from_slice(&bytes).unwrap();
        parsed.verify_self_hash().unwrap();
        let manifest = parsed.fields();
        let ProgressMarker::File {
            start_byte,
            end_byte,
            ..
        } = &manifest.source_progress
        else {
            panic!("a file manifest: {:?}", manifest.source_progress);
        };
        assert_eq!(
            (*start_byte, *end_byte),
            (0, total),
            "the manifest names the bytes its object holds, from the first read's \
             start to the last read's end (the last read alone is {last_read_start}..{total})"
        );
        let token = format!("-b0-{total}-");
        assert!(
            row.batch_id.contains(&token) && manifest.batch_id == row.batch_id,
            "the batch id carries the manifest's range {token}: {}",
            row.batch_id
        );
        assert!(
            row.object_uri.as_deref().unwrap().contains(&token),
            "and so does the object key: {:?}",
            row.object_uri
        );

        // The ledger and the adapter keep the last read's marker, exactly as
        // the adapter issued it: that is what the file adapter settles a
        // commit by.
        let ProgressMarker::File {
            start_byte: ledger_start,
            ..
        } = &row.progress_start
        else {
            panic!("file markers");
        };
        assert_eq!(*ledger_start, 0, "the ledger's start is the first read's");
        assert_eq!(
            row.progress_end, reads[2],
            "the ledger's end is the last read's marker, unchanged"
        );
        assert_eq!(
            *commits.lock().unwrap(),
            vec![reads[2].clone()],
            "the adapter is handed the last read's marker, not the manifest's range"
        );
    }

    /// One read of `src` through `adapter`, which yields exactly one unit.
    async fn read_one(adapter: &mut FileSource, src: &DiscoveredSource) -> ReadResult {
        let mut reads = adapter
            .read_batch_candidates(src, 10_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(reads.len(), 1);
        reads.remove(0)
    }

    /// #622, the other half: the marker a multi-read window commits is the
    /// last read's own, so the file adapter finds that read on record and
    /// settles the commit in process. Were it handed the manifest's range
    /// (first start..last end), no read would match, the commit would be taken
    /// for one recovered after a restart, and the read head - already past the
    /// window, on the next one's bytes - would be pulled back to the window's
    /// end and those bytes read again.
    #[tokio::test]
    async fn the_marker_a_window_commits_is_settled_by_the_file_adapter_in_process() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("app.log");
        let path = input.to_string_lossy().into_owned();
        let append = |line: &str| {
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&input)
                .unwrap();
            f.write_all(line.as_bytes()).unwrap();
        };
        let src = DiscoveredSource {
            source_type: SourceType::File,
            source_name: path.clone(),
            format: vtop_core::types::TelemetryFormat::Raw,
        };
        let mut adapter = FileSource::new(
            vec![path.clone()],
            vtop_core::types::TelemetryFormat::Raw,
            false,
        );
        let mut buf = PendingBuffer::new("t", src.clone(), BatchLimits::default());
        for line in ["a\n", "bb\n", "ccc\n"] {
            append(line);
            buf.append(read_one(&mut adapter, &src).await);
        }
        let window = buf.drain().unwrap();
        let byte_range = |m: &ProgressMarker| match m {
            ProgressMarker::File {
                start_byte,
                end_byte,
                ..
            } => (*start_byte, *end_byte),
            other => panic!("a file marker: {other:?}"),
        };
        assert_eq!(byte_range(&window_marker(&window)), (0, 9));
        assert_eq!(byte_range(&window.progress_end), (5, 9));

        // The next window has started reading before this one commits.
        append("dddd\n");
        let ahead = read_one(&mut adapter, &src).await;
        assert_eq!(byte_range(&ahead.progress_end), (9, 14));

        adapter.commit_progress(&window.progress_end).await.unwrap();

        append("eeeee\n");
        let after = read_one(&mut adapter, &src).await;
        assert_eq!(
            byte_range(&after.progress_end),
            (14, 20),
            "the commit settled in process: the read head stayed past the window \
             and nothing was read twice"
        );
    }

    /// #622 for Kafka: a window of three reads of one partition, each marker
    /// shaped as the Kafka adapter builds it (an end marker carries its own
    /// read's start). The manifest and batch id span the first read's first
    /// offset to the last read's last; the commit marker stays the last
    /// read's.
    #[test]
    fn a_kafka_window_of_several_reads_names_its_first_to_last_offset() {
        let source = DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "t".into(),
            format: vtop_core::types::TelemetryFormat::Raw,
        };
        let mut buf = PendingBuffer::new("default", source, BatchLimits::default());
        let mk = |start: i64, end: i64| ProgressMarker::Kafka {
            topic: "t".into(),
            partition: 3,
            start_offset: start,
            end_offset: end,
            consumer_group: "g".into(),
            topic_id: None,
        };
        for (start, end) in [(100, 149), (150, 199), (200, 249)] {
            buf.append(ReadResult {
                records: vec![b"r".to_vec()],
                progress_start: mk(start, start),
                progress_end: mk(start, end),
                first_timestamp: None,
                last_timestamp: None,
                verbatim: false,
            });
        }
        let drained = buf.drain().unwrap();
        let window = window_marker(&drained);
        assert_eq!(
            window,
            mk(100, 249),
            "first read's start to last read's end"
        );
        assert_eq!(
            drained.progress_end,
            mk(200, 249),
            "the commit marker is the last read's, unchanged"
        );
        let id = vtop_core::batch::build_batch_id("t", &window);
        assert!(id.contains("-p3-100-249-"), "{id}");
    }

    /// #558: the engine restarts after the file was rotated while it was down.
    /// The ledger remembers the OLD file's high-water mark; the cursor must be
    /// seeded with the inode that mark belongs to, so the new file is read from
    /// its first byte rather than from the old file's offset.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_rotated_while_the_engine_was_down_is_read_from_its_first_byte() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("app.log");
        std::fs::write(&input, "old 1\nold 2\n").unwrap(); // 12 bytes
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let config = |work: &str| {
            let mut cfg = file_config(
                dir.path().join(work).to_str().unwrap(),
                &url,
                vec![input.to_string_lossy().into_owned()],
                "mock",
            );
            cfg.batching.max_batch_age_seconds = 3_600;
            cfg
        };

        {
            let mut first = Engine::new(config("work-1"), StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            let done = first.process_once(SourceType::File).await.unwrap();
            assert!(done[0].committed);
        } // the engine stops

        std::fs::rename(&input, dir.path().join("app.log.1")).unwrap();
        let fresh: String = (0..40).map(|i| format!("new {i}\n")).collect();
        assert!(fresh.len() > 12, "longer than the old high-water mark");
        std::fs::write(&input, &fresh).unwrap();

        let mut second = Engine::new(config("work-2"), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        second.recover().await.unwrap();
        let done = second.process_once(SourceType::File).await.unwrap();
        assert!(done[0].committed);
        assert_eq!(
            done[0].record_count, 40,
            "all 40 lines of the new file; the old mark (byte 12) must not skip its start"
        );
    }

    #[test]
    fn a_buffer_continues_only_a_read_that_starts_where_it_ended_in_the_same_file() {
        let file = |inode: Option<u64>, start: u64, end: u64| ProgressMarker::File {
            path: "/a".into(),
            inode,
            start_byte: start,
            end_byte: end,
            file_size: 0,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
        };
        let limits = BatchLimits::default();
        let src = DiscoveredSource {
            source_type: SourceType::File,
            source_name: "/a".into(),
            format: vtop_core::types::TelemetryFormat::Raw,
        };
        let mut buf = PendingBuffer::new("t", src, limits);
        assert!(
            buf.continues(&file(Some(1), 0, 5)),
            "an empty buffer takes anything"
        );
        buf.append(ReadResult {
            records: vec![b"x".to_vec()],
            progress_start: file(Some(1), 0, 0),
            progress_end: file(Some(1), 0, 10),
            first_timestamp: None,
            last_timestamp: None,
            verbatim: false,
        });
        assert!(
            buf.continues(&file(Some(1), 10, 10)),
            "picks up at byte 10, same inode"
        );
        assert!(
            buf.continues(&file(None, 10, 10)),
            "an unknown inode proves nothing"
        );
        assert!(
            !buf.continues(&file(Some(1), 0, 0)),
            "restarted at 0: truncation"
        );
        assert!(
            !buf.continues(&file(Some(1), 4, 4)),
            "a gap or overlap is not a continuation"
        );
        assert!(
            !buf.continues(&file(Some(2), 10, 10)),
            "another file took the path"
        );
    }

    /// A topic id that changes between two reads of one partition (the topic
    /// was deleted and created again while the adapter held the old id) seals
    /// the buffered window: one window of both incarnations would hold offsets
    /// 0 to 9 while its marker could claim only the last read's 5 to 9. An id
    /// unknown on either side proves no change.
    #[test]
    fn a_kafka_window_is_not_continued_across_a_change_of_topic_id() {
        let kafka = |id: Option<&str>, start: i64, end: i64| ProgressMarker::Kafka {
            topic: "t".into(),
            partition: 0,
            start_offset: start,
            end_offset: end,
            consumer_group: "g".into(),
            topic_id: id.map(str::to_owned),
        };
        let src = DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "t".into(),
            format: vtop_core::types::TelemetryFormat::Raw,
        };
        let mut buf = PendingBuffer::new("t", src, BatchLimits::default());
        buf.append(ReadResult {
            records: vec![b"x".to_vec()],
            progress_start: kafka(Some("old"), 0, 0),
            progress_end: kafka(Some("old"), 0, 4),
            first_timestamp: None,
            last_timestamp: None,
            verbatim: false,
        });
        assert!(buf.continues(&kafka(Some("old"), 5, 5)));
        assert!(
            buf.continues(&kafka(None, 5, 5)),
            "an unknown id proves no change"
        );
        assert!(
            !buf.continues(&kafka(Some("new"), 5, 5)),
            "another incarnation of the topic"
        );
        assert!(
            !buf.continues(&kafka(None, 0, 0)),
            "within one log a later read starts higher"
        );
    }

    /// The brokers name another id for the topic and then the first one again
    /// while a window of it is still buffered. The topic is read from its
    /// beginning once more, under the id the window has. Joined, the window
    /// would claim the range 100 to 9.
    #[test]
    fn a_kafka_window_is_not_continued_by_a_read_from_below_it() {
        for id in [Some("a"), None] {
            let read = |start: i64, end: i64| {
                let marker = |start_offset, end_offset| ProgressMarker::Kafka {
                    topic: "t".into(),
                    partition: 0,
                    start_offset,
                    end_offset,
                    consumer_group: "g".into(),
                    topic_id: id.map(str::to_owned),
                };
                ReadResult {
                    records: vec![b"x".to_vec(); (end - start + 1) as usize],
                    progress_start: marker(start, start),
                    progress_end: marker(start, end),
                    first_timestamp: None,
                    last_timestamp: None,
                    verbatim: false,
                }
            };
            let src = DiscoveredSource {
                source_type: SourceType::Kafka,
                source_name: "t".into(),
                format: vtop_core::types::TelemetryFormat::Raw,
            };
            let mut buf = PendingBuffer::new("t", src, BatchLimits::default());
            buf.append(read(100, 109));
            assert!(
                buf.continues(&read(110, 119).progress_start),
                "{id:?}: the next read of the log"
            );
            assert!(
                buf.continues(&read(130, 139).progress_start),
                "{id:?}: compaction leaves gaps"
            );
            assert!(
                !buf.continues(&read(0, 9).progress_start),
                "{id:?}: the topic read from its beginning again"
            );
            assert!(
                !buf.continues(&read(109, 119).progress_start),
                "{id:?}: a record the window already holds"
            );
        }
    }

    /// A stop request fed by the test instead of the process's signals, so
    /// shutdown can be asked for at an exact point in a cycle. Like the OS
    /// streams, a request sent while the engine is busy waits in the channel
    /// for the next `next_request`.
    struct ChannelShutdown(tokio::sync::mpsc::UnboundedReceiver<&'static str>);

    #[async_trait::async_trait]
    impl ShutdownRequests for ChannelShutdown {
        async fn next_request(&mut self) -> &'static str {
            match self.0.recv().await {
                Some(cause) => cause,
                // The test dropped its sender: park, as the contract requires.
                None => std::future::pending().await,
            }
        }

        fn pending_request(&mut self) -> Option<&'static str> {
            // Empty and disconnected both read as "nothing asked": a dropped
            // sender is not a stop.
            self.0.try_recv().ok()
        }
    }

    /// Wraps the engine's real adapter and holds every cycle at its start
    /// (`discover_sources`) until the test hands out a permit, announcing
    /// each arrival first. A cycle — the normal loop's or the shutdown
    /// flush's — is therefore "mid-flight" for exactly as long as the test
    /// says, and the count of arrivals says how many cycles ran.
    struct GatedAdapter {
        inner: Box<dyn SourceAdapter>,
        arrived: tokio::sync::mpsc::UnboundedSender<()>,
        permits: Arc<tokio::sync::Semaphore>,
    }

    #[async_trait::async_trait]
    impl SourceAdapter for GatedAdapter {
        async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
            let _ = self.arrived.send(());
            self.permits
                .acquire()
                .await
                .expect("the gate is never closed")
                .forget();
            self.inner.discover_sources().await
        }
        async fn read_batch_candidates(
            &mut self,
            source: &DiscoveredSource,
            max_records: usize,
            max_bytes: usize,
            max_wait: Duration,
        ) -> Result<Vec<ReadResult>, VtopError> {
            self.inner
                .read_batch_candidates(source, max_records, max_bytes, max_wait)
                .await
        }
        async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.inner.commit_progress(marker).await
        }
        async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.inner.replay_from_marker(marker).await
        }
        fn source_type(&self) -> SourceType {
            self.inner.source_type()
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            // Recovery downcasts to the concrete adapter to seed cursors.
            self.inner.as_any_mut()
        }
    }

    /// Lets the first pass go by, over a file that is still empty, holds the
    /// next one at its start, and gives it `line` to read. The line was not
    /// waiting when the engine started, so that pass buffers it (#736) and
    /// only the shutdown flush can seal it.
    async fn hold_the_pass_that_buffers(
        line: &str,
        dir: &std::path::Path,
        arrivals: &mut tokio::sync::mpsc::UnboundedReceiver<()>,
        permits: &tokio::sync::Semaphore,
    ) {
        arrivals.recv().await.expect("the first pass starts");
        permits.add_permits(1);
        arrivals.recv().await.expect("the next pass starts");
        append_line(&dir.join("in.log"), line);
    }

    /// An engine over one file holding `lines`, with thresholds no test here
    /// trips (so data is only ever sealed by the shutdown flush, or by the
    /// first pass when it was there at the start), its file adapter behind a
    /// [`GatedAdapter`], and a mock backend.
    async fn gated_engine(
        dir: &std::path::Path,
        lines: &[&str],
        idle_poll_interval_ms: u64,
    ) -> (
        Engine,
        tokio::sync::mpsc::UnboundedReceiver<()>,
        Arc<tokio::sync::Semaphore>,
    ) {
        let input = dir.join("in.log");
        let mut body = String::new();
        for line in lines {
            body.push_str(line);
            body.push('\n');
        }
        std::fs::write(&input, body).unwrap();
        let mut cfg = file_config(
            dir.join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.max_records = 10_000;
        cfg.batching.max_bytes = 104_857_600;
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.batching.idle_poll_interval_ms = idle_poll_interval_ms;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = Arc::new(vtop_upload::MockBackend::new());
        let inner = engine.adapters.remove(&SourceType::File).unwrap();
        let (arrived, arrivals) = tokio::sync::mpsc::unbounded_channel();
        let permits = Arc::new(tokio::sync::Semaphore::new(0));
        engine.adapters.insert(
            SourceType::File,
            Box::new(GatedAdapter {
                inner,
                arrived,
                permits: permits.clone(),
            }),
        );
        (engine, arrivals, permits)
    }

    /// One empty pass right after a productive one is not idleness (a Kafka
    /// pass that filled its budget can come back empty while the fetch
    /// restarts): the loop reads once more before sleeping the idle
    /// interval. Before, that pass slept the full interval, which a backlog
    /// paid on every such pass.
    #[tokio::test]
    async fn one_empty_pass_after_a_productive_one_does_not_sleep_the_idle_interval() {
        let dir = tempfile::tempdir().unwrap();
        // An idle interval the timeout below cannot cover.
        let (mut engine, mut arrivals, permits) =
            gated_engine(dir.path(), &["read by the first pass"], 60_000).await;
        let (stop, requests) = tokio::sync::mpsc::unbounded_channel();
        let driver = async {
            arrivals.recv().await.expect("the first pass starts");
            permits.add_permits(1); // reads the line
            arrivals
                .recv()
                .await
                .expect("a productive pass is followed at once");
            permits.add_permits(1); // reads nothing
            arrivals
                .recv()
                .await
                .expect("an empty pass after a productive one is followed at once");
            stop.send("test-stop").unwrap();
            permits.add_permits(1);
            arrivals.recv().await.expect("the shutdown flush");
            permits.add_permits(1);
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::join!(engine.run_until(ChannelShutdown(requests)), driver)
        })
        .await
        .expect("the pass after the first empty one waited the 60 s idle interval");
        assert!(result.is_ok(), "{result:?}");
    }

    /// REGRESSION (#526): `run` used to create a fresh `ctrl_c()` listener on
    /// every loop turn, so a SIGINT that arrived while a cycle was busy had
    /// no listener, was swallowed by tokio's handler, and the loaded engine
    /// kept running indefinitely. Here the stop is requested while a
    /// productive cycle is held open; the engine must finish that cycle, run
    /// the shutdown flush as the very next thing, and return `Ok`.
    #[tokio::test]
    async fn a_stop_requested_mid_cycle_is_honoured_after_that_cycle_with_the_flush() {
        let dir = tempfile::tempdir().unwrap();
        // If the stop were missed, only another cycle could follow. It would
        // take the flush's permit, the one after it would find none, and the
        // timeout would fire.
        let (mut engine, mut arrivals, permits) = gated_engine(dir.path(), &[], 20).await;
        let (stop, requests) = tokio::sync::mpsc::unbounded_channel();

        let driver = async {
            hold_the_pass_that_buffers(
                "buffered, never sealed by a threshold",
                dir.path(),
                &mut arrivals,
                &permits,
            )
            .await;
            // The cycle is mid-flight: this is the moment the old loop had
            // no listener for.
            stop.send("test-stop").unwrap();
            permits.add_permits(1);
            arrivals
                .recv()
                .await
                .expect("the shutdown flush starts its own pass");
            permits.add_permits(1);
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::join!(engine.run_until(ChannelShutdown(requests)), driver)
        })
        .await
        .expect(
            "a stop requested mid-cycle must end the run after that cycle; a lost \
             request leaves `vtopctl run` running until SIGKILL (#526)",
        );

        assert!(
            result.is_ok(),
            "an orderly stop is a successful exit, not an error: {result:?}"
        );
        assert!(
            permits.available_permits() == 0 && arrivals.try_recv().is_err(),
            "after the first, exactly two passes must run — the held cycle and the flush; another \
             normal cycle in between means the stop was not observed at the next \
             select, the window a busy engine kept missing (#526)"
        );
        let batches = engine.store.list_batches().await.unwrap();
        assert_eq!(
            batches.len(),
            1,
            "the shutdown flush must seal the buffered record into one batch; \
             none means the stop skipped the flush and left the data for the \
             next start to re-read"
        );
        assert_eq!(batches[0].state, BatchState::SourceCommitted);
        assert_eq!(batches[0].record_count, Some(1));
    }

    #[test]
    fn the_failure_streak_ends_with_a_commit_and_outlives_a_retry_under_way() {
        // (streak, failed, committed, outstanding) -> next
        for (streak, failed, committed, outstanding, want) in [
            (0, true, false, true, 1),
            (3, true, false, true, 4),
            (3, true, false, false, 4),
            (u32::MAX, true, false, true, u32::MAX),
            (3, true, true, true, 1), // one stream fails, another commits
            (0, true, true, true, 1),
            (3, false, true, true, 0),
            (3, false, true, false, 0),
            (3, false, false, true, 3),  // being read or sent again
            (3, false, false, false, 0), // nothing left to retry
        ] {
            assert_eq!(
                next_failure_streak(streak, failed, committed, outstanding),
                want,
                "streak {streak}, failed {failed}, committed {committed}, outstanding \
                 {outstanding}"
            );
        }
    }

    /// Wraps the file adapter to shape what follows a hand-back.
    struct ShapedReplay {
        inner: Box<dyn SourceAdapter>,
        /// Read one record at a time, so a window takes several passes.
        one_record: bool,
        /// Read passes after each rewind that come back empty, as a Kafka
        /// pass does while the fetch restarts after a seek.
        empty_after_rewind: usize,
        empty_left: usize,
        /// The one file those passes find empty; every file when `None`.
        empty_only: Option<std::path::PathBuf>,
        /// A file that gains a line with each rewind.
        grows: Option<std::path::PathBuf>,
        /// Refuse the first source commit of each range of this file.
        first_commit_fails: Option<std::path::PathBuf>,
        refused_commits: std::collections::HashSet<String>,
        /// Rewinds to grant before refusing every later one.
        grants: usize,
        refused: bool,
        /// Passes begun since the first refusal.
        passes_since_refusal: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl ShapedReplay {
        /// Put a wrapper that changes nothing around `engine`'s file adapter,
        /// after `shape` has set what it should change.
        fn install(engine: &mut Engine, shape: impl FnOnce(&mut Self)) {
            let mut shaped = Self {
                inner: engine.adapters.remove(&SourceType::File).unwrap(),
                one_record: false,
                empty_after_rewind: 0,
                empty_left: 0,
                empty_only: None,
                grows: None,
                first_commit_fails: None,
                refused_commits: Default::default(),
                grants: usize::MAX,
                refused: false,
                passes_since_refusal: Arc::default(),
            };
            shape(&mut shaped);
            engine.adapters.insert(SourceType::File, Box::new(shaped));
        }
    }

    #[async_trait::async_trait]
    impl SourceAdapter for ShapedReplay {
        async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
            if self.refused {
                self.passes_since_refusal.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.discover_sources().await
        }
        async fn read_batch_candidates(
            &mut self,
            source: &DiscoveredSource,
            max_records: usize,
            max_bytes: usize,
            max_wait: Duration,
        ) -> Result<Vec<ReadResult>, VtopError> {
            let only = self.empty_only.as_deref();
            if self.empty_left > 0
                && only.is_none_or(|path| path == std::path::Path::new(&source.source_name))
            {
                self.empty_left -= 1;
                return Ok(Vec::new());
            }
            let max_records = if self.one_record { 1 } else { max_records };
            self.inner
                .read_batch_candidates(source, max_records, max_bytes, max_wait)
                .await
        }
        async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            if let Some(path) = &self.first_commit_fails {
                let of_the_file = unit_key(marker).contains(&*path.to_string_lossy());
                if of_the_file && self.refused_commits.insert(format!("{marker:?}")) {
                    return Err(VtopError::Source("test: commit refused".to_owned()));
                }
            }
            self.inner.commit_progress(marker).await
        }
        async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            if self.grants == 0 {
                self.refused = true;
                return Err(VtopError::Source("test: rewind refused".to_owned()));
            }
            self.grants -= 1;
            self.empty_left = self.empty_after_rewind;
            if let Some(path) = &self.grows {
                let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
                file.write_all(b"one more\n").unwrap();
            }
            self.inner.replay_from_marker(marker).await
        }
        fn committed_through(&self, marker: &ProgressMarker) -> Option<i128> {
            self.inner.committed_through(marker)
        }
        fn source_type(&self) -> SourceType {
            self.inner.source_type()
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self.inner.as_any_mut()
        }
    }

    /// An engine over `files` (name, content) whose store fails the read-back
    /// of every object with `failing` in its key, `times` times.
    async fn engine_on_a_failing_store(
        dir: &std::path::Path,
        files: &[(&str, &str)],
        max_records: usize,
        (failing, times): (&str, usize),
    ) -> (Engine, Arc<GatedObjects>) {
        let mut paths = Vec::new();
        for (name, content) in files {
            let path = dir.join(name);
            std::fs::write(&path, content).unwrap();
            paths.push(path.to_string_lossy().into_owned());
        }
        let mut cfg = file_config(
            dir.join("work").to_str().unwrap(),
            &format!("sqlite://{}", dir.join("state.db").display()),
            paths,
            "mock",
        );
        cfg.batching.max_records = max_records;
        cfg.batching.idle_poll_interval_ms = 20;
        let backend = GatedObjects::new();
        backend.fail_reads(failing, times);
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = backend.clone();
        (engine, backend)
    }

    /// The run loop until `done` says so of the ledger's rows, then a stop.
    async fn run_loop_until(engine: &mut Engine, done: impl Fn(&[BatchRecord]) -> bool) {
        let store = Arc::clone(&engine.store);
        let (stop, requests) = tokio::sync::mpsc::unbounded_channel();
        let driver = async {
            while !done(&store.list_batches().await.unwrap()) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            stop.send("test-stop").unwrap();
        };
        // The final flush of a store that still fails is an error.
        let (_, ()) = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(engine.run_until(ChannelShutdown(requests)), driver)
        })
        .await
        .expect("the engine keeps retrying");
    }

    /// The backoff grows while a store keeps failing its verification, though
    /// the failure of a batch is seen in a later cycle than the one that sent
    /// it (#892), and starts over once a batch commits. Before, the cycle in
    /// between reset it: the disaster-recovery drills counted about 140
    /// attempts in a 20-second fault, 0.3 s apart to the end.
    #[tokio::test]
    async fn the_backoff_grows_while_the_store_fails_and_starts_over_after_a_commit() {
        let files = [("in.log", "line 1\n")];
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, _) =
            engine_on_a_failing_store(dir.path(), &files, 1, ("", usize::MAX)).await;
        // The fifth attempt has begun, so four have failed.
        run_loop_until(&mut engine, |rows| rows.len() >= 5).await;
        assert!(
            engine.failure_streak >= 4,
            "four attempts in a row failed and the streak is {}: a cycle that only sent the \
             batch again ended it, so the backoff never grows",
            engine.failure_streak
        );

        let dir = tempfile::tempdir().unwrap();
        let (mut engine, _) = engine_on_a_failing_store(dir.path(), &files, 1, ("", 3)).await;
        run_loop_until(&mut engine, |rows| {
            rows.iter().any(|r| r.state == BatchState::SourceCommitted)
        })
        .await;
        assert_eq!(engine.failure_streak, 0, "a commit ends the streak");
    }

    /// Reading a failed range again can take several passes, and the first
    /// can come back empty (a Kafka fetch restarting after the seek). None of
    /// them is a recovery, though nothing is in flight during them.
    #[tokio::test]
    async fn the_backoff_grows_though_the_reread_takes_more_than_one_pass() {
        let mut reset = Vec::new();
        for (case, one_record, empty_after_rewind) in [
            ("the window is read over two passes", true, 0),
            ("the pass after the rewind is empty", false, 1),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let files = [("in.log", "line 1\nline 2\n")];
            let (mut engine, _) =
                engine_on_a_failing_store(dir.path(), &files, 2, ("", usize::MAX)).await;
            ShapedReplay::install(&mut engine, |shaped| {
                shaped.one_record = one_record;
                shaped.empty_after_rewind = empty_after_rewind;
            });
            run_loop_until(&mut engine, |rows| rows.len() >= 5).await;
            if engine.failure_streak < 4 {
                reset.push((case, engine.failure_streak));
            }
        }
        assert!(
            reset.is_empty(),
            "four attempts in a row failed, and a pass of the re-read ended the streak: {reset:?}"
        );
    }

    /// Rounds a healthy file runs beside one that fails every time, with one
    /// new line in it each round.
    const ROUNDS: usize = 8;

    /// The failure streak after [`ROUNDS`] commits of the healthy file, whose
    /// path `shape` is given.
    async fn streak_beside_a_failing_stream(
        shape: impl FnOnce(&mut ShapedReplay, std::path::PathBuf),
    ) -> u32 {
        let dir = tempfile::tempdir().unwrap();
        let files = [("failing.log", "line 1\n"), ("healthy.log", "line 1\n")];
        let (mut engine, backend) =
            engine_on_a_failing_store(dir.path(), &files, 1, ("failing.log", usize::MAX)).await;
        // The healthy batch has verified by the time the other one fails.
        *backend.bad_read_delay.lock().unwrap() = Duration::from_millis(50);
        let healthy = dir.path().join("healthy.log");
        ShapedReplay::install(&mut engine, |shaped| {
            shaped.grows = Some(healthy.clone());
            shape(shaped, healthy);
        });
        run_loop_until(&mut engine, |rows| {
            let committed = |r: &&BatchRecord| r.state == BatchState::SourceCommitted;
            rows.iter().filter(committed).count() >= ROUNDS
        })
        .await;
        engine.failure_streak
    }

    /// The wait after a failure stops the whole loop. A stream that keeps
    /// failing must not space out the rounds of one that commits beside it.
    ///
    /// The healthy batch commits in the cycle that sees the other one fail:
    /// it is read one pass later, so it is always sealed behind it, and
    /// commits are applied from the front of the queue.
    #[tokio::test]
    async fn a_failing_stream_does_not_slow_a_healthy_one_down_to_the_backoff_cap() {
        let streak = streak_beside_a_failing_stream(|shaped, healthy| {
            shaped.empty_only = Some(healthy);
            shaped.empty_after_rewind = 1;
            shaped.empty_left = 1;
        })
        .await;
        // One, or a little more where a slow machine let a round's failure
        // and its commit fall into different cycles.
        assert!(
            streak <= 3,
            "the healthy stream committed in each of {ROUNDS} rounds and the streak is {streak}: \
             the wait doubles every round, up to a minute"
        );
    }

    /// The same for a healthy stream whose source refuses each commit once: a
    /// later pass commits its VERIFIED row (#624), and that commit counts.
    /// It did not (review of #1108), so beside a failing stream the streak
    /// grew though every round committed.
    #[tokio::test]
    async fn a_commit_that_lands_on_a_later_pass_ends_the_streak() {
        let streak = streak_beside_a_failing_stream(|shaped, healthy| {
            shaped.first_commit_fails = Some(healthy);
        })
        .await;
        assert!(
            streak <= 3,
            "the healthy stream committed on the retry in each of {ROUNDS} rounds and the streak \
             is {streak}: the wait doubles every round, up to a minute"
        );
    }

    /// An outage can end without a commit: here the rewind is refused, so the
    /// failed range is never read again. With nothing left to retry the
    /// streak ends, and the next failure, whenever it comes, waits as a first
    /// one does.
    #[tokio::test]
    async fn a_streak_ends_when_nothing_is_left_to_retry() {
        let dir = tempfile::tempdir().unwrap();
        let files = [("in.log", "line 1\n")];
        let (mut engine, _) =
            engine_on_a_failing_store(dir.path(), &files, 1, ("", usize::MAX)).await;
        let passes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        ShapedReplay::install(&mut engine, |shaped| {
            shaped.grants = 3;
            shaped.passes_since_refusal = Arc::clone(&passes);
        });
        // The second pass after the refusal follows a complete one that had
        // nothing to read.
        run_loop_until(&mut engine, |_| passes.load(Ordering::SeqCst) >= 2).await;
        assert_eq!(engine.failure_streak, 0, "nothing is left to retry");
    }

    /// An idle engine is asleep in the backoff between cycles; a stop must
    /// interrupt that sleep rather than wait out the idle interval.
    #[tokio::test]
    async fn an_idle_engine_stops_promptly_without_waiting_out_its_backoff() {
        let dir = tempfile::tempdir().unwrap();
        // Ten minutes of backoff: only an interrupted sleep ends this test
        // inside its timeout.
        let (mut engine, mut arrivals, permits) = gated_engine(dir.path(), &[], 600_000).await;
        let (stop, requests) = tokio::sync::mpsc::unbounded_channel();

        let driver = async {
            arrivals.recv().await.expect("the first cycle starts");
            permits.add_permits(1);
            // Let the empty cycle finish and the engine settle into its
            // backoff before asking it to stop.
            tokio::time::sleep(Duration::from_millis(200)).await;
            stop.send("test-stop").unwrap();
            arrivals.recv().await.expect("the shutdown flush starts");
            permits.add_permits(1);
        };
        let started = Instant::now();
        let (result, ()) = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::join!(engine.run_until(ChannelShutdown(requests)), driver)
        })
        .await
        .expect(
            "an idle engine must stop when asked, not after its idle interval; a \
             stop that waits out the backoff turns every orderly stop into a \
             grace-period SIGKILL",
        );

        assert!(
            result.is_ok(),
            "an orderly idle stop exits cleanly: {result:?}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the stop must interrupt the ten-minute backoff, not wait it out"
        );
        assert!(
            engine.store.list_batches().await.unwrap().is_empty(),
            "an idle engine has nothing to flush"
        );
    }

    /// A second stop while the shutdown flush is running abandons the flush
    /// and reports an error (#526): it is how an operator ends a flush that is
    /// itself stuck without reaching for SIGKILL. Abandoning must commit
    /// nothing — the held data stays for the next start to re-read.
    #[tokio::test]
    async fn a_second_stop_during_the_shutdown_flush_abandons_it_with_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, mut arrivals, permits) = gated_engine(dir.path(), &[], 20).await;
        let (stop, requests) = tokio::sync::mpsc::unbounded_channel();

        let driver = async {
            hold_the_pass_that_buffers(
                "held when the flush is abandoned",
                dir.path(),
                &mut arrivals,
                &permits,
            )
            .await;
            stop.send("first-stop").unwrap();
            permits.add_permits(1);
            // The flush is now held at its start, as a flush stuck on an
            // unreachable store would be. No permit is ever granted for it.
            arrivals.recv().await.expect("the shutdown flush starts");
            stop.send("second-stop").unwrap();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::join!(engine.run_until(ChannelShutdown(requests)), driver)
        })
        .await
        .expect(
            "a second stop must end a stuck shutdown flush promptly; otherwise the \
             only way out of a hung flush is SIGKILL",
        );

        let error = result.expect_err(
            "an abandoned flush is not an orderly stop: exiting 0 would tell a \
             supervisor the data was flushed when it was not",
        );
        assert!(
            error.to_string().contains("second-stop"),
            "the error must name the request that abandoned the flush, got: {error}"
        );
        assert!(
            engine.store.list_batches().await.unwrap().is_empty(),
            "the abandoned flush must not have sealed or committed anything"
        );
    }

    /// REGRESSION (#532 review): SIGINT and SIGTERM are separate streams, so
    /// both landing while a pass is busy leaves TWO requests pending. The
    /// first ended the loop and the second then resolved the flush's
    /// abandon branch at once: the engine exited 1 without flushing, though
    /// nothing was sent after the shutdown began. Requests queued before the
    /// stop is observed belong to that stop and must be drained.
    #[tokio::test]
    async fn stops_queued_before_the_first_is_observed_do_not_abandon_the_flush() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, mut arrivals, permits) = gated_engine(dir.path(), &[], 20).await;
        let (stop, requests) = tokio::sync::mpsc::unbounded_channel();

        // Grant every pass; the run's own return ends the race, so an
        // abandoned flush surfaces as the `Err` asserted below, not a hang.
        let driver = async {
            hold_the_pass_that_buffers(
                "flushed despite two queued stops",
                dir.path(),
                &mut arrivals,
                &permits,
            )
            .await;
            // Both kinds arrive while the pass is held open, as a Ctrl-C
            // followed by a supervisor's SIGTERM would.
            stop.send("SIGINT").unwrap();
            stop.send("SIGTERM").unwrap();
            permits.add_permits(1);
            while arrivals.recv().await.is_some() {
                permits.add_permits(1);
            }
            std::future::pending::<()>().await
        };
        let result = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::select! {
                result = engine.run_until(ChannelShutdown(requests)) => result,
                () = driver => unreachable!("the driver never finishes"),
            }
        })
        .await
        .expect("two queued stops must end the run");

        assert!(
            result.is_ok(),
            "a stop request queued BEFORE the shutdown began is not a second signal; \
             reading it as one abandons the flush and exits 1 for an orderly stop: \
             {result:?}"
        );
        let batches = engine.store.list_batches().await.unwrap();
        assert_eq!(
            batches.len(),
            1,
            "the flush must have run to completion and sealed the buffered record"
        );
        assert_eq!(batches[0].state, BatchState::SourceCommitted);
    }

    /// REGRESSION (#532 review): the loop only looked for a stop after a full
    /// cycle, so a signal that arrived during `recover()` — kept pending by
    /// the persistent stream — still bought one normal processing pass over
    /// every adapter first. A stop pending when the loop starts must go
    /// straight to the shutdown flush.
    #[tokio::test]
    async fn a_stop_pending_when_the_run_starts_goes_straight_to_the_flush() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, mut arrivals, permits) =
            gated_engine(dir.path(), &["sealed only by the flush"], 60_000).await;
        let (stop, requests) = tokio::sync::mpsc::unbounded_channel();
        // Sent before `run_until` is even called: from the loop's point of
        // view it arrived during recovery.
        stop.send("during-recovery").unwrap();

        // Grant every pass that arrives and count them; this never finishes,
        // so the run's own return ends the race.
        let passes = std::sync::atomic::AtomicUsize::new(0);
        let driver = async {
            while arrivals.recv().await.is_some() {
                passes.fetch_add(1, Ordering::SeqCst);
                permits.add_permits(1);
            }
            std::future::pending::<()>().await
        };
        let result = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::select! {
                result = engine.run_until(ChannelShutdown(requests)) => result,
                () = driver => unreachable!("the driver never finishes"),
            }
        })
        .await
        .expect("a stop pending at start must end the run");

        assert!(result.is_ok(), "an orderly stop exits cleanly: {result:?}");
        assert_eq!(
            passes.load(Ordering::SeqCst),
            1,
            "only the shutdown flush may run; a second pass means a normal cycle \
             ran first, delaying a stop sent during recovery by a whole cycle over \
             every adapter"
        );
        assert_eq!(
            engine.store.list_batches().await.unwrap().len(),
            1,
            "the one pass must have been the flush, sealing the buffered record"
        );
    }

    /// Run `engine` with a stop already pending, granting every pass, and
    /// return what `run_until` returned. Only the shutdown flush runs.
    async fn run_straight_to_the_flush(
        engine: &mut Engine,
        mut arrivals: tokio::sync::mpsc::UnboundedReceiver<()>,
        permits: Arc<tokio::sync::Semaphore>,
    ) -> Result<(), VtopError> {
        let (stop, requests) = tokio::sync::mpsc::unbounded_channel();
        stop.send("test-stop").unwrap();
        let driver = async {
            while arrivals.recv().await.is_some() {
                permits.add_permits(1);
            }
            std::future::pending::<()>().await
        };
        tokio::time::timeout(Duration::from_secs(20), async {
            tokio::select! {
                result = engine.run_until(ChannelShutdown(requests)) => result,
                () = driver => unreachable!("the driver never finishes"),
            }
        })
        .await
        .expect("a stop pending at start must end the run")
    }

    /// REGRESSION (#532 review): a batch the shutdown flush could not archive
    /// (here verification fails, as it would against a store that keeps
    /// refusing it) ends FAILED and `run_source` returns `Ok` with that
    /// outcome. The flush ignored outcomes, so it logged `shutdown flush
    /// complete` and `run` exited 0 with the buffered data unarchived: a
    /// supervisor read an incomplete shutdown as a clean one.
    #[tokio::test]
    async fn a_batch_that_fails_in_the_shutdown_flush_is_not_a_clean_stop() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, arrivals, permits) =
            gated_engine(dir.path(), &["refused by the store at shutdown"], 60_000).await;
        engine.backend = Arc::new(vtop_upload::MockBackend::failing());

        let result = run_straight_to_the_flush(&mut engine, arrivals, permits).await;

        let error = result.expect_err(
            "a flush that left a batch FAILED did not flush the buffered data; \
             exiting 0 tells a supervisor it did",
        );
        assert!(
            error.to_string().contains("shutdown flush incomplete"),
            "the error must say the flush did not complete, got: {error}"
        );
        let batches = engine.store.list_batches().await.unwrap();
        assert_eq!(batches.len(), 1, "the flush sealed the buffered record");
        // FAILED, then REPLAY_REQUIRED (#627): marked for replay, not committed.
        assert_eq!(
            batches[0].state,
            BatchState::ReplayRequired,
            "the batch never verified, so its source progress must not commit"
        );
    }

    /// Delegates to the real adapter except that discovery always fails, so
    /// `run_source` itself returns `Err`.
    struct DiscoveryFails(Box<dyn SourceAdapter>);

    #[async_trait::async_trait]
    impl SourceAdapter for DiscoveryFails {
        async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
            Err(VtopError::Source("test: discovery unavailable".into()))
        }
        async fn read_batch_candidates(
            &mut self,
            source: &DiscoveredSource,
            max_records: usize,
            max_bytes: usize,
            max_wait: Duration,
        ) -> Result<Vec<ReadResult>, VtopError> {
            self.0
                .read_batch_candidates(source, max_records, max_bytes, max_wait)
                .await
        }
        async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.0.commit_progress(marker).await
        }
        async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.0.replay_from_marker(marker).await
        }
        fn source_type(&self) -> SourceType {
            self.0.source_type()
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self.0.as_any_mut()
        }
    }

    /// REGRESSION (#532 review): a source type whose flush pass returned
    /// `Err` was only logged, and the flush still reported complete and
    /// exited 0. The error must be returned, naming its cause.
    #[tokio::test]
    async fn a_source_pass_that_errors_in_the_shutdown_flush_is_not_a_clean_stop() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, arrivals, permits) =
            gated_engine(dir.path(), &["never read at shutdown"], 60_000).await;
        // Discovery fails before the gate, so no pass ever arrives: the
        // driver only needs to exist.
        let inner = engine.adapters.remove(&SourceType::File).unwrap();
        engine
            .adapters
            .insert(SourceType::File, Box::new(DiscoveryFails(inner)));

        let result = run_straight_to_the_flush(&mut engine, arrivals, permits).await;

        let error = result.expect_err(
            "a source pass that failed during the flush flushed nothing; exiting 0 \
             tells a supervisor it did",
        );
        let text = error.to_string();
        assert!(
            text.contains("shutdown flush incomplete") && text.contains("discovery unavailable"),
            "the error must say the flush did not complete and why, got: {text}"
        );
    }

    /// Delegates to the real adapter except that every read fails once
    /// `failing` is set, so a pass reads nothing but still flushes what is
    /// already buffered.
    struct ReadsFail {
        inner: Box<dyn SourceAdapter>,
        failing: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait::async_trait]
    impl SourceAdapter for ReadsFail {
        async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
            self.inner.discover_sources().await
        }
        async fn read_batch_candidates(
            &mut self,
            source: &DiscoveredSource,
            max_records: usize,
            max_bytes: usize,
            max_wait: Duration,
        ) -> Result<Vec<ReadResult>, VtopError> {
            if self.failing.load(Ordering::SeqCst) {
                return Err(VtopError::Source("test: source unreadable".into()));
            }
            self.inner
                .read_batch_candidates(source, max_records, max_bytes, max_wait)
                .await
        }
        async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.inner.commit_progress(marker).await
        }
        async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.inner.replay_from_marker(marker).await
        }
        fn source_type(&self) -> SourceType {
            self.inner.source_type()
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self.inner.as_any_mut()
        }
    }

    /// The flush's promise is the data the engine already holds: every
    /// buffered window is sealed, verified and committed. A source that
    /// cannot be READ during the flush pass breaks no part of that. Its
    /// unread data was never taken from the source and its progress is not
    /// committed, so the next start reads it, exactly like data that arrives
    /// after the flush; the read error is logged by `run_cycle`. Exiting 1
    /// for it would turn a file rotated away between discovery and read into
    /// a failed shutdown. (#532 review: a read error is not an incomplete
    /// flush, while a failed batch or an `Err` pass is.)
    #[tokio::test]
    async fn a_read_error_in_the_shutdown_flush_still_flushes_the_buffer_and_exits_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, mut arrivals, permits) = gated_engine(dir.path(), &[], 20).await;
        let failing = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let inner = engine.adapters.remove(&SourceType::File).unwrap();
        engine.adapters.insert(
            SourceType::File,
            Box::new(ReadsFail {
                inner,
                failing: failing.clone(),
            }),
        );
        let (stop, requests) = tokio::sync::mpsc::unbounded_channel();

        let driver = async {
            hold_the_pass_that_buffers(
                "buffered before the source broke",
                dir.path(),
                &mut arrivals,
                &permits,
            )
            .await;
            stop.send("test-stop").unwrap();
            permits.add_permits(1);
            // The flush pass: its read fails, the buffer must still flush.
            arrivals.recv().await.expect("the shutdown flush starts");
            failing.store(true, Ordering::SeqCst);
            permits.add_permits(1);
            std::future::pending::<()>().await
        };
        let result = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::select! {
                result = engine.run_until(ChannelShutdown(requests)) => result,
                () = driver => unreachable!("the driver never finishes"),
            }
        })
        .await
        .expect("the run must end after the flush");

        assert!(
            result.is_ok(),
            "an unreadable source left nothing buffered unarchived: {result:?}"
        );
        let batches = engine.store.list_batches().await.unwrap();
        assert_eq!(
            batches.len(),
            1,
            "the buffered window must be sealed despite the failed read"
        );
        assert_eq!(batches[0].state, BatchState::SourceCommitted);
        assert_eq!(batches[0].record_count, Some(1));
    }

    /// REGRESSION (#532 review): with ledger retention on, a stop that
    /// arrived during the last pass of an IDLE cycle was not looked at until
    /// the backoff `select!`, after `maybe_prune_ledger` — housekeeping that
    /// can spend a state-store timeout plus digest I/O — had run. A stop
    /// already pending must skip the prune and go to the flush.
    #[tokio::test]
    async fn a_stop_during_an_idle_pass_does_not_wait_for_ledger_pruning() {
        let dir = tempfile::tempdir().unwrap();
        let (mut engine, mut arrivals, permits) = gated_engine(dir.path(), &[], 60_000).await;
        engine.config.engine.ledger_retention_days = Some(1);
        engine.config.engine.ledger_digest_dir =
            Some(dir.path().join("digests").to_string_lossy().into_owned());
        let (stop, requests) = tokio::sync::mpsc::unbounded_channel();

        let driver = async {
            arrivals
                .recv()
                .await
                .expect("the first (idle) cycle starts");
            // The only adapter's pass is held open: this is the last pass of
            // the cycle, and it will read nothing.
            stop.send("test-stop").unwrap();
            permits.add_permits(1);
            while arrivals.recv().await.is_some() {
                permits.add_permits(1);
            }
            std::future::pending::<()>().await
        };
        let result = tokio::time::timeout(Duration::from_secs(20), async {
            tokio::select! {
                result = engine.run_until(ChannelShutdown(requests)) => result,
                () = driver => unreachable!("the driver never finishes"),
            }
        })
        .await
        .expect("a stop during an idle pass must end the run");

        assert!(
            result.is_ok(),
            "an orderly idle stop exits cleanly: {result:?}"
        );
        assert!(
            engine.last_ledger_prune.is_none(),
            "the ledger prune ran after the stop was already pending; it can take \
             the state-store timeout and push the stop past its grace period"
        );
    }

    /// #639: a range whose replay decision recovery could not record is HELD:
    /// it produces no rewind, survives a rebase, and holds back a VERIFIED
    /// range above it with the same inode, content and partition rules as a
    /// range that is being re-read.
    #[test]
    fn a_held_range_holds_back_a_verified_range_above_it_without_a_rewind() {
        let page = |tag: u8| ContentFingerprint::of(&[tag; 5_000]);
        let file =
            |inode: u64, start: u64, content: Option<ContentFingerprint>| ProgressMarker::File {
                path: "/a".into(),
                inode: Some(inode),
                start_byte: start,
                end_byte: start + 100,
                file_size: 8_192,
                mtime: String::new(),
                content_fingerprint: content,
                tail_fingerprint: None,
                ctime: None,
                prefix_digest: None,
            };
        let mut plan = RewindPlan::default();
        plan.hold(&file(1, 0, page(b'A')));
        assert!(plan.markers().is_empty(), "a held range is not rewound");
        assert!(plan.holds_back(&file(1, 100, page(b'A'))));
        assert!(
            plan.holds_back(&file(1, 100, None)),
            "content that cannot be compared"
        );
        assert!(!plan.holds_back(&file(1, 0, page(b'A'))), "the same start");
        assert!(!plan.holds_back(&file(2, 100, page(b'A'))), "another inode");
        assert!(
            !plan.holds_back(&file(1, 100, page(b'B'))),
            "content proven to be another file's"
        );
        // A rewind of the same file that lands ABOVE the verified range does
        // not release the hold: it says nothing about the held range's bytes.
        plan.add(&file(1, 300, page(b'A')));
        plan.rebase(&HashMap::from([(
            rewind_key(&file(1, 300, page(b'A'))),
            300,
        )]));
        assert_eq!(plan.markers().len(), 1, "only the added range rewinds");
        assert!(
            plan.holds_back(&file(1, 100, page(b'A'))),
            "the held [0,100) still holds back [100,200) after the rebase"
        );

        let kafka = |group: &str, partition: i32, start: i64| ProgressMarker::Kafka {
            topic: "t".into(),
            partition,
            start_offset: start,
            end_offset: start + 9,
            consumer_group: group.into(),
            topic_id: None,
        };
        let mut plan = RewindPlan::default();
        plan.hold(&kafka("g", 0, 10));
        assert!(plan.markers().is_empty());
        assert!(plan.holds_back(&kafka("g", 0, 20)));
        assert!(!plan.holds_back(&kafka("g", 0, 10)), "the same offsets");
        assert!(!plan.holds_back(&kafka("g", 1, 20)), "another partition");
        assert!(!plan.holds_back(&kafka("h", 0, 20)), "another group");
    }

    /// Where a batch starts and ends within its unit: bytes for a file,
    /// offsets for Kafka (made half-open like bytes, `end_offset + 1`).
    fn unit_range(row: &BatchRecord) -> (i128, i128) {
        let end = match &row.progress_end {
            ProgressMarker::Kafka { end_offset, .. } => i128::from(*end_offset) + 1,
            ProgressMarker::File { end_byte, .. }
            | ProgressMarker::SyslogSpool { end_byte, .. } => i128::from(*end_byte),
        };
        (start_position(&row.progress_start), end)
    }

    /// The ledger's row whose range starts at `start`, from the first
    /// attempt at it (the oldest).
    async fn row_at(engine: &Engine, start: i128) -> BatchRecord {
        let mut rows: Vec<_> = engine
            .store
            .list_batches()
            .await
            .unwrap()
            .into_iter()
            .filter(|b| start_position(&b.progress_start) == start)
            .collect();
        rows.sort_by(|a, b| a.created_at.cmp(&b.created_at));
        rows.into_iter()
            .next()
            .unwrap_or_else(|| panic!("the ledger has no row starting at {start}"))
    }

    /// Asserts the SOURCE_COMMITTED rows cover `[0, len)` with no gap. A
    /// range archived twice (a VERIFIED row re-read before it committed) is
    /// a duplicate, which replay allows; a hole is lost data.
    async fn assert_committed_without_a_gap(case: &str, engine: &Engine, len: i128) {
        let mut ranges: Vec<(i128, i128)> = engine
            .store
            .list_batches()
            .await
            .unwrap()
            .iter()
            .filter(|b| b.state == BatchState::SourceCommitted)
            .map(unit_range)
            .collect();
        ranges.sort_unstable();
        let mut covered = 0;
        for &(start, end) in &ranges {
            assert!(
                start <= covered,
                "{case}: [{covered}, {start}) was never archived; committed ranges: {ranges:?}"
            );
            covered = covered.max(end);
        }
        assert_eq!(
            covered, len,
            "{case}: the committed ranges stop short of the source's end: {ranges:?}"
        );
    }

    /// Which of recovery's four replay-decision writes fails for the lower
    /// range (#639), and what that range was in the ledger.
    #[derive(Clone, Copy, Debug)]
    enum LostDecision {
        /// A VERIFIED row that fails its storage re-check; FAILED is refused.
        RecheckFailed,
        /// The same; FAILED lands and REPLAY_REQUIRED is refused.
        RecheckReplayRequired,
        /// A row left mid-pipeline (BATCHING); FAILED is refused.
        DecisionFailed,
        /// The same; FAILED lands and REPLAY_REQUIRED is refused.
        DecisionReplayRequired,
    }

    impl LostDecision {
        /// The lower row is VERIFIED (and fails its re-check) rather than
        /// left mid-pipeline.
        fn lower_verified(self) -> bool {
            matches!(self, Self::RecheckFailed | Self::RecheckReplayRequired)
        }

        fn refused(self) -> LedgerWrite {
            match self {
                Self::RecheckFailed | Self::DecisionFailed => LedgerWrite::To(BatchState::Failed),
                Self::RecheckReplayRequired | Self::DecisionReplayRequired => {
                    LedgerWrite::To(BatchState::ReplayRequired)
                }
            }
        }
    }

    /// Reads whatever `adapter` has for its first source and drops it: the
    /// read a process made before it crashed with that range in flight. The
    /// next read starts after it, as it did for that process.
    async fn read_and_drop(adapter: &mut dyn SourceAdapter) {
        let sources = adapter.discover_sources().await.unwrap();
        let reads = adapter
            .read_batch_candidates(&sources[0], 10_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        assert!(
            reads.iter().any(|r| !r.records.is_empty()),
            "the in-flight range is read"
        );
    }

    /// #709, the crash boundary: a replay falls back from an unlocked object
    /// at the derived key, its fresh object lands, and the OBJECT_UPLOADED
    /// write fails (the process dies there). After a restart, which
    /// remembers no earlier fallback, the replay falls back again and
    /// commits, and nothing commits before the retention check passes on the
    /// object its manifest names. The first fresh object stays as an orphan:
    /// one more locked object, the documented residual.
    #[tokio::test]
    async fn a_crash_after_a_fallback_put_commits_on_the_next_fresh_object_after_restart() {
        use vtop_core::config::{ObjectLockConfig, ObjectLockMode};
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\nline 2\n").unwrap();
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let lock = ObjectLockConfig {
            mode: ObjectLockMode::Governance,
            retain_days: 30,
            legal_hold: false,
        };
        let backend = Arc::new(
            vtop_upload::MockBackend::new()
                .with_object_lock(vtop_upload::ObjectLockPolicy::from_config(&lock))
                .with_throttled_manifest_puts(1),
        );
        let engine = |work: &str| {
            let cfg = file_config(
                dir.path().join(work).to_str().unwrap(),
                &url,
                vec![input.to_string_lossy().into_owned()],
                "mock",
            );
            let backend = backend.clone();
            let lock = lock.clone();
            async move {
                let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                    .await
                    .unwrap();
                engine.config.upload.require_object_versioning = true;
                engine.config.upload.object_lock = Some(lock);
                engine.backend = backend;
                engine
            }
        };

        // Attempt 1 leaves its object under the derived key (the manifest is
        // throttled); the object then loses its lock.
        let mut first = engine("work-1").await;
        let out = first.process_once(SourceType::File).await.unwrap();
        assert!(!out[0].committed, "{out:?}");
        let derived = first
            .store
            .get_batch(&out[0].batch_id)
            .await
            .unwrap()
            .unwrap()
            .object_uri
            .unwrap();
        backend.set_stored_retention(&derived, None, vtop_upload::StoredRetention::default());

        // Attempt 2 falls back; its fresh object lands and the ledger write
        // after it fails.
        FaultyLedger::install(&mut first, &[LedgerWrite::To(BatchState::ObjectUploaded)]).await;
        let crashed = first.process_once(SourceType::File).await;
        let rows = first.store.list_batches().await.unwrap();
        let orphan_batch = rows
            .iter()
            .find(|r| r.batch_id != out[0].batch_id)
            .unwrap_or_else(|| panic!("attempt 2 has a row: {crashed:?} {rows:?}"));
        assert_ne!(orphan_batch.state, BatchState::SourceCommitted);
        assert!(orphan_batch.object_uri.is_none(), "{orphan_batch:?}");
        let orphan_name = format!("{}.", orphan_batch.batch_id);
        drop(first);

        // Restart: recovery hands the range back, the replay falls back again.
        let mut second = engine("work-2").await;
        second.recover().await.unwrap();
        let out = second.process_once(SourceType::File).await.unwrap();
        let committed: Vec<_> = out.iter().filter(|o| o.committed).collect();
        assert_eq!(committed.len(), 1, "{out:?}");
        let landed = committed[0].object_uri.clone().unwrap();
        assert_ne!(landed, derived);
        assert!(landed.contains(&committed[0].batch_id), "{landed}");
        assert!(!landed.contains(&orphan_name), "{landed}");
        let orphan = landed.replace(&committed[0].batch_id, &orphan_batch.batch_id);
        assert!(
            backend.contains(&orphan),
            "the first fresh object stays as an orphan: {orphan}"
        );
        assert_eq!(
            backend.stored_retention(&orphan, None).mode.as_deref(),
            Some("GOVERNANCE"),
            "and it is locked"
        );
        assert_eq!(
            backend.stored_retention(&landed, None).mode.as_deref(),
            Some("GOVERNANCE")
        );
        assert_eq!(
            backend.stored_retention(&derived, None),
            vtop_upload::StoredRetention::default(),
            "the old object is untouched"
        );
    }

    /// The ledger a crash leaves behind (#639): a lower range A of a source
    /// unit that recovery must replay, and a VERIFIED range B above it. Built
    /// by a first engine, `first`, whose `source` reads A, then (after
    /// `grow`) B. A is left VERIFIED or mid-pipeline per `fault`; B is
    /// VERIFIED, its commit refused.
    async fn leave_a_lower_range_and_a_verified_one_above_it(
        first: &mut Engine,
        source: SourceType,
        fault: LostDecision,
        grow: impl FnOnce(),
    ) {
        use BatchState::*;
        use LedgerWrite::To;
        // A: its pipeline stops before it is committed. A VERIFIED A reads on
        // past it; a mid-pipeline A is handed back by the running cycle, and
        // the crashed process's read of it is replayed by hand.
        let a_stops_at = if fault.lower_verified() {
            To(SourceCommitted)
        } else {
            To(Sealed)
        };
        // A VERIFIED A whose commit write failed is retried by the running
        // engine after its next pass (#624); the crash this fixture stands
        // for comes first, so that retry is refused as well.
        let mut refused = vec![a_stops_at, To(SourceCommitted)];
        if fault.lower_verified() {
            refused.push(To(SourceCommitted));
        }
        FaultyLedger::install(first, &refused).await;
        assert!(
            first.process_once(source.clone()).await.is_err(),
            "A's write fails"
        );
        if !fault.lower_verified() {
            read_and_drop(first.adapters.get_mut(&source).unwrap().as_mut()).await;
        }
        grow();
        assert!(
            first.process_once(source).await.is_err(),
            "B verifies and its commit write fails"
        );
    }

    /// The four failure paths of [`Engine::recover`] for one file: the lower
    /// range A's replay decision cannot be recorded, so A is not rewound -
    /// and the VERIFIED range B above it must not commit either, or the next
    /// recovery's rewind for A is clamped to B's end and A is never archived.
    /// Once the store answers again, A is re-read and the archive has no gap.
    async fn a_lost_replay_decision_holds_back_the_file_range_above_it(fault: LostDecision) {
        let case = format!("{fault:?}");
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap(); // A: [0, 7)
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let backend = Arc::new(vtop_upload::MockBackend::new());
        // Each engine is a restart: the same ledger and object store, a fresh
        // process (and adapter) seeded from the ledger alone.
        let engine = |work: &str| {
            let mut cfg = file_config(
                dir.path().join(work).to_str().unwrap(),
                &url,
                vec![input.to_string_lossy().into_owned()],
                "mock",
            );
            cfg.batching.max_batch_age_seconds = 3_600;
            let backend = backend.clone();
            async move {
                let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                    .await
                    .unwrap();
                engine.backend = backend;
                engine
            }
        };

        let mut first = engine("work-1").await;
        leave_a_lower_range_and_a_verified_one_above_it(
            &mut first,
            SourceType::File,
            fault,
            || {
                let mut f = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&input)
                    .unwrap();
                writeln!(f, "line 2").unwrap(); // B: [7, 14)
            },
        )
        .await;
        let a = row_at(&first, 0).await;
        let b = row_at(&first, 7).await;
        let a_state = if fault.lower_verified() {
            BatchState::Verified
        } else {
            BatchState::Batching
        };
        assert_eq!(a.state, a_state, "{case}: A as the crash left it");
        assert_eq!(unit_range(&b), (7, 14), "{case}");
        assert_eq!(
            b.state,
            BatchState::Verified,
            "{case}: B as the crash left it"
        );
        if fault.lower_verified() {
            // A's object no longer checks out: recovery must replay A.
            backend.corrupt(a.object_uri.as_deref().unwrap());
        }
        drop(first);

        // Restart 1: A's replay decision cannot be recorded.
        let mut second = engine("work-2").await;
        FaultyLedger::install(&mut second, &[fault.refused()]).await;
        let summary = second.recover().await.unwrap();
        assert_ne!(
            row_at(&second, 0).await.state,
            BatchState::ReplayRequired,
            "{case}: the refused write kept A's replay decision out of the ledger"
        );
        assert_eq!(
            row_at(&second, 7).await.state,
            BatchState::Verified,
            "{case}: B committed while A, below it, was neither rewound nor recorded; \
             its commit moves the committed point to 14 and A's next rewind is clamped there"
        );
        assert_eq!(summary.committed, 0, "{case}: {summary:?}");
        assert_eq!(
            summary.still_pending, 2,
            "{case}: A (no decision) and B (held back): {summary:?}"
        );
        drop(second);

        // Restart 2: the store answers. A's decision lands, A is re-read.
        let mut third = engine("work-3").await;
        third.recover().await.unwrap();
        assert_eq!(
            row_at(&third, 0).await.state,
            BatchState::ReplayRequired,
            "{case}: A's replay decision is recorded"
        );
        let reread = third.process_once(SourceType::File).await.unwrap();
        assert!(
            reread.iter().any(|o| o.committed),
            "{case}: the re-read commits: {reread:?}"
        );
        assert_committed_without_a_gap(&case, &third, 14).await;
        drop(third);

        // Restart 3: nothing below B is pending any more, so B commits.
        let mut fourth = engine("work-4").await;
        fourth.recover().await.unwrap();
        assert_eq!(
            row_at(&fourth, 7).await.state,
            BatchState::SourceCommitted,
            "{case}: the hold on B is released once A is archived"
        );
        assert_committed_without_a_gap(&case, &fourth, 14).await;
    }

    /// #671: a VERIFIED range whose manifest is from a newer release stays
    /// pending - not committed, not replayed - and holds back a VERIFIED range
    /// above it like any uncommitted range (#639). Once the file has committed
    /// past it, though (proven as for any range retired by #567), nothing
    /// below the committed point can be re-read: it holds nothing back, and
    /// it is retired SUPERSEDED instead of being claimed, downloaded and
    /// counted pending at every restart (review of #674). No source commit is
    /// made for it. Each meeting with a newer manifest is counted.
    #[tokio::test]
    async fn a_newer_release_range_the_file_committed_past_is_superseded() {
        use BatchState::*;
        let tenant = "newer-release-671";
        let unsupported = || -> u64 {
            let mx = telemetry::init().unwrap();
            mx.registry
                .gather()
                .iter()
                .filter(|f| f.name() == "vtop_recovery_unsupported_manifest_total")
                .flat_map(|f| f.get_metric().iter())
                .filter(|m| {
                    m.get_label()
                        .iter()
                        .any(|l| l.name() == "tenant" && l.value() == tenant)
                })
                .map(|m| m.get_counter().get_value() as u64)
                .sum()
        };
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap(); // A: [0, 7)
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let backend = Arc::new(vtop_upload::MockBackend::new());
        let engine = |work: &str| {
            let mut cfg = file_config(
                dir.path().join(work).to_str().unwrap(),
                &url,
                vec![input.to_string_lossy().into_owned()],
                "mock",
            );
            cfg.engine.tenant = tenant.into();
            cfg.batching.max_batch_age_seconds = 3_600;
            let backend = backend.clone();
            async move {
                let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                    .await
                    .unwrap();
                engine.backend = backend;
                engine
            }
        };

        let mut first = engine("work-1").await;
        first.process_once(SourceType::File).await.unwrap();
        let a = row_at(&first, 0).await;
        assert_eq!(a.state, SourceCommitted);
        // N: the same bytes, left VERIFIED by a newer release's engine, its
        // manifest pinned and carrying the self-hash the ledger recorded.
        let newer_uri = "s3://telemetry-data/newer.manifest.json";
        let newer_hash = "ab".repeat(32);
        let staged = dir.path().join("newer-671.json");
        std::fs::write(
            &staged,
            serde_json::to_vec(&serde_json::json!({
                "protocol": "VTOP",
                "version": "0.9",
                "batch_id": "newer-release",
                "manifest": {"uri": newer_uri, "sha256": newer_hash},
            }))
            .unwrap(),
        )
        .unwrap();
        let stored = backend
            .put_manifest(&staged, newer_uri, None)
            .await
            .unwrap();
        let newer = BatchRecord {
            batch_id: "newer-release".into(),
            state: Batching,
            manifest_uri: Some(newer_uri.into()),
            manifest_sha256: Some(newer_hash.clone()),
            manifest_version_id: stored.version_id,
            owner: None,
            lease_expires_at: None,
            ..a.clone()
        };
        first.store.save_batch_state(&newer).await.unwrap();
        for state in [
            Sealed,
            Compressed,
            Checksummed,
            ObjectUploaded,
            ManifestUploaded,
            Verified,
        ] {
            first
                .store
                .update_batch_state(&newer.batch_id, state, &BatchPatch::default())
                .await
                .unwrap();
        }
        // B: [7, 14), VERIFIED, its commit refused.
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&input)
            .unwrap();
        writeln!(f, "line 2").unwrap();
        FaultyLedger::install(&mut first, &[LedgerWrite::To(SourceCommitted)]).await;
        assert!(
            first.process_once(SourceType::File).await.is_err(),
            "B verifies and its commit write fails"
        );
        assert_eq!(row_at(&first, 7).await.state, Verified);
        drop(first);

        let before = unsupported();
        let mut second = engine("work-2").await;
        let summary = second.recover().await.unwrap();
        assert_eq!(
            row_at(&second, 7).await.state,
            SourceCommitted,
            "B is held back by a range its file has committed past: {summary:?}"
        );
        let newer = second
            .store
            .get_batch("newer-release")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(newer.state, Superseded, "{summary:?}");
        assert_eq!(summary.superseded, 1, "{summary:?}");
        assert_eq!(summary.still_pending, 0, "{summary:?}");
        assert_eq!(summary.replay_required, 0, "{summary:?}");
        assert_eq!(unsupported() - before, 1, "the newer manifest is counted");
    }

    /// #639, `Engine::recover`'s stale-VERIFIED path: FAILED is refused.
    #[tokio::test]
    async fn a_stale_verified_range_whose_failed_write_fails_holds_back_the_range_above_it() {
        a_lost_replay_decision_holds_back_the_file_range_above_it(LostDecision::RecheckFailed)
            .await;
    }

    /// #639, `Engine::recover`'s stale-VERIFIED path: REPLAY_REQUIRED is
    /// refused.
    #[tokio::test]
    async fn a_stale_verified_range_whose_replay_required_write_fails_holds_back_the_range_above_it(
    ) {
        a_lost_replay_decision_holds_back_the_file_range_above_it(
            LostDecision::RecheckReplayRequired,
        )
        .await;
    }

    /// #639, `Engine::recover`'s path for a row left mid-pipeline: FAILED is
    /// refused.
    #[tokio::test]
    async fn an_incomplete_range_whose_failed_write_fails_holds_back_the_range_above_it() {
        a_lost_replay_decision_holds_back_the_file_range_above_it(LostDecision::DecisionFailed)
            .await;
    }

    /// #639, `Engine::recover`'s path for a row left mid-pipeline:
    /// REPLAY_REQUIRED is refused.
    #[tokio::test]
    async fn an_incomplete_range_whose_replay_required_write_fails_holds_back_the_range_above_it() {
        a_lost_replay_decision_holds_back_the_file_range_above_it(
            LostDecision::DecisionReplayRequired,
        )
        .await;
    }

    /// One Kafka partition whose resume point is the ledger's, as the real
    /// adapter's is since #614: seeded from the newest SOURCE_COMMITTED row,
    /// moved up by each commit, and never rewound below it. The real adapter
    /// commits to a broker; this one keeps the frontier in memory, which is
    /// all recovery's decisions depend on.
    struct LedgerFrontierPartition {
        /// Offsets `0..log_end` exist; record `n` is `r{n}`.
        log_end: Arc<std::sync::atomic::AtomicI64>,
        /// The next offset a read returns.
        next: i64,
        /// One past the highest committed offset.
        committed: i64,
        /// The topic was deleted and recreated since every range was read.
        replaced: bool,
    }

    impl LedgerFrontierPartition {
        const TOPIC: &'static str = "t";
        const GROUP: &'static str = "g";

        /// A fresh process: resumes from the ledger's frontier, or from the
        /// start of the partition when the ledger has none.
        async fn seeded(
            store: &dyn StateStore,
            log_end: Arc<std::sync::atomic::AtomicI64>,
        ) -> Self {
            let committed = store
                .committed_kafka_offsets()
                .await
                .unwrap()
                .iter()
                .filter(|c| {
                    c.topic == Self::TOPIC && c.partition == 0 && c.consumer_group == Self::GROUP
                })
                .map(|c| c.end_offset + 1)
                .max()
                .unwrap_or(0);
            Self {
                log_end,
                next: committed,
                committed,
                replaced: false,
            }
        }
    }

    #[async_trait::async_trait]
    impl SourceAdapter for LedgerFrontierPartition {
        async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
            Ok(vec![DiscoveredSource {
                source_type: SourceType::Kafka,
                source_name: Self::TOPIC.into(),
                format: vtop_core::types::TelemetryFormat::Raw,
            }])
        }
        async fn read_batch_candidates(
            &mut self,
            _source: &DiscoveredSource,
            _max_records: usize,
            _max_bytes: usize,
            _max_wait: Duration,
        ) -> Result<Vec<ReadResult>, VtopError> {
            let end = self.log_end.load(std::sync::atomic::Ordering::SeqCst);
            if self.next >= end {
                return Ok(Vec::new());
            }
            let marker = |start: i64, end: i64| ProgressMarker::Kafka {
                topic: Self::TOPIC.into(),
                partition: 0,
                start_offset: start,
                end_offset: end,
                consumer_group: Self::GROUP.into(),
                topic_id: None,
            };
            let read = ReadResult {
                records: (self.next..end)
                    .map(|n| format!("r{n}").into_bytes())
                    .collect(),
                progress_start: marker(self.next, self.next),
                progress_end: marker(self.next, end - 1),
                first_timestamp: None,
                last_timestamp: None,
                verbatim: false,
            };
            self.next = end;
            Ok(vec![read])
        }
        async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            let ProgressMarker::Kafka { end_offset, .. } = marker else {
                return Err(VtopError::Source("not a kafka marker".into()));
            };
            self.committed = self.committed.max(end_offset + 1);
            Ok(())
        }
        async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            let ProgressMarker::Kafka { start_offset, .. } = marker else {
                return Err(VtopError::Source("not a kafka marker".into()));
            };
            if self.replaced {
                return Err(VtopError::Source("the topic was recreated".into()));
            }
            self.next = (*start_offset).max(self.committed);
            Ok(())
        }
        fn read_position(&self, _marker: &ProgressMarker) -> Option<i128> {
            Some(i128::from(self.next))
        }
        fn source_replaced(&self, _marker: &ProgressMarker) -> bool {
            self.replaced
        }
        fn source_type(&self) -> SourceType {
            SourceType::Kafka
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self
        }
    }

    /// #639 for a Kafka partition, which resumes from the ledger's newest
    /// committed row since #614: a lower range whose replay decision cannot
    /// be recorded holds back the VERIFIED range above it, and is re-read
    /// once the store answers.
    #[tokio::test]
    async fn a_kafka_range_whose_replay_decision_is_lost_holds_back_the_range_above_it() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let backend = Arc::new(vtop_upload::MockBackend::new());
        let log_end = Arc::new(std::sync::atomic::AtomicI64::new(1)); // A: offset 0
        let engine = |work: &str| {
            let cfg = {
                let mut cfg = file_config(
                    dir.path().join(work).to_str().unwrap(),
                    &url,
                    Vec::new(),
                    "mock",
                );
                cfg.batching.max_batch_age_seconds = 3_600;
                // The partition below is the only source.
                cfg.sources.file = None;
                cfg
            };
            let backend = backend.clone();
            let log_end = log_end.clone();
            async move {
                let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                    .await
                    .unwrap();
                engine.backend = backend;
                let partition =
                    LedgerFrontierPartition::seeded(engine.store.as_ref(), log_end).await;
                engine
                    .adapters
                    .insert(SourceType::Kafka, Box::new(partition));
                engine
            }
        };

        let mut first = engine("work-1").await;
        leave_a_lower_range_and_a_verified_one_above_it(
            &mut first,
            SourceType::Kafka,
            LostDecision::DecisionFailed,
            || log_end.store(2, std::sync::atomic::Ordering::SeqCst), // B: offset 1
        )
        .await;
        assert_eq!(row_at(&first, 0).await.state, BatchState::Batching);
        let b = row_at(&first, 1).await;
        assert_eq!(unit_range(&b), (1, 2));
        assert_eq!(b.state, BatchState::Verified);
        drop(first);

        let mut second = engine("work-2").await;
        FaultyLedger::install(&mut second, &[LedgerWrite::To(BatchState::Failed)]).await;
        let summary = second.recover().await.unwrap();
        assert_eq!(
            row_at(&second, 1).await.state,
            BatchState::Verified,
            "offset 1 committed while offset 0, below it, was neither rewound nor recorded; \
             the ledger's frontier moves to 2 and offset 0's next rewind is clamped there"
        );
        assert_eq!(summary.committed, 0, "{summary:?}");
        drop(second);

        let mut third = engine("work-3").await;
        third.recover().await.unwrap();
        let reread = third.process_once(SourceType::Kafka).await.unwrap();
        assert!(
            reread.iter().any(|o| o.committed),
            "the re-read commits: {reread:?}"
        );
        assert_committed_without_a_gap("kafka", &third, 2).await;
        drop(third);

        let mut fourth = engine("work-4").await;
        fourth.recover().await.unwrap();
        assert_eq!(
            row_at(&fourth, 1).await.state,
            BatchState::SourceCommitted,
            "the hold on offset 1 is released once offset 0 is archived"
        );
    }

    /// A start after the topic was deleted and recreated: the range that was
    /// not archived is gone, so it is reported once and retired, and the
    /// verified one above it does not wait for its re-read. Neither is met
    /// again at the next start.
    #[tokio::test]
    async fn the_ranges_of_a_deleted_topic_are_finished_at_the_next_start() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let backend = Arc::new(vtop_upload::MockBackend::new());
        let log_end = Arc::new(std::sync::atomic::AtomicI64::new(1)); // A: offset 0
        let engine = |work: &str, replaced: bool| {
            let mut cfg = file_config(
                dir.path().join(work).to_str().unwrap(),
                &url,
                Vec::new(),
                "mock",
            );
            cfg.batching.max_batch_age_seconds = 3_600;
            cfg.sources.file = None;
            let backend = backend.clone();
            let log_end = log_end.clone();
            async move {
                let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                    .await
                    .unwrap();
                engine.backend = backend;
                let mut partition =
                    LedgerFrontierPartition::seeded(engine.store.as_ref(), log_end).await;
                partition.replaced = replaced;
                engine
                    .adapters
                    .insert(SourceType::Kafka, Box::new(partition));
                engine
            }
        };
        let mut first = engine("work-1", false).await;
        leave_a_lower_range_and_a_verified_one_above_it(
            &mut first,
            SourceType::Kafka,
            LostDecision::DecisionFailed,
            || log_end.store(2, std::sync::atomic::Ordering::SeqCst), // B: offset 1
        )
        .await;
        drop(first);

        let mut second = engine("work-2", true).await;
        let summary = second.recover().await.unwrap();
        assert_eq!(
            (
                summary.superseded,
                summary.committed,
                summary.replay_required
            ),
            (1, 1, 0),
            "{summary:?}"
        );
        assert_eq!(
            summary.not_handed_back,
            vec![SourceType::Kafka],
            "the lost range is reported"
        );
        assert_eq!(row_at(&second, 0).await.state, BatchState::Superseded);
        assert_eq!(row_at(&second, 1).await.state, BatchState::SourceCommitted);
        drop(second);

        let mut third = engine("work-3", true).await;
        let summary = third.recover().await.unwrap();
        assert_eq!(
            (summary.superseded, summary.not_handed_back.len()),
            (0, 0),
            "said once: {summary:?}"
        );
    }

    /// A topic whose id changed while a window of the old one was in flight:
    /// hands out the reads it was given and refuses to rewind in the old one.
    struct RecreatedInFlight {
        reads: Vec<ReadResult>,
        committed: Arc<std::sync::Mutex<Vec<ProgressMarker>>>,
    }

    impl RecreatedInFlight {
        fn is_old(marker: &ProgressMarker) -> bool {
            matches!(marker, ProgressMarker::Kafka { topic_id: Some(id), .. } if id == "old")
        }
    }

    #[async_trait::async_trait]
    impl SourceAdapter for RecreatedInFlight {
        async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
            Ok(vec![DiscoveredSource {
                source_type: SourceType::Kafka,
                source_name: "t".into(),
                format: vtop_core::types::TelemetryFormat::Raw,
            }])
        }
        async fn read_batch_candidates(
            &mut self,
            _source: &DiscoveredSource,
            _max_records: usize,
            _max_bytes: usize,
            _max_wait: Duration,
        ) -> Result<Vec<ReadResult>, VtopError> {
            Ok(std::mem::take(&mut self.reads))
        }
        async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            self.committed.lock().unwrap().push(marker.clone());
            Ok(())
        }
        async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            if Self::is_old(marker) {
                return Err(VtopError::Source("the topic was recreated".into()));
            }
            Ok(())
        }
        fn source_replaced(&self, marker: &ProgressMarker) -> bool {
            Self::is_old(marker)
        }
        fn source_type(&self) -> SourceType {
            SourceType::Kafka
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self
        }
    }

    /// A window of the old topic fails while one of the new topic, at higher
    /// offsets, is in flight behind it. The new one is not the old one's
    /// follower: superseded by it, it would wait for a re-read the refused
    /// rewind never makes, and its records would be lost.
    #[tokio::test]
    async fn a_failed_window_of_the_old_topic_does_not_supersede_one_of_the_new() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            Vec::new(),
            "mock",
        );
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.sources.file = None;
        // One at a time, in the order they were read: the fault below is the
        // old topic's.
        cfg.batching.max_concurrent_batches = 1;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
        let read = |id: &str, start: i64, end: i64| ReadResult {
            records: (start..=end)
                .map(|n| format!("{id}{n}").into_bytes())
                .collect(),
            progress_start: kafka_range(Some(id), start, start),
            progress_end: kafka_range(Some(id), start, end),
            first_timestamp: None,
            last_timestamp: None,
            verbatim: false,
        };
        let committed = Arc::new(std::sync::Mutex::new(Vec::new()));
        engine.adapters.insert(
            SourceType::Kafka,
            Box::new(RecreatedInFlight {
                reads: vec![read("old", 5, 9), read("new", 10, 14)],
                committed: committed.clone(),
            }),
        );
        for _ in 0..5 {
            let _ = engine.run_source(SourceType::Kafka, true).await;
        }
        let old = row_at(&engine, 5).await;
        let new = row_at(&engine, 10).await;
        assert_ne!(old.state, BatchState::SourceCommitted, "{old:?}");
        assert_eq!(new.state, BatchState::SourceCommitted, "{new:?}");
        assert_eq!(
            *committed.lock().unwrap(),
            vec![kafka_range(Some("new"), 10, 14)]
        );
        assert!(engine.recorded.is_empty(), "nothing waits for a re-read");
    }

    /// A source that hands out the reads a test gives it, one list a pass.
    struct ScriptedSource {
        source_type: SourceType,
        reads: Arc<std::sync::Mutex<VecDeque<Vec<ReadResult>>>>,
        /// The topic with the id `old` was deleted and created again.
        replaced: Arc<std::sync::atomic::AtomicBool>,
        /// It refuses to read anything again.
        refuses: bool,
    }

    impl ScriptedSource {
        fn is_gone(&self, marker: &ProgressMarker) -> bool {
            RecreatedInFlight::is_old(marker) && self.replaced.load(Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl SourceAdapter for ScriptedSource {
        async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
            Ok(vec![DiscoveredSource {
                source_type: self.source_type.clone(),
                source_name: "t".into(),
                format: vtop_core::types::TelemetryFormat::Raw,
            }])
        }
        async fn read_batch_candidates(
            &mut self,
            _source: &DiscoveredSource,
            _max_records: usize,
            _max_bytes: usize,
            _max_wait: Duration,
        ) -> Result<Vec<ReadResult>, VtopError> {
            Ok(self.reads.lock().unwrap().pop_front().unwrap_or_default())
        }
        async fn commit_progress(&mut self, _marker: &ProgressMarker) -> Result<(), VtopError> {
            Ok(())
        }
        async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
            if self.refuses || self.is_gone(marker) {
                return Err(VtopError::Source("test: rewind refused".into()));
            }
            Ok(())
        }
        fn source_replaced(&self, marker: &ProgressMarker) -> bool {
            self.is_gone(marker)
        }
        fn source_type(&self) -> SourceType {
            self.source_type.clone()
        }
        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self
        }
    }

    /// An engine over a [`ScriptedSource`], which uploads one batch at a time,
    /// in the order they were read, to a store that fails the first `fails`.
    struct ScriptedEngine {
        engine: Engine,
        reads: Arc<std::sync::Mutex<VecDeque<Vec<ReadResult>>>>,
        replaced: Arc<std::sync::atomic::AtomicBool>,
        tenant: String,
        source_type: SourceType,
    }

    impl ScriptedEngine {
        async fn new(
            dir: &std::path::Path,
            tenant: &str,
            source_type: SourceType,
            refuses: bool,
            fails: usize,
        ) -> Self {
            telemetry::init().unwrap();
            let mut cfg = file_config(
                dir.join("work").to_str().unwrap(),
                &format!("sqlite://{}", dir.join("state.db").display()),
                Vec::new(),
                "mock",
            );
            cfg.engine.tenant = tenant.to_owned();
            cfg.batching.max_records = 10;
            cfg.batching.max_batch_age_seconds = 3_600;
            cfg.batching.max_concurrent_batches = 1;
            cfg.sources.file = None;
            let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            let store = vtop_upload::MockBackend::new().with_throttled_manifest_puts(fails);
            engine.backend = Arc::new(store);
            let reads: Arc<std::sync::Mutex<VecDeque<Vec<ReadResult>>>> = Arc::default();
            let replaced: Arc<std::sync::atomic::AtomicBool> = Arc::default();
            let source = ScriptedSource {
                source_type: source_type.clone(),
                reads: Arc::clone(&reads),
                replaced: Arc::clone(&replaced),
                refuses,
            };
            engine
                .adapters
                .insert(source_type.clone(), Box::new(source));
            Self {
                engine,
                reads,
                replaced,
                tenant: tenant.to_owned(),
                source_type,
            }
        }

        /// One pass that reads the ranges, first and last position of each.
        fn next_pass_reads(&self, ranges: &[(i64, i64)]) {
            let read = |&(start, end): &(i64, i64)| ReadResult {
                records: (start..=end)
                    .map(|n| format!("r{n}").into_bytes())
                    .collect(),
                progress_start: self.marker(start, start),
                progress_end: self.marker(start, end),
                first_timestamp: None,
                last_timestamp: None,
                verbatim: false,
            };
            let reads = ranges.iter().map(read).collect();
            self.reads.lock().unwrap().push_back(reads);
        }

        fn marker(&self, start: i64, end: i64) -> ProgressMarker {
            let (start_byte, end_byte) = (start.unsigned_abs(), end.unsigned_abs() + 1);
            match self.source_type {
                SourceType::Kafka => kafka_range(Some("old"), start, end),
                SourceType::File => ProgressMarker::File {
                    path: "t".into(),
                    inode: Some(1),
                    start_byte,
                    end_byte,
                    file_size: 100,
                    mtime: String::new(),
                    ctime: None,
                    prefix_digest: None,
                    content_fingerprint: None,
                    tail_fingerprint: None,
                },
                _ => ProgressMarker::SyslogSpool {
                    spool_id: "s".into(),
                    path: "t".into(),
                    inode: Some(1),
                    start_byte,
                    end_byte,
                    received_time_start: None,
                    received_time_end: None,
                    file_size: None,
                    content_fingerprint: None,
                },
            }
        }

        /// Passes until `n` rows of the ledger are in `state`, and some more,
        /// for the engine to act on it. A failed row is `REPLAY_REQUIRED` too.
        async fn pass_until(&mut self, state: BatchState, n: usize) {
            for _ in 0..200 {
                let rows = self.engine.store.list_batches().await.unwrap();
                let is = |row: &&BatchRecord| match state {
                    BatchState::Failed => {
                        matches!(row.state, BatchState::Failed | BatchState::ReplayRequired)
                    }
                    _ => row.state == state,
                };
                if rows.iter().filter(is).count() >= n {
                    return self.passes(3).await;
                }
                self.passes(1).await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            panic!("the ledger never had {n} rows in {state:?}");
        }

        async fn passes(&mut self, n: usize) {
            for _ in 0..n {
                let _ = self.engine.run_source(self.source_type.clone(), true).await;
            }
        }

        fn refused(&self) -> u64 {
            refused_replays(&self.tenant, self.source_type.as_str())
        }
    }

    /// The `range` of each ERROR line that contains `phrase`.
    fn ranges_named(logs: &CapturedLogs, phrase: &str) -> Vec<String> {
        let lines = logs.lines().into_iter();
        lines
            .filter(|line| line.contains("ERROR") && line.contains(phrase))
            .map(|line| {
                let range = line.split(" range=").nth(1).unwrap_or("no range");
                range.split(' ').next().unwrap_or_default().to_owned()
            })
            .collect()
    }

    const TOPIC_GONE: &str = "was to be read again, and its topic was deleted and recreated";

    /// Three windows fail and the one above them is archived. Only the lowest
    /// was named when the topic was recreated before they were read again.
    #[tokio::test]
    async fn each_failed_window_of_a_recreated_topic_is_named_and_counted() {
        let (logs, _guard) = CapturedLogs::start();
        let dir = tempfile::tempdir().unwrap();
        let mut topic =
            ScriptedEngine::new(dir.path(), "gone-each", SourceType::Kafka, false, 3).await;
        topic.next_pass_reads(&[(0, 9), (10, 19), (20, 29), (30, 39)]);
        topic.pass_until(BatchState::Failed, 3).await;
        topic.pass_until(BatchState::Verified, 1).await;
        assert!(ranges_named(&logs, TOPIC_GONE).is_empty(), "precondition");

        topic.replaced.store(true, Ordering::SeqCst);
        topic.passes(5).await;
        assert_eq!(
            ranges_named(&logs, TOPIC_GONE),
            ["p0-0-9", "p0-10-19", "p0-20-29"],
            "each window that failed, once, and not the archived one"
        );
        assert_eq!(topic.refused(), 3);
    }

    /// A window of 30 records fails, and is read again in smaller batches. The
    /// first commits, and the topic is recreated before the rest is read: the
    /// first batch had the whole window forgotten.
    #[tokio::test]
    async fn the_rest_of_a_failed_window_is_named_when_a_part_of_it_was_archived() {
        let (logs, _guard) = CapturedLogs::start();
        let dir = tempfile::tempdir().unwrap();
        let mut topic =
            ScriptedEngine::new(dir.path(), "gone-rest", SourceType::Kafka, false, 1).await;
        topic.next_pass_reads(&[(0, 29)]);
        topic.pass_until(BatchState::Failed, 1).await;
        topic.next_pass_reads(&[(0, 9)]);
        topic.pass_until(BatchState::SourceCommitted, 1).await;
        assert!(ranges_named(&logs, TOPIC_GONE).is_empty(), "precondition");

        topic.replaced.store(true, Ordering::SeqCst);
        topic.passes(5).await;
        assert_eq!(
            ranges_named(&logs, TOPIC_GONE),
            ["p0-10-29"],
            "the part that is not archived"
        );
        assert_eq!(topic.refused(), 1);
    }

    /// The first part of a failed window was read again and is buffered when
    /// the topic is recreated. It is archived, so it is not named as lost.
    #[tokio::test]
    async fn what_was_read_again_before_the_topic_was_recreated_is_not_named_as_lost() {
        let (logs, _guard) = CapturedLogs::start();
        let dir = tempfile::tempdir().unwrap();
        let mut topic =
            ScriptedEngine::new(dir.path(), "gone-buffered", SourceType::Kafka, false, 1).await;
        topic.next_pass_reads(&[(0, 29)]);
        topic.pass_until(BatchState::Failed, 1).await;
        topic.engine.config.batching.max_records = 100;
        topic.next_pass_reads(&[(0, 9)]);
        let buffered = topic.engine.run_source(SourceType::Kafka, false).await;
        assert!(buffered.unwrap().is_empty(), "precondition: nothing sealed");

        topic.replaced.store(true, Ordering::SeqCst);
        topic.pass_until(BatchState::SourceCommitted, 1).await;
        let rows = topic.engine.store.list_batches().await.unwrap();
        let archived = rows
            .iter()
            .find(|row| row.state == BatchState::SourceCommitted)
            .unwrap();
        assert_eq!(
            unit_range(archived),
            (0, 10),
            "precondition: the part is archived"
        );
        assert_eq!(ranges_named(&logs, TOPIC_GONE), ["p0-10-29"]);
        assert_eq!(topic.refused(), 1);
    }

    /// Two attempts of one range fail, so the ledger has two rows of it. The
    /// start after the topic was recreated retires both and names it once.
    #[tokio::test]
    async fn a_start_names_a_lost_range_once_however_often_it_failed() {
        let (logs, _guard) = CapturedLogs::start();
        let dir = tempfile::tempdir().unwrap();
        let mut topic =
            ScriptedEngine::new(dir.path(), "gone-start", SourceType::Kafka, false, 2).await;
        for attempt in 1..=2 {
            topic.next_pass_reads(&[(0, 9)]);
            topic.pass_until(BatchState::Failed, attempt).await;
        }
        drop(topic);

        let mut topic =
            ScriptedEngine::new(dir.path(), "gone-start", SourceType::Kafka, false, 0).await;
        topic.replaced.store(true, Ordering::SeqCst);
        let summary = topic.engine.recover().await.unwrap();
        assert_eq!(summary.superseded, 2, "both rows are retired: {summary:?}");
        assert_eq!(ranges_named(&logs, "was not archived"), ["p0-0-9"]);
        assert_eq!((topic.refused(), summary.not_handed_back.len()), (1, 1));
    }

    /// A file or a spool whose source refuses to read a failed range again: the
    /// windows above it that fail too are lost as well. Only the lowest was
    /// named and counted, while the engine runs and at the next start.
    #[tokio::test]
    async fn each_failed_window_of_a_refused_file_is_named_and_counted() {
        const REFUSED: &str = "it will not be re-read";
        for source_type in [SourceType::File, SourceType::SyslogSpool] {
            let (logs, _guard) = CapturedLogs::start();
            let dir = tempfile::tempdir().unwrap();
            let tenant = format!("refused-{}", source_type.as_str());
            let kind = source_type.clone();
            let mut file = ScriptedEngine::new(dir.path(), &tenant, kind, true, 3).await;
            file.next_pass_reads(&[(0, 9), (10, 19), (20, 29), (30, 39)]);
            file.pass_until(BatchState::Failed, 3).await;
            file.pass_until(BatchState::Verified, 1).await;
            let failed = ["b0-10", "b10-20", "b20-30"];
            assert_eq!(ranges_named(&logs, REFUSED), failed, "{tenant}");
            assert_eq!(file.refused(), 3, "{tenant}");
            // The start finds the object of the archived window where it was.
            let store = Arc::clone(&file.engine.backend);
            drop(file);
            drop(_guard);

            let (logs, _guard) = CapturedLogs::start();
            let kind = source_type.clone();
            let mut file = ScriptedEngine::new(dir.path(), &tenant, kind, true, 0).await;
            file.engine.backend = store;
            let summary = file.engine.recover().await.unwrap();
            let mut named = ranges_named(&logs, REFUSED);
            named.sort();
            assert_eq!(named, failed, "{tenant}, at a start");
            assert_eq!(summary.not_handed_back.len(), 3, "{summary:?}");
            assert_eq!(file.refused(), 6, "{tenant}, at a start");
        }
    }

    /// #782: a rewind that starts above a HELD start of the same unit is
    /// applied at the held start instead, whichever of the two the scan met
    /// first. Applied at its own start, it moved the read head past the held
    /// range; the running pipeline's commit of the higher range then moved
    /// the committed point past it too, and the held range was never
    /// archived. The same inode, content and partition rules as
    /// [`RewindPlan::holds_back`] decide which held ranges count, biased
    /// towards lowering the rewind.
    #[test]
    fn a_rewind_above_a_held_range_of_its_unit_starts_at_the_held_range() {
        let page = |tag: u8| ContentFingerprint::of(&[tag; 5_000]);
        let file =
            |path: &str, inode: Option<u64>, start: u64, content: Option<ContentFingerprint>| {
                ProgressMarker::File {
                    path: path.into(),
                    inode,
                    start_byte: start,
                    end_byte: 21,
                    file_size: 8_192,
                    mtime: String::new(),
                    ctime: None,
                    prefix_digest: None,
                    content_fingerprint: content,
                    tail_fingerprint: None,
                }
            };
        // The same marker, read again from `start`.
        let from = |marker: &ProgressMarker, start: u64| {
            let mut marker = marker.clone();
            match &mut marker {
                ProgressMarker::File { start_byte, .. }
                | ProgressMarker::SyslogSpool { start_byte, .. } => *start_byte = start,
                ProgressMarker::Kafka { start_offset, .. } => {
                    *start_offset = i64::try_from(start).unwrap();
                }
            }
            marker
        };
        let a = || file("/a", Some(1), 0, page(b'A'));
        let c = || file("/a", Some(1), 14, page(b'A'));
        let rewinds = |held: &ProgressMarker, rewound: &ProgressMarker| {
            let mut plan = RewindPlan::default();
            plan.hold(held);
            plan.add(rewound);
            plan.markers()
        };

        assert_eq!(
            rewinds(&a(), &c()),
            vec![from(&c(), 0)],
            "C [14, 21) is rewound past the held A [0, 7)"
        );
        // The scan meets rows oldest first, so a higher range's rewind can be
        // in the plan before the hold below it is.
        let mut plan = RewindPlan::default();
        plan.add(&c());
        plan.hold(&a());
        assert_eq!(
            plan.markers(),
            vec![from(&c(), 0)],
            "the rewind was added first"
        );
        // Several held ranges below: the lowest.
        let mut plan = RewindPlan::default();
        plan.hold(&file("/a", Some(1), 7, page(b'A')));
        plan.hold(&a());
        plan.add(&c());
        assert_eq!(plan.markers(), vec![from(&c(), 0)], "two held ranges");

        // Biased towards lowering: what cannot be told apart counts.
        for (case, held) in [
            (
                "content that cannot be compared",
                file("/a", Some(1), 0, None),
            ),
            (
                "a held range with no inode",
                file("/a", None, 0, page(b'A')),
            ),
        ] {
            assert_eq!(rewinds(&held, &c()), vec![from(&c(), 0)], "{case}");
        }
        let legacy = file("/a", None, 14, page(b'A'));
        assert_eq!(
            rewinds(&a(), &legacy),
            vec![from(&legacy, 0)],
            "a rewind with no inode"
        );

        // What leaves the rewind as it is.
        for (case, held, rewound) in [
            (
                "a held start above the rewind",
                c(),
                file("/a", Some(1), 0, page(b'A')),
            ),
            ("a held start equal to the rewind's", c(), c()),
            ("another inode", file("/a", Some(2), 0, page(b'A')), c()),
            (
                "content proven to be another file's",
                file("/a", Some(1), 0, page(b'B')),
                c(),
            ),
            ("another path", file("/b", Some(1), 0, page(b'A')), c()),
        ] {
            assert_eq!(rewinds(&held, &rewound), vec![rewound.clone()], "{case}");
        }

        // A generation whose ranges carried two fingerprints (a file under one
        // page fingerprints a different length at each read) is lowered
        // unless the held range is proven other than BOTH. Proven other than
        // the shorter one alone says nothing about the longer.
        let text = [b'x'; 300];
        let other = ContentFingerprint::of(&[b'y'; 100]);
        let one = file("/a", Some(1), 100, ContentFingerprint::of(&text[..100]));
        let mut plan = RewindPlan::default();
        plan.add(&one);
        plan.add(&file(
            "/a",
            Some(1),
            150,
            ContentFingerprint::of(&text[..200]),
        ));
        plan.hold(&file("/a", Some(1), 0, other.clone()));
        assert_eq!(
            plan.markers(),
            vec![from(&one, 0)],
            "held content proven other than one fingerprint of two"
        );
        assert_eq!(
            rewinds(&file("/a", Some(1), 0, other), &one),
            vec![one.clone()],
            "held content proven other than the generation's only fingerprint"
        );

        let kafka = |group: &str, partition: i32, start: i64| ProgressMarker::Kafka {
            topic: "t".into(),
            partition,
            start_offset: start,
            end_offset: 2,
            consumer_group: group.into(),
            topic_id: None,
        };
        assert_eq!(
            rewinds(&kafka("g", 0, 0), &kafka("g", 0, 2)),
            vec![kafka("g", 0, 0)]
        );
        for (case, held) in [
            ("another partition", kafka("g", 1, 0)),
            ("another group", kafka("h", 0, 0)),
        ] {
            assert_eq!(
                rewinds(&held, &kafka("g", 0, 2)),
                vec![kafka("g", 0, 2)],
                "{case}"
            );
        }

        let spool = |path: &str, start: u64| ProgressMarker::SyslogSpool {
            spool_id: "s".into(),
            path: path.into(),
            inode: Some(7),
            start_byte: start,
            end_byte: 21,
            received_time_start: None,
            received_time_end: None,
            file_size: None,
            content_fingerprint: None,
        };
        assert_eq!(
            rewinds(&spool("/spool", 0), &spool("/spool", 14)),
            vec![spool("/spool", 0)]
        );
        assert_eq!(
            rewinds(&spool("/other", 0), &spool("/spool", 14)),
            vec![spool("/spool", 14)],
            "another spool file"
        );
    }

    /// The ledger #782 starts from, left by a first engine, `first`, whose
    /// `source` reads A, then (after `grow_b`) B, then (after `grow_c`) C:
    /// - A, the lowest range: left mid-pipeline when `a_row` is set (as
    ///   [`leave_a_lower_range_and_a_verified_one_above_it`] leaves it), or
    ///   read and dropped with no row at all, for a test to write its own;
    /// - B: VERIFIED, its commit refused;
    /// - C: left mid-pipeline, its seal refused.
    async fn leave_three_ranges(
        first: &mut Engine,
        source: SourceType,
        a_row: bool,
        grow_b: impl FnOnce(),
        grow_c: impl FnOnce(),
    ) {
        use BatchState::*;
        use LedgerWrite::To;
        if a_row {
            leave_a_lower_range_and_a_verified_one_above_it(
                first,
                source.clone(),
                LostDecision::DecisionFailed,
                grow_b,
            )
            .await;
        } else {
            read_and_drop(first.adapters.get_mut(&source).unwrap().as_mut()).await;
            grow_b();
            FaultyLedger::install(first, &[To(SourceCommitted)]).await;
            assert!(
                first.process_once(source.clone()).await.is_err(),
                "B verifies and its commit write fails"
            );
        }
        // B's commit is retried after C's pass (#624); refused again, the
        // ledger keeps B VERIFIED, as the crash left it.
        FaultyLedger::install(first, &[To(Sealed), To(SourceCommitted)]).await;
        grow_c();
        assert!(
            first.process_once(source).await.is_err(),
            "C's seal write fails"
        );
    }

    /// The state the ledger holds for `batch_id`.
    async fn state_of(engine: &Engine, batch_id: &str) -> BatchState {
        engine
            .store
            .get_batch(batch_id)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("the ledger has no row {batch_id}"))
            .state
    }

    /// One file of three lines, A [0, 7), B [7, 14) and C [14, 21), left by a
    /// crash as [`leave_three_ranges`] leaves them (#782), and the engines
    /// that restart on it: each one the same ledger and object store, a
    /// fresh process seeded from the ledger alone.
    struct ThreeLines {
        dir: tempfile::TempDir,
        input: std::path::PathBuf,
        url: String,
        backend: Arc<vtop_upload::MockBackend>,
        tenant: &'static str,
    }

    impl ThreeLines {
        async fn left_by_a_crash(tenant: &'static str, a_row: bool) -> Self {
            use BatchState::*;
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("in.log");
            std::fs::write(&input, "line 1\n").unwrap(); // A: [0, 7)
            let url = format!("sqlite://{}", dir.path().join("state.db").display());
            let fixture = Self {
                dir,
                input,
                url,
                backend: Arc::new(vtop_upload::MockBackend::new()),
                tenant,
            };
            let append = |line: &str| {
                let mut f = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&fixture.input)
                    .unwrap();
                writeln!(f, "{line}").unwrap();
            };
            let mut first = fixture.engine("work-1", |_| {}).await;
            leave_three_ranges(
                &mut first,
                SourceType::File,
                a_row,
                || append("line 2"), // B: [7, 14)
                || append("line 3"), // C: [14, 21)
            )
            .await;
            if a_row {
                assert_eq!(row_at(&first, 0).await.state, Batching);
            }
            let b = row_at(&first, 7).await;
            assert_eq!((unit_range(&b), b.state), ((7, 14), Verified));
            let c = row_at(&first, 14).await;
            assert_eq!((unit_range(&c), c.state), ((14, 21), Batching));
            drop(first);
            fixture
        }

        async fn engine(&self, work: &str, tweak: impl FnOnce(&mut VtopConfig)) -> Engine {
            let mut cfg = file_config(
                self.dir.path().join(work).to_str().unwrap(),
                &self.url,
                vec![self.input.to_string_lossy().into_owned()],
                "mock",
            );
            cfg.engine.tenant = self.tenant.into();
            cfg.batching.max_batch_age_seconds = 3_600;
            tweak(&mut cfg);
            let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            engine.backend = self.backend.clone();
            engine
        }

        /// A restart whose store refuses A's replay decision: recovery visits
        /// rows oldest first, so the first FAILED write it makes is A's, and
        /// C's lands.
        async fn restart_refusing_a(
            &self,
            work: &str,
            tweak: impl FnOnce(&mut VtopConfig),
        ) -> (Engine, RecoverySummary) {
            let mut engine = self.engine(work, tweak).await;
            FaultyLedger::install(&mut engine, &[LedgerWrite::To(BatchState::Failed)]).await;
            let summary = engine.recover().await.unwrap();
            assert_ne!(
                row_at(&engine, 0).await.state,
                BatchState::ReplayRequired,
                "the refused write kept A's replay decision out of the ledger"
            );
            assert_eq!(
                row_at(&engine, 7).await.state,
                BatchState::Verified,
                "B is held back above A: {summary:?}"
            );
            assert_eq!(
                row_at(&engine, 14).await.state,
                BatchState::ReplayRequired,
                "C's replay decision is recorded: {summary:?}"
            );
            (engine, summary)
        }

        /// Where the file's read head stands for C's range after recovery.
        async fn head_at_c(&self, engine: &Engine) -> Option<i128> {
            let c = row_at(engine, 14).await;
            engine
                .adapters
                .get(&SourceType::File)
                .unwrap()
                .read_position(&c.progress_start)
        }
    }

    /// The sum of the counter `name`'s series that carry every label of
    /// `labels`.
    fn counter_value(name: &str, labels: &[(&str, &str)]) -> u64 {
        let mx = telemetry::init().unwrap();
        mx.registry
            .gather()
            .iter()
            .filter(|f| f.name() == name)
            .flat_map(|f| f.get_metric().iter())
            .filter(|m| {
                labels.iter().all(|(name, value)| {
                    m.get_label()
                        .iter()
                        .any(|l| l.name() == *name && l.value() == *value)
                })
            })
            .map(|m| m.get_counter().get_value() as u64)
            .sum()
    }

    /// Log lines a test reads back: the fmt layer's text, without colour.
    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLogs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl CapturedLogs {
        /// Capture WARN and above on this thread until the guard drops (a
        /// `#[tokio::test]` runs its tasks on the one thread).
        fn start() -> (Self, tracing::subscriber::DefaultGuard) {
            Self::start_at(tracing::Level::WARN)
        }

        /// Capture `level` and above on this thread until the guard drops.
        fn start_at(level: tracing::Level) -> (Self, tracing::subscriber::DefaultGuard) {
            let logs = Self::default();
            let writer = logs.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_writer(move || writer.clone())
                .with_ansi(false)
                .with_max_level(level)
                .finish();
            // Whether an event's callsite is recorded at all is decided once for
            // the process, the first time any thread reaches it, and cached. With
            // exactly one dispatcher registered, `tracing` asks only the default of
            // the thread that got there first: when that is another test with no
            // subscriber of its own, the callsite is cached as never wanted and
            // this capture misses the line. A second dispatcher, kept for the life
            // of the process, means there is never exactly one (as `otel` does for
            // spans, #791). It wants nothing, so it records nothing.
            static ALWAYS_A_SECOND: std::sync::OnceLock<tracing::Dispatch> =
                std::sync::OnceLock::new();
            ALWAYS_A_SECOND.get_or_init(|| {
                tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default())
            });
            (logs, tracing::subscriber::set_default(subscriber))
        }

        fn lines(&self) -> Vec<String> {
            String::from_utf8_lossy(&self.0.lock().unwrap())
                .lines()
                .map(str::to_owned)
                .collect()
        }

        /// The one line that contains `phrase`.
        fn line(&self, phrase: &str) -> String {
            let lines: Vec<_> = self
                .lines()
                .into_iter()
                .filter(|line| line.contains(phrase))
                .collect();
            assert_eq!(
                lines.len(),
                1,
                "one line saying {phrase:?}; the log was:\n{}",
                self.lines().join("\n")
            );
            lines.into_iter().next().unwrap()
        }
    }

    /// #782, the issue's sequence: A [0, 7) is held because its replay
    /// decision cannot be recorded, B [7, 14) is VERIFIED and held back, C
    /// [14, 21) is replayed. C's rewind moved the read head to 14, the
    /// running pipeline archived and committed [14, 21), and A was never
    /// archived. C's rewind starts at A instead, and the pipeline reads A, B
    /// and C again in order.
    #[tokio::test]
    async fn a_range_held_by_recovery_is_not_passed_by_the_running_pipeline() {
        let fixture = ThreeLines::left_by_a_crash("held-782-file", true).await;
        let (mut second, _) = fixture.restart_refusing_a("work-2", |_| {}).await;
        let head = fixture.head_at_c(&second).await;
        second.process_once(SourceType::File).await.unwrap();
        assert_committed_without_a_gap("a held A below a replayed C", &second, 21).await;
        assert_ne!(
            head,
            Some(14),
            "C's rewind moved the read head past the held A [0, 7)"
        );
        assert_eq!(
            row_at(&second, 7).await.state,
            BatchState::SourceCommitted,
            "B settles once the source has committed past it"
        );
    }

    /// #782 for a Kafka partition, which resumes from the ledger's frontier
    /// (#614): C's rewind put the partition's next offset at C, and the
    /// commit of C moved the frontier past A.
    #[tokio::test]
    async fn a_kafka_range_held_by_recovery_is_not_passed_by_the_running_pipeline() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let backend = Arc::new(vtop_upload::MockBackend::new());
        let log_end = Arc::new(std::sync::atomic::AtomicI64::new(1)); // A: offset 0
        let engine = |work: &str| {
            let cfg = {
                let mut cfg = file_config(
                    dir.path().join(work).to_str().unwrap(),
                    &url,
                    Vec::new(),
                    "mock",
                );
                cfg.batching.max_batch_age_seconds = 3_600;
                cfg.sources.file = None;
                cfg
            };
            let backend = backend.clone();
            let log_end = log_end.clone();
            async move {
                let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                    .await
                    .unwrap();
                engine.backend = backend;
                let partition =
                    LedgerFrontierPartition::seeded(engine.store.as_ref(), log_end).await;
                engine
                    .adapters
                    .insert(SourceType::Kafka, Box::new(partition));
                engine
            }
        };

        let mut first = engine("work-1").await;
        leave_three_ranges(
            &mut first,
            SourceType::Kafka,
            true,
            || log_end.store(2, std::sync::atomic::Ordering::SeqCst), // B: offset 1
            || log_end.store(3, std::sync::atomic::Ordering::SeqCst), // C: offset 2
        )
        .await;
        assert_eq!(row_at(&first, 0).await.state, BatchState::Batching);
        assert_eq!(row_at(&first, 1).await.state, BatchState::Verified);
        assert_eq!(row_at(&first, 2).await.state, BatchState::Batching);
        drop(first);

        let mut second = engine("work-2").await;
        FaultyLedger::install(&mut second, &[LedgerWrite::To(BatchState::Failed)]).await;
        let summary = second.recover().await.unwrap();
        assert_eq!(
            row_at(&second, 2).await.state,
            BatchState::ReplayRequired,
            "{summary:?}"
        );
        assert_eq!(
            row_at(&second, 1).await.state,
            BatchState::Verified,
            "{summary:?}"
        );
        second.process_once(SourceType::Kafka).await.unwrap();
        assert_committed_without_a_gap("kafka: a held offset 0 below a replayed 2", &second, 3)
            .await;
        drop(second);

        // The partition's frontier is past offset 1 now, so B commits.
        let mut third = engine("work-3").await;
        third.recover().await.unwrap();
        assert_eq!(row_at(&third, 1).await.state, BatchState::SourceCommitted);
        assert_committed_without_a_gap("kafka, after a restart", &third, 3).await;
    }

    /// #782: the store refuses A's decision at one start and records it at
    /// the next, before any pass ran. The second start replays A and C from
    /// A, holds B back, and the pass that follows archives everything.
    #[tokio::test]
    async fn a_held_range_whose_decision_lands_at_the_next_start_is_read_from_its_start() {
        use BatchState::*;
        let fixture = ThreeLines::left_by_a_crash("held-782-later", true).await;
        let (second, _) = fixture.restart_refusing_a("work-2", |_| {}).await;
        drop(second);

        let mut third = fixture.engine("work-3", |_| {}).await;
        let summary = third.recover().await.unwrap();
        assert_eq!(row_at(&third, 0).await.state, ReplayRequired, "{summary:?}");
        assert_eq!(row_at(&third, 7).await.state, Verified, "{summary:?}");
        assert_eq!(
            row_at(&third, 14).await.state,
            ReplayRequired,
            "{summary:?}"
        );
        let a = row_at(&third, 0).await;
        assert_eq!(
            third
                .adapters
                .get(&SourceType::File)
                .unwrap()
                .read_position(&a.progress_start),
            Some(0),
            "A is read again from its start"
        );
        third.process_once(SourceType::File).await.unwrap();
        assert_committed_without_a_gap("A's decision recorded late", &third, 21).await;
        drop(third);

        let mut fourth = fixture.engine("work-4", |_| {}).await;
        fourth.recover().await.unwrap();
        assert_eq!(row_at(&fourth, 7).await.state, SourceCommitted);
        assert_committed_without_a_gap("A's decision recorded late, restarted", &fourth, 21).await;
    }

    /// #782: nothing of the hold outlives the process but the ledger rows.
    /// A restart after the pass that read A, B and C again retires A's and
    /// C's old rows, rewinds nothing, and leaves no gap.
    #[tokio::test]
    async fn a_restart_after_the_held_range_was_read_again_retires_its_old_rows() {
        let fixture = ThreeLines::left_by_a_crash("held-782-retire", true).await;
        let (mut second, _) = fixture.restart_refusing_a("work-2", |_| {}).await;
        second.process_once(SourceType::File).await.unwrap();
        drop(second);

        let mut third = fixture.engine("work-3", |_| {}).await;
        let summary = third.recover().await.unwrap();
        assert_committed_without_a_gap("restarted after the re-read", &third, 21).await;
        assert_eq!(summary.superseded, 2, "A's and C's old rows: {summary:?}");
        assert_eq!(summary.replay_required, 0, "{summary:?}");
        assert_eq!(summary.still_pending, 0, "{summary:?}");
    }

    /// #782: the store refuses A's decision at two starts in a row. The hold
    /// is derived again from the ledger alone at the second, C's rewind is
    /// lowered to A again, and the pass leaves no gap.
    #[tokio::test]
    async fn a_hold_is_derived_again_at_a_restart_whose_store_still_refuses() {
        let fixture = ThreeLines::left_by_a_crash("held-782-again", true).await;
        let (second, _) = fixture.restart_refusing_a("work-2", |_| {}).await;
        drop(second);
        let (mut third, _) = fixture.restart_refusing_a("work-3", |_| {}).await;
        let head = fixture.head_at_c(&third).await;
        third.process_once(SourceType::File).await.unwrap();
        assert_committed_without_a_gap("refused at two starts", &third, 21).await;
        assert_ne!(head, Some(14), "C's rewind moved the read head past A");
    }

    /// #782 with `delete_after_commit`: the commit of C reached the end of
    /// the file and the file was deleted with A's bytes unarchived, so they
    /// could not even be read again.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_held_range_is_archived_before_its_file_is_deleted() {
        let fixture = ThreeLines::left_by_a_crash("held-782-delete", true).await;
        let deleting = |cfg: &mut VtopConfig| {
            let file = cfg.sources.file.as_mut().unwrap();
            file.delete_after_commit = true;
            file.delete_quiet_seconds = 0;
            file.delete_without_open_check = true;
        };
        let (mut second, _) = fixture.restart_refusing_a("work-2", deleting).await;
        let text = std::fs::read_to_string(&fixture.input).unwrap();
        assert!(
            text.starts_with("line 1\n"),
            "A's bytes are in the file after recovery: {text:?}"
        );
        second.process_once(SourceType::File).await.unwrap();
        let deleted = !fixture.input.exists();
        assert_committed_without_a_gap(
            &format!("delete_after_commit, file deleted: {deleted}"),
            &second,
            21,
        )
        .await;
    }

    /// #782 for a file rotated away while the engine was down (review of
    /// #785): its ranges are read again only through a rewind (#621), which
    /// finds the file under its new name. Leaving C's rewind out left both A
    /// and C unread; lowered to A, the rewind reads them both again from
    /// the rotated file.
    #[tokio::test]
    async fn a_held_range_of_a_file_rotated_away_is_read_again_with_the_range_above_it() {
        let fixture = ThreeLines::left_by_a_crash("held-782-rotated", true).await;
        std::fs::rename(&fixture.input, fixture.dir.path().join("in.log.1")).unwrap();
        std::fs::write(&fixture.input, "").unwrap();
        let (mut second, summary) = fixture.restart_refusing_a("work-2", |_| {}).await;
        for _ in 0..3 {
            second.process_once(SourceType::File).await.unwrap();
        }
        assert_committed_without_a_gap(
            &format!("a held A in a rotated file: {summary:?}"),
            &second,
            21,
        )
        .await;
    }

    /// #782 for a range held because a newer release wrote it (#671): A is
    /// VERIFIED with a manifest this engine cannot read, B VERIFIED above
    /// it, C left mid-pipeline. C's rewind starts at A, the pass archives
    /// A's bytes again, and the next start retires A as SUPERSEDED.
    #[tokio::test]
    async fn a_range_held_for_a_newer_manifest_is_not_passed_by_the_running_pipeline() {
        use BatchState::*;
        let tenant = "held-782-newer";
        let fixture = ThreeLines::left_by_a_crash(tenant, false).await;
        // A: the bytes a newer release's engine read and verified, its
        // manifest pinned and carrying the self-hash the ledger recorded.
        let writer = fixture.engine("work-newer", |_| {}).await;
        let b = row_at(&writer, 7).await;
        let at = |marker: &ProgressMarker, start: u64, end: u64| match marker.clone() {
            ProgressMarker::File {
                path,
                inode,
                file_size,
                mtime,
                ctime,
                content_fingerprint,
                ..
            } => ProgressMarker::File {
                path,
                inode,
                start_byte: start,
                end_byte: end,
                file_size,
                mtime,
                ctime,
                prefix_digest: None,
                content_fingerprint,
                tail_fingerprint: None,
            },
            other => panic!("not a file marker: {other:?}"),
        };
        let newer_uri = "s3://telemetry-data/newer-782.manifest.json";
        let newer_hash = "cd".repeat(32);
        let staged = fixture.dir.path().join("newer-782.json");
        std::fs::write(
            &staged,
            serde_json::to_vec(&serde_json::json!({
                "protocol": "VTOP",
                "version": "0.9",
                "batch_id": "newer-782",
                "manifest": {"uri": newer_uri, "sha256": newer_hash},
            }))
            .unwrap(),
        )
        .unwrap();
        let stored = fixture
            .backend
            .put_manifest(&staged, newer_uri, None)
            .await
            .unwrap();
        let newer = BatchRecord {
            batch_id: "newer-782".into(),
            state: Batching,
            progress_start: at(&b.progress_start, 0, 0),
            progress_end: at(&b.progress_end, 0, 7),
            manifest_uri: Some(newer_uri.into()),
            manifest_sha256: Some(newer_hash.clone()),
            manifest_version_id: stored.version_id,
            owner: None,
            lease_expires_at: None,
            ..b.clone()
        };
        writer.store.save_batch_state(&newer).await.unwrap();
        for state in [
            Sealed,
            Compressed,
            Checksummed,
            ObjectUploaded,
            ManifestUploaded,
            Verified,
        ] {
            writer
                .store
                .update_batch_state(&newer.batch_id, state, &BatchPatch::default())
                .await
                .unwrap();
        }
        drop(writer);

        let held_before = counter_value(
            "vtop_recovery_held_total",
            &[("tenant", tenant), ("reason", "newer_manifest")],
        );
        let lowered_before = counter_value(
            "vtop_recovery_rewinds_lowered_total",
            &[("tenant", tenant), ("source_type", "file")],
        );
        let mut second = fixture.engine("work-2", |_| {}).await;
        let summary = second.recover().await.unwrap();
        assert_eq!(
            state_of(&second, "newer-782").await,
            Verified,
            "{summary:?}"
        );
        assert_eq!(row_at(&second, 7).await.state, Verified, "{summary:?}");
        assert_eq!(
            row_at(&second, 14).await.state,
            ReplayRequired,
            "{summary:?}"
        );
        let head = fixture.head_at_c(&second).await;
        second.process_once(SourceType::File).await.unwrap();
        assert_committed_without_a_gap("a newer release's A below a replayed C", &second, 21).await;
        assert_ne!(head, Some(14), "C's rewind moved the read head past A");
        assert_eq!(
            counter_value(
                "vtop_recovery_held_total",
                &[("tenant", tenant), ("reason", "newer_manifest")],
            ) - held_before,
            1,
            "the hold is counted by its reason"
        );
        assert_eq!(
            counter_value(
                "vtop_recovery_rewinds_lowered_total",
                &[("tenant", tenant), ("source_type", "file")],
            ) - lowered_before,
            1,
            "C's lowered rewind is counted"
        );
        drop(second);

        let mut third = fixture.engine("work-3", |_| {}).await;
        let summary = third.recover().await.unwrap();
        assert_eq!(
            state_of(&third, "newer-782").await,
            Superseded,
            "{summary:?}"
        );
        assert_committed_without_a_gap("a newer release's A, restarted", &third, 21).await;
    }

    fn reach_the_capture_probe() {
        tracing::warn!(target: "vtop_cli::engine", "captured logs probe");
    }

    /// `a_hold_and_a_lowered_rewind_are_logged_and_counted` failed now and
    /// then in a full `cargo test` run and passed alone: another test running
    /// recovery beside it, with no subscriber of its own, reached the
    /// recovery log lines first, and with one dispatcher registered `tracing`
    /// cached them as never wanted, so the capture read nothing. Here the
    /// other thread is made to reach the line first.
    #[test]
    fn a_line_first_reached_on_another_thread_is_still_captured_here() {
        let (logs, guard) = CapturedLogs::start();
        std::thread::spawn(reach_the_capture_probe).join().unwrap();
        reach_the_capture_probe();
        drop(guard);
        logs.line("captured logs probe");
    }

    /// #782: the hold and the lowered rewind each say what happened, what
    /// the engine did and what to do, with their identifiers as fields, and
    /// each is counted.
    #[tokio::test]
    async fn a_hold_and_a_lowered_rewind_are_logged_and_counted() {
        let tenant = "held-782-messages";
        let fixture = ThreeLines::left_by_a_crash(tenant, true).await;
        let held_before = counter_value(
            "vtop_recovery_held_total",
            &[
                ("tenant", tenant),
                ("source_type", "file"),
                ("reason", "ledger_write_failed"),
            ],
        );
        let lowered_before = counter_value(
            "vtop_recovery_rewinds_lowered_total",
            &[("tenant", tenant), ("source_type", "file")],
        );
        let (logs, guard) = CapturedLogs::start();
        let (second, _) = fixture.restart_refusing_a("work-2", |_| {}).await;
        drop(guard);
        let a = row_at(&second, 0).await;
        let path = fixture.input.to_string_lossy().into_owned();

        let held = logs.line("recovery could not record the replay decision");
        for part in [
            "ERROR".to_owned(),
            format!("batch_id={}", a.batch_id),
            "source_type=file".to_owned(),
            format!("source_name={path}"),
            "start=0".to_owned(),
            "end=7".to_owned(),
            "error=".to_owned(),
            "did not hand it back on its own".to_owned(),
            "will not commit any range of the same source above it".to_owned(),
            "a rewind of a range above it starts at it instead".to_owned(),
            "Check the state store".to_owned(),
        ] {
            assert!(held.contains(&part), "{part:?} is missing from: {held}");
        }
        let lowered = logs.line("recovery is rewinding");
        for part in [
            "WARN".to_owned(),
            "source_type=file".to_owned(),
            format!("source_name={path}"),
            "rewind_start=14".to_owned(),
            "held_start=0".to_owned(),
            "none is skipped".to_owned(),
        ] {
            assert!(
                lowered.contains(&part),
                "{part:?} is missing from: {lowered}"
            );
        }
        assert_eq!(
            counter_value(
                "vtop_recovery_held_total",
                &[
                    ("tenant", tenant),
                    ("source_type", "file"),
                    ("reason", "ledger_write_failed"),
                ],
            ) - held_before,
            1
        );
        assert_eq!(
            counter_value(
                "vtop_recovery_rewinds_lowered_total",
                &[("tenant", tenant), ("source_type", "file")],
            ) - lowered_before,
            1
        );
    }

    /// A mock store whose manifest writes take `delay`, and which records
    /// when each object check started and each manifest write ended.
    struct SlowManifests {
        inner: Arc<vtop_upload::MockBackend>,
        delay: Duration,
        /// Answer the object check with a throttle, and refuse the manifest.
        throttle_check_refuse_manifest: bool,
        object_checks: std::sync::Mutex<Vec<Instant>>,
        manifest_puts: std::sync::Mutex<Vec<Instant>>,
    }

    #[async_trait::async_trait]
    impl UploadBackend for SlowManifests {
        async fn put_object(
            &self,
            local_path: &std::path::Path,
            object_uri: &str,
            checksum: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::StoredObject, VtopError> {
            self.inner
                .put_object(local_path, object_uri, checksum)
                .await
        }
        async fn put_manifest(
            &self,
            local_path: &std::path::Path,
            manifest_uri: &str,
            checksum: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::StoredManifest, VtopError> {
            tokio::time::sleep(self.delay).await;
            if self.throttle_check_refuse_manifest {
                return Err(VtopError::Upload(format!("test: {manifest_uri} refused")));
            }
            let stored = self
                .inner
                .put_manifest(local_path, manifest_uri, checksum)
                .await;
            self.manifest_puts.lock().unwrap().push(Instant::now());
            stored
        }
        async fn head_object(&self, uri: &str) -> Result<vtop_upload::ObjectHead, VtopError> {
            self.inner.head_object(uri).await
        }
        async fn get_object(&self, uri: &str) -> Result<Vec<u8>, VtopError> {
            self.inner.get_object(uri).await
        }
        async fn get_object_bounded(&self, uri: &str, max: usize) -> Result<Vec<u8>, VtopError> {
            self.inner.get_object_bounded(uri, max).await
        }
        async fn verify_object(
            &self,
            uri: &str,
            size: u64,
            expected: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::VerificationResult, VtopError> {
            if !uri.ends_with(".manifest.json") {
                self.object_checks.lock().unwrap().push(Instant::now());
                if self.throttle_check_refuse_manifest {
                    return Err(VtopError::UploadThrottled(format!("test: {uri} throttled")));
                }
            }
            self.inner.verify_object(uri, size, expected).await
        }
        async fn delete_object(&self, uri: &str) -> Result<(), VtopError> {
            self.inner.delete_object(uri).await
        }
        fn backend_name(&self) -> &'static str {
            "slow-manifests"
        }
        fn supports_checksum_verification(&self) -> bool {
            true
        }
        fn supports_multipart(&self) -> bool {
            false
        }
        fn reports_absent_objects(&self) -> bool {
            true
        }
    }

    /// The object's check is sent beside the manifest write, not after it:
    /// on a long link the manifest PUT and the object HEAD then cost one
    /// round trip, not two. The batch still verifies and commits.
    #[tokio::test]
    async fn the_object_check_runs_while_the_manifest_is_written() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\nline 2\n").unwrap();
        let cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let store = Arc::new(SlowManifests {
            inner: Arc::new(vtop_upload::MockBackend::new()),
            delay: Duration::from_millis(300),
            throttle_check_refuse_manifest: false,
            object_checks: std::sync::Mutex::new(Vec::new()),
            manifest_puts: std::sync::Mutex::new(Vec::new()),
        });
        engine.backend = store.clone();
        let outcomes = engine.process_once(SourceType::File).await.unwrap();
        assert_eq!(outcomes.len(), 1);
        assert!(outcomes[0].committed, "the batch committed: {outcomes:?}");
        let checked = store.object_checks.lock().unwrap().clone();
        let written = store.manifest_puts.lock().unwrap().clone();
        assert_eq!(checked.len(), 1, "one object check: {checked:?}");
        assert_eq!(written.len(), 1, "one manifest write: {written:?}");
        assert!(
            checked[0] < written[0],
            "the object check was sent only after the manifest write ended"
        );
    }

    /// Review of #892: a throttle the store answered the object check with
    /// is counted for the width controller (#102) even when the batch fails
    /// first, at its manifest upload, and never joins the check's task.
    #[tokio::test]
    async fn a_throttled_object_check_counts_though_the_manifest_upload_failed_first() {
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.log");
        std::fs::write(&input, "line 1\n").unwrap();
        let cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = Arc::new(SlowManifests {
            inner: Arc::new(vtop_upload::MockBackend::new()),
            delay: Duration::from_millis(100),
            throttle_check_refuse_manifest: true,
            object_checks: std::sync::Mutex::new(Vec::new()),
            manifest_puts: std::sync::Mutex::new(Vec::new()),
        });
        let before = engine.throttles.load(Ordering::Relaxed);
        let outcomes = engine.process_once(SourceType::File).await.unwrap();
        assert_eq!(outcomes[0].final_state, BatchState::Failed, "{outcomes:?}");
        assert_eq!(
            engine.throttles.load(Ordering::Relaxed) - before,
            1,
            "the object check's throttle was dropped with its task"
        );
    }

    /// A versioned store whose bucket versioning can be suspended under a
    /// running engine. Suspended, it still stores what is put (S3 keeps a
    /// `null` version) but returns no version id, and GetBucketVersioning
    /// answers that versioning is not enabled. `suspend_at_manifest` suspends
    /// it at the next manifest PUT: the object went in versioned, the
    /// manifest does not. Every PUT and versioning check is counted.
    #[derive(Default)]
    struct SuspendableVersioning {
        inner: Arc<vtop_upload::MockBackend>,
        suspended: std::sync::atomic::AtomicBool,
        suspend_at_manifest: std::sync::atomic::AtomicBool,
        object_puts: std::sync::atomic::AtomicUsize,
        manifest_puts: std::sync::atomic::AtomicUsize,
        versioning_checks: std::sync::atomic::AtomicUsize,
    }

    impl SuspendableVersioning {
        fn set_suspended(&self, on: bool) {
            self.suspended.store(on, Ordering::SeqCst);
        }
        fn suspended(&self) -> bool {
            self.suspended.load(Ordering::SeqCst)
        }
        /// (objects put, manifests put, versioning checks).
        fn counts(&self) -> (usize, usize, usize) {
            (
                self.object_puts.load(Ordering::SeqCst),
                self.manifest_puts.load(Ordering::SeqCst),
                self.versioning_checks.load(Ordering::SeqCst),
            )
        }
    }

    #[async_trait::async_trait]
    impl UploadBackend for SuspendableVersioning {
        async fn put_object(
            &self,
            local_path: &std::path::Path,
            object_uri: &str,
            checksum: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::StoredObject, VtopError> {
            self.object_puts.fetch_add(1, Ordering::SeqCst);
            let mut stored = self
                .inner
                .put_object(local_path, object_uri, checksum)
                .await?;
            if self.suspended() {
                stored.version_id = None;
            }
            Ok(stored)
        }
        async fn put_manifest(
            &self,
            local_path: &std::path::Path,
            manifest_uri: &str,
            checksum: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::StoredManifest, VtopError> {
            self.manifest_puts.fetch_add(1, Ordering::SeqCst);
            if self.suspend_at_manifest.swap(false, Ordering::SeqCst) {
                self.set_suspended(true);
            }
            let mut stored = self
                .inner
                .put_manifest(local_path, manifest_uri, checksum)
                .await?;
            if self.suspended() {
                stored.version_id = None;
            }
            Ok(stored)
        }
        async fn get_manifest_pinned(
            &self,
            manifest_uri: &str,
            version_id: &str,
            max_bytes: usize,
        ) -> Result<Vec<u8>, VtopError> {
            self.inner
                .get_manifest_pinned(manifest_uri, version_id, max_bytes)
                .await
        }
        fn supports_object_versions(&self) -> bool {
            true
        }
        async fn bucket_versioning(
            &self,
            _bucket: &str,
        ) -> Result<vtop_upload::BucketFeature, VtopError> {
            self.versioning_checks.fetch_add(1, Ordering::SeqCst);
            Ok(if self.suspended() {
                vtop_upload::BucketFeature::NotEnabled
            } else {
                vtop_upload::BucketFeature::Enabled
            })
        }
        async fn head_object(&self, uri: &str) -> Result<vtop_upload::ObjectHead, VtopError> {
            self.inner.head_object(uri).await
        }
        async fn get_object(&self, uri: &str) -> Result<Vec<u8>, VtopError> {
            self.inner.get_object(uri).await
        }
        async fn get_object_bounded(&self, uri: &str, max: usize) -> Result<Vec<u8>, VtopError> {
            self.inner.get_object_bounded(uri, max).await
        }
        async fn verify_object(
            &self,
            uri: &str,
            size: u64,
            expected: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::VerificationResult, VtopError> {
            self.inner.verify_object(uri, size, expected).await
        }
        async fn delete_object(&self, uri: &str) -> Result<(), VtopError> {
            self.inner.delete_object(uri).await
        }
        fn backend_name(&self) -> &'static str {
            "mock"
        }
        fn supports_checksum_verification(&self) -> bool {
            true
        }
        fn supports_multipart(&self) -> bool {
            false
        }
        fn reports_absent_objects(&self) -> bool {
            true
        }
    }

    /// The external tamper evaluation of v0.10.2: with
    /// `upload.require_object_versioning` set, versioning suspended under a
    /// running engine (which had checked the bucket at startup) made every
    /// retry put another manifest, each failing "manifest upload returned no
    /// object version to pin": 10 objects in 25 s, nothing committed. A PUT
    /// with no version is the bucket's state, not a transient failure: the
    /// engine stops writing to the bucket, checks its versioning on a bounded
    /// backoff, and resumes once it is enabled. Here the suspension is seen
    /// at the object PUT (`at_manifest` false) or, when it lands between the
    /// two PUTs, at the manifest PUT: either way the store gets that one
    /// write and nothing more, however many times the range is retried.
    #[tokio::test]
    async fn suspended_versioning_under_a_running_engine_stops_writes_until_it_is_enabled() {
        for at_manifest in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("in.log");
            std::fs::write(&input, "line 1\n").unwrap();
            let cfg = file_config(
                dir.path().join("work").to_str().unwrap(),
                &format!("sqlite://{}", dir.path().join("state.db").display()),
                vec![input.to_string_lossy().into_owned()],
                "mock",
            );
            let backend = Arc::new(SuspendableVersioning::default());
            let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            engine.config.upload.require_object_versioning = true;
            engine.backend = backend.clone();
            // A running engine: the bucket passed the startup check.
            engine.preflight_buckets().await.unwrap();
            let out = engine.process_once(SourceType::File).await.unwrap();
            assert!(out.iter().all(|o| o.committed), "{out:?}");

            let (logs, guard) = CapturedLogs::start();
            if at_manifest {
                backend.suspend_at_manifest.store(true, Ordering::SeqCst);
            } else {
                backend.set_suspended(true);
            }
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&input)
                .unwrap();
            writeln!(f, "line 2").unwrap();
            drop(f);
            let before = backend.counts();
            for retry in 0..10 {
                let out = engine.process_once(SourceType::File).await.unwrap();
                assert!(
                    out.iter().all(|o| !o.committed),
                    "[at_manifest {at_manifest}] retry {retry}: nothing commits while \
                     versioning is off: {out:?}"
                );
            }
            let after = backend.counts();
            let (objects, manifests, checks) =
                (after.0 - before.0, after.1 - before.1, after.2 - before.2);
            if at_manifest {
                assert_eq!(
                    (objects, manifests),
                    (1, 1),
                    "the one batch in flight wrote its object and its manifest, then nothing"
                );
                assert_eq!(checks, 0, "the manifest's missing version is enough");
            } else {
                assert_eq!(
                    (objects, manifests),
                    (1, 0),
                    "the one batch in flight wrote its object, no manifest, then nothing"
                );
                assert_eq!(
                    checks, 1,
                    "one check confirmed the object's missing version"
                );
            }
            let paused = logs.line("bucket_versioning_paused");
            assert!(
                paused.contains("ERROR")
                    && paused.contains("returned no object version")
                    && paused.contains("stopped writing to the bucket")
                    && paused.contains("re-enable versioning on bucket"),
                "{paused}"
            );
            assert_eq!(engine.versioning_pauses.paused(), 1);

            // The next check, still suspended: no write, the pause holds.
            engine.versioning_pauses.make_due();
            let before = backend.counts();
            let out = engine.process_once(SourceType::File).await.unwrap();
            assert!(out.iter().all(|o| !o.committed), "{out:?}");
            let after = backend.counts();
            assert_eq!(
                (after.0 - before.0, after.1 - before.1, after.2 - before.2),
                (0, 0, 1),
                "a due check asks the store and writes nothing"
            );
            assert_eq!(engine.versioning_pauses.paused(), 1);
            drop(guard);

            // Versioning enabled again: the next due check resumes, the
            // range commits.
            backend.set_suspended(false);
            engine.versioning_pauses.make_due();
            let out = engine.process_once(SourceType::File).await.unwrap();
            assert!(
                !out.is_empty() && out.iter().all(|o| o.committed),
                "[at_manifest {at_manifest}] {out:?}"
            );
            assert_eq!(engine.versioning_pauses.paused(), 0);
        }
    }

    /// A store whose objects exist but cannot be read back to verify.
    struct UnreadableObjects(Arc<vtop_upload::MockBackend>);

    #[async_trait::async_trait]
    impl UploadBackend for UnreadableObjects {
        async fn put_object(
            &self,
            local_path: &std::path::Path,
            object_uri: &str,
            checksum: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::StoredObject, VtopError> {
            self.0.put_object(local_path, object_uri, checksum).await
        }
        async fn put_manifest(
            &self,
            local_path: &std::path::Path,
            manifest_uri: &str,
            checksum: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::StoredManifest, VtopError> {
            self.0
                .put_manifest(local_path, manifest_uri, checksum)
                .await
        }
        async fn head_object(&self, uri: &str) -> Result<vtop_upload::ObjectHead, VtopError> {
            self.0.head_object(uri).await
        }
        async fn get_object(&self, uri: &str) -> Result<Vec<u8>, VtopError> {
            self.0.get_object(uri).await
        }
        async fn get_object_bounded(&self, uri: &str, max: usize) -> Result<Vec<u8>, VtopError> {
            self.0.get_object_bounded(uri, max).await
        }
        async fn verify_object(
            &self,
            uri: &str,
            _size: u64,
            _expected: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::VerificationResult, VtopError> {
            Err(VtopError::Upload(format!(
                "get_object {uri}: connection reset"
            )))
        }
        async fn delete_object(&self, uri: &str) -> Result<(), VtopError> {
            self.0.delete_object(uri).await
        }
        fn backend_name(&self) -> &'static str {
            "unreadable"
        }
        fn supports_checksum_verification(&self) -> bool {
            true
        }
        fn supports_multipart(&self) -> bool {
            false
        }
        fn reports_absent_objects(&self) -> bool {
            true
        }
    }

    /// #626: what may be done with a derived key. Only an absent key is
    /// written to, and only an object that verifies STRONGLY against the
    /// batch's digest is reused; damaged bytes and a size-only pass leave the
    /// key alone.
    #[tokio::test]
    async fn a_derived_key_is_reused_only_for_strongly_verified_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("object");
        std::fs::write(&path, b"the batch's bytes\n").unwrap();
        let digest = vtop_core::checksum::sha256_bytes(b"the batch's bytes\n");
        let size = std::fs::metadata(&path).unwrap().len();
        let ck = || Some(ObjectChecksum::new("sha256", &digest));
        let (attempts, throttles) = (AtomicU64::new(0), AtomicU64::new(0));
        let uri = "s3://bucket/x/vtop-src-b0-18-abc.raw";
        let probe = |backend: Arc<vtop_upload::MockBackend>| {
            let (attempts, throttles) = (&attempts, &throttles);
            let ck = ck();
            async move {
                probe_object_key(
                    backend.as_ref(),
                    uri,
                    size,
                    ck,
                    ["default", "file", "raw"],
                    attempts,
                    throttles,
                )
                .await
                .unwrap()
            }
        };

        let strong = Arc::new(vtop_upload::MockBackend::new());
        assert_eq!(probe(strong.clone()).await, KeyProbe::Free);
        strong.put_object(&path, uri, ck()).await.unwrap();
        assert_eq!(probe(strong.clone()).await, KeyProbe::Holds);
        strong.corrupt(uri);
        assert!(
            matches!(probe(strong.clone()).await, KeyProbe::Differs(_)),
            "damaged bytes are neither reused nor written over"
        );

        let limited = Arc::new(vtop_upload::MockBackend::limited());
        limited.put_object(&path, uri, ck()).await.unwrap();
        assert!(
            matches!(probe(limited).await, KeyProbe::SizeOnly(_)),
            "a size-only pass does not prove the bytes are this batch's"
        );
        assert_eq!(throttles.load(Ordering::Relaxed), 0);

        // An object is there but reading it to verify fails: not reused, not
        // written over, and told apart from a refused check.
        let unreadable = UnreadableObjects(Arc::new(vtop_upload::MockBackend::new()));
        unreadable.0.put_object(&path, uri, ck()).await.unwrap();
        let got = probe_object_key(
            &unreadable,
            uri,
            size,
            ck(),
            ["default", "file", "raw"],
            &attempts,
            &throttles,
        )
        .await
        .unwrap();
        assert!(
            matches!(&got, KeyProbe::Unreadable(why) if why.contains("could not be verified")),
            "{got:?}"
        );

        // A HEAD the store refused says nothing about the key: it is not
        // free, so nothing is written to it.
        let refused = Arc::new(
            vtop_upload::MockBackend::new().with_head_fault(vtop_upload::HeadFault::Refused),
        );
        assert!(
            matches!(probe(refused).await, KeyProbe::Unchecked(why) if why.contains("403")),
            "a refused probe falls back to the attempt key"
        );

        // A throttled HEAD is the store asking for less: the batch fails like
        // any other stage, and the throttle is counted.
        let throttled =
            vtop_upload::MockBackend::new().with_head_fault(vtop_upload::HeadFault::Throttled);
        let err = probe_object_key(
            &throttled,
            uri,
            size,
            ck(),
            ["default", "file", "raw"],
            &attempts,
            &throttles,
        )
        .await
        .expect_err("a throttled probe is not an answer");
        assert!(err.is_upload_throttle(), "{err}");
        assert_eq!(throttles.load(Ordering::Relaxed), 1);
    }

    /// #709: the fallback memory stays bounded. Entries older than an hour
    /// are dropped when one is recorded, and at most 4096 are kept, the
    /// oldest going first.
    #[test]
    fn the_lock_fallback_memory_is_bounded_by_age_and_count() {
        let memory = LockFallbacks::default();
        let start = Instant::now();
        memory.record_at("old", "a-old", start);
        let later = start + LOCK_FALLBACK_KEEP + Duration::from_secs(1);
        memory.record_at("new", "a-new", later);
        assert!(
            memory.earlier("old").is_none(),
            "an hour-old entry is dropped"
        );
        assert_eq!(memory.earlier("new").unwrap().0, "a-new");
        for i in 0..LOCK_FALLBACK_MAX + 10 {
            memory.record_at(
                &format!("d{i}"),
                &format!("a{i}"),
                later + Duration::from_millis(i as u64 + 1),
            );
        }
        assert_eq!(memory.len(), LOCK_FALLBACK_MAX);
        assert!(memory.earlier("new").is_none(), "the oldest goes first");
        assert!(memory
            .earlier(&format!("d{}", LOCK_FALLBACK_MAX + 9))
            .is_some());
        assert_eq!(memory.cooldown(), Duration::from_secs(300));
    }

    /// Review of #757: what a probe of the earlier fallback key decides. An
    /// absent key lets a new object be written; an object that differs is
    /// there and not usable; a 403 is not usable either (second review: it
    /// does not prove the upload never landed, so it waits out the
    /// cooldown instead of writing on every replay); a probe the store did
    /// not answer, or an object it could not read, fails the batch rather
    /// than writing on an error.
    #[test]
    fn an_earlier_fallback_probe_writes_only_when_the_key_is_absent() {
        let uri = "s3://b/k.raw";
        let absent = |p| matches!(EarlierFallback::from_probe(uri, p), EarlierFallback::Absent);
        assert!(absent(KeyProbe::Free));
        match EarlierFallback::from_probe(
            uri,
            KeyProbe::Unchecked(
                "the probe failed: https://s/k?X-Amz-Signature=deadbeef: AccessDenied (http 403)"
                    .into(),
            ),
        ) {
            EarlierFallback::Unusable(why) => {
                for part in [
                    "refused to say whether it is there",
                    "AccessDenied (http 403)",
                ] {
                    assert!(why.contains(part), "{why:?} should say {part:?}");
                }
                assert!(!why.contains("deadbeef"), "{why}");
            }
            other => panic!("a 403 does not prove the earlier upload never landed: {other:?}"),
        }
        assert!(matches!(
            EarlierFallback::from_probe(uri, KeyProbe::Differs("other bytes".into())),
            EarlierFallback::Unusable(_)
        ));
        assert!(matches!(
            EarlierFallback::from_probe(uri, KeyProbe::SizeOnly("size only".into())),
            EarlierFallback::Unusable(_)
        ));
        for probe in [
            KeyProbe::Unchecked(
                "the probe failed: https://s/k?X-Amz-Signature=deadbeef: InternalError (http 500)"
                    .into(),
            ),
            KeyProbe::Unreadable("an object is there and could not be verified: timeout".into()),
        ] {
            match EarlierFallback::from_probe(uri, probe) {
                EarlierFallback::Failed(message) => {
                    for part in [uri, "nothing was written", "will be replayed"] {
                        assert!(message.contains(part), "{message:?} should say {part:?}");
                    }
                    assert!(!message.contains("deadbeef"), "{message}");
                }
                other => panic!("a store that did not answer is no reason to write: {other:?}"),
            }
        }
    }

    /// #626: a notice a setting repeats on every batch is logged once, then at
    /// most once per interval, saying how many were suppressed in between.
    #[test]
    fn key_notices_admit_the_first_then_one_per_interval_with_the_suppressed_count() {
        let notices = KeyNotices::every(Duration::from_secs(60));
        let t0 = Instant::now();
        let at = |secs| t0 + Duration::from_secs(secs);
        assert_eq!(
            notices.admit_at("per_attempt", "a", at(0)),
            Some(0),
            "the first is logged"
        );
        assert_eq!(notices.admit_at("per_attempt", "a", at(1)), None);
        assert_eq!(notices.admit_at("per_attempt", "a", at(59)), None);
        assert_eq!(
            notices.admit_at("per_attempt", "b", at(2)),
            Some(0),
            "another source is not hidden by the first"
        );
        assert_eq!(
            notices.admit_at("fallback_unchecked", "a", at(3)),
            Some(0),
            "each kind has its own interval"
        );
        assert_eq!(
            notices.admit_at("per_attempt", "a", at(60)),
            Some(2),
            "the next one reports the two suppressed"
        );
        assert_eq!(notices.admit_at("per_attempt", "a", at(61)), None);
    }

    /// A file source holding about 3.6 KB of records, uploaded uncompressed
    /// in 1000-byte parts: four multipart parts (#668).
    fn multipart_engine_config(dir: &std::path::Path, tenant: &str) -> VtopConfig {
        use std::io::Write;
        let input = dir.join("in.log");
        let mut f = std::fs::File::create(&input).unwrap();
        for i in 0..40 {
            writeln!(
                f,
                "record {i:04} payload abcdefghijklmnopqrstuvwxyz0123456789 ABCDEFGHIJKLMNOPQRS"
            )
            .unwrap();
        }
        let mut cfg = file_config(
            dir.join("work").to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.engine.tenant = tenant.into();
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.compression.kind = vtop_core::types::CompressionType::None;
        cfg.upload.multipart_part_size_bytes = 1_000;
        cfg.upload.multipart_threshold_bytes = 1_000;
        cfg
    }

    /// #668 with #102: a part the store throttled is retried inside the
    /// upload, so the batch commits, but the throttle still reaches the width
    /// controller and the throttle counter. Swallowed by the retry, it would
    /// hide exactly the signal the controller narrows the width on.
    #[tokio::test]
    async fn a_throttled_part_is_retried_and_still_narrows_the_upload_width() {
        let _serial = THROTTLE_TESTS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let tenant = "multipart-throttle-668";
        let mut cfg = multipart_engine_config(dir.path(), tenant);
        cfg.batching.max_concurrent_batches = 4;
        cfg.batching.adaptive_width.enabled = true;
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let mock = Arc::new(vtop_upload::MockBackend::new().with_part_fault(
            2,
            vtop_upload::PartFault::Throttled,
            1,
        ));
        engine.backend = mock.clone();
        let counter = telemetry::init()
            .unwrap()
            .upload_throttled_total
            .with_label_values(&[tenant, "file", "raw", "object_upload"]);
        let before = counter.get();

        let outcomes = engine.run_source(SourceType::File, true).await.unwrap();
        assert_eq!(outcomes.len(), 1, "{outcomes:?}");
        assert!(
            outcomes[0].committed,
            "the throttled part was retried and the object completed: {outcomes:?}"
        );
        assert_eq!(mock.part_sends(2), 2);
        assert_eq!(
            counter.get() - before,
            1,
            "the throttle the retry absorbed is counted"
        );
        assert_eq!(
            engine.upload_width(),
            2,
            "and the width controller halved the next cycle's width on it"
        );
    }

    /// A multipart store that holds the first part of one object's upload at
    /// a gate and refuses the creation of another's once, and counts what
    /// reaches the held object while that part waits.
    struct HeldMultipart {
        inner: Arc<vtop_upload::MockBackend>,
        /// The piece of the object key whose first part waits.
        hold: String,
        gate: Arc<tokio::sync::Semaphore>,
        taken: AtomicBool,
        waiting: AtomicBool,
        /// Refuse the next `create_multipart_upload` whose key contains this.
        refuse_create: std::sync::Mutex<Option<String>>,
        /// Requests for the held object made while its first part waits: a
        /// second writer of the same session.
        intruders: AtomicUsize,
    }

    impl HeldMultipart {
        fn note(&self, uri: &str) {
            if uri.contains(&self.hold) && self.waiting.load(Ordering::SeqCst) {
                self.intruders.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    #[async_trait::async_trait]
    impl UploadBackend for HeldMultipart {
        async fn put_object(
            &self,
            local_path: &std::path::Path,
            object_uri: &str,
            checksum: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::StoredObject, VtopError> {
            self.inner
                .put_object(local_path, object_uri, checksum)
                .await
        }
        async fn put_manifest(
            &self,
            local_path: &std::path::Path,
            manifest_uri: &str,
            checksum: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::StoredManifest, VtopError> {
            self.inner
                .put_manifest(local_path, manifest_uri, checksum)
                .await
        }
        async fn head_object(&self, uri: &str) -> Result<vtop_upload::ObjectHead, VtopError> {
            self.inner.head_object(uri).await
        }
        async fn get_object(&self, uri: &str) -> Result<Vec<u8>, VtopError> {
            self.inner.get_object(uri).await
        }
        async fn get_object_bounded(&self, uri: &str, max: usize) -> Result<Vec<u8>, VtopError> {
            self.inner.get_object_bounded(uri, max).await
        }
        async fn verify_object(
            &self,
            uri: &str,
            size: u64,
            expected: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::VerificationResult, VtopError> {
            self.inner.verify_object(uri, size, expected).await
        }
        async fn delete_object(&self, uri: &str) -> Result<(), VtopError> {
            self.inner.delete_object(uri).await
        }
        fn backend_name(&self) -> &'static str {
            "held-multipart"
        }
        fn supports_checksum_verification(&self) -> bool {
            true
        }
        fn supports_multipart(&self) -> bool {
            true
        }
        fn reports_absent_objects(&self) -> bool {
            true
        }
        async fn create_multipart_upload(
            &self,
            object_uri: &str,
            content_type: &str,
            checksum: Option<ObjectChecksum<'_>>,
        ) -> Result<vtop_upload::CreatedUpload, VtopError> {
            self.note(object_uri);
            let refused = {
                let mut refuse = self.refuse_create.lock().unwrap();
                if refuse.as_deref().is_some_and(|p| object_uri.contains(p)) {
                    refuse.take();
                    true
                } else {
                    false
                }
            };
            if refused {
                return Err(VtopError::Upload(format!(
                    "test: creating the upload of {object_uri} refused"
                )));
            }
            self.inner
                .create_multipart_upload(object_uri, content_type, checksum)
                .await
        }
        async fn upload_part(
            &self,
            object_uri: &str,
            upload_id: &str,
            part_number: u32,
            data: bytes::Bytes,
        ) -> Result<vtop_upload::UploadedPart, VtopError> {
            if object_uri.contains(&self.hold) {
                if self.taken.swap(true, Ordering::SeqCst) {
                    self.note(object_uri);
                } else {
                    self.waiting.store(true, Ordering::SeqCst);
                    drop(self.gate.acquire().await.unwrap());
                    self.waiting.store(false, Ordering::SeqCst);
                }
            }
            self.inner
                .upload_part(object_uri, upload_id, part_number, data)
                .await
        }
        async fn complete_multipart_upload(
            &self,
            object_uri: &str,
            upload_id: &str,
            parts: &[vtop_upload::UploadedPart],
        ) -> Result<vtop_upload::StoredObject, VtopError> {
            self.note(object_uri);
            self.inner
                .complete_multipart_upload(object_uri, upload_id, parts)
                .await
        }
        async fn abort_multipart_upload(
            &self,
            object_uri: &str,
            upload_id: &str,
        ) -> Result<(), VtopError> {
            self.note(object_uri);
            self.inner
                .abort_multipart_upload(object_uri, upload_id)
                .await
        }
    }

    /// Review of #892: an earlier window fails while a later one is still
    /// uploading a multipart object. The later window is superseded, its range
    /// is read again, and the replacement names the same derived key (same
    /// range, same bytes), so the same multipart session file. The replacement
    /// must wait for the upload still running rather than write the session
    /// beside it (a shared checkpoint file, an upload id, a delete under the
    /// other's feet), then find what it left. Nothing commits before it is
    /// VERIFIED, and the ranges tile the file.
    #[tokio::test]
    async fn a_replay_waits_for_the_superseded_multipart_upload_of_its_key() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = multipart_engine_config(dir.path(), "multipart-supersede-892");
        cfg.batching.max_records = 20;
        cfg.batching.max_concurrent_batches = 4;
        cfg.batching.idle_poll_interval_ms = 20;
        cfg.upload.multipart_max_parallelism = 1;
        // No hour in the key: both attempts name it whatever the clock says.
        cfg.partitioning.template = "tenant={tenant}/source={source}/format={format}".into();
        let line = std::fs::read_to_string(dir.path().join("in.log"))
            .unwrap()
            .lines()
            .next()
            .unwrap()
            .len() as u64
            + 1;
        let (first, second) = (
            format!("b0-{}-", 20 * line),
            format!("b{}-{}-", 20 * line, 40 * line),
        );
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let store = Arc::new(HeldMultipart {
            inner: Arc::new(vtop_upload::MockBackend::new()),
            hold: second,
            gate: Arc::new(tokio::sync::Semaphore::new(0)),
            taken: AtomicBool::new(false),
            waiting: AtomicBool::new(false),
            refuse_create: std::sync::Mutex::new(Some(first)),
            intruders: AtomicUsize::new(0),
        });
        engine.backend = store.clone();

        // The first window's upload is refused and the second's waits at the
        // gate. The first fails, the second is superseded, and the next pass
        // reads both ranges again: the queue holds the superseded window and
        // the replays of both.
        let mut caught_up = false;
        for _ in 0..300 {
            let _ = engine.run_source(SourceType::File, false).await;
            let queued = engine
                .inflight
                .get(&SourceType::File)
                .map_or(0, VecDeque::len);
            if queued == 3 {
                caught_up = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(caught_up, "the replay never caught up to the held upload");
        for _ in 0..30 {
            let _ = engine.run_source(SourceType::File, false).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(store.waiting.load(Ordering::SeqCst), "the upload is held");
        assert_eq!(
            store.intruders.load(Ordering::SeqCst),
            0,
            "the replay used the multipart session of an upload still running"
        );
        assert!(
            committed_file_ranges(&engine).await.is_empty(),
            "nothing commits while the front of the queue is not VERIFIED"
        );

        store.gate.add_permits(1_000);
        run_until_settled(&mut engine, SourceType::File).await;
        assert_eq!(
            store.intruders.load(Ordering::SeqCst),
            0,
            "a request reached the held object while its first part waited"
        );
        let len = std::fs::metadata(dir.path().join("in.log")).unwrap().len();
        // The superseded window verified and was held; it settles once the
        // replay has committed through its end, so its range is in the ledger
        // twice, and every byte of the file is covered.
        let mut ranges: Vec<_> = committed_file_ranges(&engine)
            .await
            .iter()
            .map(|&(_, start, end, _)| (start, end))
            .collect();
        ranges.dedup();
        assert_eq!(ranges, vec![(0, 20 * line), (20 * line, len)]);
        assert_committed_without_a_gap("after the replay", &engine, len.into()).await;
        assert!(
            engine.active_multipart.lock().unwrap().live.is_empty(),
            "an upload's key was left held"
        );
    }

    #[tokio::test]
    async fn the_multipart_sweep_runs_every_quarter_window_and_not_more_than_every_15_minutes() {
        let dir = tempfile::tempdir().unwrap();
        for (abandon, every) in [(86_400, 21_600), (600, 900)] {
            let mut cfg = multipart_engine_config(dir.path(), "default");
            cfg.upload.multipart_abandon_after_secs = abandon;
            let engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
                .await
                .unwrap();
            assert_eq!(
                engine.multipart_sweep_interval(),
                Duration::from_secs(every),
                "abandon window {abandon} s"
            );
            assert!(
                engine.multipart_sweep_due(),
                "an engine that has not swept yet is due"
            );
        }
    }

    /// #668: failed uploads keep their sessions for the replay now, so the
    /// abandoned-session sweep runs while the engine runs, not only at
    /// startup. Inside `run_until`, a session older than the abandon window
    /// has its upload aborted at the store and its file removed; a younger
    /// one, which a replay may still resume, is left alone.
    #[tokio::test]
    async fn the_running_engine_sweeps_abandoned_multipart_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let input = dir.path().join("idle.log");
        std::fs::write(&input, "").unwrap();
        let mut cfg = file_config(
            work.to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.idle_poll_interval_ms = 20;
        let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let backend = Arc::new(vtop_upload::MockBackend::new().with_part_fault(
            2,
            vtop_upload::PartFault::Reset,
            usize::MAX,
        ));
        engine.backend = backend.clone();

        // Two failed uploads, each leaving a session and an upload at the store.
        let mut mp_cfg = MultipartUploadConfig::from_upload(&cfg.upload, work.clone());
        mp_cfg.part_size_bytes = 1_000;
        mp_cfg.part_attempts = 1;
        let mut left = Vec::new();
        for name in ["aged", "young"] {
            let data = vec![name.len() as u8; 3_000];
            let file = dir.path().join(name);
            std::fs::write(&file, &data).unwrap();
            let digest = vtop_core::checksum::sha256_bytes(&data);
            let fence = MultipartFence {
                expected_segment_generation: 0,
                fencing_epoch: 0,
                content_digest_hex: digest.clone(),
                content_digest_algorithm: "sha256".into(),
                byte_length: 3_000,
            };
            let uri = format!("s3://telemetry-data/{name}.raw");
            multipart::upload_resumable(
                backend.as_ref(),
                &mp_cfg,
                &file,
                &uri,
                Some(ObjectChecksum::new("sha256", &digest)),
                fence.clone(),
            )
            .await
            .expect_err("part 2 fails");
            let path = work.join(multipart::session_file_name(&uri, &fence));
            let session = multipart::load_session(&path).unwrap();
            left.push((path, session));
        }
        let (aged_path, mut aged) = left.remove(0);
        let (young_path, young) = left.remove(0);
        aged.updated_at_unix_secs = 1;
        multipart::save_session(&aged_path, &aged).unwrap();

        let swept = telemetry::init()
            .unwrap()
            .multipart_sessions_total
            .with_label_values(&["swept"]);
        let swept_before = swept.get();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let watch = async {
            for _ in 0..500 {
                if !backend.has_pending_multipart(&aged.object_uri, &aged.upload_id) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tx.send("SIGTERM").unwrap();
        };
        let (ran, ()) = tokio::join!(engine.run_until(ChannelShutdown(rx)), watch);
        ran.unwrap();

        assert!(
            !backend.has_pending_multipart(&aged.object_uri, &aged.upload_id),
            "the aged session's upload was aborted at the store while the engine ran"
        );
        assert!(!aged_path.exists(), "and its session file removed");
        assert!(
            backend.has_pending_multipart(&young.object_uri, &young.upload_id),
            "a session younger than the window is left for its replay"
        );
        assert!(young_path.exists());
        assert!(engine.last_multipart_sweep.is_some());
        assert!(
            !engine.multipart_sweep_due(),
            "the next sweep waits for the interval"
        );
        assert_eq!(swept.get() - swept_before, 1);
    }

    /// A stop that arrives while the abandoned-session sweep is waiting on a
    /// store that does not answer ends the run at once (#668, review): each
    /// abort would otherwise wait out its request deadline, and a pod's
    /// termination grace period could expire mid-sweep. Dropping the sweep is
    /// safe: a session is deleted only after its abort succeeded.
    #[tokio::test]
    async fn a_stop_during_a_sweep_against_a_silent_store_is_not_held_up() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let input = dir.path().join("idle.log");
        std::fs::write(&input, "").unwrap();
        let mut cfg = file_config(
            work.to_str().unwrap(),
            "sqlite::memory:",
            vec![input.to_string_lossy().into_owned()],
            "mock",
        );
        cfg.batching.idle_poll_interval_ms = 20;
        let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
            .await
            .unwrap();

        // An aged session, left by an upload to a store that then went silent.
        let failing = vtop_upload::MockBackend::new().with_part_fault(
            1,
            vtop_upload::PartFault::Reset,
            usize::MAX,
        );
        let mut mp_cfg = MultipartUploadConfig::from_upload(&cfg.upload, work.clone());
        mp_cfg.part_size_bytes = 1_000;
        mp_cfg.part_attempts = 1;
        let data = vec![7_u8; 3_000];
        let file = dir.path().join("object");
        std::fs::write(&file, &data).unwrap();
        let digest = vtop_core::checksum::sha256_bytes(&data);
        let fence = MultipartFence {
            expected_segment_generation: 0,
            fencing_epoch: 0,
            content_digest_hex: digest.clone(),
            content_digest_algorithm: "sha256".into(),
            byte_length: 3_000,
        };
        let uri = "s3://telemetry-data/silent.raw";
        multipart::upload_resumable(
            &failing,
            &mp_cfg,
            &file,
            uri,
            Some(ObjectChecksum::new("sha256", &digest)),
            fence.clone(),
        )
        .await
        .expect_err("part 1 fails");
        let path = work.join(multipart::session_file_name(uri, &fence));
        let mut session = multipart::load_session(&path).unwrap();
        session.updated_at_unix_secs = 1;
        multipart::save_session(&path, &session).unwrap();
        engine.backend = Arc::new(vtop_upload::MockBackend::new().with_hanging_abort());

        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let stop = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            tx.send("SIGTERM").unwrap();
        };
        let run = tokio::time::timeout(
            Duration::from_secs(10),
            engine.run_until(ChannelShutdown(rx)),
        );
        let (ran, ()) = tokio::join!(run, stop);
        ran.expect("the stop must not wait for the silent store's abort")
            .unwrap();
        assert!(
            path.exists(),
            "the session whose abort never answered is kept for the next sweep"
        );
    }
}
