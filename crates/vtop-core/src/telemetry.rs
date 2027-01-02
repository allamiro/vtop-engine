//! Prometheus metrics for the engine itself.
//!
//! Why this module exists: every other component in a VTOP deployment can be
//! observed (MinIO exposes Prometheus natively, Kafka via JMX), but the engine —
//! the component whose correctness actually matters — could only be observed
//! through its logs. [`crate::metrics::BatchMetrics`] already measured the right
//! things; they simply were not exported. This exports them.
//!
//! Design rules, chosen deliberately:
//!
//! * **Label cardinality is bounded.** Labels are tenant / source_type / format
//!   / stage / state — all small, closed sets. `batch_id` and object URIs are
//!   NEVER labels: they are unbounded and would blow up the TSDB. They stay in
//!   logs, where high-cardinality detail belongs.
//! * **Only measured facts are exported.** Rates and throughput (records/sec,
//!   MiB/s) are *derived*, so they are computed in PromQL from counters rather
//!   than exported as gauges — a gauge of a rate is a snapshot that lies between
//!   scrapes.
//! * **The invariant is first-class.** `verification_failures_total` and
//!   `commits_total` exist so the rule "SOURCE_COMMITTED is forbidden until
//!   VERIFIED" is measurable, not merely asserted in tests.
//! * **Registration cannot fail silently.** A metric that fails to register
//!   would otherwise become a permanently-zero panel, which is worse than no
//!   panel at all.

use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts,
    TextEncoder,
};
use std::sync::OnceLock;
// prometheus's own registry cannot list what is in it; this one can, so the
// surface snapshot (#719) sees every family registered below.
use vtop_surface::Registry;

/// Pipeline stages, used as a bounded `stage` label.
pub const STAGES: [&str; 7] = [
    "compress",
    "checksum",
    "object_upload",
    "manifest_upload",
    "verify",
    "commit",
    "state_write",
];

/// The values of `decision` on `vtop_object_key_decisions_total` (#626).
/// The last five (#709) are taken only under the S3 Object Lock profile. The
/// four `fallback_*` among them: an object already at the derived key holds
/// the batch's bytes, but it has no lock, its lock has ended, it is in the
/// other mode, or it lacks the configured legal hold, so the batch is written
/// as a fresh locked object under its attempt key instead of reusing it.
/// `lock_withheld`: the fresh object written for the same range a moment ago
/// is not usable either (a store that does not keep the lock), so nothing is
/// written and the batch fails; outside the `fallback_` prefix on purpose,
/// since no second object was written.
///
/// The last two (#773) are taken only on a backend that cannot report an
/// absent key (`awscli`, `minio`, `s3cmd`), for a window that rebuilds one an
/// earlier attempt sealed, when the ledger recorded the object that attempt
/// uploaded. `adopted`: that object was read back and its bytes match the
/// batch's digest, so it is reused and nothing is uploaded. `adopt_rejected`:
/// it did not verify (damaged, missing, unreadable, size-only) or lies outside
/// the configured bucket and prefix, so the batch is written under its attempt
/// key as a second object, and the recorded one is left as it is.
pub const OBJECT_KEY_DECISIONS: [&str; 15] = [
    "derived",
    "reused",
    "fallback_differs",
    "fallback_size_only",
    "fallback_unreadable",
    "fallback_unchecked",
    "probe_throttled",
    "per_attempt",
    "fallback_lock_elapsed",
    "fallback_unlocked",
    "fallback_lock_mode",
    "fallback_hold_missing",
    "lock_withheld",
    "adopted",
    "adopt_rejected",
];

/// The values of `result` on `vtop_replay_rebuilds_total` (#626): what a
/// replay of a window an earlier attempt sealed came to. `exact`: the window
/// was rebuilt over exactly the recorded range, filed under the hour it was
/// first sealed in, with the bytes the earlier attempt uploaded where the
/// ledger recorded them. `bytes_differ`: rebuilt over exactly the recorded
/// range, but its digest differs from the object the earlier attempt
/// uploaded, so a second object is written and the earlier one is left as
/// it is. `fallback`: rebuilt over exactly the recorded range with the same
/// bytes, but the key decision fell back to the per-attempt key
/// (`vtop_object_key_decisions_total` says which fallback), so a second
/// object is written. `refused`: the source could not stop the re-read at the
/// recorded end (a line crosses it, the file under it was replaced, a rotated
/// file's re-read, an adapter that cannot bound), so it is read to the
/// current end as before. `too_large`: the window is over 4x the current
/// batching limits and is not bounded. `dropped_at_stop`: the engine stopped
/// inside a rebuild and dropped the partial window rather than flush it.
pub const REPLAY_REBUILD_RESULTS: [&str; 6] = [
    "exact",
    "bytes_differ",
    "fallback",
    "refused",
    "too_large",
    "dropped_at_stop",
];

/// The values of `result` on `vtop_multipart_parts_total` (#668): a part
/// sent in this upload call, a part an earlier call left in the session and
/// this one did not send again, an extra attempt at a part, and a part whose
/// last attempt in the call failed.
pub const MULTIPART_PART_RESULTS: [&str; 4] = ["uploaded", "reused", "retried", "failed"];

/// The values of `outcome` on `vtop_multipart_sessions_total` (#668).
pub const MULTIPART_SESSION_OUTCOMES: [&str; 5] = [
    "completed",
    "resumed",
    "restarted",
    "kept_after_failure",
    "swept",
];

/// The values of `result` on `vtop_object_lock_checks_total` (#684): what a
/// written object's or manifest's retention check found (`ok`, `missing`,
/// `mode_mismatch`, `too_short`, `legal_hold_missing`, `error` for a check
/// that could not be made), `bucket_not_locked` for a batch refused
/// because its bucket does not have Object Lock enabled, and
/// `store_unsupported` for one refused because the store does not implement
/// Object Lock at all (#722).
pub const OBJECT_LOCK_CHECK_RESULTS: [&str; 8] = [
    "ok",
    "missing",
    "mode_mismatch",
    "too_short",
    "legal_hold_missing",
    "error",
    "bucket_not_locked",
    "store_unsupported",
];

/// The values of `result` on `vtop_verification_receipts_total` (#671
/// release B): a receipt the engine `written` after verifying a batch, one
/// that `failed` (it could not be built, stored or, under Object Lock, read
/// back locked), and one recovery `repaired` for a VERIFIED row that had
/// none.
pub const RECEIPT_WRITE_RESULTS: [&str; 3] = ["written", "failed", "repaired"];

/// The values of `reason` on `vtop_recovery_held_total` (#782): why recovery
/// held a range instead of rewinding it. `ledger_write_failed`: the state
/// store refused the write of its replay decision (#639). `newer_manifest`:
/// a VERIFIED batch whose manifest a newer release wrote (#671).
/// `store_unreadable`: a VERIFIED batch whose object could not be read back.
pub const RECOVERY_HOLD_REASONS: [&str; 3] =
    ["ledger_write_failed", "newer_manifest", "store_unreadable"];

/// The values of `mode` on `vtop_object_lock_mode` (#684).
pub const OBJECT_LOCK_MODES: [&str; 3] = ["off", "governance", "compliance"];

/// The values of `mode` on `vtop_server_side_encryption_mode`: the spellings
/// of `upload.server_side_encryption.mode`.
pub const SERVER_SIDE_ENCRYPTION_MODES: [&str; 3] = ["none", "sse-s3", "sse-kms"];

/// The values of `outcome` on `vtop_file_delete_decisions_total` (#619):
/// `deleted`, `deleted_unchecked` (deleted under `delete_without_open_check`
/// with no lease to prove no process had it open), or why
/// `delete_after_commit` kept a fully archived file. `not_archived`: a range of
/// it was given up, or it holds other bytes than were archived, so the file is
/// the only copy of them.
pub const FILE_DELETE_OUTCOMES: [&str; 21] = [
    "deleted",
    "deleted_unchecked",
    "appended",
    "shorter",
    "other_file",
    "rewritten",
    "unprovable",
    "metadata_changed",
    "links_changed",
    "gone",
    "symlink",
    "open",
    "no_open_check",
    "rename_refused",
    "failed",
    "stale_commit",
    "leftover_archived",
    "opened_at_unlink",
    "archive_missing",
    "archive_unknown",
    "not_archived",
];

/// The engine's metric set. Cheap to clone (all fields are `Arc` internally).
pub struct Metrics {
    pub registry: Registry,

    /// Batches entering each lifecycle state. `state` is the bounded set from
    /// the state machine, so `sum by (state)` reconstructs the funnel and shows
    /// exactly where batches stop.
    pub batches_total: IntCounterVec,

    /// Batches that completed verification. Together with `commits_total` this
    /// makes the core invariant observable: a commit without a preceding
    /// verification is impossible, so `commits_total > verified_total` would
    /// mean the guarantee is broken.
    pub verified_total: IntCounterVec,
    pub commits_total: IntCounterVec,

    /// **Any non-zero value here is an incident**: an uploaded object did not
    /// match its manifest. The engine refuses to commit, so data is safe but
    /// stuck.
    pub verification_failures_total: IntCounterVec,

    /// Verified by size/existence only. The default policy refuses to commit;
    /// this counter records explicit compatibility/lab opt-outs. It is
    /// counted where `verified_total` is: when the running engine marks a
    /// batch VERIFIED on a size-only result, and when recovery commits a
    /// VERIFIED row whose storage re-check confirmed only size. A row recovery
    /// re-checks but holds back is not counted.
    pub verification_backend_limited_total: IntCounterVec,

    /// Which verification results this engine will commit on, set once at
    /// startup (#629): `mode="size_only"` reads 1 when
    /// `upload.require_strong_verification` is false, `mode="strong"` reads 1
    /// otherwise. The counter above only moves when a batch does; this can be
    /// alerted on before any traffic. Exported only by `vtopctl run` with
    /// `VTOP_METRICS_ADDR` set, the one process that builds a registry.
    pub verification_mode: IntGaugeVec,

    /// The S3 Object Lock profile this engine started with (#684): 1 for
    /// `mode="governance"` or `mode="compliance"` when `upload.object_lock`
    /// is set, 1 for `mode="off"` otherwise; the other values read 0. Set
    /// once at startup, like `verification_mode`.
    pub object_lock_mode: IntGaugeVec,

    /// The server-side encryption this engine writes under, set once at
    /// startup like `verification_mode`: 1 for the configured
    /// `upload.server_side_encryption.mode` (`none`, `sse-s3`, `sse-kms`),
    /// 0 for the others. A batch whose stored object does not report the
    /// encryption asked for fails verification and counts in
    /// `vtop_verification_failures_total`.
    pub server_side_encryption_mode: IntGaugeVec,
    /// Object Lock checks by `result` (#684), the bounded set
    /// [`OBJECT_LOCK_CHECK_RESULTS`]: one per object and per manifest a
    /// batch wrote or reused under the profile, plus `bucket_not_locked`
    /// and `store_unsupported` for a batch refused at its bucket's
    /// preflight. Anything but `ok` is a
    /// batch that failed and will be replayed.
    pub object_lock_checks_total: IntCounterVec,

    /// Batches sent back to be re-read from source. Safe by design, but a
    /// sustained rate means work is being repeated.
    pub replay_required_total: IntCounterVec,
    pub failed_total: IntCounterVec,
    /// Batches that ended in an error before they were VERIFIED and are not
    /// `FAILED`: whether the store holds them is not known, the ledger did not
    /// take a write, the manifest could not be written to the working
    /// directory, or the batch's task crashed. Their ranges are read again like
    /// those of a failed batch. No batch is in this counter and in
    /// `failed_total`.
    pub batch_errors_total: IntCounterVec,

    /// VERIFIED batches whose stored manifest recovery found to be from a
    /// newer release than this engine reads (#671): left VERIFIED for an
    /// upgraded engine, or retired once their source has committed past them.
    /// Non-zero means an engine is older than a writer sharing its ledger,
    /// which the upgrade order rules out: upgrade this engine.
    pub recovery_unsupported_manifest_total: IntCounterVec,
    /// Ranges recovery held instead of rewinding (#639, #782), by tenant,
    /// source type and [`RECOVERY_HOLD_REASONS`]. A held range holds back
    /// every VERIFIED range above it in its source unit, and lowers every
    /// rewind above it to its start. One of a file or spool below what is
    /// committed does neither: only the next start reads it again.
    /// `ledger_write_failed` above zero means the state store is refusing
    /// writes. `store_unreadable` is no hold of the source: it is read again,
    /// and the batch waits for the object store.
    pub recovery_held_total: IntCounterVec,
    /// Rewinds recovery applied at a held start below them instead of their
    /// own (#782): applied at their own, they moved the read head past the
    /// held range. Each means the ranges above it are archived twice.
    pub recovery_rewinds_lowered_total: IntCounterVec,
    /// VERIFIED batches recovery re-checked against storage, by the class the
    /// ledger recorded they were verified with and what the re-check found
    /// (#664). `verification_class="strong", result="size_only"` is the one
    /// to alert on: content verified strongly that the store can no longer
    /// confirm.
    pub recovery_rechecks_total: IntCounterVec,

    /// Manifests stored, by the version they were written in (#671 release
    /// B): `version` is `0.3` or `0.4`, from `manifest.write_version`. A
    /// `0.4` sample is the signal that every reader of this archive must run
    /// v0.8.0 or later; an earlier one reports those manifests as tampered.
    pub manifests_written_total: IntCounterVec,
    /// Verification receipts (#671 release B), by tenant and
    /// [`RECEIPT_WRITE_RESULTS`]. `failed` never fails a batch: a receipt is
    /// evidence about verification, not a precondition for the commit.
    pub verification_receipts_total: IntCounterVec,
    /// Manifest MAC checks (#685), by the key used and what it found.
    /// `key_id` is a CONFIGURED id, `none` (a key with no id, or a manifest
    /// naming none where no key is legacy) or `other` (an id this process
    /// does not hold): never the id read from a manifest, which comes from
    /// storage and would be unbounded. `result` is `ok`, `failed`,
    /// `unknown_key` or `retired_key`.
    pub manifest_authentications_total: IntCounterVec,

    /// Volume. Rates are derived from these in PromQL, never exported directly.
    pub records_total: IntCounterVec,
    pub bytes_in_total: IntCounterVec,
    pub bytes_out_total: IntCounterVec,

    /// Per-stage wall clock. A histogram, so p95/p99 are answerable — an average
    /// hides exactly the tail an operator cares about.
    pub stage_duration_seconds: HistogramVec,
    /// Whole batch: discovered -> source_committed.
    pub batch_duration_seconds: HistogramVec,
    /// Compression effectiveness (uncompressed/compressed).
    pub compression_ratio: HistogramVec,

    /// Batches accumulated but not yet sealed. A gauge that climbs without
    /// bound means sealing has stalled.
    pub inflight_batches: IntGauge,
    /// When the engine last finished a pass over all its sources (Unix time);
    /// 0 until the first. A process that hangs in one still answers scrapes.
    pub last_cycle_timestamp_seconds: IntGauge,
    /// Batches sealed and on their way to VERIFIED and their source commit,
    /// across source types: uploading, verifying, or verified and waiting
    /// for a batch sealed before them. Bounded by the upload width and the
    /// in-flight byte budget; one that stays at its ceiling while commits
    /// stop is a store that does not answer.
    pub sealed_batches_in_flight: IntGauge,
    /// Uploads the engine keeps in flight this cycle (#102): the configured
    /// width, or the adaptive controller's current one. Read beside
    /// `upload_throttled_total`: a width that fell is a store that asked.
    pub upload_width: IntGauge,
    /// Buckets the engine stopped writing to because they no longer keep
    /// object versions while `upload.require_object_versioning` is set: a
    /// PUT returned no version to pin, or the store said versioning is not
    /// enabled. Nothing in such a bucket commits until its versioning is
    /// enabled again. Non-zero is an operator action.
    pub bucket_versioning_paused: IntGauge,
    /// Batches that failed without writing anything because writes to their
    /// bucket were paused (see `bucket_versioning_paused`); each is replayed.
    pub bucket_versioning_paused_batches_total: IntCounterVec,
    /// Cycles where a source read failed and was skipped (the engine retries
    /// next cycle). A steady rate means a source is unhealthy.
    ///
    /// Labelled by source_type ONLY, never by source name. File and syslog
    /// adapters set `source_name` to the full matched path, and the lab globs
    /// `/data/input/*.log`, so a rotated or dated file set would mint a new
    /// series per file and grow without bound. The failing path is in the log
    /// line beside this counter, where unbounded detail belongs.
    pub source_read_errors_total: IntCounterVec,

    /// Records a SOURCE expired before the engine read them (#361) — for
    /// Kafka, the low watermark overtaking the next-read offset. Any increase
    /// is data lost upstream of the archive: never batched, never manifested,
    /// never verified, and invisible to the commit rule, which protects only
    /// records the engine read. The adapter deduplicates observations, so
    /// the counter grows by each lost record exactly once.
    ///
    /// Labelled by source_type only, like `source_read_errors_total` and for
    /// the same reason: the topic and partition are in the warn line beside
    /// this counter, where unbounded detail belongs.
    pub retention_lost_records_total: IntCounterVec,

    /// Ranges handed back for re-reading (a batch that did not reach
    /// VERIFIED, or an incomplete row at recovery) that the source REFUSED to
    /// rewind, or whose re-read it then had to refuse (#621). For a file, the
    /// file the range was read from cannot be proven reachable: truncated or
    /// replaced in place, or rotated away and then removed, compressed, copied
    /// by `copytruncate`, or truncated before its re-read. Each is a range
    /// missing from the archive; recovery counts it again at every restart
    /// while the row stays incomplete. Labelled by tenant and source_type,
    /// like `source_read_errors_total`, never by path: the path is in the
    /// error line beside it.
    pub source_replay_refused_total: IntCounterVec,

    /// Uploads the object store answered with a THROTTLE — HTTP 429 or 503,
    /// or an S3 `SlowDown`/`Throttling` code — after the backend's own
    /// retries were spent (#102). The batch fails and replays like any
    /// failed upload; what this counter adds is the distinction: a sustained
    /// rate here means the store wants fewer concurrent uploads, and
    /// retrying at the same width is the overload it is complaining about.
    /// `stage` says which upload (`object_upload`, `manifest_upload`).
    pub upload_throttled_total: IntCounterVec,
    /// How each batch's object key was decided (#626). `decision` is the
    /// bounded set [`OBJECT_KEY_DECISIONS`]: a rising `fallback_*` or
    /// `per_attempt` rate means replays are writing second objects. Under
    /// the Object Lock profile, `fallback_unlocked`, `fallback_lock_mode`,
    /// `fallback_hold_missing` and `lock_withheld` mean an object that should
    /// be locked is not (#709). `adopted` is a replay on a backend that cannot
    /// report an absent key reusing the object the earlier attempt recorded,
    /// and `adopt_rejected` the same replay finding that object unusable
    /// and writing a second one (#773).
    pub object_key_decisions_total: IntCounterVec,
    /// What each replay of a window an earlier attempt sealed came to (#626),
    /// by the bounded set [`REPLAY_REBUILD_RESULTS`]. Any result but `exact`
    /// means a second object is likely: an alert on it sizes what replays
    /// cost in storage, and under Object Lock in retained storage.
    pub replay_rebuilds_total: IntCounterVec,

    /// Request-body bytes admitted through the egress shaper (#481) — VTOP's
    /// own account of what it handed the wire under
    /// `upload.max_egress_bytes_per_second`, counted when a byte is released
    /// to the HTTP client, retries included (a re-sent body passes the shaper
    /// again). It is NOT a host network counter: TLS and HTTP framing, TCP
    /// retransmission and request headers are not in it.
    ///
    /// EXPORTED ONLY WHEN A CAP IS CONFIGURED. With no cap there is no shaper
    /// in the path — the pipeline is byte-for-byte today's — so nothing admits
    /// bytes and the family carries no sample at all, rather than a zero that
    /// would read as "nothing was uploaded". Unlabelled on purpose: the cap is
    /// process-wide, so the account is too. Unshaped volume is
    /// `bytes_out_total`.
    pub upload_egress_bytes_total: IntCounterVec,

    /// Every decision `sources.file.delete_after_commit` takes about a fully
    /// archived file (#619), by `outcome`: `deleted`, `deleted_unchecked`
    /// (deleted under `delete_without_open_check` with no lease, so nothing
    /// proved no process had it open), or why it was kept - `appended`,
    /// `shorter`, `other_file`, `rewritten`, `unprovable`,
    /// `metadata_changed`, `links_changed`, `gone`, `symlink`, `open`,
    /// `no_open_check`, `rename_refused`, `failed`, `stale_commit` - plus
    /// `leftover_archived` for a file found under a delete's hidden name, and
    /// `opened_at_unlink` for a delete a late open slipped past (also counted
    /// as `deleted`, so the two are not added). A fixed set,
    /// never the path: the path is in the log line beside each count. A
    /// rising `no_open_check` or `rename_refused` means files that will not
    /// be deleted until the operator acts; any `deleted_unchecked` means the
    /// operator is living with the opt-in's two windows.
    pub file_delete_decisions_total: IntCounterVec,

    /// Bytes of archived files whose delete is due and that are still to be
    /// compared with what was archived. It stays above zero, and rises, when
    /// files arrive faster than they are compared.
    pub file_delete_waiting_bytes: IntGauge,

    /// Files the patterns of a source type match at the last listing, by
    /// `source_type` (`file`, `syslog_spool`). A file that two patterns match
    /// counts for each.
    pub source_files_matched: IntGaugeVec,

    /// Patterns of a source type that match no file at the last listing. The
    /// WARN line names the pattern, never a label. Under
    /// `delete_after_commit` an empty pattern is normal, and counts only when
    /// its directory is gone too. For `kafka` it is 1 while no topic is there
    /// to read.
    pub source_patterns_empty: IntGaugeVec,

    /// Files of a source type whose last line has no newline and has not
    /// changed for a minute, so that it is not archived. The WARN line names
    /// them, never a label.
    pub source_open_lines: IntGaugeVec,

    /// VERIFIED batches of an earlier run that this start did not commit,
    /// because their objects, or those of a batch below them, could not be read
    /// back. They wait, and are not lost; the WARN line says for what.
    pub verified_batches_waiting: IntGaugeVec,

    /// Changes to a Kafka topic's partition list seen while reading, and what
    /// the source did about them (#675), by `event`: `no_partitions` (a topic
    /// listed without partitions), `lookup_failed`, `grew`,
    /// `new_partition_from_beginning`, `start_deferred` (where a partition
    /// starts could not be established; asked again), `pinned_before_renewal`,
    /// `not_listed` (a topic the brokers no longer list) and
    /// `recreated_or_truncated`. The last one is the one to alert on: the
    /// ledger cannot tell a recreated topic from the old one. And, once per
    /// topic, what its records have that the archive does not keep:
    /// `not_kept_null`, `not_kept_newline`, `not_kept_key` and
    /// `not_kept_headers`. Labelled by event only, a fixed set; the topic and partition are in the log line
    /// beside it.
    pub kafka_partition_events_total: IntCounterVec,

    /// How long the Kafka partition that waits longest has held records of
    /// which none was read; 0 when none waits. Without a label: the topic and
    /// the partition are in the log line, and there can be thousands. As of
    /// the last look at the brokers, once a minute while passes are made.
    pub kafka_longest_wait_seconds: IntGauge,

    /// Audit records written (#694), by `action` (the closed set
    /// [`AUDIT_ACTIONS`]) and `outcome` (`attempt`, `success`, `failure`,
    /// `refused`). Never the actor, the target or a path: those are in the
    /// record. A rising `refused` is the one to look at.
    pub audit_events_total: IntCounterVec,
    /// Audit records a sink could not take (#694), by `sink`: `log`, `file`
    /// (`VTOP_AUDIT_LOG`) or `ledger` (the state store's `audit_events`
    /// table). A destructive ledger command is refused when its attempt
    /// record cannot be written, so any increase is a command that did not
    /// run, or ran with its record in fewer places than configured.
    pub audit_write_failures_total: IntCounterVec,

    /// Multipart parts by `result` (#668), the bounded set
    /// [`MULTIPART_PART_RESULTS`]. Per upload a part counts `uploaded` or
    /// `reused` once, `failed` once if its last attempt failed, and `retried`
    /// once per attempt after its first. A call that restarts on a new upload
    /// counts the parts it sent to both, since both crossed the link.
    pub multipart_parts_total: IntCounterVec,
    /// Multipart sessions by `outcome` (#668), the bounded set
    /// [`MULTIPART_SESSION_OUTCOMES`]: `kept_after_failure` growing while
    /// neither `resumed` nor `swept` does means incomplete uploads are
    /// piling up in the bucket, where their parts are billed.
    pub multipart_sessions_total: IntCounterVec,
    /// Bytes of kept parts a resumed upload did not send again (#668): what
    /// keeping sessions saves. Unlabelled, like the egress account.
    pub multipart_bytes_reused_total: IntCounter,
    /// Secret and ledger files accepted only because
    /// `security.allow_loose_secret_permissions` is true (#733), counted once
    /// per file per process. Unlabelled: the path and mode are in the WARN
    /// line and the audit record beside it. Anything above zero is an
    /// exposure an operator chose to keep.
    pub secret_file_permission_overrides_total: IntCounter,
    /// Ledger rows this process could not read: a value that is not of its
    /// column's type, or no position in a source. Each row counts once a day,
    /// however often it is read. Unlabelled: the row, the table and the column are
    /// in the ERROR line beside it. The next start refuses such a ledger.
    pub ledger_unreadable_rows_total: IntCounter,
}

/// The values of `action` on `vtop_audit_events_total` (#694); the same set
/// as `vtop_observe::audit::Action`.
pub const AUDIT_ACTIONS: [&str; 17] = [
    "ledger.replay",
    "ledger.prune",
    "ledger.migrate",
    "scrub.cursor",
    "cluster.init",
    "cluster.membership",
    "cluster.enable_features",
    "cluster.create_topic",
    "cluster.propose",
    "cluster.backup",
    "meta.raise_term",
    "node.repair",
    "node.reconfigure_range",
    "promotion.attest",
    "audit.gap",
    "security.override",
    "native.session",
];

/// The values of `outcome` on `vtop_audit_events_total`.
pub const AUDIT_OUTCOMES: [&str; 4] = ["attempt", "success", "failure", "refused"];

/// The values of `sink` on `vtop_audit_write_failures_total`.
pub const AUDIT_SINKS: [&str; 3] = ["log", "file", "ledger"];

fn labels3() -> Vec<&'static str> {
    vec!["tenant", "source_type", "format"]
}

impl Metrics {
    /// Build and register the metric set.
    ///
    /// Returns `Err` if registration fails rather than swallowing it: a metric
    /// that silently failed to register renders as a permanently-zero panel,
    /// which is more dangerous than an obviously missing one.
    pub fn new() -> Result<Self, prometheus::Error> {
        let registry = Registry::new_custom(Some("vtop".into()), None)?;

        let cv = |name: &str, help: &str, labels: Vec<&str>| -> Result<IntCounterVec, _> {
            let c = IntCounterVec::new(Opts::new(name, help), &labels)?;
            registry.register(Box::new(c.clone()))?;
            Ok::<IntCounterVec, prometheus::Error>(c)
        };

        let batches_total = cv(
            "batches_total",
            "Batches entering each lifecycle state; sum by (state) reconstructs the pipeline funnel",
            vec!["tenant", "source_type", "format", "state"],
        )?;
        let verified_total = cv(
            "verified_total",
            "Batches that passed verification (object and manifest confirmed)",
            labels3(),
        )?;
        let commits_total = cv(
            "commits_total",
            "Source progress commits; MUST never exceed vtop_verified_total (the core invariant)",
            labels3(),
        )?;
        let verification_failures_total = cv(
            "verification_failures_total",
            "Verification failures; any non-zero value is an incident (object did not match its manifest)",
            labels3(),
        )?;
        let verification_backend_limited_total = cv(
            "verification_backend_limited_total",
            "Size-only verifications accepted under an explicit require_strong_verification=false opt-out, counted where vtop_verified_total is (the running engine at VERIFIED, recovery at its commit); each accepts same-size corruption",
            labels3(),
        )?;
        let verification_mode = IntGaugeVec::new(
            Opts::new(
                "verification_mode",
                "1 for the verification mode this engine started in: size_only means upload.require_strong_verification is false and same-size corruption is accepted",
            ),
            &["tenant", "mode"],
        )?;
        registry.register(Box::new(verification_mode.clone()))?;
        let object_lock_mode = IntGaugeVec::new(
            Opts::new(
                "object_lock_mode",
                "1 for the S3 Object Lock mode this engine writes under (governance, compliance), or for off when upload.object_lock is unset",
            ),
            &["tenant", "mode"],
        )?;
        registry.register(Box::new(object_lock_mode.clone()))?;
        let server_side_encryption_mode = IntGaugeVec::new(
            Opts::new(
                "server_side_encryption_mode",
                "1 for the server-side encryption mode this engine writes under (none, sse-s3, sse-kms), from upload.server_side_encryption.mode",
            ),
            &["tenant", "mode"],
        )?;
        registry.register(Box::new(server_side_encryption_mode.clone()))?;
        let object_lock_checks_total = cv(
            "object_lock_checks_total",
            "S3 Object Lock checks of written or reused objects and manifests, by result (ok, missing, mode_mismatch, too_short, legal_hold_missing, error) and bucket_not_locked or store_unsupported for a batch refused at its bucket's preflight; anything but ok failed the batch, which is replayed",
            vec!["tenant", "result"],
        )?;
        let replay_required_total = cv(
            "replay_required_total",
            "Batches marked REPLAY_REQUIRED and re-read from source",
            labels3(),
        )?;
        let recovery_unsupported_manifest_total = cv(
            "recovery_unsupported_manifest_total",
            "VERIFIED batches whose manifest recovery found to be from a newer release than this engine reads (#671); upgrade the engine",
            labels3(),
        )?;
        let recovery_held_total = cv(
            "recovery_held_total",
            "Ranges recovery held instead of rewinding, by reason (ledger_write_failed: the state store refused the replay decision; newer_manifest: a newer release wrote the batch; store_unreadable: the object of a VERIFIED batch could not be read back, so it waits for the store and its source is read again); a held range holds back every VERIFIED range above it in its source unit, and a rewind above it starts at it instead (#782); one of a file or spool below what is committed is read again only by the next start",
            vec!["tenant", "source_type", "reason"],
        )?;
        let recovery_rewinds_lowered_total = cv(
            "recovery_rewinds_lowered_total",
            "Rewinds recovery applied at the start of a held range of the same source unit below them instead of their own, so the held range is read again with them; the ranges above it are archived twice (#782)",
            vec!["tenant", "source_type"],
        )?;
        let recovery_rechecks_total = cv(
            "recovery_rechecks_total",
            "VERIFIED batches recovery re-checked against storage, by the class they were verified with (strong, size_only; unknown for a row from before #664 or with a newer release's class) and the re-check's result (strong, size_only, failed, unsupported_version, unreadable: the store said nothing about the object). verification_class=strong with result=size_only: the store can no longer confirm content verified strongly; restore checksum support on the backend, then run vtopctl scrub",
            vec!["tenant", "source_type", "format", "verification_class", "result"],
        )?;
        let manifests_written_total = cv(
            "manifests_written_total",
            "Manifests stored, by manifest version (manifest.write_version); readers before v0.8.0 report version 0.4 manifests as tampered",
            vec!["tenant", "version"],
        )?;
        let verification_receipts_total = cv(
            "verification_receipts_total",
            "Verification receipts by result: written (by the engine after VERIFIED), failed (could not be written, or under Object Lock not stored locked; the batch committed regardless, and the WARN verification_receipt_failed says why), repaired (written by recovery for a VERIFIED batch that had none)",
            vec!["tenant", "result"],
        )?;
        let manifest_authentications_total = cv(
            "manifest_authentications_total",
            "Manifest MAC checks by key_id (a configured key id; none: a key with no id, or no id and no legacy key; other: an id not in this keyring) and result (ok, failed, unknown_key, retired_key). unknown_key or retired_key: the manifest is unauthenticated, not corrupt; add the key as verify-only, or accept that the id was retired",
            vec!["key_id", "result"],
        )?;
        let failed_total = cv(
            "failed_total",
            "Batches that reached the FAILED state",
            labels3(),
        )?;
        let batch_errors_total = cv(
            "batch_errors_total",
            "Batches that ended in an error before they were VERIFIED without reaching the FAILED state: the store did not answer or refused the request that verifies them, the ledger did not take a write, the manifest could not be written to the working directory, or the batch's task crashed. Their ranges are read again. The ERROR line \"batch ended in an error before it was VERIFIED\" names each",
            labels3(),
        )?;
        let records_total = cv(
            "records_total",
            "Telemetry records archived; derive records/sec with rate() in PromQL",
            labels3(),
        )?;
        let bytes_in_total = cv(
            "bytes_in_total",
            "Uncompressed source bytes read into batches",
            labels3(),
        )?;
        let bytes_out_total = cv(
            "bytes_out_total",
            "Compressed bytes uploaded to object storage (bytes actually on the wire)",
            labels3(),
        )?;
        let source_read_errors_total = cv(
            "source_read_errors_total",
            "Source reads that failed and were skipped for this cycle (see logs for the path)",
            vec!["tenant", "source_type"],
        )?;
        let object_key_decisions_total = cv(
            "object_key_decisions_total",
            "How each batch's object key was decided (#626): derived (uploaded under its content-derived key), reused (the verified object was already stored, no upload), fallback_differs / fallback_size_only / fallback_unreadable (an object is at the derived key and does not verify, verifies by size only, or could not be read) and fallback_unchecked (the store refused or failed the check of the key): the batch was written under its per-attempt key instead of overwriting anything, probe_throttled (the batch failed and was handed back), per_attempt (no checksum, or a backend that cannot report an absent key); under the Object Lock profile (#709) fallback_unlocked / fallback_lock_elapsed / fallback_lock_mode / fallback_hold_missing (the verified object at the derived key has no lock, an ended one, the other mode, or no legal hold: a fresh locked object was written under the per-attempt key) and lock_withheld (the fresh object written for the range moments ago is not usable either; nothing was written and the batch failed)",
            vec!["tenant", "source_type", "format", "decision"],
        )?;
        let replay_rebuilds_total = cv(
            "replay_rebuilds_total",
            "What each replay of a window an earlier attempt sealed came to (#626): exact (rebuilt over exactly the recorded range, filed under the hour it was first sealed in, with the bytes the earlier attempt uploaded where the ledger recorded them, under the derived key), bytes_differ (rebuilt over exactly the recorded range, but its bytes differ from the object the earlier attempt uploaded: a second object is written and the earlier one is left as it is), fallback (the same bytes, but the key decision fell back to the per-attempt key, see vtop_object_key_decisions_total: a second object is written), refused (the source could not stop the re-read at the recorded end; read to the current end as before), too_large (over 4x the current batching limits; not bounded) or dropped_at_stop (the engine stopped inside a rebuild and dropped the partial window; the next start reads it again)",
            vec!["tenant", "source_type", "format", "result"],
        )?;
        let upload_throttled_total = cv(
            "upload_throttled_total",
            "Uploads the object store answered with a throttle (HTTP 429/503 or an S3 SlowDown/Throttling code) after the backend's own retries; a sustained rate means the store wants less concurrency, not more retries",
            vec!["tenant", "source_type", "format", "stage"],
        )?;
        // Zero label dimensions, as a Vec rather than a plain counter: a vec
        // with no child emits no sample, so the family appears only once the
        // shaper creates its child — exactly when a cap is configured (#481).
        let upload_egress_bytes_total = cv(
            "upload_egress_bytes_total",
            "Request-body bytes admitted through the upload egress shaper, retries included; present only when upload.max_egress_bytes_per_second is set. Application-layer accounting, not a host network counter",
            vec![],
        )?;
        let file_delete_decisions_total = cv(
            "file_delete_decisions_total",
            "delete_after_commit decisions about fully archived files, by outcome (deleted, or why kept); the path is in the log line",
            vec!["outcome"],
        )?;
        let file_delete_waiting_bytes = IntGauge::with_opts(Opts::new(
            "file_delete_waiting_bytes",
            "Bytes of archived files that delete_after_commit is due to delete and has still to compare with what was archived",
        ))?;
        registry.register(Box::new(file_delete_waiting_bytes.clone()))?;
        let source_files_matched = IntGaugeVec::new(
            Opts::new(
                "source_files_matched",
                "Files the patterns of the file or syslog_spool source match at the last listing; one that two patterns match counts for each",
            ),
            &["source_type"],
        )?;
        registry.register(Box::new(source_files_matched.clone()))?;
        let source_patterns_empty = IntGaugeVec::new(
            Opts::new(
                "source_patterns_empty",
                "Patterns of the file or syslog_spool source that match no file at the last listing, so nothing is archived for them; with delete_after_commit only those whose directory is gone (the WARN line names the pattern). For kafka 1 while no topic is there to read",
            ),
            &["source_type"],
        )?;
        registry.register(Box::new(source_patterns_empty.clone()))?;
        let source_open_lines = IntGaugeVec::new(
            Opts::new(
                "source_open_lines",
                "Files of the file or syslog_spool source whose last line has no newline and has not changed for a minute, so it is not archived (the WARN line names them)",
            ),
            &["source_type"],
        )?;
        registry.register(Box::new(source_open_lines.clone()))?;
        let verified_batches_waiting = IntGaugeVec::new(
            Opts::new(
                "verified_batches_waiting",
                "VERIFIED batches of an earlier run that wait to be committed since a start at which the object store could not be read; not lost (the WARN line says what they wait for)",
            ),
            &["source_type"],
        )?;
        registry.register(Box::new(verified_batches_waiting.clone()))?;
        let retention_lost_records_total = cv(
            "retention_lost_records_total",
            "Records source-side retention removed before the engine read them; any increase is data loss upstream of the archive (see logs for topic/partition)",
            vec!["tenant", "source_type"],
        )?;
        let kafka_partition_events_total = cv(
            "kafka_partition_events_total",
            "Kafka partition-list changes seen while reading and what the source did (see logs for topic/partition): no_partitions, lookup_failed, grew, new_partition_from_beginning, start_deferred, pinned_before_renewal, not_listed, recreated_or_truncated; and, once per topic, what its records have that the archive does not keep: not_kept_null, not_kept_newline, not_kept_key, not_kept_headers",
            vec!["event"],
        )?;
        let kafka_longest_wait_seconds = IntGauge::with_opts(Opts::new(
            "kafka_longest_wait_seconds",
            "How long the Kafka partition that waits longest has held records of which the engine read none; 0 when none waits (see logs for topic/partition)",
        ))?;
        registry.register(Box::new(kafka_longest_wait_seconds.clone()))?;
        let audit_events_total = cv(
            "audit_events_total",
            "Audit records written, by action (the closed set in docs/operate/auditing.md) and outcome (attempt, success, failure, refused)",
            vec!["action", "outcome"],
        )?;
        let audit_write_failures_total = cv(
            "audit_write_failures_total",
            "Audit records that could not be written to a sink (log, file, ledger); a destructive ledger command is refused when its attempt record cannot be written",
            vec!["sink"],
        )?;
        let multipart_parts_total = cv(
            "multipart_parts_total",
            "Multipart parts by result (#668): uploaded (sent in this upload call; after a restart, to each upload), reused (kept from an earlier call and not sent again), retried (one per extra attempt at a part), failed (the part's last attempt in the call failed); the object path is in the log line",
            vec!["result"],
        )?;
        let multipart_sessions_total = cv(
            "multipart_sessions_total",
            "Multipart sessions by outcome (#668): completed, resumed (an earlier call's session adopted), restarted (the store no longer held the upload; a new one was started), kept_after_failure (an upload failed and its session and parts were kept for the replay), swept (an abandoned session's upload was aborted)",
            vec!["outcome"],
        )?;
        let multipart_bytes_reused_total = IntCounter::with_opts(Opts::new(
            "multipart_bytes_reused_total",
            "Bytes of kept multipart parts a resumed upload did not send again (#668)",
        ))?;
        registry.register(Box::new(multipart_bytes_reused_total.clone()))?;
        let secret_file_permission_overrides_total = IntCounter::with_opts(Opts::new(
            "secret_file_permission_overrides_total",
            "Key, state-store, ledger and audit files other local users can read, accepted only because security.allow_loose_secret_permissions is true (#733); the path and mode are in the log line and the audit record",
        ))?;
        registry.register(Box::new(secret_file_permission_overrides_total.clone()))?;
        let ledger_unreadable_rows_total = IntCounter::with_opts(Opts::new(
            "ledger_unreadable_rows_total",
            "Ledger rows that could not be read, each counted once a day: a value was changed by hand or damaged. The ERROR line ledger_row_unreadable names table, column and row. The engine does not start on such a ledger",
        ))?;
        registry.register(Box::new(ledger_unreadable_rows_total.clone()))?;
        let source_replay_refused_total = cv(
            "source_replay_refused_total",
            "Failed ranges the source refused to hand back for re-reading, or whose re-read it then refused; each is a range missing from the archive (see logs for the path). For a file: its file cannot be proven reachable - truncated, replaced or rewritten in place, or rotated away and then removed, compressed, copied by copytruncate, or truncated or rewritten before its re-read",
            vec!["tenant", "source_type"],
        )?;

        // Buckets span 1ms..~30s: compression is sub-millisecond on small
        // batches while an upload to a slow backend can take seconds. Default
        // buckets would put nearly everything in one bin and answer nothing.
        let stage_buckets = vec![
            0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
        ];
        let stage_duration_seconds = HistogramVec::new(
            HistogramOpts::new(
                "stage_duration_seconds",
                "Wall-clock duration of each pipeline stage",
            )
            .buckets(stage_buckets.clone()),
            &["tenant", "source_type", "format", "stage"],
        )?;
        registry.register(Box::new(stage_duration_seconds.clone()))?;

        // A batch can legitimately take a minute: it seals on max_batch_age
        // (60s by default), so the upper buckets must reach past that or every
        // idle-lab batch lands in +Inf.
        let batch_duration_seconds = HistogramVec::new(
            HistogramOpts::new(
                "batch_duration_seconds",
                "End-to-end batch duration, from batch start to source-committed",
            )
            .buckets(vec![
                0.01, 0.05, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0,
            ]),
            &labels3(),
        )?;
        registry.register(Box::new(batch_duration_seconds.clone()))?;

        let compression_ratio = HistogramVec::new(
            HistogramOpts::new(
                "compression_ratio",
                "Uncompressed/compressed size ratio; 1.0 means compression achieved nothing",
            )
            .buckets(vec![1.0, 1.5, 2.0, 3.0, 4.0, 5.0, 7.5, 10.0, 20.0, 50.0]),
            &labels3(),
        )?;
        registry.register(Box::new(compression_ratio.clone()))?;

        let inflight_batches = IntGauge::with_opts(Opts::new(
            "inflight_batches",
            "Batches accumulated in memory but not yet sealed",
        ))?;
        registry.register(Box::new(inflight_batches.clone()))?;
        let last_cycle_timestamp_seconds = IntGauge::with_opts(Opts::new(
            "last_cycle_timestamp_seconds",
            "Unix time at which the engine last finished a pass over all its sources; 0 until the first",
        ))?;
        registry.register(Box::new(last_cycle_timestamp_seconds.clone()))?;
        let sealed_batches_in_flight = IntGauge::with_opts(Opts::new(
            "sealed_batches_in_flight",
            "Batches sealed and not yet settled: uploading, verifying, or verified and waiting for a batch sealed before them",
        ))?;
        registry.register(Box::new(sealed_batches_in_flight.clone()))?;
        let upload_width = IntGauge::with_opts(Opts::new(
            "upload_width",
            "Uploads kept in flight this cycle: the configured width, or the adaptive controller's current width when batching.adaptive_width is enabled",
        ))?;
        registry.register(Box::new(upload_width.clone()))?;
        let bucket_versioning_paused = IntGauge::with_opts(Opts::new(
            "bucket_versioning_paused",
            "Buckets the engine stopped writing to under upload.require_object_versioning because they no longer keep object versions (a PUT returned no version to pin, or the store said versioning is not enabled); nothing in them commits until versioning is enabled again, and the engine checks on a backoff of at most 60 s",
        ))?;
        registry.register(Box::new(bucket_versioning_paused.clone()))?;
        let bucket_versioning_paused_batches_total = cv(
            "bucket_versioning_paused_batches_total",
            "Batches that failed without writing anything because writes to their bucket were paused (see vtop_bucket_versioning_paused); each is replayed",
            labels3(),
        )?;

        Ok(Self {
            registry,
            batches_total,
            verified_total,
            commits_total,
            verification_failures_total,
            verification_backend_limited_total,
            verification_mode,
            object_lock_mode,
            server_side_encryption_mode,
            object_lock_checks_total,
            replay_required_total,
            failed_total,
            batch_errors_total,
            recovery_unsupported_manifest_total,
            recovery_held_total,
            recovery_rewinds_lowered_total,
            recovery_rechecks_total,
            manifests_written_total,
            verification_receipts_total,
            manifest_authentications_total,
            records_total,
            bytes_in_total,
            bytes_out_total,
            stage_duration_seconds,
            batch_duration_seconds,
            compression_ratio,
            inflight_batches,
            last_cycle_timestamp_seconds,
            sealed_batches_in_flight,
            upload_width,
            bucket_versioning_paused,
            bucket_versioning_paused_batches_total,
            source_read_errors_total,
            retention_lost_records_total,
            source_replay_refused_total,
            upload_throttled_total,
            upload_egress_bytes_total,
            file_delete_decisions_total,
            file_delete_waiting_bytes,
            source_files_matched,
            source_patterns_empty,
            source_open_lines,
            verified_batches_waiting,
            object_key_decisions_total,
            replay_rebuilds_total,
            kafka_partition_events_total,
            kafka_longest_wait_seconds,
            audit_events_total,
            audit_write_failures_total,
            multipart_parts_total,
            multipart_sessions_total,
            multipart_bytes_reused_total,
            secret_file_permission_overrides_total,
            ledger_unreadable_rows_total,
        })
    }

    /// Render the registry in Prometheus text format.
    pub fn encode(&self) -> Result<String, prometheus::Error> {
        let mut buf = Vec::new();
        TextEncoder::new().encode(&self.registry.gather(), &mut buf)?;
        String::from_utf8(buf).map_err(|e| prometheus::Error::Msg(e.to_string()))
    }
}

/// Process-wide metrics.
///
/// A single registry per process: the engine constructs one and the HTTP
/// endpoint reads it. `OnceLock` (not lazy_static) so a registration failure
/// surfaces at startup rather than on first use.
static METRICS: OnceLock<Metrics> = OnceLock::new();

/// Initialize the global metric set. Idempotent; safe to call more than once
/// (tests do).
pub fn init() -> Result<&'static Metrics, prometheus::Error> {
    if let Some(m) = METRICS.get() {
        return Ok(m);
    }
    let m = Metrics::new()?;
    Ok(METRICS.get_or_init(|| m))
}

/// The global metric set, if initialized.
///
/// Returns `Option` rather than panicking: metrics are optional (the endpoint is
/// only started when `VTOP_METRICS_ADDR` is set), and telemetry must never be
/// able to take down the data path.
pub fn metrics() -> Option<&'static Metrics> {
    METRICS.get()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn init_is_idempotent_and_registration_succeeds() {
        let a = init().expect("metrics must register");
        let b = init().expect("second init must not fail");
        assert!(std::ptr::eq(a, b), "init() must return the same instance");
    }

    #[test]
    fn encodes_prometheus_text_with_the_vtop_prefix() {
        let m = init().unwrap();
        m.records_total
            .with_label_values(&["default", "file", "jsonl"])
            .inc_by(5);
        let text = m.encode().unwrap();
        assert!(
            text.contains("vtop_records_total"),
            "metrics must carry the vtop_ prefix: {text}"
        );
        assert!(text.contains("# TYPE vtop_records_total counter"));
        assert!(
            text.contains(r#"source_type="file""#),
            "labels must be present"
        );
    }

    /// Guards the design rule: labels must be bounded. batch_id is unbounded and
    /// must never appear, or the TSDB series count grows without limit.
    #[test]
    fn no_unbounded_labels_are_exposed() {
        let m = init().unwrap();
        let text = m.encode().unwrap();
        for forbidden in ["batch_id", "object_uri", "manifest_uri", "path="] {
            assert!(
                !text.contains(forbidden),
                "high-cardinality label {forbidden} must not be a metric label"
            );
        }
    }

    #[test]
    fn every_stage_label_is_recorded() {
        let m = init().unwrap();
        for s in STAGES {
            m.stage_duration_seconds
                .with_label_values(&["default", "kafka", "cef", s])
                .observe(0.01);
        }
        let text = m.encode().unwrap();
        for s in STAGES {
            assert!(
                text.contains(&format!(r#"stage="{s}""#)),
                "missing stage {s}"
            );
        }
    }

    #[test]
    fn the_egress_counter_is_absent_until_a_shaper_touches_it() {
        // A private registry, not the global one: another test in this binary
        // may have created the child already. #481: with no cap there is no
        // shaper, and a zero sample would read as "nothing was uploaded" to a
        // harness summing it — so the family must carry NO sample until the
        // shaper creates its child, and then an exact count.
        let m = Metrics::new().unwrap();
        let text = m.encode().unwrap();
        assert!(
            !text.contains("vtop_upload_egress_bytes_total"),
            "an unshaped process must not export the egress account: {text}"
        );
        m.upload_egress_bytes_total
            .with_label_values::<&str>(&[])
            .inc_by(4096);
        let text = m.encode().unwrap();
        assert!(
            text.contains("vtop_upload_egress_bytes_total 4096"),
            "a shaped process exports the exact admitted count, unlabelled: {text}"
        );
    }
}
