//! A deadline on every state-store request (#556).
//!
//! The engine awaits the ledger on its hot path: a batch cannot be recorded,
//! verified or committed without it. A store that accepts a connection and
//! then never answers (a Postgres primary that was blackholed mid-failover,
//! a half-open TCP connection) blocks that await until the kernel gives up on
//! the socket, which is many minutes, with the process alive, the health
//! endpoint green and no error logged anywhere. Every request here is bounded
//! instead, and an expired one is a [`VtopError::State`] the engine already
//! handles like any other ledger failure.
//!
//! A timed-out request is an UNKNOWN outcome, not a failed one: the statement
//! may have committed on the server. That is safe for this ledger by
//! construction. Every transition is checked against the state machine and is
//! idempotent in effect, a source commit is only ever applied after the
//! batch is recorded VERIFIED, and recovery re-reads rows it finds
//! incomplete. The worst case is a range archived twice, never a lost one.

use crate::models::{
    BatchFilter, BatchPatch, BatchRecord, CommittedCursor, CommittedKafkaOffset, CommittedOver,
    FileRange, HeldByAnother, Newest, PathPage, ReplacedContent, RowKey,
};
use crate::store::{
    BatchVisitor, CommittedPathVisitor, FileRangeVisitor, ReplacedContentVisitor, StateStore,
};
use async_trait::async_trait;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use vtop_core::errors::VtopError;
use vtop_core::state_machine::BatchState;
use vtop_core::types::SourceType;

/// The deadline [`crate::connect_state_store`] applies when the caller does
/// not choose one.
pub const DEFAULT_REQUEST_DEADLINE: Duration = Duration::from_secs(30);

/// Whole-ledger operations (startup cursor seeding, recovery claims, history
/// pruning) get this many times the single-row deadline: they legitimately
/// touch many rows, and failing startup because a scan took longer than a
/// point read would trade a hang for an outage.
const SCAN_FACTOR: u32 = 10;

/// A scan that gives nothing before it is finished may take this many scan
/// deadlines while the store answers other requests: see
/// [`DeadlineStore::while_answering`].
const MOST_SCANS: u32 = 6;

/// Wraps a [`StateStore`] so that no request outlives its deadline.
pub struct DeadlineStore {
    inner: Box<dyn StateStore>,
    point: Duration,
    scan: Duration,
}

impl DeadlineStore {
    /// `point` bounds single-row operations; scans get ten times it.
    pub fn new(inner: Box<dyn StateStore>, point: Duration) -> Self {
        Self {
            inner,
            point,
            scan: point.saturating_mul(SCAN_FACTOR),
        }
    }

    async fn within<T>(
        &self,
        operation: &'static str,
        limit: Duration,
        call: impl Future<Output = Result<T, VtopError>>,
    ) -> Result<T, VtopError> {
        match tokio::time::timeout(limit, call).await {
            Ok(result) => result,
            Err(_) => Err(expired(operation, limit)),
        }
    }

    /// A scan of the whole ledger that a start cannot do without, and that
    /// gives nothing before it is finished. Its time grows with the ledger, so
    /// one limit cannot tell a long ledger from a store that is gone: with
    /// some millions of Kafka rows every start ran into it, and the engine
    /// never started again. When the limit has passed, the store is asked
    /// something small. If it answers, the scan goes on; if not, it fails as
    /// before. [`MOST_SCANS`] bounds it all the same: the scan's own
    /// connection can be the one that is dead.
    async fn while_answering<T>(
        &self,
        operation: &'static str,
        call: impl Future<Output = Result<T, VtopError>>,
    ) -> Result<T, VtopError> {
        let mut call = std::pin::pin!(call);
        for scans in 1.. {
            if let Ok(result) = tokio::time::timeout(self.scan, &mut call).await {
                return result;
            }
            if scans == MOST_SCANS || !self.answers(operation, scans).await {
                return Err(expired(operation, self.scan * scans));
            }
        }
        unreachable!("the scans are counted up to MOST_SCANS")
    }

    /// Whether the store answers a request for one row, said in the log.
    async fn answers(&self, operation: &'static str, scans: u32) -> bool {
        let one_row = tokio::time::timeout(self.point, self.inner.get_batch(""));
        let answers = matches!(one_row.await, Ok(Ok(_)));
        if answers {
            let waited = self.scan * scans;
            tracing::warn!(
                operation,
                "the ledger is still being read for {operation} after {waited:?}. The state store \
                 answers other requests, so this is probably a long ledger and not a lost \
                 connection. This read fails after {:?}. Pruning keeps the ledger short \
                 (engine.ledger_retention_days, or vtopctl prune-ledger on PostgreSQL), and \
                 engine.state_store_timeout_seconds sets the limit",
                self.scan * MOST_SCANS,
            );
        }
        answers
    }

    /// A read that hands over what it finds as it goes, `visited` counting
    /// it. Bounded by progress, not by its whole length: the read fails when
    /// nothing arrived for one scan deadline. The time the visitor takes is
    /// between two waits for the store, so a slow visitor does not expire it,
    /// and a ledger that needs longer than one deadline to read is read while
    /// its rows keep coming. The first can take longer, as in
    /// [`DeadlineStore::while_answering`]: the store may sort them all before.
    async fn while_rows_come(
        &self,
        operation: &'static str,
        visited: &AtomicU64,
        mut read: Pin<Box<dyn Future<Output = Result<(), VtopError>> + Send + '_>>,
    ) -> Result<(), VtopError> {
        let mut before = 0;
        for scans in 1_u32.. {
            if let Ok(result) = tokio::time::timeout(self.scan, &mut read).await {
                return result;
            }
            let now = visited.load(Ordering::Relaxed);
            if now == before {
                let first = now == 0 && scans < MOST_SCANS;
                if !(first && self.answers(operation, scans).await) {
                    let waited = if now == 0 { scans } else { 1 };
                    return Err(expired(operation, self.scan * waited));
                }
            }
            before = now;
        }
        unreachable!("the scans end with the read, or when no row comes")
    }
}

fn expired(operation: &'static str, limit: Duration) -> VtopError {
    VtopError::State(format!(
        "state store {operation} did not complete within {limit:?}: no answer \
         (blackholed connection, failover in progress?), or a ledger that takes longer to read \
         than engine.state_store_timeout_seconds allows. The request's outcome is unknown"
    ))
}

#[async_trait]
impl StateStore for DeadlineStore {
    async fn save_batch_state(&self, rec: &BatchRecord) -> Result<(), VtopError> {
        self.within(
            "save_batch_state",
            self.point,
            self.inner.save_batch_state(rec),
        )
        .await
    }

    async fn update_batch_state(
        &self,
        batch_id: &str,
        to: BatchState,
        patch: &BatchPatch,
    ) -> Result<(), VtopError> {
        self.within(
            "update_batch_state",
            self.point,
            self.inner.update_batch_state(batch_id, to, patch),
        )
        .await
    }

    async fn get_batch(&self, batch_id: &str) -> Result<Option<BatchRecord>, VtopError> {
        self.within("get_batch", self.point, self.inner.get_batch(batch_id))
            .await
    }

    async fn renew_claim(&self, batch_id: &str, lease_until: &str) -> Result<bool, VtopError> {
        self.within(
            "renew_claim",
            self.point,
            self.inner.renew_claim(batch_id, lease_until),
        )
        .await
    }

    async fn claim_incomplete_batches(
        &self,
        owner: &str,
        now: &str,
        lease_until: &str,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        self.while_answering(
            "claim_incomplete_batches",
            self.inner.claim_incomplete_batches(owner, now, lease_until),
        )
        .await
    }

    async fn max_committed_end_bytes(
        &self,
        source_type: SourceType,
    ) -> Result<Vec<(String, u64)>, VtopError> {
        self.while_answering(
            "max_committed_end_bytes",
            self.inner.max_committed_end_bytes(source_type),
        )
        .await
    }

    async fn committed_cursors(
        &self,
        source_type: SourceType,
    ) -> Result<Vec<CommittedCursor>, VtopError> {
        self.while_answering(
            "committed_cursors",
            self.inner.committed_cursors(source_type),
        )
        .await
    }

    async fn committed_over(
        &self,
        source_type: SourceType,
        path: &str,
        inode: u64,
        range: std::ops::Range<u64>,
        after: (&str, &str),
    ) -> Result<CommittedOver, VtopError> {
        self.within(
            "committed_over",
            self.scan,
            self.inner
                .committed_over(source_type, path, inode, range, after),
        )
        .await
    }

    async fn newest_of_file(
        &self,
        source_type: SourceType,
        path: &str,
        inode: u64,
        from: Option<(&str, &str)>,
        limit: u32,
    ) -> Result<Newest, VtopError> {
        self.within(
            "newest_of_file",
            self.scan,
            self.inner
                .newest_of_file(source_type, path, inode, from, limit),
        )
        .await
    }

    async fn files_of_a_path(
        &self,
        source_type: SourceType,
        path: &str,
        between: (Option<&RowKey>, Option<&RowKey>),
        limit: u32,
    ) -> Result<PathPage, VtopError> {
        self.within(
            "files_of_a_path",
            self.scan,
            self.inner
                .files_of_a_path(source_type, path, between, limit),
        )
        .await
    }

    async fn is_committed_from(
        &self,
        source_type: SourceType,
        path: &str,
        inode: u64,
        at: u64,
    ) -> Result<bool, VtopError> {
        self.within(
            "is_committed_from",
            self.point,
            self.inner.is_committed_from(source_type, path, inode, at),
        )
        .await
    }

    async fn committed_kafka_offsets(&self) -> Result<Vec<CommittedKafkaOffset>, VtopError> {
        self.while_answering(
            "committed_kafka_offsets",
            self.inner.committed_kafka_offsets(),
        )
        .await
    }

    async fn newest_created_at(&self) -> Result<Option<chrono::DateTime<chrono::Utc>>, VtopError> {
        self.while_answering("newest_created_at", self.inner.newest_created_at())
            .await
    }

    async fn committed_cursors_by_file(
        &self,
        source_type: SourceType,
    ) -> Result<Vec<CommittedCursor>, VtopError> {
        self.while_answering(
            "committed_cursors_by_file",
            self.inner.committed_cursors_by_file(source_type),
        )
        .await
    }

    async fn for_each_committed_path(
        &self,
        source_type: SourceType,
        visit: &mut CommittedPathVisitor<'_>,
    ) -> Result<(), VtopError> {
        let visited = AtomicU64::new(0);
        let mut counted = |files: Vec<CommittedCursor>| {
            visited.fetch_add(1, Ordering::Relaxed);
            visit(files)
        };
        let read = self
            .inner
            .for_each_committed_path(source_type, &mut counted);
        self.while_rows_come("for_each_committed_path", &visited, read)
            .await
    }

    async fn for_each_replaced_content(
        &self,
        source_type: SourceType,
        visit: &mut ReplacedContentVisitor<'_>,
    ) -> Result<(), VtopError> {
        let visited = AtomicU64::new(0);
        let mut counted = |row: ReplacedContent| {
            visited.fetch_add(1, Ordering::Relaxed);
            visit(row)
        };
        let read = self
            .inner
            .for_each_replaced_content(source_type, &mut counted);
        self.while_rows_come("for_each_replaced_content", &visited, read)
            .await
    }

    async fn for_each_file_range(
        &self,
        source_type: SourceType,
        paths: &[String],
        visit: &mut FileRangeVisitor<'_>,
    ) -> Result<(), VtopError> {
        let visited = AtomicU64::new(0);
        let mut counted = |row: FileRange| {
            visited.fetch_add(1, Ordering::Relaxed);
            visit(row)
        };
        let read = self
            .inner
            .for_each_file_range(source_type, paths, &mut counted);
        self.while_rows_come("for_each_file_range", &visited, read)
            .await
    }

    async fn list_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
        self.within("list_batches", self.scan, self.inner.list_batches())
            .await
    }

    async fn for_each_batch(&self, visit: &mut BatchVisitor<'_>) -> Result<(), VtopError> {
        let visited = AtomicU64::new(0);
        let mut counted = |row: BatchRecord| {
            visited.fetch_add(1, Ordering::Relaxed);
            visit(row)
        };
        let read = self.inner.for_each_batch(&mut counted);
        self.while_rows_come("for_each_batch", &visited, read).await
    }

    async fn batch_ids_newest_first(&self) -> Result<Vec<String>, VtopError> {
        self.within(
            "batch_ids_newest_first",
            self.scan,
            self.inner.batch_ids_newest_first(),
        )
        .await
    }

    async fn batch_ids_matching(
        &self,
        filter: &BatchFilter,
        limit: Option<u32>,
    ) -> Result<Vec<String>, VtopError> {
        self.within(
            "batch_ids_matching",
            self.scan,
            self.inner.batch_ids_matching(filter, limit),
        )
        .await
    }

    async fn newest_object_uris(
        &self,
        under: Option<&str>,
        limit: u32,
    ) -> Result<Vec<String>, VtopError> {
        self.within(
            "newest_object_uris",
            self.scan,
            self.inner.newest_object_uris(under, limit),
        )
        .await
    }

    async fn batches_held_by_others(
        &self,
        owner: &str,
        now: &str,
    ) -> Result<Vec<HeldByAnother>, VtopError> {
        self.within(
            "batches_held_by_others",
            self.scan,
            self.inner.batches_held_by_others(owner, now),
        )
        .await
    }

    async fn batches_by_ids(&self, batch_ids: &[String]) -> Result<Vec<BatchRecord>, VtopError> {
        self.within(
            "batches_by_ids",
            self.scan,
            self.inner.batches_by_ids(batch_ids),
        )
        .await
    }

    async fn list_incomplete_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
        self.within(
            "list_incomplete_batches",
            self.scan,
            self.inner.list_incomplete_batches(),
        )
        .await
    }

    async fn list_incomplete_batches_of(
        &self,
        source_type: SourceType,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        self.within(
            "list_incomplete_batches_of",
            self.scan,
            self.inner.list_incomplete_batches_of(source_type),
        )
        .await
    }

    async fn list_failed_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
        self.within(
            "list_failed_batches",
            self.scan,
            self.inner.list_failed_batches(),
        )
        .await
    }

    async fn committed_batches_with_digest(
        &self,
        source_type: SourceType,
        source_name: &str,
        object_sha256: &str,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        self.within(
            "committed_batches_with_digest",
            self.scan,
            self.inner
                .committed_batches_with_digest(source_type, source_name, object_sha256),
        )
        .await
    }

    async fn committed_batches_of_path(
        &self,
        source_type: SourceType,
        path: &str,
        below: Option<(&str, &str)>,
        limit: u32,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        self.within(
            "committed_batches_of_path",
            self.scan,
            self.inner
                .committed_batches_of_path(source_type, path, below, limit),
        )
        .await
    }

    async fn superseded_batches_of_path(
        &self,
        source_type: SourceType,
        path: &str,
        below: Option<(&str, &str)>,
        limit: u32,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        self.within(
            "superseded_batches_of_path",
            self.scan,
            self.inner
                .superseded_batches_of_path(source_type, path, below, limit),
        )
        .await
    }

    async fn was_made_before(&self, older: &str, newer: &str) -> Result<bool, VtopError> {
        self.within(
            "was_made_before",
            self.point,
            self.inner.was_made_before(older, newer),
        )
        .await
    }

    async fn written_order(
        &self,
        batch_ids: &[String],
    ) -> Result<Option<std::collections::HashMap<String, i64>>, VtopError> {
        self.within(
            "written_order",
            self.scan,
            self.inner.written_order(batch_ids),
        )
        .await
    }

    async fn mark_failed(&self, batch_id: &str, message: &str) -> Result<(), VtopError> {
        self.within(
            "mark_failed",
            self.point,
            self.inner.mark_failed(batch_id, message),
        )
        .await
    }

    async fn mark_verified(
        &self,
        batch_id: &str,
        class: crate::VerificationClass,
    ) -> Result<(), VtopError> {
        self.within(
            "mark_verified",
            self.point,
            self.inner.mark_verified(batch_id, class),
        )
        .await
    }

    async fn mark_source_committed(&self, batch_id: &str) -> Result<(), VtopError> {
        self.within(
            "mark_source_committed",
            self.point,
            self.inner.mark_source_committed(batch_id),
        )
        .await
    }

    async fn prune_committed_history(
        &self,
        older_than: &str,
        limit: u32,
    ) -> Result<u64, VtopError> {
        self.within(
            "prune_committed_history",
            self.scan,
            self.inner.prune_committed_history(older_than, limit),
        )
        .await
    }

    async fn prune_candidates(
        &self,
        older_than: &str,
        limit: u32,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        self.within(
            "prune_candidates",
            self.scan,
            self.inner.prune_candidates(older_than, limit),
        )
        .await
    }

    async fn prune_listed(&self, older_than: &str, batch_ids: &[String]) -> Result<u64, VtopError> {
        self.within(
            "prune_listed",
            self.scan,
            self.inner.prune_listed(older_than, batch_ids),
        )
        .await
    }

    async fn append_audit(
        &self,
        row: &crate::audit::AuditInsert,
        keyring: &vtop_core::manifest::ManifestKeyring,
    ) -> Result<crate::audit::AuditRow, VtopError> {
        self.within(
            "append_audit",
            self.point,
            self.inner.append_audit(row, keyring),
        )
        .await
    }

    async fn list_audit(
        &self,
        after_seq: i64,
        limit: u32,
    ) -> Result<Vec<crate::audit::AuditRow>, VtopError> {
        self.within(
            "list_audit",
            self.scan,
            self.inner.list_audit(after_seq, limit),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlite_store::SqliteStateStore;

    /// A ledger that accepts every request and never answers: the blackholed
    /// Postgres of a failover. A read of every row first yields `rows` rows,
    /// one each `every`.
    #[derive(Default)]
    struct Silent {
        rows: u32,
        every: Duration,
        /// Answers a request for one row, as a store does that is busy with a
        /// scan.
        answers: bool,
        /// How long a scan takes that gives nothing before it is finished.
        scan_takes: Option<Duration>,
    }

    impl Silent {
        async fn scan<T: Default>(&self) -> Result<T, VtopError> {
            match self.scan_takes {
                Some(time) => tokio::time::sleep(time).await,
                None => std::future::pending().await,
            }
            Ok(T::default())
        }
    }

    macro_rules! never {
        () => {
            std::future::pending().await
        };
    }

    #[async_trait]
    impl StateStore for Silent {
        async fn save_batch_state(&self, _: &BatchRecord) -> Result<(), VtopError> {
            never!()
        }
        async fn update_batch_state(
            &self,
            _: &str,
            _: BatchState,
            _: &BatchPatch,
        ) -> Result<(), VtopError> {
            never!()
        }
        async fn get_batch(&self, _: &str) -> Result<Option<BatchRecord>, VtopError> {
            if self.answers {
                return Ok(None);
            }
            never!()
        }
        async fn claim_incomplete_batches(
            &self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<Vec<BatchRecord>, VtopError> {
            self.scan().await
        }
        async fn renew_claim(&self, _: &str, _: &str) -> Result<bool, VtopError> {
            never!()
        }
        async fn max_committed_end_bytes(
            &self,
            _: SourceType,
        ) -> Result<Vec<(String, u64)>, VtopError> {
            self.scan().await
        }
        async fn committed_cursors(
            &self,
            _: SourceType,
        ) -> Result<Vec<CommittedCursor>, VtopError> {
            self.scan().await
        }
        async fn committed_kafka_offsets(&self) -> Result<Vec<CommittedKafkaOffset>, VtopError> {
            self.scan().await
        }
        async fn newest_created_at(
            &self,
        ) -> Result<Option<chrono::DateTime<chrono::Utc>>, VtopError> {
            self.scan().await
        }
        async fn committed_cursors_by_file(
            &self,
            _: SourceType,
        ) -> Result<Vec<CommittedCursor>, VtopError> {
            self.scan().await
        }
        async fn for_each_committed_path(
            &self,
            _: SourceType,
            visit: &mut CommittedPathVisitor<'_>,
        ) -> Result<(), VtopError> {
            if self.scan_takes.is_some() {
                self.scan::<()>().await?;
                return visit(Vec::new());
            }
            for _ in 0..self.rows {
                tokio::time::sleep(self.every).await;
                visit(Vec::new())?;
            }
            never!()
        }
        async fn for_each_replaced_content(
            &self,
            _: SourceType,
            _: &mut ReplacedContentVisitor<'_>,
        ) -> Result<(), VtopError> {
            never!()
        }
        async fn for_each_file_range(
            &self,
            _: SourceType,
            _: &[String],
            _: &mut FileRangeVisitor<'_>,
        ) -> Result<(), VtopError> {
            never!()
        }
        async fn list_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
            never!()
        }
        async fn for_each_batch(&self, visit: &mut BatchVisitor<'_>) -> Result<(), VtopError> {
            for row in 0..self.rows {
                tokio::time::sleep(self.every).await;
                visit(crate::test_battery::sample_record(&format!("row-{row}")))?;
            }
            never!()
        }
        async fn list_incomplete_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
            never!()
        }
        async fn list_incomplete_batches_of(
            &self,
            _: SourceType,
        ) -> Result<Vec<BatchRecord>, VtopError> {
            never!()
        }
        async fn list_failed_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
            never!()
        }
        async fn mark_failed(&self, _: &str, _: &str) -> Result<(), VtopError> {
            never!()
        }
        async fn mark_verified(
            &self,
            _: &str,
            _: crate::VerificationClass,
        ) -> Result<(), VtopError> {
            never!()
        }
        async fn mark_source_committed(&self, _: &str) -> Result<(), VtopError> {
            never!()
        }
        async fn prune_committed_history(&self, _: &str, _: u32) -> Result<u64, VtopError> {
            never!()
        }
        async fn prune_candidates(&self, _: &str, _: u32) -> Result<Vec<BatchRecord>, VtopError> {
            never!()
        }
        async fn prune_listed(&self, _: &str, _: &[String]) -> Result<u64, VtopError> {
            never!()
        }
    }

    fn assert_expired(result: Result<impl std::fmt::Debug, VtopError>, operation: &str) {
        match result {
            Err(VtopError::State(message)) => assert!(
                message.contains(operation) && message.contains("did not complete within"),
                "the error must name the operation and the bound: {message}"
            ),
            other => panic!("{operation} did not expire: {other:?}"),
        }
    }

    /// Every method of a silent store comes back as an error instead of hanging
    /// the caller — a point operation after its own bound, a scan after ten
    /// times it. `start_paused` makes the clock advance by itself, so a hang
    /// would fail the test by never finishing rather than by being slow.
    #[tokio::test(start_paused = true)]
    async fn a_silent_store_cannot_hang_any_request() {
        let store = DeadlineStore::new(Box::new(Silent::default()), Duration::from_secs(5));
        let rec = crate::test_battery::sample_record("deadline-1");
        assert_expired(store.save_batch_state(&rec).await, "save_batch_state");
        assert_expired(
            store
                .update_batch_state("b", BatchState::Sealed, &BatchPatch::default())
                .await,
            "update_batch_state",
        );
        assert_expired(store.get_batch("b").await, "get_batch");
        assert_expired(store.mark_failed("b", "x").await, "mark_failed");
        assert_expired(
            store
                .mark_verified("b", crate::VerificationClass::Strong)
                .await,
            "mark_verified",
        );
        assert_expired(
            store.mark_source_committed("b").await,
            "mark_source_committed",
        );
        // The scans.
        assert_expired(
            store.claim_incomplete_batches("o", "n", "l").await,
            "claim_incomplete_batches",
        );
        assert_expired(
            store.max_committed_end_bytes(SourceType::File).await,
            "max_committed_end_bytes",
        );
        assert_expired(
            store.committed_kafka_offsets().await,
            "committed_kafka_offsets",
        );
        assert_expired(store.newest_created_at().await, "newest_created_at");
        assert_expired(
            store.committed_cursors_by_file(SourceType::File).await,
            "committed_cursors_by_file",
        );
        assert_expired(
            store
                .for_each_committed_path(SourceType::File, &mut |_| Ok(()))
                .await,
            "for_each_committed_path",
        );
        assert_expired(
            store
                .for_each_replaced_content(SourceType::File, &mut |_| Ok(()))
                .await,
            "for_each_replaced_content",
        );
        assert_expired(
            store
                .for_each_file_range(SourceType::File, &[], &mut |_| Ok(()))
                .await,
            "for_each_file_range",
        );
        assert_expired(
            store
                .committed_over(SourceType::File, "/a.log", 1, 0..1, ("", ""))
                .await,
            "committed_over",
        );
        assert_expired(
            store
                .newest_of_file(SourceType::File, "/a.log", 1, None, 1)
                .await,
            "newest_of_file",
        );
        assert_expired(
            store
                .files_of_a_path(SourceType::File, "/a.log", (None, None), 1)
                .await,
            "files_of_a_path",
        );
        assert_expired(
            store
                .is_committed_from(SourceType::File, "/a.log", 1, 0)
                .await,
            "is_committed_from",
        );
        assert_expired(store.list_batches().await, "list_batches");
        assert_expired(
            store.for_each_batch(&mut |_| Ok(())).await,
            "for_each_batch",
        );
        assert_expired(
            store.batch_ids_newest_first().await,
            "batch_ids_newest_first",
        );
        assert_expired(
            store
                .batch_ids_matching(&BatchFilter::default(), None)
                .await,
            "batch_ids_matching",
        );
        assert_expired(
            store.newest_object_uris(None, 1).await,
            "newest_object_uris",
        );
        assert_expired(
            store
                .batches_held_by_others("e", "2026-01-01T00:00:00Z")
                .await,
            "batches_held_by_others",
        );
        assert_expired(store.batches_by_ids(&["b".into()]).await, "batches_by_ids");
        assert_expired(
            store.list_incomplete_batches().await,
            "list_incomplete_batches",
        );
        assert_expired(
            store.list_incomplete_batches_of(SourceType::File).await,
            "list_incomplete_batches_of",
        );
        assert_expired(store.list_failed_batches().await, "list_failed_batches");
        assert_expired(
            store
                .committed_batches_with_digest(SourceType::File, "/a.log", "aa")
                .await,
            "committed_batches_with_digest",
        );
        assert_expired(
            store
                .committed_batches_of_path(SourceType::File, "/a.log", None, 1)
                .await,
            "committed_batches_of_path",
        );
        assert_expired(store.was_made_before("a", "b").await, "was_made_before");
        assert_expired(
            store
                .prune_committed_history("2000-01-01T00:00:00Z", 1)
                .await,
            "prune_committed_history",
        );
    }

    /// A point operation is bounded by its own limit and a scan by ten times
    /// it: a scan that takes longer than a point read must not fail startup.
    #[tokio::test(start_paused = true)]
    async fn a_scan_gets_ten_times_the_single_row_deadline() {
        let store = DeadlineStore::new(Box::new(Silent::default()), Duration::from_secs(5));
        let started = tokio::time::Instant::now();
        let _ = store.get_batch("b").await;
        assert_eq!(started.elapsed(), Duration::from_secs(5));
        let started = tokio::time::Instant::now();
        let _ = store.list_batches().await;
        assert_eq!(started.elapsed(), Duration::from_secs(50));
    }

    /// A read of every row (#736) is judged by whether rows keep coming, and
    /// a connection that dies in the middle of it must not hang it either.
    #[tokio::test(start_paused = true)]
    async fn a_read_of_every_row_expires_when_its_rows_stop_coming() {
        let point = Duration::from_secs(5);
        let scan = point * SCAN_FACTOR;
        let every = Duration::from_secs(40);
        // Eight scan deadlines of rows, none of them a deadline apart.
        let store = DeadlineStore::new(
            Box::new(Silent {
                rows: 10,
                every,
                answers: true,
                ..Silent::default()
            }),
            point,
        );
        for by_path in [false, true] {
            let started = tokio::time::Instant::now();
            let mut seen = 0;
            let result = if by_path {
                let visit = &mut |_| {
                    seen += 1;
                    Ok(())
                };
                store.for_each_committed_path(SourceType::File, visit).await
            } else {
                let visit = &mut |_| {
                    seen += 1;
                    Ok(())
                };
                store.for_each_batch(visit).await
            };
            let name = ["for_each_batch", "for_each_committed_path"][usize::from(by_path)];
            assert_expired(result, name);
            assert_eq!(seen, 10, "a read whose rows keep coming was cut short");
            let silent = started.elapsed() - every * 10;
            assert!(
                silent <= scan * 2,
                "{name} hung {silent:?} after its last row"
            );
        }
    }

    async fn scans_of_a_start(store: &DeadlineStore) -> Vec<Result<(), VtopError>> {
        vec![
            store.newest_created_at().await.map(drop),
            store.committed_kafka_offsets().await.map(drop),
            store
                .committed_cursors(SourceType::SyslogSpool)
                .await
                .map(drop),
            store
                .committed_cursors_by_file(SourceType::SyslogSpool)
                .await
                .map(drop),
            store
                .max_committed_end_bytes(SourceType::File)
                .await
                .map(drop),
            store
                .claim_incomplete_batches("o", "n", "l")
                .await
                .map(drop),
            store
                .for_each_committed_path(SourceType::File, &mut |_| Ok(()))
                .await,
        ]
    }

    /// A ledger that takes several deadlines to read does not stop the start
    /// while the store answers. One that no longer answers does after the
    /// first, and a scan that never ends does at the last.
    #[tokio::test(start_paused = true)]
    async fn a_long_ledger_does_not_stop_a_start() {
        let point = Duration::from_secs(5);
        let scan = point * SCAN_FACTOR;
        let store = |answers, takes: u32| {
            let silent = Silent {
                answers,
                scan_takes: Some(scan * takes),
                ..Silent::default()
            };
            DeadlineStore::new(Box::new(silent), point)
        };
        for result in scans_of_a_start(&store(true, MOST_SCANS - 1)).await {
            result.unwrap();
        }
        for (answers, takes, scans) in [(false, 2, 1), (true, 1000, MOST_SCANS)] {
            let started = tokio::time::Instant::now();
            let results = scans_of_a_start(&store(answers, takes)).await;
            let each = started.elapsed() / u32::try_from(results.len()).unwrap();
            for result in results {
                assert_expired(result, "");
            }
            assert!(
                (scan * scans..=scan * scans + point).contains(&each),
                "answers={answers}: {each:?}"
            );
        }
    }

    /// The wrapper must be invisible to a store that answers.
    #[tokio::test]
    async fn a_responsive_store_behaves_exactly_as_it_did() {
        let inner = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let store = DeadlineStore::new(Box::new(inner), DEFAULT_REQUEST_DEADLINE);
        crate::test_battery::run_all(&store).await;
    }
}
