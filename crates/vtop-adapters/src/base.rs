//! Source adapter trait and shared types.
//!
//! `commit_progress()` MUST only be called by the engine after the batch state
//! is `VERIFIED`. Adapters MUST NOT commit progress automatically.

use async_trait::async_trait;
use std::time::Duration;
use vtop_core::errors::VtopError;
use vtop_core::types::{ProgressMarker, SourceType, TelemetryFormat};

/// The markers of one rewind group in [`SourceAdapter::replay_from_markers`]:
/// one unit (a Kafka partition of one group, a file or spool at one inode)
/// and one content generation, and which of them is rewound.
pub struct RewindGroup {
    /// Indices into the call's markers, in caller order.
    pub members: Vec<usize>,
    /// The member rewound: the lowest start; of equal starts, the later one,
    /// which describes the file as it is now.
    pub lowest: usize,
}

/// Group `markers` by unit and content generation, ordered by each group's
/// last member. Content proven to be another file's (fingerprints of the same
/// length with other bytes: a same-inode replacement) is a generation of its
/// own, so its rewind is attempted even when the old content's is refused.
pub fn rewind_groups(markers: &[ProgressMarker]) -> Vec<RewindGroup> {
    let mut groups: Vec<(RewindGroup, Vec<&vtop_core::types::ContentFingerprint>)> = Vec::new();
    for (i, marker) in markers.iter().enumerate() {
        let content = marker.content_fingerprint();
        let found = groups.iter_mut().find(|(group, contents)| {
            same_unit(&markers[group.lowest], marker)
                && !contents
                    .iter()
                    .any(|seen| content.is_some_and(|c| seen.same_content(c) == Some(false)))
        });
        match found {
            Some((group, contents)) => {
                group.members.push(i);
                if start_of(marker) <= start_of(&markers[group.lowest]) {
                    group.lowest = i;
                }
                if let Some(c) = content {
                    contents.push(c);
                }
            }
            None => groups.push((
                RewindGroup {
                    members: vec![i],
                    lowest: i,
                },
                content.into_iter().collect(),
            )),
        }
    }
    let mut groups: Vec<RewindGroup> = groups.into_iter().map(|(g, _)| g).collect();
    groups.sort_by_key(|g| g.members.last().copied().unwrap_or_default());
    groups
}

/// Whether two markers name the same unit: one Kafka partition of one
/// consumer group, or one file or spool path at one inode.
fn same_unit(a: &ProgressMarker, b: &ProgressMarker) -> bool {
    match (a, b) {
        (
            ProgressMarker::Kafka {
                topic: ta,
                partition: pa,
                consumer_group: ga,
                ..
            },
            ProgressMarker::Kafka {
                topic: tb,
                partition: pb,
                consumer_group: gb,
                ..
            },
        ) => ta == tb && pa == pb && ga == gb,
        (
            ProgressMarker::File {
                path: pa,
                inode: ia,
                ..
            },
            ProgressMarker::File {
                path: pb,
                inode: ib,
                ..
            },
        )
        | (
            ProgressMarker::SyslogSpool {
                path: pa,
                inode: ia,
                ..
            },
            ProgressMarker::SyslogSpool {
                path: pb,
                inode: ib,
                ..
            },
        ) => pa == pb && ia == ib,
        _ => false,
    }
}

/// Where a marker's range starts, in its unit's own position (an offset or a
/// byte).
fn start_of(marker: &ProgressMarker) -> i128 {
    match marker {
        ProgressMarker::Kafka { start_offset, .. } => i128::from(*start_offset),
        ProgressMarker::File { start_byte, .. }
        | ProgressMarker::SyslogSpool { start_byte, .. } => i128::from(*start_byte),
    }
}

/// A source the engine can read batches from.
#[derive(Debug, Clone)]
pub struct DiscoveredSource {
    pub source_type: SourceType,
    pub source_name: String,
    pub format: TelemetryFormat,
}

/// The result of reading a set of batch candidates from a source.
#[derive(Debug, Clone)]
pub struct ReadResult {
    /// Records in source order. May be empty if nothing was available.
    pub records: Vec<Vec<u8>>,
    /// Marker at the start of this read range (the resumable position).
    pub progress_start: ProgressMarker,
    /// Marker at the end of this read range (the candidate commit point).
    pub progress_end: ProgressMarker,
    pub first_timestamp: Option<String>,
    pub last_timestamp: Option<String>,
    /// When true, the records are raw object bytes that MUST be concatenated
    /// verbatim (whole-file / binary mode). When false, records are logical
    /// lines and are re-framed with a trailing newline on serialization, so the
    /// stored object is byte-exact with the covered source range.
    pub verbatim: bool,
}

impl ReadResult {
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }
}

/// Result of reading one source during a whole-adapter read pass.
pub struct SourceReadOutcome {
    /// Index into the `sources` slice passed to `read_all_batch_candidates`.
    pub source_index: usize,
    pub result: Result<Vec<ReadResult>, VtopError>,
}

/// Retention loss charged to one source (#361). The loss is reported per
/// source (topic) because the topic names the stream, and the stream names
/// the tenant the loss belongs to — a single adapter-wide sum could only ever
/// land on the engine-default tenant, however clearly the adapter saw whose
/// records were taken.
#[derive(Debug, Clone)]
pub struct SourceRetentionLoss {
    pub source_name: String,
    pub records: u64,
}

/// Everything an adapter read across all its sources in one pass, plus how the
/// pass's wall-clock divided between reads that produced data, reads that
/// waited on nothing, and reads that failed. The buckets MUST sum to the time
/// the pass took: the engine's `read_cycle_profile` reconciles them against the
/// phase total, and unattributed time is indistinguishable from a hang.
pub struct AdapterReadReport {
    pub outcomes: Vec<SourceReadOutcome>,
    pub productive_ms: u64,
    pub empty_ms: u64,
    pub failed_ms: u64,
    /// Records the SOURCE removed before this adapter ever read them, newly
    /// delivered by this pass (#361), one [`SourceRetentionLoss`] per source
    /// that lost any: for Kafka, the distance retention moved the low
    /// watermark past the next-read offset since the last pass that counted
    /// it. The adapter deduplicates, so a gap that persists across passes is
    /// counted once, not once per observation — and it holds counts a failed
    /// pass could not deliver until a pass succeeds, so "counted once" never
    /// decays into "at most once". Empty for adapters whose sources cannot
    /// expire data out from under a cursor (file, syslog spool), and on
    /// passes with nothing owed — the periodic check skipped its interval
    /// and no debt was pending from a failed pass. A log line nobody greps
    /// is not a report — these entries are how the loss reaches
    /// `read_cycle_profile` and the metrics.
    pub retention_lost: Vec<SourceRetentionLoss>,
}

impl AdapterReadReport {
    /// What a pass over no source reports.
    pub fn nothing() -> Self {
        Self {
            outcomes: Vec::new(),
            productive_ms: 0,
            empty_ms: 0,
            failed_ms: 0,
            retention_lost: Vec::new(),
        }
    }
}

/// What one record costs in memory beside its payload: the entry of the list
/// it is held in, which can be twice as long as it is full, and the
/// allocator's own part. A record without a payload costs it too, so a
/// backlog of tombstones or of very short records is bounded as well.
pub const RECORD_OVERHEAD_BYTES: usize = 64;

/// What `records` of `payload_bytes` together hold in memory.
pub fn held_bytes(records: usize, payload_bytes: usize) -> usize {
    payload_bytes.saturating_add(records.saturating_mul(RECORD_OVERHEAD_BYTES))
}

/// A range handed back to its source that the engine wants rebuilt exactly
/// as it was first cut (#626): from `start` to `end`, the markers of the
/// window's ledger row.
#[derive(Debug, Clone)]
pub struct ReplayRange {
    pub start: ProgressMarker,
    pub end: ProgressMarker,
}

/// A telemetry source adapter.
#[async_trait]
pub trait SourceAdapter: Send + Sync {
    /// Enumerate the sources currently visible to this adapter.
    async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError>;

    /// Read up to `max_records` / `max_bytes` from `source`, waiting at most
    /// `max_wait` for data. Does NOT advance committed progress.
    /// Read up to the given budgets from one source.
    ///
    /// Returns a Vec because a single source can yield SEVERAL independently
    /// committable units: a Kafka topic interleaves partitions, and each
    /// partition needs its own progress marker and its own batch. Adapters with
    /// only one unit per source (file, syslog spool) return at most one entry,
    /// but for one read on past a recorded window's end (#626).
    /// The budgets apply across the whole call, not per returned entry.
    ///
    /// "Nothing to read" may be signalled EITHER as an empty Vec or as entries
    /// whose `records` are empty — Kafka returns the former (no partition
    /// yielded anything), file and syslog the latter (one unit, no new bytes).
    /// A pass over all files returns an empty Vec for each file that gave
    /// nothing, also for one it left for a later pass; a pass over all spools
    /// does so only for one it left (#736).
    /// Callers must tolerate both; `Engine::run_cycle` does, by skipping any
    /// entry for which `ReadResult::is_empty()` holds. Adapters are not required
    /// to normalise, because doing so would mean inventing a progress marker for
    /// a partition that was never read.
    async fn read_batch_candidates(
        &mut self,
        source: &DiscoveredSource,
        max_records: usize,
        max_bytes: usize,
        max_wait: Duration,
    ) -> Result<Vec<ReadResult>, VtopError>;

    /// Read from EVERY source in one pass. `max_records` / `max_bytes` are
    /// per-source budgets, exactly as passed to [`Self::read_batch_candidates`].
    ///
    /// The default walks the sources serially, paying up to `max_wait` per
    /// source — correct for adapters whose sources are independent handles
    /// (file, syslog spool). An adapter whose sources share ONE underlying
    /// consumer (Kafka: 29 topics, one `BaseConsumer`) must override this to
    /// multiplex a single wait across all of them: serial per-source polling on
    /// a shared consumer was measured at 87-92% of the read cycle waiting on
    /// empty sources (#96).
    ///
    /// A returned `Err` means the whole pass failed and NO source progressed
    /// (per-source failures are reported inside `outcomes`).
    async fn read_all_batch_candidates(
        &mut self,
        sources: &[DiscoveredSource],
        max_records: usize,
        max_bytes: usize,
        max_wait: Duration,
    ) -> Result<AdapterReadReport, VtopError> {
        let mut report = AdapterReadReport::nothing();
        report.outcomes.reserve(sources.len());
        for (source_index, source) in sources.iter().enumerate() {
            let started = std::time::Instant::now();
            let result = self
                .read_batch_candidates(source, max_records, max_bytes, max_wait)
                .await;
            let elapsed = started.elapsed().as_millis() as u64;
            match &result {
                Err(_) => report.failed_ms += elapsed,
                Ok(reads) if reads.iter().any(|r| !r.records.is_empty()) => {
                    report.productive_ms += elapsed
                }
                Ok(_) => report.empty_ms += elapsed,
            }
            report.outcomes.push(SourceReadOutcome {
                source_index,
                result,
            });
        }
        Ok(report)
    }

    /// End the next pass once it holds `room` bytes, counted by
    /// [`held_bytes`], whatever source they came from; `None` for no limit.
    /// For one pass only. The record that reaches it is kept, so a pass always
    /// moves on, and what was not read stays in the source.
    ///
    /// The per-source budgets do not bound the sum over many sources. The
    /// default does nothing: files and spools have a limit of their own
    /// ([`crate::file_source::PassLimit`]).
    fn limit_next_pass_bytes(&mut self, _room: Option<usize>) {}

    /// Says that the caller reads again after the next pass, as `run` does: at
    /// once, or after a wait when a batch failed. For that one pass only.
    ///
    /// An adapter that waits for all its sources together may then end the pass
    /// once one of them has given its budget. Without this the pass is the last
    /// one (`process-once`, the flush at a stop), and every source has the whole
    /// of `max_wait`. The default does nothing: files and spools do not wait.
    fn another_pass_follows(&mut self) {}

    /// Commit source progress. MUST only be invoked by the engine after the
    /// batch reaches `VERIFIED`.
    ///
    /// Progress is ONLY ever expressed through the explicit `marker` (taken
    /// from a VERIFIED batch). There is deliberately no "current source"
    /// accessor on this trait: a single-slot notion of the active source is
    /// meaningless once one read pass serves many sources and partitions, and
    /// carrying one invites committing against whatever was touched last
    /// (#96 B1).
    async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError>;

    /// Rewind the read position to a marker so uncommitted data is replayed.
    async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError>;

    /// Where the next read of `marker`'s source unit will start, in the unit
    /// the markers use (a byte offset, a Kafka offset); `None` when the adapter
    /// cannot say.
    ///
    /// After a rewind this is where the rewind actually LANDED, which is above
    /// the requested start when the source has already committed past it: a
    /// rewind never goes below the committed point, so for a stale ledger row
    /// whose range a later batch has since re-archived it reports the
    /// committed point, not the row's start. Recovery uses that to tell a
    /// range that is really about to be re-read from one that is already safe.
    fn read_position(&self, _marker: &ProgressMarker) -> Option<i128> {
        None
    }

    /// The committed point of `marker`'s source unit, in the unit the markers
    /// use (a byte offset; for Kafka the next offset to read, one past the
    /// last committed), and only when the adapter can show that this point
    /// belongs to the unit the marker was read from; `None` when it cannot
    /// (#567). What "the unit" takes is the adapter's: a Kafka partition
    /// under this engine's consumer group, with the ledger's frontier for it;
    /// a file or spool proven by inode and content to be the one the marker
    /// names.
    ///
    /// Everything below it has been committed, and a rewind to `marker`
    /// never lands below it - so a handed-back range that ends at or below it
    /// would re-read nothing, and recovery retires it instead of planning
    /// that rewind on every restart. At startup it is the ledger's newest
    /// committed row of the unit (the restart seed), never a rewind's
    /// landing or an offset some other engine wrote to the source.
    fn committed_through(&self, _marker: &ProgressMarker) -> Option<i128> {
        None
    }

    /// Whether [`SourceAdapter::commit_progress`] asks a server, which can take
    /// long to answer or be gone. The engine may put such a commit off when
    /// others of the source have waited. Any other commit it always makes: at a
    /// start the file source also learns from it where reading goes on.
    fn commit_asks_a_server(&self) -> bool {
        false
    }

    /// Look for the file a range that failed was read from, between the
    /// markers of its ledger row, without moving any read position: the range
    /// may be below what is committed of the source by now, where no rewind
    /// goes ([`crate::lost_range`]).
    ///
    /// `None` when the adapter reads no files (Kafka: a rewind asks the broker
    /// nothing, so it is never refused because the broker is away), or when
    /// the markers cannot prove which file they are of.
    async fn reach_range(
        &self,
        _start: &ProgressMarker,
        _end: &ProgressMarker,
    ) -> Option<crate::lost_range::Reached> {
        None
    }

    /// Whether what `marker` was read from has been replaced as a whole since,
    /// so that nothing of it can be read again and its positions mean nothing
    /// in what is there now: a Kafka topic that was deleted and recreated. A
    /// verified range of it needs no commit to wait for
    /// ([`Self::commit_progress`] then commits nothing and succeeds), and a
    /// failed one is gone.
    ///
    /// `false` for a file or a spool file. A replaced file is another inode
    /// or proven other content, and the rewind itself refuses it.
    fn source_replaced(&self, _marker: &ProgressMarker) -> bool {
        false
    }

    /// Rewind several ranges at once, one result per marker in the same order.
    ///
    /// The default rewinds one at a time. An adapter whose rewind consults an
    /// external system overrides it to ask once for the whole batch: recovery
    /// and the engine's failure path rewind every affected range together, and
    /// a rewind that costs a round trip each would stall startup in proportion
    /// to the number of partitions when that system is slow or down.
    ///
    /// Each rewind sets its unit's read position, so when several markers
    /// name one unit the one applied last decides where it resumes. In
    /// caller order, a higher start handed back after a lower one moved the
    /// read position above the lower range, which was then never read again.
    /// The default therefore rewinds each unit and content generation ONCE,
    /// to the lowest start the call names for it (see [`rewind_groups`]),
    /// and the other markers of the group share that rewind's outcome. The
    /// groups are applied in the order of their last marker, so where the
    /// caller orders a path's files oldest first (recovery does), the most
    /// recent file's rewind still lands last. An override must keep the
    /// lowest-start property.
    async fn replay_from_markers(
        &mut self,
        markers: &[ProgressMarker],
    ) -> Vec<Result<(), VtopError>> {
        let groups = rewind_groups(markers);
        let mut outcome: Vec<Option<Result<(), VtopError>>> = std::iter::repeat_with(|| None)
            .take(markers.len())
            .collect();
        for group in &groups {
            outcome[group.lowest] = Some(self.replay_from_marker(&markers[group.lowest]).await);
        }
        for group in &groups {
            for &member in group.members.iter().filter(|&&m| m != group.lowest) {
                outcome[member] = Some(match &outcome[group.lowest] {
                    Some(Ok(())) | None => Ok(()),
                    Some(Err(e)) => Err(VtopError::Source(format!(
                        "not rewound: the rewind of a lower range of the same unit was refused: {e}"
                    ))),
                });
            }
        }
        outcome.into_iter().map(|o| o.unwrap_or(Ok(()))).collect()
    }

    /// Bound the re-read of ranges already handed back
    /// ([`Self::replay_from_markers`]) to their recorded ends (#626), one
    /// answer per range in the same order: `true` when this adapter will stop
    /// a read at the range's end, so the window it rebuilds ends where the
    /// failed attempt's did and the bytes after it come as the next read.
    ///
    /// The default bounds nothing: the re-read runs to the read budget or the
    /// end of the source, as before, and the engine treats the range so. An
    /// adapter that cannot stop exactly at a recorded end must answer `false`
    /// rather than stop near it.
    fn bound_replays(&mut self, ranges: &[ReplayRange]) -> Vec<bool> {
        vec![false; ranges.len()]
    }

    fn source_type(&self) -> SourceType;

    /// Downcast hook so the engine can seed concrete adapters (e.g. file /
    /// syslog committed byte offsets) during recovery.
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any;
}
