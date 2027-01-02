//! Leader→follower replication for quorum durability.
//!
//! This slice implements the Stage-6 produce path from the architecture:
//! leader local append → replica append with fencing epoch → quorum durable
//! acknowledgements → advance and propagate the cluster committed high-water
//! mark.
//!
//! [`InProcessReplicaSet`] is the deterministic harness backend. Production
//! wiring uses [`network::NetworkedReplicaSet`]: persistent mTLS streams,
//! pipelined batches, per-follower flow-control windows, reconnect, and a
//! bounded retransmission buffer for basic catch-up.
//!
//! [`transfer`] is what catches a follower that fell BELOW that buffer, and so
//! has no way back through the append path at all: the leader serves its
//! immutable sealed prefix — `.segment`, `.manifest.json`, `.producers`,
//! verbatim — over the same peer plane, and the receiver rebuilds the derived
//! sidecars itself and verifies before anything is published. Adoption of the
//! received set by a running follower is the remaining follow-up.
//!
//! [`fault::FaultInjectingReplicaSet`] layers controllable network delivery
//! faults (loss / duplicate / reorder / delay) over the in-process set for
//! the distributed data-plane fault harness (#188). Disk faults stay on
//! [`vtop_log::sim`] and are injected independently.

pub mod fault;
mod fixed_epoch;
pub mod network;
pub(crate) use network::REPLICA_LIMITS;
pub mod transfer;
pub mod version;

#[cfg(test)]
mod fence_race_tests;

use crate::journal_fill::JournalFill;
use crate::log_health::{LogFailing, LogHealth, LogRole};
use crate::{
    storage_producer_id, BrokerError, BrokerResult, MetaFencingEpoch, MetaLeaseState,
    ProducerEpochJournal, SegmentFormat, PROMOTION_MARKER_PRODUCER,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use uuid::Uuid;
use vtop_log::{Durability, FetchBatch, LogError, LogRecord, SegmentSet};
use vtop_protocol::{
    CommittedHwmUpdate, ErrorCode, ProduceRecord, RangeIdentity, ReplicaAppendRequest,
    ReplicaAppendResponse,
};

pub use fault::{
    FaultInjectingReplicaSet, FollowerNetworkFault, NetworkFaultPlan, PendingDeliveryStats,
};
pub use network::{
    address_now, beside_the_runtime, certificate_names_node, CatchUpRead, FlowControlConfig,
    HighestEpoch, LeaderLineage, LeaderLineageSnapshot, NetworkFollowerConfig, NetworkedReplicaSet,
    ReplicaEpochs, ReplicaPeerHandler, ReplicaPeerServer, ReplicaStatusClient, ReplicaTlsMaterial,
    SessionStatus,
};
pub use transfer::{LeaderSegmentTransferHandler, SegmentTransferClient, TransferredPrefix};
pub use version::{ClusterFeatureLevel, PeerVersion, ReplicaVersionPolicy};

/// How a refused fence names the newer epoch the replica holds. The refusal
/// crosses the wire as text, and has read this way in every release that has
/// the message, so [`held_epoch_in`] understands older replicas too.
const HELD_EPOCH: &str = "this replica's held epoch";

/// How a replica says that the sender of a write does not hold the range's
/// lease (R8). It crosses the wire as text, like [`HELD_EPOCH`]: the refusal's
/// code is the one an epoch change has, and only this tells a leader's log
/// that waiting will not help. Must not start the refusal: see
/// `network::names_a_producer`.
const ONLY_THE_LEASE_HOLDER: &str = "only the lease holder writes to its replicas";

/// How a replica refuses a write at another epoch than the one it serves.
/// Usual right after a grant, until the replica has read it. It crosses the
/// wire as text: a leader's log is silent about it for a while
/// (`network::handle_response`).
const ANOTHER_EPOCH: &str = "replica request fencing epoch does not match this follower's lease";

/// How a replica refuses to compare records that it no longer has, at the end of the
/// text. It crosses the wire as text, too: a leader then asks for later ones
/// (`network::compare_the_end`).
const BELOW_ITS_LOG: &str = "because its retention has removed what was before";

/// The answer of a replica whose view of the lease is not active at the epoch
/// of the write. Older releases say the same.
const INACTIVE_VIEW: &str = "follower lease is inactive or fenced by a newer metadata grant";

/// The epoch a replica said it holds when it refused a fence for being below
/// it; `None` for any other refusal (#727). It is advice, for pacing: nothing
/// is fenced, counted or truncated on the strength of it.
pub fn held_epoch_in(refusal: &str) -> Option<u64> {
    let held = refusal.split_once(HELD_EPOCH)?.1.trim_start();
    let end = held
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(held.len());
    held[..end].parse().ok()
}

/// Shared quorum-committed high-water mark for a range.
///
/// Advanced only after a majority of replicas (including the leader) report
/// local durability through the offset. Fetch paths clamp visibility here.
#[derive(Clone, Debug)]
pub struct ClusterCommittedOffset {
    state: Arc<Mutex<u64>>,
}

impl ClusterCommittedOffset {
    pub fn new(offset: u64) -> Self {
        Self {
            state: Arc::new(Mutex::new(offset)),
        }
    }

    pub fn get(&self) -> u64 {
        *self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Monotonically advance the watermark. Returns the resulting value.
    pub fn advance_to(&self, offset: u64) -> u64 {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if offset > *state {
            *state = offset;
        }
        *state
    }
}

/// Followers whose durable acks, with the leader's own, make a write quorum
/// of `replication_factor` replicas: a majority, less the leader.
///
/// One definition for the two places that must agree on it (#750): the
/// fan-out stops waiting once this many followers have acked, and a newly
/// built leader starts serving once this many replica streams are up.
/// Waiting for more than this before serving is waiting for a stream a
/// failover has, by definition, lost.
pub fn write_quorum_followers(replication_factor: usize) -> usize {
    (replication_factor / 2 + 1).saturating_sub(1)
}

/// Result of fanning a locally durable leader append out to followers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaQuorumResult {
    /// Followers that durably applied through the leader's local commit point.
    pub follower_acks: usize,
    /// Replication factor including the leader.
    pub replication_factor: usize,
}

impl ReplicaQuorumResult {
    pub fn majority(&self) -> usize {
        self.replication_factor / 2 + 1
    }

    /// Leader local durability counts as one ack.
    pub fn has_quorum(&self) -> bool {
        1 + self.follower_acks >= self.majority()
    }
}

/// Fan-out surface used by the leader produce path.
pub trait ReplicaSet: Send + Sync {
    fn replication_factor(&self) -> usize;

    /// Replicate `request` to followers and count durable acks that cover
    /// `leader_committed_offset`.
    fn replicate_append(
        &self,
        request: &ReplicaAppendRequest,
        leader_committed_offset: u64,
    ) -> ReplicaQuorumResult {
        self.replicate_append_batch(std::slice::from_ref(request), leader_committed_offset)
    }

    /// Replicate an ordered multi-producer commit group with one durability
    /// barrier per follower when the implementation can do so.
    fn replicate_append_batch(
        &self,
        requests: &[ReplicaAppendRequest],
        leader_committed_offset: u64,
    ) -> ReplicaQuorumResult;

    fn propagate_committed_hwm(&self, update: &CommittedHwmUpdate);

    /// Tell the followers a mark no round carries: that of a leader whose
    /// lease has just begun, or that moved without a write (#727). `start` is
    /// where the leader's epoch starts in its log.
    ///
    /// A follower applies a mark without looking at the bytes below it (#599),
    /// so this may reach only one whose log was compared with this leader's at
    /// this epoch. A set that cannot tell sends nothing, and its followers
    /// learn the mark with the first write.
    fn announce_mark(&self, _update: &CommittedHwmUpdate, _start: u64) {}

    /// The history each follower returned when this leader last fenced it
    /// (#727). Empty for a set that fences nobody.
    fn follower_histories(&self) -> Vec<crate::inherited::FencedHistory> {
        Vec::new()
    }

    /// Each follower's replication stream, for the metrics endpoint. Never
    /// takes a lock the append or replication path holds. Empty for a set
    /// with no streams to report (one in process, say).
    fn follower_links(&self) -> Vec<FollowerLink> {
        Vec::new()
    }
}

/// One follower's replication stream as its leader sees it: independent
/// atomic loads, so the fields may be an instant apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FollowerLink {
    pub node_id: Uuid,
    /// Highest offset the follower acknowledged as durable.
    pub durable_offset: u64,
    /// Whether a live stream to it exists.
    pub connected: bool,
    /// Durable only below the leader's log start (#881).
    pub below_catch_up_horizon: bool,
}

struct FollowerState {
    /// A follower holds the same shape as its leader (#270): a segment SET
    /// whose tail rolls at its own configured bound. It must — the leader
    /// replicates by offset, not by file, so a follower that could not roll
    /// would refuse the append that pushes it past the bound and drop out of
    /// every quorum from then on.
    segment: SegmentSet,
    producer_epochs: ProducerEpochJournal,
    /// V1 only: the last epoch of each producer that
    /// [`follow_producer_epoch`] let through. This log holds none above it.
    followed: HashMap<Uuid, u64>,
}

/// What a replica held at the instant it was fenced (#240).
///
/// Distinct from a status read: a status is a measurement of something that may
/// still be moving, this is a measurement of something that has been stopped.
/// Only the second can be counted toward a promotion boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FenceOutcome {
    pub fencing_epoch: u64,
    pub local_committed_offset: u64,
    pub next_offset: u64,
    /// Empty means UNKNOWN, never "no leadership changes".
    pub epoch_starts: Vec<crate::fencing_epochs::EpochStart>,
    /// Records discarded to agree with the caller, if any.
    pub truncated_records: u64,
}

/// Where a conflict found at `offset` cuts the log of a replica whose
/// acknowledged mark is `mark`: from the request's base when nothing from
/// there was acknowledged, and otherwise from the difference itself.
fn cut_from(base: u64, offset: u64, mark: u64) -> u64 {
    if base >= mark {
        base
    } else {
        offset
    }
}

/// The offset at which this replica's log holds other records than a leader
/// that sent `sent` with base `base`, found by reading the log; `None` when it
/// holds them. For a request with a record too old for the retry window to
/// answer for (#727).
///
/// The leader has one of the records it sent at the base: the first it wrote
/// anew, or the lowest when all are retries. After that one, records written
/// anew follow each other without a gap, and retries keep their order with
/// other records between them. So a request this replica holds is read in full
/// from its base on, which is as many records as were sent unless it was
/// interleaved, and the walk ends at the first record that contradicts it.
///
/// A log that cannot be read is an error: the duplicate path would acknowledge
/// the request on the offsets alone. Records below the first offset are not one:
/// retention took them, and they were acknowledged before it could. A record
/// the retry window rules out is not held whatever the log says.
fn disputed_in_log(
    segment: &mut SegmentSet,
    base: u64,
    sent: &[LogRecord],
    committed: u64,
) -> Result<Option<u64>, LogError> {
    let absent = sent
        .iter()
        .any(|record| !segment.below_retry_window(record) && segment.held_offset(record).is_none());
    let unproven = absent.then_some(base);
    let mut next = None;
    let mut cursor = base;
    while cursor < committed {
        let batch = match segment.fetch_through(cursor, usize::MAX, sent.len(), committed) {
            Ok(batch) => batch,
            Err(LogError::OffsetBelowRange { .. }) => return Ok(unproven),
            Err(error) => return Err(error),
        };
        if batch.records.is_empty() {
            return Ok(unproven);
        }
        cursor = batch.next_offset;
        for held in batch.records {
            let at = match next {
                Some(index) => index,
                None => match sent.iter().position(|record| *record == held.record) {
                    Some(index) => index,
                    None => return Ok(Some(held.offset)),
                },
            };
            let expected = &sent[at];
            if held.record == *expected {
                if at + 1 == sent.len() {
                    return Ok(unproven);
                }
                next = Some(at + 1);
                continue;
            }
            let same_place = held.record.producer_id == expected.producer_id
                && held.record.producer_epoch == expected.producer_epoch
                && held.record.sequence == expected.sequence;
            if absent || same_place {
                return Ok(Some(held.offset));
            }
        }
    }
    Ok(unproven)
}

/// The refusal of an append over records this replica cannot read back.
fn unreadable(base: u64, error: &LogError) -> (ErrorCode, String) {
    (
        ErrorCode::Storage,
        format!(
            "this replica cannot read its own log from offset {base}, so it cannot say whether \
             it holds the records sent; it does not acknowledge them: {error}"
        ),
    )
}

/// The first offset at which `segment` holds another record than `sent` has
/// there; `None` when all are the same.
///
/// An error if retention has taken some of them here: nobody can say whether those
/// are the same. The comparison that every session starts with does not ask for them,
/// since it begins no lower than this log does
/// ([`InProcessFollower::session_status`]), and if retention moves the beginning up
/// meanwhile, the next one begins there. A leader that lacks acknowledged records does
/// not know where this log begins when it has the end of its own compared. It must not
/// take records for the same that nobody compared ([`crate::missing_records`]).
fn first_difference(
    segment: &mut SegmentSet,
    sent: &ReplicaAppendRequest,
) -> Result<Option<u64>, (ErrorCode, String)> {
    let base = sent.expected_base_offset;
    let committed = segment.committed_offset();
    let end = base
        .checked_add(sent.records.len() as u64)
        .filter(|end| *end <= committed)
        .ok_or_else(|| {
            (
                ErrorCode::InvalidRequest,
                format!(
                    "{} record(s) from offset {base} cannot be compared: this replica's log is \
                     durable through {committed}",
                    sent.records.len()
                ),
            )
        })?;
    let expected = records_from_wire(
        &sent.records,
        sent.producer_id,
        sent.producer_epoch,
        sent.first_sequence,
    )
    .map_err(|message| (ErrorCode::InvalidRequest, message.to_owned()))?;
    let mut cursor = base;
    while cursor < end {
        let count = (end - cursor) as usize;
        let held = match segment.fetch_through(cursor, usize::MAX, count, committed) {
            Ok(held) => held.records,
            Err(LogError::OffsetBelowRange { earliest, .. }) if earliest > cursor => {
                return Err((
                    ErrorCode::InvalidRequest,
                    format!(
                        "the records from offset {cursor} on cannot be compared: this replica's \
                         log begins at offset {earliest}, {BELOW_ITS_LOG}"
                    ),
                ));
            }
            Err(error) => return Err(unreadable(cursor, &error)),
        };
        if held.is_empty() {
            return Ok(Some(cursor));
        }
        for held in held {
            if held.offset != cursor
                || !same_record(&held.record, &expected[(cursor - base) as usize])
            {
                return Ok(Some(cursor));
            }
            cursor += 1;
        }
    }
    Ok(None)
}

/// Whether two replicas store the same record. One of them can be in the v1
/// format, which stores a hash of the producer and its epoch.
fn same_record(held: &LogRecord, sent: &LogRecord) -> bool {
    let writer = |record: &LogRecord| (record.producer_id, record.producer_epoch);
    let in_v1 = |record: &LogRecord| {
        let hash = storage_producer_id(record.producer_id, record.producer_epoch);
        (hash, 0)
    };
    held.sequence == sent.sequence
        && held.timestamp_millis == sent.timestamp_millis
        && held.attributes == sent.attributes
        && held.key == sent.key
        && held.value == sent.value
        && (writer(held) == writer(sent)
            || writer(held) == in_v1(sent)
            || in_v1(held) == writer(sent))
}

/// How far above a request's epoch [`newer_epoch_in_v1_log`] looks for epochs
/// that the journal does not name.
const UNNAMED_EPOCHS_CHECKED: u64 = 256;

/// Record the producer epoch of a request about to be appended at this
/// replica's tail, and refuse it when it comes from a stale session.
///
/// A leader's log holds a producer's epochs in order, so an older epoch is
/// right as long as this log holds no newer one yet. When it does, the leader
/// admitted a session that was already replaced: one rebuilt by `vtopctl node
/// repair` has no epoch journal to refuse it with. A v2 log refuses the append
/// itself. A v1 log stores each epoch as a producer of its own, so it is asked
/// here (#727).
fn follow_producer_epoch(
    state: &mut FollowerState,
    format: SegmentFormat,
    request: &ReplicaAppendRequest,
) -> Result<(), (ErrorCode, String)> {
    let (producer_id, epoch) = (request.producer_id, request.producer_epoch);
    if format == SegmentFormat::V1 {
        // Every record in the log passed here or was there at open, and a cut
        // only takes some away. So the log is asked once per producer, and
        // again only when a producer goes back to an older epoch.
        let last = state.followed.get(&producer_id);
        let known_newest = last.is_some_and(|last| epoch >= *last);
        if !known_newest {
            if let Some(newer) = newer_epoch_in_v1_log(state, producer_id, epoch) {
                return Err((
                    ErrorCode::Fenced,
                    format!(
                        "producer {producer_id} epoch {epoch} is fenced: this replica's log \
                         already holds records of its epoch {newer}, so the leader took a stale \
                         session's record"
                    ),
                ));
            }
        }
        state.followed.insert(producer_id, epoch);
    }
    state
        .producer_epochs
        .follow(producer_id, epoch)
        .map_err(|problem| (ErrorCode::Storage, problem.to_string()))
}

/// An epoch of `producer_id` above `epoch` that a v1 log holds records of.
///
/// The log can only be asked about one epoch at a time: it stores a hash of
/// the producer and the epoch. Every epoch the journal names is asked for,
/// however far. The log can also hold epochs that the journal does not name:
/// any of them where `vtopctl node repair` left no journal, and those the log
/// took while the journal already named a newer one. Of these only the next
/// [`UNNAMED_EPOCHS_CHECKED`] are asked for. One further away is missed, and
/// the record is then taken, as every older epoch was before this check.
fn newer_epoch_in_v1_log(state: &FollowerState, producer_id: Uuid, epoch: u64) -> Option<u64> {
    let mut last = epoch.saturating_add(UNNAMED_EPOCHS_CHECKED);
    if let Some(newest) = state.producer_epochs.current(producer_id) {
        // An epoch is in the journal before its first record is in the log.
        last = last.min(newest);
    }
    state
        .producer_epochs
        .newer_than(producer_id, epoch)
        .chain((epoch..=last).skip(1))
        .find(|newer| {
            state
                .segment
                .knows_producer(storage_producer_id(producer_id, *newer), 0)
        })
}

/// Deterministic in-process follower replica.
pub struct InProcessFollower {
    node_id: Uuid,
    range: RangeIdentity,
    /// The epoch this follower currently serves.
    ///
    /// Atomic and monotonic rather than a fixed config value (#239): a
    /// follower whose epoch could never change was fenced out of its own
    /// quorum the moment metadata granted the range at a new epoch, so a
    /// lease-driven leader could not reach durability without every follower
    /// being restarted. It only ever moves forward — see
    /// [`Self::adopt_fencing_epoch`].
    held_fencing_epoch: AtomicU64,
    /// Which epoch wrote each stretch of this replica's log (#240). See
    /// [`crate::LocalBroker::epoch_starts`] for why absence and breakage are
    /// deliberately the same answer.
    fencing_epoch_journal: Mutex<Option<crate::fencing_epochs::FencingEpochJournal>>,
    fencing_epoch_history_broken: crate::fencing_epochs::EpochHistoryHealth,
    meta_fencing_epoch: MetaFencingEpoch,
    segment_format: SegmentFormat,
    cluster_committed: ClusterCommittedOffset,
    /// Durable shadow of `cluster_committed` (#240): read at open to seed the
    /// cell, advanced at the commit barrier. `None` for harnesses that never
    /// attach one — absent means the guard starts at zero, the pre-floor
    /// behaviour every older test pins.
    committed_floor: Mutex<Option<crate::committed_floor::CommittedFloorFile>>,
    /// Whether arming is SETTLED — a nonzero floor is durable, no file is
    /// attached, or the file gave up (#240). The fast-path guard so the
    /// dispatch loop's per-frame [`Self::arm_committed_floor`] is a single
    /// atomic load once arming is done, never a lock. Only while this is
    /// false does arming take the file lock, and only in the transient
    /// window before the first observed HWM is durable.
    committed_floor_armed: AtomicBool,
    /// Sealed-prefix retention bound in bytes; 0 = disabled (#290).
    retention_max_total_bytes: std::sync::atomic::AtomicU64,
    /// What retention has been doing, for the exporter (#561).
    retention_stats: crate::retention_stats::RetentionStats,
    /// Whether the log can be written.
    log_health: LogHealth,
    /// Counted by the producer epoch journal, read without its lock.
    producer_epoch_entries: Arc<AtomicU64>,
    state: Mutex<FollowerState>,
    /// The offset of a cut that is not finished, or [`NO_CUT_OWED`]: one that
    /// failed and left the range closed, or that of a group whose commit
    /// failed. See [`Self::finish_owed_cut`].
    owed_cut: AtomicU64,
    online: AtomicBool,
    /// When set, appends land with [`Durability::Buffered`] and are not
    /// committed until [`Self::flush_held_fsync`]. Used by the data-plane
    /// fault harness to delay follower durability independently of network
    /// delivery faults.
    hold_fsync: AtomicBool,
    /// Records a fence disputed but KEPT (#611): the epoch of that fence and
    /// the first offset in dispute. See [`KeptDispute`].
    kept_dispute: Mutex<Option<KeptDispute>>,
    /// The newest mark a leader sent that passed the fencing check (#787).
    /// [`Self::observe_hwm`] never shows a mark above local durability, so a
    /// mark that arrives before the records under it (a fresh session sends
    /// the current mark first, then the records the replica lacks) is shown
    /// only up to what the replica held then. Each successful append shows
    /// it again, through the same checks, so the records it covers become
    /// visible without waiting for a new mark, which a quiet range never
    /// sends.
    last_mark: Mutex<Option<CommittedHwmUpdate>>,
    /// Whether the journal holds a leader lineage the appends have not yet
    /// caught up with (#640): the fast path that keeps a follower in steady
    /// state from taking the journal lock on every append.
    lineage_following: AtomicBool,
    /// Whether no fence has come since the journal was attached: see
    /// [`Self::ready_to_append`].
    unfenced: AtomicBool,
    fixed_epoch: fixed_epoch::FixedEpoch,
    /// Runs between reading the high-water mark and installing a dispute
    /// from it, so a unit test can land a concurrent mark exactly there.
    #[cfg(test)]
    before_dispute_install: Mutex<Option<TestHook>>,
    /// Runs in `observe_hwm` after its settle and before its advance, so a
    /// unit test can tell when a mark has passed its settle.
    #[cfg(test)]
    after_mark_settle: Mutex<Option<TestHook>>,
}

#[cfg(test)]
type TestHook = Arc<dyn Fn() + Send + Sync>;

/// A suffix a fence found in dispute and kept (#611), because the fencing
/// caller could not prove that no quorum had acknowledged it.
///
/// Keeping it is what lets this replica refuse a candidate that lacks an
/// acknowledged record. But if the candidate is established anyway, by a
/// majority that outvoted this replica, the suffix is provably
/// unacknowledged. Any record the new leader sends at those offsets differs
/// from the one held here. The catch-up path would ack such an append as a
/// duplicate (#261), so the suffix has to go first. The first append under
/// `epoch` that reaches `from` is the evidence: only an established leader
/// appends under its epoch. It discards the suffix before it is applied.
/// While it is kept, the replica's reconnect status reports its log as
/// ending at `from` (see [`InProcessFollower::replication_status`]), so the
/// leader keeps the records it must send there.
///
/// Durable (#635). Every install and retirement is written to the record
/// beside the fencing-epoch journal ([`crate::kept_dispute`]) inside the
/// same critical section that changes it here, and an install is durable
/// before the fence reply that announces it. A restarted replica reloads
/// it in [`InProcessFollower::set_fencing_epoch_journal`]. In memory only,
/// a restart between the reply and the settlement left the replica holding
/// the old suffix with nothing marking it, in the position of a replica
/// absent from the fence, and the catch-up path acked the new leader's
/// record over a different one (#261).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct KeptDispute {
    epoch: u64,
    from: u64,
    /// The epoch that owned the record at `from` when the fence kept it
    /// (0 when this replica's history could not say). Persisted so a reload
    /// can tell a record the log has since moved past (#635).
    suffix_epoch: u64,
    /// The caller's tail the fence bounded this dispute by, or 0 when it
    /// did not (#616 review). Persisted so a reload can refuse a record
    /// that starts below it (#635).
    caller_tail: u64,
}

impl KeptDispute {
    fn record(self) -> crate::kept_dispute::KeptDisputeRecord {
        crate::kept_dispute::KeptDisputeRecord {
            fence_epoch: self.epoch,
            from: self.from,
            suffix_epoch: self.suffix_epoch,
            caller_tail: self.caller_tail,
        }
    }
}

/// No cut is owed ([`InProcessFollower::finish_owed_cut`]).
const NO_CUT_OWED: u64 = u64::MAX;

impl crate::shorten::KeepsJournal for InProcessFollower {
    fn held<T>(&self, work: impl FnOnce(crate::shorten::Held<'_>) -> T) -> T {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let state = &mut *state;
        let local = state.segment.committed_offset();
        work(crate::shorten::Held {
            journal: &mut state.producer_epochs,
            log: &state.segment,
            format: self.segment_format,
            committed: self.cluster_committed.get().min(local),
            followed: Some(&mut state.followed),
        })
    }

    /// As after a mark is observed, for a leader that has nothing to send while
    /// the journals of its followers are full.
    fn reclaim(&self) -> bool {
        let meta = self.meta_fencing_epoch.lock();
        let held = self.held_fencing_epoch();
        if check_follower_fencing(&meta, held, held).is_err() || self.hold_fsync() {
            return false;
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !state.segment.is_settled() {
            return false;
        }
        self.run_retention(&mut state.segment);
        true
    }
}

impl InProcessFollower {
    pub fn new(
        node_id: Uuid,
        segment: impl Into<SegmentSet>,
        mut producer_epochs: ProducerEpochJournal,
        range: RangeIdentity,
        held_fencing_epoch: u64,
        meta_fencing_epoch: MetaFencingEpoch,
        cluster_committed: ClusterCommittedOffset,
    ) -> BrokerResult<Self> {
        let segment: SegmentSet = segment.into();
        // Validate that the tail's embedded identity matches the range this
        // follower is being constructed for. A mismatch means the caller
        // supplied a segment for a different range, which would silently
        // accept appends under the wrong identity. The tail vouches for its
        // sealed prefix: discovery quarantines a directory whose segments
        // disagree about their lineage before a set can be opened from it.
        let (seg_topic, seg_topic_epoch, seg_range_id, seg_generation) =
            if let Some(desc) = segment.active().descriptor_v2() {
                (
                    desc.topic.as_str(),
                    desc.topic_epoch,
                    desc.lineage.range_id,
                    desc.lineage.generation,
                )
            } else {
                let desc = segment.active().descriptor();
                (
                    desc.topic.as_str(),
                    desc.topic_epoch,
                    desc.lineage.range_id,
                    desc.lineage.generation,
                )
            };
        if seg_topic != range.topic
            || seg_topic_epoch != range.topic_epoch
            || seg_range_id != range.range_id
            || seg_generation != range.range_generation
        {
            return Err(BrokerError::InvalidConfig(format!(
                "follower segment identity ({seg_topic}, epoch {seg_topic_epoch}, \
                 {seg_range_id}, generation {seg_generation}) does not match range \
                 ({}, epoch {}, {}, generation {})",
                range.topic, range.topic_epoch, range.range_id, range.range_generation,
            )));
        }

        let segment_format = if segment.active().format_version() == vtop_log::FORMAT_VERSION_V2 {
            SegmentFormat::V2
        } else {
            SegmentFormat::V1
        };
        producer_epochs.beside_a_log_in(segment_format);
        Ok(Self {
            node_id,
            range,
            held_fencing_epoch: AtomicU64::new(held_fencing_epoch),
            fencing_epoch_journal: Mutex::new(None),
            fencing_epoch_history_broken: crate::fencing_epochs::EpochHistoryHealth::new(),
            meta_fencing_epoch,
            segment_format,
            cluster_committed,
            committed_floor: Mutex::new(None),
            committed_floor_armed: AtomicBool::new(false),
            retention_max_total_bytes: std::sync::atomic::AtomicU64::new(0),
            retention_stats: Default::default(),
            log_health: LogHealth::new(LogRole::Follower, producer_epochs.refusing()),
            producer_epoch_entries: producer_epochs.entries(),
            state: Mutex::new(FollowerState {
                segment,
                producer_epochs,
                followed: HashMap::new(),
            }),
            owed_cut: AtomicU64::new(NO_CUT_OWED),
            online: AtomicBool::new(true),
            hold_fsync: AtomicBool::new(false),
            kept_dispute: Mutex::new(None),
            last_mark: Mutex::new(None),
            lineage_following: AtomicBool::new(false),
            unfenced: AtomicBool::new(false),
            fixed_epoch: Default::default(),
            #[cfg(test)]
            before_dispute_install: Mutex::new(None),
            #[cfg(test)]
            after_mark_settle: Mutex::new(None),
        })
    }

    /// Run a test hook. Cloned out of its slot first, so the slot's lock is
    /// not held while the hook runs and a hook may touch its own slot.
    #[cfg(test)]
    fn run_test_hook(slot: &Mutex<Option<TestHook>>) {
        let hook = slot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if let Some(hook) = hook {
            hook();
        }
    }

    pub fn node_id(&self) -> Uuid {
        self.node_id
    }

    pub fn cluster_committed(&self) -> &ClusterCommittedOffset {
        &self.cluster_committed
    }

    pub fn meta_fencing_epoch(&self) -> &MetaFencingEpoch {
        &self.meta_fencing_epoch
    }

    /// The epoch this follower currently serves.
    pub fn held_fencing_epoch(&self) -> u64 {
        self.held_fencing_epoch.load(Ordering::SeqCst)
    }

    /// Move this follower to `epoch`; returns whether it advanced.
    ///
    /// `fetch_max` makes adoption monotonic by construction, which is the
    /// safety property that matters: a follower that could be walked BACKWARD
    /// to a superseded epoch would start accepting appends from a leader
    /// metadata has already fenced, which is exactly the split-brain write the
    /// epoch exists to prevent. A stale observation is therefore a no-op
    /// rather than a regression, so the watcher driving this needs no ordering
    /// guarantees of its own.
    pub fn adopt_fencing_epoch(&self, epoch: u64) -> bool {
        // Serialized under the meta lock (review, #439): adoption is what
        // reopens a fenced log — it is the move that lets a newer leader's
        // appends pass `check_follower_fencing` — so it takes the same
        // lock the probe fence measures under. Lock-free, a rival's grant
        // could overtake the fence between its held re-check and its vote,
        // and no number of re-checks closes a race the other side never
        // synchronizes with. Every caller reaches adoption without holding
        // that lock; the fence, which does hold it, uses the locked
        // variant below.
        let meta = self.meta_fencing_epoch.lock();
        // Not over a cut that is owed: the history still names what is cut.
        // The epoch stays unseen, so nothing is taken under it meanwhile, and
        // the lease watcher comes again.
        if self.finish_owed_cut(&meta).is_err() {
            return false;
        }
        self.adopt_fencing_epoch_locked(epoch, false)
    }

    /// [`Self::adopt_fencing_epoch`]'s body, for callers already inside the
    /// meta-locked critical section.
    ///
    /// `files_the_held_one`: a replica that started at `epoch`, which it then
    /// has from its configuration, does not advance to it, and its history may
    /// still end before it. That is filed only where the caller knows that this
    /// epoch's leader names it too. A follower that names an epoch its leader
    /// does not disagrees with every other replica from then on, below its
    /// tail, and counts in no election: the leader is of an older release, which
    /// files no epoch that it starts at, and once it is upgraded it files the
    /// epoch at a later offset.
    fn adopt_fencing_epoch_locked(&self, epoch: u64, files_the_held_one: bool) -> bool {
        // Durable before the epoch is visible, for the same reason as on a
        // leader: `fetch_max` is what admits appends under the new epoch, so
        // recording after it can name a start above the first record that
        // epoch actually accepted.
        //
        // A replica holding the lineage of `epoch`'s leader (#640) files its
        // tail by that lineage instead: the leader's own entries, which may
        // begin above this tail. Only one without it records the epoch at
        // its tail, which is right exactly when the tail is the leader's.
        //
        // A write the disk refuses is owed, not lost (#727): the epoch still
        // becomes visible, so an older leader stays fenced, and nothing is
        // appended under it until the journal has it. Every poll of the
        // lease watcher comes through here, so an idle replica retries too.
        let held = self.held_fencing_epoch.load(Ordering::SeqCst);
        let advances = epoch > held
            || (files_the_held_one && epoch == held && self.history_ends_before(epoch));
        if advances || self.fencing_epoch_history_broken.write_pending() {
            let log = self.log_view();
            let mut guard = self
                .fencing_epoch_journal
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(journal) = guard.as_mut() {
                let owed = crate::fencing_epochs::Owed {
                    adopt: advances.then_some(epoch),
                    ..crate::fencing_epochs::Owed::at(log.tail)
                };
                if self.fencing_epoch_history_broken.write_pending() {
                    journal.owe(owed);
                    self.catch_up(journal, log);
                } else {
                    match journal.adopt(epoch, log.tail) {
                        Ok(following) => {
                            self.lineage_following.store(following, Ordering::SeqCst);
                        }
                        Err(error) => self.fencing_epoch_history_broken.failed(
                            journal,
                            &self.replica_name(),
                            "recording an adopted epoch",
                            &error,
                            Some(owed),
                        ),
                    }
                }
            }
        }
        self.held_fencing_epoch.fetch_max(epoch, Ordering::SeqCst) < epoch
    }

    /// Whether a usable history names no epoch as new as `epoch`.
    fn history_ends_before(&self, epoch: u64) -> bool {
        let guard = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        !self.fencing_epoch_history_broken.is_broken()
            && guard
                .as_ref()
                .is_some_and(|journal| journal.ends_before(epoch))
    }

    /// [`Self::history_ready`] for records that land under the held epoch.
    ///
    /// On a plane that sends no fence (plaintext) nothing says whether the
    /// leader's history names an epoch that comes from the configuration. It is
    /// filed at the tail then, before the first record. After a fence this does
    /// nothing: the fence brought the leader's history.
    fn ready_to_append(&self) -> Result<(), (ErrorCode, String)> {
        if self.unfenced.swap(false, Ordering::SeqCst) {
            self.adopt_fencing_epoch_locked(self.held_fencing_epoch(), true);
        }
        self.history_ready()
    }

    /// Where this replica's log stands, and whether a dispute it keeps still
    /// holds back a lineage, for the journal to catch up by.
    fn log_view(&self) -> crate::fencing_epochs::LogView {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let disputed = self
            .kept_dispute
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .map(|dispute| dispute.epoch);
        crate::fencing_epochs::LogView {
            tail: state.segment.next_offset(),
            base: state.segment.base_offset(),
            take_waiting_unless: Some(disputed),
        }
    }

    /// Do what `journal` owes, when a try is due (#727).
    fn catch_up(
        &self,
        journal: &mut crate::fencing_epochs::FencingEpochJournal,
        log: crate::fencing_epochs::LogView,
    ) {
        if self
            .fencing_epoch_history_broken
            .catch_up(journal, &self.replica_name(), log)
        {
            // Perhaps not needed: the next append finds out and stops.
            self.lineage_following.store(true, Ordering::SeqCst);
        }
    }

    /// Refuse, retryably, unless the epoch history describes every record
    /// this replica holds and says so on disk (#727). The gate in front of
    /// everything that appends, votes or answers for the history; a write
    /// that is owed is tried first. Two atomic loads while nothing is.
    /// Called with the meta lock held and the state lock NOT held.
    fn history_ready(&self) -> Result<(), (ErrorCode, String)> {
        if self.fencing_epoch_history_broken.may_append() {
            return Ok(());
        }
        if self.fencing_epoch_history_broken.write_pending() {
            let log = self.log_view();
            let mut guard = self
                .fencing_epoch_journal
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(journal) = guard.as_mut() {
                self.catch_up(journal, log);
            }
        } else {
            self.fencing_epoch_history_broken.persist_pending();
        }
        if self.fencing_epoch_history_broken.may_append() {
            return Ok(());
        }
        Err((
            ErrorCode::Storage,
            self.fencing_epoch_history_broken.refusal(),
        ))
    }

    /// [`Self::history_ready`] for a fence or a vote. A BROKEN history is
    /// not refused here: it is answered as unknown, as before.
    fn history_answerable(&self) -> Result<(), (ErrorCode, String)> {
        if self.fencing_epoch_history_broken.write_pending() {
            self.history_ready()?;
        }
        Ok(())
    }

    /// After a successful append under `epoch` that left the log at `tail`:
    /// keep filing records under the leader's lineage while it has entries
    /// the appends have not reached (#640). A single atomic load otherwise.
    ///
    /// The one journal write that comes after the records it describes. A
    /// refusal does not take the append back: the lineage that files the
    /// records has been on disk since the fence, so a crash now files them at
    /// the next open, and the next request files them before it adds any
    /// (#727).
    fn follow_leader_lineage_after_append(&self, epoch: u64, tail: u64) {
        if !self.lineage_following.load(Ordering::SeqCst) {
            return;
        }
        let mut guard = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(journal) = guard.as_mut() else {
            return;
        };
        match journal.follow_leader_lineage(epoch, tail) {
            Ok(crate::fencing_epochs::LineageFollow::NotHeld) => {
                self.lineage_following.store(false, Ordering::SeqCst);
            }
            Ok(crate::fencing_epochs::LineageFollow::Following { complete }) => {
                self.lineage_following.store(!complete, Ordering::SeqCst);
            }
            Err(error) => self.fencing_epoch_history_broken.failed(
                journal,
                &self.replica_name(),
                "filing records under the leader's lineage",
                &error,
                Some(crate::fencing_epochs::Owed::at(tail)),
            ),
        }
    }

    /// Take the fencing caller's history as the lineage of `epoch`'s leader
    /// (#640), or hold it while a dispute is kept for `epoch`. Called with
    /// the meta lock held, which every append holds too, so the tail read
    /// here is the one the lineage is anchored at.
    ///
    /// A kept dispute means this replica holds records the caller does not
    /// share. The lineage says who wrote the records the leader sends, not
    /// those, so it waits for the dispute to settle (see
    /// [`Self::settle_kept_dispute`]). It waits on disk, as the dispute does
    /// since #635, so a restart between the fence and the settlement changes
    /// nothing; and it is never followed while it waits, so the kept records
    /// are never filed under the leader's entries.
    ///
    /// A write the disk refuses here is owed as the NEW lineage (#727), so
    /// the caller's `history_answerable`, which retries it, answers only once
    /// the history this fence brought is on disk.
    fn take_leader_lineage_locked(&self, epoch: u64, leader: &[crate::fencing_epochs::EpochStart]) {
        if self.held_fencing_epoch() != epoch {
            // A newer grant overtook the fence; its own fence brings its own
            // history.
            return;
        }
        let (tail, base, disputed) = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let disputed = self
                .kept_dispute
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_some_and(|dispute| dispute.epoch == epoch);
            (
                state.segment.next_offset(),
                state.segment.base_offset(),
                disputed,
            )
        };
        let mut guard = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(journal) = guard.as_mut() else {
            return;
        };
        if self.fencing_epoch_history_broken.is_broken() {
            return;
        }
        if self.fencing_epoch_history_broken.write_pending() {
            // Only after a settlement whose cut is still owed: catching up
            // takes the lineage that waited for the dispute. A fence does not
            // come here with a write pending: it asked right before, and
            // holds the meta lock, without which nothing writes the journal.
            journal.owe(crate::fencing_epochs::Owed::at(tail));
            return;
        }
        let outcome = if disputed {
            journal
                .hold_leader_lineage_until_settled(epoch, leader)
                .map(|_| None)
        } else {
            journal
                .take_leader_lineage(epoch, leader, tail, base)
                .and_then(|taken| {
                    if taken {
                        journal.follow_leader_lineage(epoch, tail).map(Some)
                    } else {
                        Ok(None)
                    }
                })
        };
        match outcome {
            Ok(Some(crate::fencing_epochs::LineageFollow::Following { complete })) => {
                self.lineage_following.store(!complete, Ordering::SeqCst);
            }
            Ok(_) => {}
            Err(error) => self.fencing_epoch_history_broken.failed(
                journal,
                &self.replica_name(),
                "taking the leader's lineage at a fence",
                &error,
                Some(crate::fencing_epochs::Owed::at(tail)),
            ),
        }
    }

    /// Take the history held for `epoch` while its fence's dispute was
    /// pending, now that the dispute is settled (#640). Called with the meta
    /// lock held, after the settlement's truncation retired the dispute, so
    /// the tail it reads is the dispute's start and every record from there
    /// on comes from `epoch`'s leader. A no-op when none is held.
    fn take_waiting_leader_lineage_locked(&self, epoch: u64) {
        let leader = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|journal| journal.waiting_leader_lineage(epoch));
        if let Some(leader) = leader {
            self.take_leader_lineage_locked(epoch, &leader);
        }
    }

    /// Drop a history held for an older epoch's dispute, retired by a newer
    /// fence or this node's own candidate fence rather than settled (#640,
    /// the retirement rules of #635). Lock order: state, dispute, journal.
    ///
    /// A failed write loses nothing: a history left waiting for an older
    /// epoch is never followed (appends under that epoch can no longer
    /// arrive), and the open takes it only through the agreement check every
    /// lineage passes. But the sidecar on disk may then say either, so the
    /// replica takes nothing until it is written again (#727).
    fn drop_waiting_leader_lineage_before(&self, epoch: u64) {
        let mut guard = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(journal) = guard.as_mut() {
            if let Some(waiting) = journal
                .waiting_leader_lineage_epoch()
                .filter(|waiting| *waiting < epoch)
            {
                if let Err(error) = journal.drop_leader_lineage(waiting) {
                    self.fencing_epoch_history_broken.failed(
                        journal,
                        &self.replica_name(),
                        "dropping a lineage held for an older epoch",
                        &error,
                        None,
                    );
                }
            }
        }
    }

    /// Bound this replica's disk in bytes; `None` disables retention (#290).
    /// Followers reclaim by their own policy exactly as they roll at their
    /// own bound: the leader replicates offsets, not files. A `Some` policy
    /// with a zero bound is treated as disabled at this layer; node
    /// configuration rejects zero outright.
    pub fn set_retention(&self, policy: Option<vtop_log::RetentionPolicy>) {
        let bound = policy.map(|policy| policy.max_total_bytes).unwrap_or(0);
        // The bound and the policy generation move together, under the
        // stats' policy lock, and what the last pass recorded is forgotten:
        // disabled (by `None` or a zero bound, which this layer treats the
        // same) or rebound, a pass of the old policy must not leave its
        // bound, size and blocked reason exported (review of #572).
        self.retention_stats.change_policy(|| {
            self.retention_max_total_bytes
                .store(bound, std::sync::atomic::Ordering::SeqCst);
        });
    }

    /// One retention pass under the held state lock; failures reported, not
    /// returned, for the same reason as on the leader — the append was
    /// already durable, and the next open finishes an interrupted pass.
    fn run_retention(&self, segment: &mut vtop_log::SegmentSet) {
        // The bound and its generation, read together (review of #572).
        let (generation, max_total_bytes) = self.retention_stats.policy(|| {
            self.retention_max_total_bytes
                .load(std::sync::atomic::Ordering::SeqCst)
        });
        if max_total_bytes == 0 {
            return;
        }
        let floor = self.cluster_committed.get().min(segment.committed_offset());
        let result = segment.retain(&vtop_log::RetentionPolicy { max_total_bytes }, floor);
        self.retention_stats.record_for(
            generation,
            &format!(
                "follower {} range {}/{}",
                self.node_id, self.range.topic, self.range.range_id
            ),
            max_total_bytes,
            &result,
        );
    }

    /// What retention has been doing on this replica (#561).
    pub fn retention_stats(&self) -> &crate::retention_stats::RetentionStats {
        &self.retention_stats
    }

    /// Durably commit the tail's boundary for an orderly shutdown (#280).
    /// Same contract as [`crate::LocalBroker::quiesce`]: loses nothing if
    /// skipped, spares the next open a torn-tail truncation. Also the
    /// floor's final persist (#240): `observe_hwm` does no I/O, so the HWM
    /// frames that arrive after the last committed append would otherwise be
    /// exactly the lag the next restart starts with.
    pub fn quiesce(&self) -> BrokerResult<u64> {
        let committed = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.segment.commit().map_err(BrokerError::from)?
        };
        self.persist_committed_floor();
        Ok(committed)
    }

    /// Install the durable epoch→offset vector for this replica (#240).
    ///
    /// Seeds the held epoch only when both the vector and the log are empty;
    /// see [`crate::LocalBroker::set_fencing_epoch_journal`] for why a replica
    /// that already holds records must report "unknown" instead. An epoch that
    /// was raised in the configuration is not filed here, as a leader files it,
    /// but by its leader's fence ([`Self::adopt_fencing_epoch_locked`]). Also completes
    /// a truncation interrupted by a crash. What a full disk refuses here is
    /// owed, not fatal: the node starts and takes nothing until it is written
    /// (#727).
    pub fn set_fencing_epoch_journal(
        &self,
        mut journal: crate::fencing_epochs::FencingEpochJournal,
    ) {
        // A break an earlier run persisted is in force before anything reads
        // or extends this history (#881).
        self.fencing_epoch_history_broken
            .attach(journal.break_marker(), &self.replica_name());
        let epoch = self.held_fencing_epoch.load(Ordering::SeqCst);
        let next_offset = self.next_offset();
        let reloaded = self.reload_kept_dispute(&mut journal, next_offset);
        // The history meets the log here, before anything reads or extends
        // it: entries a truncation left past the tail are cut (#240), records
        // a crash left unfiled are filed under the lineage they came with
        // (#640, #648 review), and a history held for a dispute that is gone
        // is taken (#635). Epoch 0 is the "no grant yet" sentinel, never a
        // writing epoch.
        let log = crate::fencing_epochs::LogView {
            take_waiting_unless: Some(reloaded.map(|dispute| dispute.epoch)),
            ..self.log_view()
        };
        self.fencing_epoch_history_broken.open_journal(
            &mut journal,
            &self.replica_name(),
            log,
            (next_offset == 0 && epoch > 0).then_some(epoch),
            None,
        );
        self.unfenced.store(true, Ordering::SeqCst);
        // The next append finds out whether there is more to file.
        self.lineage_following.store(true, Ordering::SeqCst);
        {
            // Installed under the state lock, like every change to the
            // dispute (#616 review), and before the journal is visible, so
            // nothing judges this replica in between.
            let _state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *self
                .kept_dispute
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = reloaded;
        }
        *self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(journal);
    }

    /// The kept dispute recorded beside `journal`, if it still describes
    /// this log (#635). Restored, it caps status and acks at its start and
    /// is settled exactly as before the restart.
    ///
    /// A record is discarded, durably, when the log has provably moved past
    /// it, since settling it would then truncate records an established
    /// leader sent:
    /// * the log no longer reaches past `from` (a settlement truncated it and
    ///   died before clearing the record);
    /// * `from` is below this replica's committed mark. A dispute always
    ///   starts at or above the mark (#616): below it everything is
    ///   committed, and the truncation guard would refuse the settlement;
    /// * `from` is below the caller's tail the fence bounded it by. A
    ///   divergence below the mark keeps only what lies past the caller's
    ///   tail (#616 review), and settling below it would discard records the
    ///   new leader holds and cannot re-send. (A divergence at or above the
    ///   mark is not bounded by the caller's tail, and records 0 there: a
    ///   replica holding a newer leadership's records keeps them from the
    ///   divergence, which can be below the caller's tail.)
    /// * the epoch owning `from` is no longer the one that owned it then: the
    ///   suffix was replaced, for instance by a binary that never knew the
    ///   record.
    ///
    /// A newer epoch in the journal is deliberately NOT one of them (#643
    /// review). Lease adoption records an epoch without judging this
    /// replica, and in memory a dispute survives adoption and keeps capping
    /// acks until a newer FENCE retires it, which clears the record. A
    /// restart must not do what adoption does not.
    ///
    /// With no usable history (broken, or no journal entries to judge by)
    /// only the first two tests apply, and the record is kept: forgetting a
    /// live dispute reopens #261, keeping one is at worst a capped status.
    ///
    /// A stale record whose clear FAILS stays held (#643 review): it is still
    /// on disk, so the process must not serve past it as if it were gone.
    /// It is held from `max(from, tail)`, never below the tail. That caps
    /// acks at the current tail and never discards a record: settling it
    /// truncates to the tail (nothing) and retries the clear, and a newer
    /// fence's retirement retries it too. Held from its own `from` instead,
    /// a record stale because its start was replaced or is below the mark
    /// would settle over the leader's records or against the guard.
    fn reload_kept_dispute(
        &self,
        journal: &mut crate::fencing_epochs::FencingEpochJournal,
        next_offset: u64,
    ) -> Option<KeptDispute> {
        let Some(record) = journal.kept_dispute() else {
            // Writes the clear again if this process only read it back
            // (#727), and lowers a gate a crash left raised between clearing
            // the record and lowering it; a no-op otherwise.
            if let Err(problem) = journal.clear_kept_dispute() {
                vtop_log::stderr_line!(
                    "replica {}: could not write to disk that no dispute is pending, or lower \
                     the fencing-epoch journal's dispute gate, which keeps older binaries out. \
                     The next fence or settlement tries again (#635): {problem}",
                    self.node_id
                );
            }
            return None;
        };
        let history_known =
            !self.fencing_epoch_history_broken.is_broken() && !journal.entries().is_empty();
        let stale = if next_offset <= record.from {
            Some("the log no longer reaches past its start")
        } else if record.from < self.cluster_committed.get() {
            // A dispute starts at or above the mark (#616): what lies below
            // it is committed, never in dispute, and the truncation guard
            // would refuse to settle it, wedging every later append.
            Some("it starts below this replica's committed mark")
        } else if record.from < record.caller_tail {
            // Bounded by the caller's tail (#616 review), a dispute starts
            // at or past it: below it are records the caller holds and its
            // first append, at that tail, cannot re-send.
            Some("it starts below the caller's tail its fence bounded it by")
        } else if history_known
            && journal.epoch_owning(record.from).unwrap_or(0) != record.suffix_epoch
        {
            Some("the records from its start were written under another epoch since")
        } else {
            None
        };
        let held = KeptDispute {
            epoch: record.fence_epoch,
            from: record.from,
            suffix_epoch: record.suffix_epoch,
            caller_tail: record.caller_tail,
        };
        if let Some(reason) = stale {
            vtop_log::stderr_line!(
                "replica {}: discarding the recorded epoch-{} dispute from offset {}: {reason} \
                 (#635)",
                self.node_id,
                record.fence_epoch,
                record.from
            );
            if let Err(problem) = journal.clear_kept_dispute() {
                let from = record.from.max(next_offset);
                vtop_log::stderr_line!(
                    "replica {}: could not clear the stale dispute record, so it stays held from \
                     offset {from}: no ack passes it until a settlement or a newer fence clears \
                     it (#635): {problem}",
                    self.node_id
                );
                return Some(KeptDispute { from, ..held });
            }
            return None;
        }
        // Re-recording raises a gate an older layout left down, and writes a
        // record this process only read back again (#727); a no-op otherwise.
        // The dispute is held whether or not that succeeds, and the same
        // fence sent again is not answered before it has.
        if let Err(problem) = journal.record_kept_dispute(record) {
            vtop_log::stderr_line!(
                "replica {}: could not write the restored dispute to disk again, or raise the \
                 fencing-epoch journal's dispute gate. The dispute is held, and the next fence \
                 tries again (#635): {problem}",
                self.node_id
            );
        }
        vtop_log::stderr_line!(
            "replica {}: restored the epoch-{} fence's dispute over offsets from {}; it caps \
             this replica's acks and status there until that epoch's leader settles it (#635)",
            self.node_id,
            record.fence_epoch,
            record.from
        );
        Some(held)
    }

    /// Install `dispute`, durably (#635), recording which epoch owns its
    /// start now. The caller holds the state lock and passes the dispute's
    /// guard: lock order is state, dispute, then the journal. Held in memory
    /// even when the write fails, since it protects this process either way;
    /// the error fails the fence, so no reply announces a dispute a restart
    /// would forget.
    fn install_kept_dispute_locked(
        &self,
        kept: &mut Option<KeptDispute>,
        mut dispute: KeptDispute,
    ) -> BrokerResult<()> {
        let mut journal = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        dispute.suffix_epoch = journal
            .as_ref()
            .and_then(|journal| journal.epoch_owning(dispute.from))
            .unwrap_or(0);
        *kept = Some(dispute);
        match journal.as_mut() {
            Some(journal) => journal.record_kept_dispute(dispute.record()),
            None => Ok(()),
        }
    }

    /// Retire the kept dispute, durably first (#635). Same locking as
    /// [`Self::install_kept_dispute_locked`]. When the write fails the
    /// dispute stays held: what is on disk still says it, and the in-memory
    /// state must not promise less than a restart would restore. The next
    /// settlement retries the retirement before anything is acked past it.
    fn retire_kept_dispute_locked(&self, kept: &mut Option<KeptDispute>) -> BrokerResult<()> {
        let mut journal = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(journal) = journal.as_mut() {
            journal.clear_kept_dispute()?;
        }
        *kept = None;
        Ok(())
    }

    /// Attach the durable floor beneath `cluster_committed` (#240).
    ///
    /// Injected after construction like the fencing-epoch journal: the
    /// deterministic harness builds followers with no disk at all, and the
    /// wiring that has a data directory is the wiring that can supply the
    /// file. Seeding the CELL from the file is deliberately the constructor's
    /// job — `ClusterCommittedOffset::new(file.floor())` — not this setter's:
    /// the cell is shared state a caller may already have cloned, and a
    /// setter that silently advanced it would move a value other components
    /// were told was theirs to observe.
    pub fn set_committed_floor(&self, file: crate::committed_floor::CommittedFloorFile) {
        // A file that opened carrying a floor is already armed — the guard it
        // seeds is live from the first fence, so arming never needs to run.
        // A fresh (zero) file waits for the first observed HWM. Set the file
        // before the flag so an arm racing the wiring sees the file it will
        // read under the lock.
        let already_armed = file.floor() != 0;
        *self
            .committed_floor
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(file);
        self.committed_floor_armed
            .store(already_armed, Ordering::Release);
    }

    /// Make the guard's floor durable when it advanced (#240); a no-op when
    /// no file was attached.
    ///
    /// Called only where a durability barrier already exists — after a
    /// committed append, single or batch, after [`Self::flush_held_fsync`]
    /// releases held bytes, and from [`Self::quiesce`] — always AFTER the
    /// state lock drops, because this needs only the shared cell and its own
    /// file, and deliberately NOT from [`Self::observe_hwm`], which runs in
    /// the per-connection dispatch loop that also carries append frames and
    /// must stay I/O-free in the steady state ([`Self::arm_committed_floor`]
    /// is the one bounded exception). The durable floor therefore lags the
    /// cell by at most one append batch plus the quiet tail before quiesce.
    /// That lag is safe
    /// by the asymmetry [`crate::committed_floor`] states: a floor too low
    /// only weakens the guard toward the pre-floor behaviour; it never
    /// blocks legitimate work.
    ///
    /// A failed write is reported ONCE and persistence stops: the floor is
    /// protection, not a liveness dependency, and failing the append path
    /// over it would convert a damaged sidecar into an outage.
    fn persist_committed_floor(&self) {
        let mut guard = self
            .committed_floor
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // The cell is read UNDER the file lock: barriers overlap now that
        // persists run outside the state lock, and a snapshot taken before
        // the lock could arrive after a newer save — a regression the file
        // rightly refuses, which the disable path would then read as damage
        // and stop persistence for good. Read-in-lock makes every saved
        // value at least as fresh as the save it follows.
        let floor = self.cluster_committed.get();
        Self::save_floor_or_disable(&mut guard, floor);
        self.settle_arming_if_done(floor, guard.is_none());
    }

    /// Make the first observed HWM durable without waiting for a later
    /// barrier (#240): the difference between an UNARMED guard and an armed
    /// one is whether a crash on the quiet tail recovers a floor at all, and
    /// that is the exact window this file exists to close. Every later frame
    /// only sharpens an already-armed guard and defers to the next barrier,
    /// so this is a single atomic load once arming has settled — the
    /// steady-state dispatch loop pays nothing.
    fn arm_committed_floor(&self) {
        if self.committed_floor_armed.load(Ordering::Acquire) {
            return;
        }
        // Not yet settled, so take the lock — BLOCKING, not `try_lock`. An
        // earlier revision skipped on contention, and both reviews of this
        // PR found the race: the only thing that holds this lock for any
        // time is a barrier persist mid-fsync, and if that persist read the
        // cell before this HWM advanced it, skipping drops the one arming
        // chance and a quiet-tail crash recovers zero. Blocking is bounded
        // and self-limiting: a barrier running means appends are committing,
        // so the cell is advancing and arming completes; and once it does,
        // the atomic above means this lock is never taken from the dispatch
        // path again.
        let mut guard = self
            .committed_floor
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match guard.as_ref() {
            // A file already carrying a floor (opened non-empty, or armed by
            // a barrier between the load above and this lock) needs nothing;
            // no file at all is a harness follower with nothing to arm.
            Some(file) if file.floor() != 0 => {
                self.committed_floor_armed.store(true, Ordering::Release);
                return;
            }
            None => {
                self.committed_floor_armed.store(true, Ordering::Release);
                return;
            }
            Some(_) => {}
        }
        let floor = self.cluster_committed.get();
        if floor == 0 {
            // Nothing acknowledged yet, so nothing to protect and no barrier
            // to contend with; a later frame retries once the cell moves.
            return;
        }
        Self::save_floor_or_disable(&mut guard, floor);
        self.settle_arming_if_done(floor, guard.is_none());
    }

    /// Arming is settled — the atomic fast path may short-circuit forever —
    /// once a nonzero floor is durable OR the file has given up. A no-op
    /// save of zero settles nothing: the guard still has nothing to recover.
    fn settle_arming_if_done(&self, saved_floor: u64, file_disabled: bool) {
        if saved_floor != 0 || file_disabled {
            self.committed_floor_armed.store(true, Ordering::Release);
        }
    }

    /// The one disable path for a floor that cannot persist: report once,
    /// keep serving, stop claiming durability until the next open. Shared by
    /// the barrier persists and the arming save so the two can never drift
    /// on what a failed write means.
    fn save_floor_or_disable(
        guard: &mut Option<crate::committed_floor::CommittedFloorFile>,
        floor: u64,
    ) {
        let Some(file) = guard.as_mut() else {
            return;
        };
        if let Err(problem) = file.save(floor) {
            vtop_log::stderr_line!(
                "committed-floor persist failed; the in-memory guard keeps serving and the \
                 durable floor stops advancing until the next open: {problem}"
            );
            *guard = None;
        }
    }

    /// Discard every record at or above `offset` and drop the epoch entries
    /// that described them (#240).
    ///
    /// The follower is the replica this repair exists for: it fsyncs the
    /// leader's appends before that leader has a quorum, so a leader deposed
    /// mid-flight leaves records here that no quorum ever agreed to. Until they
    /// are gone this follower refuses every append from the new leader and is
    /// stranded — retrying forever against a mismatch that retrying cannot fix.
    ///
    /// See [`crate::LocalBroker::truncate_to`] for the acknowledged-records
    /// bound and why the log is truncated before the vector.
    pub fn truncate_to(&self, offset: u64) -> BrokerResult<vtop_log::TruncateOutcome> {
        self.cut_to(offset).map(|(outcome, _)| outcome)
    }

    /// [`Self::truncate_to`], with why the record of a kept dispute whose records
    /// it cut could not be cleared, if so. The dispute is then still held.
    fn cut_to(
        &self,
        offset: u64,
    ) -> BrokerResult<(vtop_log::TruncateOutcome, Option<BrokerError>)> {
        let high_watermark = self.cluster_committed.get();
        if offset < high_watermark {
            return Err(BrokerError::TruncationBelowAcknowledged {
                requested: offset,
                high_watermark,
            });
        }
        // The cut moves the tail a write that is owed was refused at, so it
        // waits for that write (#727).
        if self.history_answerable().is_err() {
            return Err(BrokerError::EpochHistoryBehind(
                self.fencing_epoch_history_broken.refusal(),
            ));
        }

        let mut unretired = None;
        let outcome = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let outcome = match state.segment.truncate_to(offset) {
                Ok(outcome) => outcome,
                Err(source) => {
                    if state.segment.is_closed() {
                        self.owed_cut.store(offset, Ordering::SeqCst);
                    }
                    return Err(BrokerError::InvalidConfig(source.to_string()));
                }
            };
            self.owed_cut.store(NO_CUT_OWED, Ordering::SeqCst);
            // A kept dispute that started at or above the new tail is gone
            // with the records it described (#611). Retired under the state
            // lock, so a status snapshot sees the truncation and the
            // retirement together or neither (#616 review).
            let mut kept = self
                .kept_dispute
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if kept.is_some_and(|dispute| dispute.from >= offset) {
                if let Err(problem) = self.retire_kept_dispute_locked(&mut kept) {
                    // Still held: the settlement that called this, or the
                    // next one, retries before anything is acked past it.
                    vtop_log::stderr_line!(
                        "replica {}: truncated to {offset} but could not clear the recorded \
                         dispute (#635): {problem}",
                        self.node_id
                    );
                    unretired = Some(problem);
                }
            }
            outcome
        };

        let mut guard = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(journal) = guard.as_mut() {
            // With the held epoch's leader lineage (#640), the cut is filed
            // by the leader's entries, not by the held epoch at the cut.
            // It files the held epoch again only where the history had it: a
            // leader of an older release may not name it.
            let held = self.held_fencing_epoch.load(Ordering::SeqCst);
            let named = !journal.ends_before(held);
            let repaired = journal.truncate_to(offset).and_then(|_| {
                match journal.follow_leader_lineage(held, offset)? {
                    crate::fencing_epochs::LineageFollow::NotHeld if named => {
                        journal.record_held_epoch_at(held, offset)
                    }
                    crate::fencing_epochs::LineageFollow::NotHeld => Ok(()),
                    crate::fencing_epochs::LineageFollow::Following { complete } => {
                        self.lineage_following.store(!complete, Ordering::SeqCst);
                        Ok(())
                    }
                }
            });
            if let Err(error) = repaired {
                // The vector claims records that are gone, and no record is
                // appended in their place until it no longer does (#727).
                self.fencing_epoch_history_broken.failed(
                    journal,
                    &self.replica_name(),
                    "truncating the history with the log",
                    &error,
                    Some(crate::fencing_epochs::Owed {
                        adopt: (named && held > 0).then_some(held),
                        ..crate::fencing_epochs::Owed::at(offset)
                    }),
                );
            }
        }
        drop(guard);
        Ok((outcome, unretired))
    }

    /// Finish a cut that failed on a disk that did not answer and left the
    /// range closed. Reopening the range alone can finish the cut of the log,
    /// and the epoch history would go on naming what is gone, so this does the
    /// whole of [`Self::truncate_to`] again. Under the meta lock, which every
    /// write holds, and before anything is appended: what is at or above the
    /// offset is still what the cut was decided over.
    fn finish_owed_cut(
        &self,
        _meta: &MutexGuard<'_, MetaLeaseState>,
    ) -> Result<(), (ErrorCode, String)> {
        let offset = self.owed_cut.load(Ordering::SeqCst);
        if offset == NO_CUT_OWED {
            return Ok(());
        }
        // The settlement of a dispute can be what was interrupted.
        match self.cut_and_take_history(offset) {
            Ok(_) => Ok(()),
            Err(problem) => Err((
                ErrorCode::Storage,
                format!(
                    "a cut of this replica's log at offset {offset} is not finished: {problem}"
                ),
            )),
        }
    }

    /// [`Self::truncate_to`], for a cut that can reach below a kept dispute. The
    /// dispute goes with its records, and every record from here on comes from
    /// its epoch's leader. So the history that its fence carried is taken with
    /// it, as when it is settled ([`Self::settle_kept_dispute`]). Left waiting,
    /// the leader's records of older epochs would be filed under its own.
    /// Called with the meta lock held, and the state lock not held.
    fn cut_and_take_history(&self, offset: u64) -> BrokerResult<vtop_log::TruncateOutcome> {
        let kept = || {
            *self
                .kept_dispute
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        };
        let before = kept();
        let (outcome, unretired) = self.cut_to(offset)?;
        if let Some(problem) = unretired {
            // The records are gone and the disk still names the dispute, so the
            // history still waits. The next append or mark retires it first.
            return Err(BrokerError::KeptDispute(format!(
                "the log is cut at offset {offset}, and the dispute that a fence kept above it \
                 could not be cleared: {problem}"
            )));
        }
        if let (Some(settled), None) = (before, kept()) {
            self.take_waiting_leader_lineage_locked(settled.epoch);
        }
        Ok(outcome)
    }

    /// Give up what a group left in the log when its commit failed. The group
    /// was answered with an error and no fetch goes past the committed offset,
    /// so nobody counts on these records, and the leader sends them again.
    ///
    /// Left there, they stranded this replica until its process restarted: the
    /// log cannot commit them after a failed write, and every later append was
    /// refused as "ahead but not durable". A disk that still fails leaves the
    /// cut owed, and the next request tries it again before anything else.
    fn give_up_uncommitted(
        &self,
        meta: &MutexGuard<'_, MetaLeaseState>,
        state: MutexGuard<'_, FollowerState>,
    ) {
        self.owed_cut
            .store(state.segment.committed_offset(), Ordering::SeqCst);
        drop(state);
        let _ = self.finish_owed_cut(meta);
    }

    /// [`Self::finish_owed_cut`] for a caller without the meta lock.
    fn reopen_if_closed(&self) -> Result<(), (ErrorCode, String)> {
        if self.owed_cut.load(Ordering::SeqCst) == NO_CUT_OWED {
            return Ok(());
        }
        self.finish_owed_cut(&self.meta_fencing_epoch.lock())
    }

    /// Discard a suffix an earlier fence kept in dispute, once an append or
    /// a committed high-water mark under that fence's epoch reaches it (#611;
    /// see [`KeptDispute`]).
    ///
    /// The high-water mark counts as much as an append (#616 review): a
    /// reconnecting session sends the leader's current mark BEFORE any
    /// append, and a mark past `from` both proves the leader established and
    /// committed its own record at `from`, and would otherwise expose the
    /// kept records as committed and leave them below a mark no truncation
    /// may cross.
    ///
    /// Called with the meta lock held and the state lock NOT held: the
    /// meta lock is the append's critical section, so nothing else appends
    /// between this and the append it guards, and `truncate_to` takes the
    /// state lock itself.
    ///
    /// A truncation the high-water mark refuses fails the append rather than
    /// letting it be acked. The mark says those records were acknowledged,
    /// and then the leader sending over them is the inconsistency, not this
    /// replica.
    fn settle_kept_dispute(&self, epoch: u64, reaches: u64) -> Result<(), (ErrorCode, String)> {
        let kept = *self
            .kept_dispute
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(dispute) = kept else {
            return Ok(());
        };
        if dispute.epoch != epoch {
            return Ok(());
        }
        // A log that ends at or below the dispute's start holds none of its
        // records: a cut took them, and the dispute could not be cleared. Then
        // it is retired whatever the request reaches. Left there, the history
        // would go on waiting while records are appended below that start.
        {
            // Under the state lock, like every change to the dispute.
            let state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.segment.next_offset() <= dispute.from {
                let mut kept = self
                    .kept_dispute
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                self.retire_kept_dispute_locked(&mut kept)
                    .map_err(|problem| Self::unretired(dispute, &problem))?;
                drop(kept);
                drop(state);
                // Nothing to discard, and the records from here on are this
                // epoch's leader's all the same (#640).
                self.take_waiting_leader_lineage_locked(epoch);
                return Ok(());
            }
        }
        if reaches <= dispute.from {
            return Ok(());
        }
        match self.cut_to(dispute.from) {
            Ok((outcome, unretired)) => {
                vtop_log::stderr_line!(
                    "replica {}: discarded {} record(s) from offset {} that the epoch {epoch} \
                     fence kept in dispute; that epoch's leader is appending over them, so \
                     the majority that established it outvoted this replica and they were \
                     never acknowledged (#611)",
                    self.node_id,
                    outcome.records_removed,
                    dispute.from
                );
                // The cut retires it, unless its durable clear failed. Acking
                // over it now would leave a record a restart restores over the
                // leader's own records.
                if let Some(problem) = unretired {
                    return Err(Self::unretired(dispute, &problem));
                }
                // Every record from the dispute's start on now comes from
                // this epoch's leader, so the history its fence carried is
                // the lineage to file them by (#640).
                self.take_waiting_leader_lineage_locked(epoch);
                Ok(())
            }
            Err(BrokerError::TruncationBelowAcknowledged {
                requested,
                high_watermark,
            }) => Err((
                ErrorCode::InvalidRequest,
                format!(
                    "the leader of epoch {epoch} is appending over records this replica kept \
                     in dispute from offset {requested}, below its high-water mark \
                     {high_watermark}; refusing rather than acking a record it does not hold"
                ),
            )),
            Err(problem) => Err((ErrorCode::Storage, problem.to_string())),
        }
    }

    /// Discard the tail an append conflicts with, when it was never acknowledged
    /// (#599).
    ///
    /// The conflict rule of an append that finds a different record at an
    /// offset this replica already holds: this replica's record there, and
    /// every record after it, is not the leader's, so they are discarded and
    /// the leader's take their place (Raft's AppendEntries rule, here by the
    /// bytes of the record, since a request does not carry the epoch that
    /// wrote the one it replaces). The leader of an epoch holds every record
    /// that epoch's quorum acknowledged: it fsyncs before it replicates, and
    /// an acknowledgement needs its own durability. So when it appends at
    /// `X`, nothing at or above `X` here was acknowledged. A leader that
    /// restarted with a log shorter than its followers' (it lost a tail they
    /// kept) is the case that reaches this, and a fence cannot settle it: the
    /// histories agree, since the same epoch wrote both.
    ///
    /// What was acknowledged is never discarded. The mark this replica has
    /// observed (`cluster_committed`, durable across a restart) is the proof
    /// it holds; below it `truncate_to` refuses, and the append is refused
    /// with it. The leader is then the replica that is missing acknowledged
    /// records, and no append can repair that. A record the leader re-sends
    /// byte for byte is a retry, not a conflict: it is left, and acknowledged
    /// by the duplicate path as before. Before this, the duplicate path
    /// acknowledged any append at an offset below the tail whose end was
    /// durable here, without looking at the bytes, so a quorum was reported
    /// for a record this replica did not hold (#261).
    ///
    /// Called with the meta lock held and the state lock NOT held, as
    /// [`Self::settle_kept_dispute`] is, and only once the requests' fencing
    /// check has passed. Only what is durable here is compared: a request
    /// whose end is not durable is left to the refusal that follows.
    fn discard_conflicting_tail(
        &self,
        requests: &[ReplicaAppendRequest],
    ) -> Result<(), (ErrorCode, String)> {
        let conflict = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let tip = state.segment.next_offset();
            let committed = state.segment.committed_offset();
            let mut conflict = None;
            for request in requests {
                let held = request.expected_base_offset < tip;
                let count = request.records.len() as u64;
                let durable = request
                    .expected_base_offset
                    .checked_add(count)
                    .is_some_and(|end| end <= committed);
                if !held || !durable || request.records.is_empty() {
                    continue;
                }
                let (stored_id, stored_epoch) = match self.segment_format {
                    SegmentFormat::V1 => (
                        storage_producer_id(request.producer_id, request.producer_epoch),
                        0,
                    ),
                    SegmentFormat::V2 => (request.producer_id, request.producer_epoch),
                };
                let Ok(sent) = records_from_wire(
                    &request.records,
                    stored_id,
                    stored_epoch,
                    request.first_sequence,
                ) else {
                    continue;
                };
                // A request's records are not always consecutive offsets from
                // its base: the leader keeps a retried record at the offset it
                // was first written at and gives only the new ones offsets, and
                // replicates the member whole, from the first new record's
                // offset, or from the lowest offset when every record is a
                // retry. So a record this replica already holds, byte for byte,
                // under its producer, epoch and sequence, is a retry wherever
                // it sits, and a request made only of those is no conflict. One
                // held below the base takes no offset here; the rest are
                // compared, in order, with what this replica holds from the
                // base.
                //
                // One of them is at the base on the leader. A request whose
                // records are all held here and none of them there is held at
                // other offsets than the leader's: two records that the leader
                // lost, sent again in another order. It was acknowledged, and
                // the leader's next record then replaced it here.
                //
                // A record older than this replica's retry window cannot be
                // looked up. The log still holds it, so such a request is
                // judged by reading that (#727).
                if sent
                    .iter()
                    .any(|record| state.segment.below_retry_window(record))
                {
                    let base = request.expected_base_offset;
                    let disputed = disputed_in_log(&mut state.segment, base, &sent, committed)
                        .map_err(|error| unreadable(base, &error))?;
                    if let Some(offset) = disputed {
                        conflict = Some(cut_from(base, offset, self.cluster_committed.get()));
                        break;
                    }
                    continue;
                }
                let base = request.expected_base_offset;
                let (mut fresh, mut at_base) = (false, false);
                let mut placed = Vec::with_capacity(sent.len());
                for record in &sent {
                    match state.segment.held_offset(record) {
                        Some(offset) if offset < base => continue,
                        Some(offset) => at_base |= offset == base,
                        None => fresh = true,
                    }
                    placed.push(record);
                }
                if !fresh && at_base {
                    continue;
                }
                if !fresh {
                    conflict = Some(base);
                    break;
                }
                // Without the bytes nobody can say whether these records are
                // held, and the duplicate path below would acknowledge them on
                // the offsets alone. Where retention has taken what was here,
                // it was acknowledged, and one of these is not it: the leader
                // writes below its own acknowledged records.
                let held_here =
                    match state
                        .segment
                        .fetch_through(base, usize::MAX, placed.len(), committed)
                    {
                        Ok(held) => held,
                        Err(LogError::OffsetBelowRange { .. }) => {
                            conflict = Some(base);
                            break;
                        }
                        Err(error) => return Err(unreadable(base, &error)),
                    };
                let differs_at = held_here
                    .records
                    .iter()
                    .zip(&placed)
                    .find(|(held, sent)| held.record != ***sent)
                    .map(|(held, _)| held.offset);
                if let Some(offset) = differs_at {
                    // From the base when the base is at or above the mark:
                    // nothing from there was acknowledged, and the request
                    // then lands whole on the new tail. Below the mark, from
                    // the first record that differs (review of #937): a
                    // retried request can span a prefix this replica holds
                    // byte for byte, and acknowledged, ahead of the record it
                    // disputes. Truncating from the base crossed that prefix,
                    // so `truncate_to` refused and the record no quorum
                    // acknowledged stayed. The leader holds its own record at
                    // the differing offset, so the one here was never
                    // acknowledged, and nothing after it was either. The
                    // request is still refused (it begins below the new tail,
                    // and a follower does not append part of a request), but
                    // what this replica holds is now a prefix of the leader's.
                    conflict = Some(cut_from(base, offset, self.cluster_committed.get()));
                    break;
                }
            }
            conflict
        };
        let Some(from) = conflict else {
            return Ok(());
        };
        self.cut_what_the_leader_lacks(from)
    }

    /// Cut this replica's log at `from`, where the leader of this epoch has
    /// another record.
    fn cut_what_the_leader_lacks(&self, from: u64) -> Result<(), (ErrorCode, String)> {
        match self.cut_and_take_history(from) {
            Ok(outcome) => {
                vtop_log::stderr_line!(
                    "replica {}: discarded {} record(s) from offset {from} that this epoch's \
                     leader has other records for; a leader holds every record its \
                     epoch acknowledged, so they were never acknowledged (#599)",
                    self.node_id,
                    outcome.records_removed
                );
                Ok(())
            }
            Err(BrokerError::TruncationBelowAcknowledged {
                requested,
                high_watermark,
            }) => Err((
                ErrorCode::InvalidRequest,
                format!(
                    "the leader has other records from offset {requested} on, below this \
                     replica's high-water mark {high_watermark}; those records were \
                     acknowledged, so this replica keeps them and does not acknowledge the \
                     leader's. The leader is missing acknowledged records: a replica that holds \
                     them has to lead, and this leader is then rebuilt from it"
                ),
            )),
            Err(problem) => Err((ErrorCode::Storage, problem.to_string())),
        }
    }

    /// The refusal for an append or mark that would settle `dispute` while
    /// its durable record could not be cleared (#635).
    fn unretired(dispute: KeptDispute, problem: &BrokerError) -> (ErrorCode, String) {
        (
            ErrorCode::Storage,
            format!(
                "the dispute the epoch-{} fence kept from offset {} is settled but its record \
                 could not be cleared; refusing to ack past it until it is, since a restart \
                 would restore it over this leader's records: {problem}",
                dispute.epoch, dispute.from
            ),
        )
    }

    /// `(local_committed_offset, next_offset)` as the leader's reconnect
    /// status probe should see them: never past the start of a suffix a
    /// fence kept in dispute (#611, #616 review).
    ///
    /// The leader prunes its retransmission buffer by this answer BEFORE the
    /// replica sees the new leader's high-water mark. Counted as held, the
    /// kept records made the new leader's own records at those offsets look
    /// already delivered, so they were dropped. The mark then discarded the
    /// suffix, nothing re-sent the dropped records, and every later append
    /// failed its base-offset check. Reported at the dispute's start, the
    /// buffer keeps them, and the first one to arrive settles the dispute
    /// and lands. Under-reporting is safe: a batch the replica already holds
    /// in agreement is acked as a duplicate.
    ///
    /// ONE snapshot (#616 review): the dispute is read under the state lock,
    /// and every install or retirement of it happens under that lock too. Read
    /// as two, a settle that truncated the suffix and retired the dispute
    /// between the reads made this report the pre-truncation tail uncapped.
    pub fn replication_status(&self) -> (u64, u64) {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let committed = self.ack_through(state.segment.committed_offset());
        let next = self.ack_through(state.segment.next_offset());
        drop(state);
        (committed, next)
    }

    /// [`Self::replication_status`] for a leader that opens a session. The
    /// comparison begins where the last acknowledged record does, and ends where
    /// the durable records end.
    ///
    /// A leader with a configured epoch starts again at the same epoch. If its
    /// disk lost records that this replica kept, and it wrote others at their
    /// offsets, the two histories are equal and a fence finds nothing, also not
    /// the fence of a later leader that has a lease. Reported as held, those
    /// records were never compared, and the next append landed on top of them
    /// and counted for the majority. So all above the mark is compared
    /// ([`Self::compare_sent_by`]).
    ///
    /// What the mark covers was acknowledged, so the leader has it, unless its
    /// disk lost that too. The last record under the mark is compared for that:
    /// if the leader has another one there, or none, this replica keeps its own
    /// and gets no session.
    ///
    /// The mark is on disk with the appends ([`Self::persist_committed_floor`]),
    /// so after a restart it is behind by what was last written. A replica that
    /// `vtopctl node repair` just made has none, and all of it is compared: the
    /// segments it copied can hold records that were never acknowledged.
    pub fn session_status(&self) -> SessionStatus {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mark = self.cluster_committed.get();
        let known = mark.saturating_sub(1).max(state.segment.base_offset());
        let durable = self.ack_through(state.segment.committed_offset());
        drop(state);
        let compare_from = durable.min(known);
        SessionStatus {
            compare_from,
            durable,
            acknowledged_there: compare_from < mark,
        }
    }

    /// `offset`, capped at the start of a kept dispute (#616 review): every
    /// acknowledgement and every status this replica gives. A duplicate
    /// retry of the agreed prefix settles nothing, and the leader counts an
    /// ack against its whole tail, not the retried batch, so an uncapped ack
    /// certified records from the dispute's start that this replica does not
    /// hold in agreement. Callers hold the state lock: lock order is state,
    /// then the dispute.
    fn ack_through(&self, offset: u64) -> u64 {
        let kept = *self
            .kept_dispute
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        kept.map_or(offset, |dispute| offset.min(dispute.from))
    }

    /// Make this replica's log the range's history on an operator's
    /// attestation (#636), as [`crate::LocalBroker::adopt_attested_history`]
    /// does: a candidate promotes while it is still this follower, and the
    /// leader built after it reopens the same journal.
    ///
    /// PRECONDITION: call it only once metadata has recorded a promotion of
    /// this replica made under an attestation naming it. Nothing here can
    /// check that; written earlier, the seed is lineage nobody authorized.
    pub fn adopt_attested_history(&self, epoch: u64) -> crate::BrokerResult<bool> {
        self.meta_fencing_epoch.give_way.loss_was_accepted(epoch);
        let meta = self.meta_fencing_epoch.lock();
        self.finish_owed_cut(&meta)
            .map_err(|(_, problem)| BrokerError::InvalidConfig(problem))?;
        let log = self.log_view();
        crate::fencing_epochs::FencingEpochJournal::seed_attested_history_in(
            &self.fencing_epoch_journal,
            &self.fencing_epoch_history_broken,
            &self.replica_name(),
            epoch,
            log,
        )
    }

    /// The acknowledged records this node found itself without when it led, and
    /// how much longer it leaves the range to a replica that holds them
    /// ([`crate::missing_records`]). `None` once it has them.
    pub fn waits_for_missing_records(
        &self,
    ) -> Option<(crate::missing_records::MissingRecords, std::time::Duration)> {
        let give_way = &self.meta_fencing_epoch.give_way;
        if !give_way.may_wait() {
            return None;
        }
        give_way.waits(self.next_offset())
    }

    /// End a leader's history that cannot be read, now that this replica leads
    /// at `epoch`, as [`crate::LocalBroker::drop_refused_lineage`] does. `false`
    /// if there was nothing to end.
    ///
    /// PRECONDITION: see [`crate::fencing_epochs::drop_refused_lineage_in`].
    pub fn drop_refused_lineage(&self, epoch: u64) -> crate::BrokerResult<bool> {
        let _meta = self.meta_fencing_epoch.lock();
        crate::fencing_epochs::drop_refused_lineage_in(
            &self.fencing_epoch_journal,
            &self.fencing_epoch_history_broken,
            epoch,
        )
    }

    /// Whether this replica's epoch history is broken: the journal refused
    /// an entry no free space would let it take, so the replica answers every
    /// fence with no history and no leader gives it a session until it is
    /// repaired (#881). Exported as `vtop_broker_epoch_history_broken`. Never
    /// blocks.
    pub fn epoch_history_broken(&self) -> bool {
        self.fencing_epoch_history_broken.is_broken()
    }

    /// Whether a write to the epoch history is waiting for the disk (#727):
    /// the replica takes nothing until it succeeds, and needs no repair.
    /// Exported as `vtop_broker_epoch_history_write_pending`. Never blocks.
    pub fn epoch_history_write_pending(&self) -> bool {
        self.fencing_epoch_history_broken.write_pending()
    }

    /// What this follower's storage refuses now. Exported as
    /// `vtop_broker_log_failing`. Never blocks.
    pub fn log_failing(&self) -> LogFailing {
        self.log_health
            .failing(self.fencing_epoch_history_broken.leader_history_damaged())
    }

    /// Remove what protects nothing any more from the producer epoch journal:
    /// see [`crate::LocalBroker::shorten_producer_journal`].
    pub fn shorten_producer_journal(follower: &Weak<Self>) -> u64 {
        crate::shorten::shorten(follower)
    }

    /// How full this replica's epoch history and producer epoch journal are.
    /// Exported as `vtop_broker_journal_fill_ratio`. Never blocks.
    pub fn journal_fill(&self) -> JournalFill {
        JournalFill::of(
            self.fencing_epoch_history_broken.entries(),
            self.producer_epoch_entries.load(Ordering::SeqCst),
        )
    }

    /// The operator message the break was reported with, if it is broken.
    pub fn epoch_history_broken_reason(&self) -> Option<String> {
        self.fencing_epoch_history_broken.reason()
    }

    fn replica_name(&self) -> crate::fencing_epochs::ReplicaName<'_> {
        crate::fencing_epochs::ReplicaName {
            node_id: self.node_id,
            topic: &self.range.topic,
            range_id: self.range.range_id,
        }
    }

    /// This replica's epoch history; empty means "unknown", never "no changes".
    ///
    /// Unknown too while a journal write is owed (#727). Asking tries it
    /// again: a candidate that waits for its own history to be provable asks
    /// for nothing else.
    pub fn epoch_starts(&self) -> Vec<crate::fencing_epochs::EpochStart> {
        if !self.finish_owed_history() {
            return Vec::new();
        }
        self.epoch_starts_now()
    }

    /// Try again what the disk refused. `false` while a cut is still owed: the
    /// history names what is cut until then.
    fn finish_owed_history(&self) -> bool {
        if self.reopen_if_closed().is_err() {
            return false;
        }
        if self.fencing_epoch_history_broken.write_pending() {
            let _meta = self.meta_fencing_epoch.lock();
            let _ = self.history_ready();
        }
        true
    }

    /// [`Self::epoch_starts`], with the highest epoch this replica knows. It
    /// cannot tell where the history is not usable.
    pub fn known_epochs(&self) -> crate::fencing_epochs::KnownEpochs {
        if !self.finish_owed_history() {
            return Default::default();
        }
        crate::fencing_epochs::known_epochs_in(
            &self.fencing_epoch_journal,
            &self.fencing_epoch_history_broken,
            &self.held_fencing_epoch,
            || self.next_offset() > 0,
        )
    }

    /// [`Self::epoch_starts`] without the retry, for callers that hold the
    /// meta lock.
    fn epoch_starts_now(&self) -> Vec<crate::fencing_epochs::EpochStart> {
        // Flag read UNDER the lock; see LocalBroker::epoch_starts.
        let guard = self
            .fencing_epoch_journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.fencing_epoch_history_broken.is_broken()
            || self.fencing_epoch_history_broken.write_pending()
        {
            return Vec::new();
        }
        guard
            .as_ref()
            .map(|journal| journal.entries().to_vec())
            .unwrap_or_default()
    }

    /// Fence this replica at `epoch` and report what it holds at that instant
    /// (#240).
    ///
    /// A promotion probe that merely READS a replica is reading a moving
    /// target: the deposed leader may still be appending here while the new
    /// leader takes its measurement, so the boundary a quorum "proves" can be
    /// stale before it is published. Fencing first stops the old leader — its
    /// appends carry the previous epoch and are refused — and the reply is
    /// taken from a log that can no longer move underneath it.
    ///
    /// Fencing and reading are one operation for the same reason. Offsets and
    /// the epoch history are what a truncation target is computed from, and
    /// taking them in two calls would describe two different moments.
    ///
    /// # What this refuses, and why it is not paranoia
    ///
    /// **An epoch metadata has not granted, as far as this replica knows.** The
    /// caller's claim is not evidence. A replica that adopted a bare claim
    /// could be fenced to any epoch by anything that can reach its port, and
    /// would then refuse every append until metadata reached a number that may
    /// never arrive — a permanent outage from one compromised or buggy peer.
    /// So the ceiling is this replica's own metadata view, which the lease
    /// watcher maintains (#239). A caller that has genuinely just been granted
    /// the epoch only has to wait for this replica to see the same grant.
    ///
    /// **An epoch below the one already held.** Fencing moves forward only;
    /// otherwise a stale leader could un-fence a replica it had already lost.
    /// Fence this replica from its OWN process (#410): stop the log at
    /// `epoch` so the promotion probe can count an offset nothing is still
    /// moving.
    ///
    /// Not [`Self::fence`], deliberately, on both of that method's guards.
    /// The not-yet-observed-grant refusal protects against a peer's bare
    /// claim over the wire; this epoch is no claim — it is this process's
    /// own authenticated read of its grant, and the shared metadata view
    /// only learns it after the promotion the probe serves. And no
    /// reconciliation: the caller IS this replica, and a log has nothing
    /// to reconcile against itself.
    ///
    /// THE META LOCK IS THE APPEND'S CRITICAL SECTION (review). Both
    /// append paths hold it from their fencing check through the applied
    /// records, so taking it here waits out any append already past its
    /// check and blocks the next one until the epoch has risen — after
    /// which the check itself refuses. Without it, adoption is a bare
    /// atomic maximum that an in-flight append can straddle: checked at
    /// the old epoch, applied after the "stopped" offset was read.
    ///
    /// Fencing moves forward only, exactly as the wire fence rules: a held
    /// epoch that stands above the one being fenced — before this call or
    /// raced into it — means the grant this probe acts on was superseded,
    /// and the refusal is the caller's cue to abstain rather than vouch
    /// for a boundary metadata has moved past. On success the return value
    /// IS the vote: the committed offset read inside the same critical
    /// section that stopped the log.
    pub fn fence_locally(&self, epoch: u64) -> Result<u64, (ErrorCode, String)> {
        let meta = self.meta_fencing_epoch.lock();
        self.finish_owed_cut(&meta)?;
        self.adopt_fencing_epoch_locked(epoch, true);
        // RE-READ AFTER ADOPTING, and DECISIVE for the whole critical
        // section (review, twice): adoption everywhere else now takes the
        // meta lock this fence already holds, so between this read and the
        // vote below nothing can adopt past it — a pre-check was a
        // measurement a concurrent adopt could invalidate, and re-checks
        // alone could never close a race the other side did not
        // synchronize with. Held above `epoch` means the grant this probe
        // acts on was superseded while it was being fenced, and the moment
        // the rival's adoption lands its appends are admissible again — so
        // an offset counted here would be a vote for a dead grant from a
        // log about to move.
        let held = self.held_fencing_epoch();
        if held != epoch {
            return Err((
                ErrorCode::Fenced,
                format!("local fence at epoch {epoch} was overtaken by {HELD_EPOCH} {held}"),
            ));
        }
        // No vote, and so no leadership, while the journal owes a write
        // (#727): a leader built over it could take no record and open no
        // session, and would hold the lease all the same.
        self.history_answerable()?;
        // THE VOTE IS READ INSIDE THE SAME CRITICAL SECTION. Returned from
        // here rather than sampled by the caller afterwards (review): the
        // meta lock is what holds rival adoption's appends out, and any
        // read taken after it drops is a measurement of something that may
        // already be moving again — the exact distinction `FenceOutcome`'s
        // doc draws for the wire fence.
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // A candidate fencing ITSELF at a newer epoch makes its own log the
        // reference (#616 regression, found by the promotion crash sweep): a
        // dispute it kept against an older epoch's candidate is retired, as a
        // newer peer fence retires one. Left in place, the dispute capped the
        // acks of this node's own appends once it led, and its marker never
        // committed. Under the state lock, like every change to it.
        let mut kept = self
            .kept_dispute
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if kept.is_some_and(|dispute| dispute.epoch < epoch) {
            // Durably too (#635): a restart must not restore it. A failed
            // clear keeps it, so memory and disk agree, and refuses the vote.
            self.retire_kept_dispute_locked(&mut kept)
                .map_err(|problem| {
                    (
                        ErrorCode::Storage,
                        format!(
                            "could not retire the dispute this node kept for an older epoch, \
                         which a restart would otherwise restore (#635): {problem}"
                        ),
                    )
                })?;
            self.drop_waiting_leader_lineage_before(epoch);
        }
        drop(kept);
        let vote = state.segment.committed_offset();
        drop(state);
        self.history_answerable()?;
        Ok(vote)
    }

    /// R8: a replicated write at `epoch` must come from the node metadata
    /// names as holding the range's lease at that epoch.
    ///
    /// Called under the meta lock, after the epoch checks, so the holder it
    /// reads is the one for the epoch those checks admitted and cannot move
    /// before the write lands. The fencing epoch alone does not bind a
    /// writer: it is a number every member of the replica set can read from
    /// metadata and put in a frame. Metadata binds each epoch to one holder,
    /// and this binds the write to that holder.
    ///
    /// Before everything else a write causes: adopting an epoch, writing a
    /// journal that owes a write (#727), discarding a tail, following a
    /// producer's epoch. A sender without the lease gets none of them, and
    /// hears that it is fenced rather than a retryable storage error. The
    /// holder still hears of the journal.
    ///
    /// - No holder recorded, or one for an older epoch than `epoch`: this
    ///   replica has not been told who holds `epoch`. Where the view reads
    ///   the lease, the write is refused, retryably: only the read tells one
    ///   member of the replica set from another, and the next one names the
    ///   holder. Every read that makes an epoch active names its holder first,
    ///   so this meets a fence at the configured epoch before the first read,
    ///   and otherwise nothing a leader does. Where the epoch comes from the
    ///   configuration there is no holder to read, and the epoch checks
    ///   decide, as before R8.
    /// - A holder recorded for a NEWER epoch: metadata has already granted
    ///   past `epoch`, so the write is superseded and refused as fenced.
    /// - A holder recorded for `epoch`: `writer` must be it. `writer` is
    ///   `None` only for a frame with no sender identity and no leader id of
    ///   its own (a mark or a fence from an in-process caller), which the
    ///   epoch checks alone decide.
    ///
    /// The refusal is [`ErrorCode::Fenced`], which a leader's replication
    /// driver already treats as "not now, this replica serves another
    /// authority": it counts no ack, keeps its session, and tries the next
    /// batch. No new error code: a release before this one could not decode
    /// it (`vtop_protocol::ErrorCode::decode` refuses an unknown code), and
    /// what a leader does about it is the same. What differs is that it does
    /// not pass, so the leader logs it (`network::handle_response`).
    fn check_lease_holder(
        &self,
        meta: &MetaLeaseState,
        epoch: u64,
        writer: Option<Uuid>,
        what: &str,
    ) -> Result<(), (ErrorCode, String)> {
        let Some((held_at, holder)) = meta.holder.filter(|(held_at, _)| *held_at >= epoch) else {
            if !meta.reads_the_lease {
                return Ok(());
            }
            return Err((
                ErrorCode::Fenced,
                format!(
                    "this replica has not read from metadata yet which node holds the range's \
                     lease at fencing epoch {epoch}, so it takes no {what} at that epoch. Retry \
                     once it has, at its next poll"
                ),
            ));
        };
        if held_at > epoch {
            return Err((
                ErrorCode::Fenced,
                format!(
                    "a {what} at fencing epoch {epoch} is superseded: metadata has granted this \
                     range's lease to {holder} at epoch {held_at}"
                ),
            ));
        }
        match writer {
            Some(writer) if held_at == epoch && writer != holder => {
                self.meta_fencing_epoch.count_refused_not_holder();
                vtop_meta::transport::warn_rate_limited(
                    // Per range, so one does not hide another's.
                    &format!(
                        "replica-write-not-lease-holder:{}/{}",
                        self.range.topic, self.range.range_id
                    ),
                    &format!(
                        "replica {} of range {}/{}: refused a {what} from {writer} at fencing \
                         epoch {epoch}, because metadata names {holder} as holding the range's \
                         lease at that epoch. Nothing was written. Check {writer} for a stale or \
                         misconfigured role; if it is {holder} under another name, the CN of its \
                         replica certificate is not its node UUID (R8)",
                        self.node_id, self.range.topic, self.range.range_id
                    ),
                );
                Err((
                    ErrorCode::Fenced,
                    format!(
                        "{writer} may not send a {what} at fencing epoch {epoch}: metadata names \
                         {holder} as holding this range's lease at that epoch, and \
                         {ONLY_THE_LEASE_HOLDER} (if {holder} sent it, the CN of its replica \
                         certificate is not its node UUID)"
                    ),
                ))
            }
            _ => Ok(()),
        }
    }

    /// [`check_follower_fencing`] for a replicated write from `writer`. A
    /// refusal because this replica's view of the lease is inactive is counted
    /// and logged (#727): the leader may be healthy and get no acknowledgement
    /// for it, and a refused high-water mark is not answered at all. A write at
    /// another epoch is neither. That is how a leadership change looks from
    /// here, and a leader whose epoch stays refused says so in its own log. A
    /// replica that reads no epoch from metadata cannot follow such a change, so
    /// it does say it ([`Self::newer_than_the_configured`]).
    fn check_write_fencing(
        &self,
        meta: &MetaLeaseState,
        epoch: u64,
        writer: Option<Uuid>,
        what: &str,
    ) -> Result<(), (ErrorCode, String)> {
        let held = self.held_fencing_epoch();
        let Err((code, message)) = check_follower_fencing(meta, held, epoch) else {
            return Ok(());
        };
        if !meta.lease_active && meta.fencing_epoch == held && epoch == held {
            let replica = format!(
                "replica {} of range {}/{}",
                self.node_id, self.range.topic, self.range.range_id
            );
            vtop_meta::transport::warn_rate_limited(
                &format!("replica-write-view-inactive:{replica}"),
                &inactive_view_refusal(&replica, meta, writer, what),
            );
            self.meta_fencing_epoch.count_refused_view_inactive(replica);
        }
        if let Some(line) = self.newer_than_the_configured(meta, epoch, what) {
            vtop_log::stderr_line!("{line}");
        }
        Err((code, message.to_owned()))
    }

    /// The line about a refused `what` at `epoch`, when it is one: this replica
    /// has its epoch from its config, and `epoch` is newer.
    fn newer_than_the_configured(
        &self,
        meta: &MetaLeaseState,
        epoch: u64,
        what: &str,
    ) -> Option<String> {
        if meta.reads_the_lease {
            return None;
        }
        let (topic, range_id) = (&self.range.topic, self.range.range_id);
        self.fixed_epoch.refused(
            &format!("replica {} of range {topic}/{range_id}", self.node_id),
            meta.fencing_epoch,
            epoch,
            what,
            std::time::Instant::now(),
        )
    }

    pub fn fence(
        &self,
        epoch: u64,
        leader_epoch_starts: &[crate::fencing_epochs::EpochStart],
    ) -> Result<FenceOutcome, (ErrorCode, String)> {
        self.fence_sent_by(None, epoch, leader_epoch_starts)
    }

    /// [`Self::fence`], from `sender`: the UUID in the verified certificate
    /// of the peer that sent it, or `None` where there is none (an in-process
    /// caller). A fence from a node other than the one metadata names as the
    /// lease holder at `epoch` is refused (R8): a fence truncates this
    /// replica against the caller's history, so it is the replica-plane verb
    /// a member without the lease could do most harm with.
    pub fn fence_sent_by(
        &self,
        sender: Option<Uuid>,
        epoch: u64,
        leader_epoch_starts: &[crate::fencing_epochs::EpochStart],
    ) -> Result<FenceOutcome, (ErrorCode, String)> {
        // The whole fence is one critical section with every append and every
        // high-water mark (#649 review, cubic 4532895325): both hold the meta
        // lock from their checks through their effect. Without it a mark
        // could land between this replica reading its own mark and keeping a
        // dispute from it, after the mark's settle had seen no dispute, and
        // leave the dispute below the mark, where no settle may truncate and
        // every later append is refused (the #616 wedge). Lock order is meta,
        // then state, then the dispute and the journal, as on the append
        // path; nothing below takes the meta lock again.
        let meta = self.meta_fencing_epoch.lock();
        let held = self.held_fencing_epoch();
        if epoch < held {
            return Err((
                ErrorCode::Fenced,
                format!("fence request at epoch {epoch} is below {HELD_EPOCH} {held}"),
            ));
        }
        let granted = meta.fencing_epoch;
        if epoch > granted {
            // It goes into the caller's log too, and there only this text says
            // that waiting does not help.
            let then = if meta.reads_the_lease {
                "Retry once it catches up — a replica must not fence itself on a caller's word \
                 alone"
            } else {
                "It has no `lease` block, so it keeps to the `fencing_epoch` of its config and \
                 observes no grant. If the caller has a `lease` block, this replica needs one too"
            };
            let line = self.newer_than_the_configured(&meta, epoch, "fence");
            // Printed with the view free again: a full stderr makes it wait.
            drop(meta);
            if let Some(line) = line {
                vtop_log::stderr_line!("{line}");
            }
            return Err((
                ErrorCode::Fenced,
                format!(
                    "this replica has not observed a grant for epoch {epoch}; its metadata view \
                     is at {granted}. {then}"
                ),
            ));
        }
        // Before the adoption below, which writes the journal (R8).
        self.check_lease_holder(&meta, epoch, sender, "fence")?;
        self.refuse_a_caller_without_the_records(sender, leader_epoch_starts, epoch)?;
        self.finish_owed_cut(&meta)?;
        // Records the start durably before the epoch becomes visible, exactly
        // as the append path does. A replica holding records with NO history
        // stays that way: `record_adoption` refuses to fabricate a first
        // entry over a non-empty log (#315), so the reconciliation below
        // sees an empty vector, compares as Unknown, and truncates nothing —
        // on this fence and every later one, and in the `epoch_starts` this
        // fence returns to the caller.
        self.adopt_fencing_epoch_locked(
            epoch,
            crate::fencing_epochs::ends_with(leader_epoch_starts, epoch),
        );
        self.unfenced.store(false, Ordering::SeqCst);
        // Refused, retryably, while the journal owes a write (#727): the
        // caller fences again, with its history, and by then the disk may
        // have room. Asked again after each step below that writes it. An
        // answer with no history would tell the caller to repair a replica
        // that needs none.
        self.history_answerable()?;

        // Reconcile WHILE STOPPED. This is the only moment it is sound: the
        // replica has just been fenced, so nothing can append between the
        // comparison and the truncation, and the numbers the caller acts on
        // describe the log it will actually follow.
        //
        // Doing it here rather than per-append is what closes the ack-on-
        // divergence hole (#261) at its cause. That hole exists because the
        // catch-up path asks "am I durable through this offset?" when the
        // question is "do I hold the SAME record there?" — a question a single
        // append cannot answer. After this, a diverged replica has already
        // discarded what the caller disagrees with, so the catch-up path is
        // never reached in a diverged state and never has to answer it.
        //
        // It discards only what the caller PROVES was never acknowledged
        // (#611). Reconciling runs before the vote is read, so a record
        // discarded here cannot refuse the caller, and a caller that merely
        // lacks an acknowledged record must be refused, not obeyed. A
        // disputed suffix that is kept is remembered, so the leader's first
        // append over it discards it then (see `KeptDispute`).
        let truncated_records = self.reconcile_with(leader_epoch_starts, epoch)?;
        self.history_answerable()?;

        // The caller's history is the lineage of this epoch's leader, should
        // it be established (#640): a leader writes under its epoch only from
        // the tail it sent. Taken now, while the log is stopped, so the
        // records it later catches this replica up on are filed under the
        // epochs that wrote them rather than under this fence's.
        // Under the meta lock this fence holds throughout (#660), the lock
        // `take_leader_lineage_locked` expects; taking it again here would
        // deadlock.
        self.take_leader_lineage_locked(epoch, leader_epoch_starts);
        self.history_answerable()?;

        // Offsets and history read together, under the state lock, so the pair
        // describes one instant of one log.
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let local_committed_offset = state.segment.committed_offset();
        let next_offset = state.segment.next_offset();
        drop(state);
        let outcome = FenceOutcome {
            fencing_epoch: self.held_fencing_epoch(),
            local_committed_offset,
            next_offset,
            epoch_starts: self.epoch_starts_now(),
            truncated_records,
        };
        drop(meta);
        Ok(outcome)
    }

    /// While this node leaves the range to a replica with the records it lacks
    /// itself, it does not vote for one that lacks them too. Its own log is as
    /// short, so its vote would be a majority for writing over them.
    fn refuse_a_caller_without_the_records(
        &self,
        caller: Option<Uuid>,
        history: &[crate::fencing_epochs::EpochStart],
        epoch: u64,
    ) -> Result<(), (ErrorCode, String)> {
        let give_way = &self.meta_fencing_epoch.give_way;
        if !give_way.may_wait() {
            return Ok(());
        }
        // One that does not say where its log ends cannot prove its history, and
        // is not promoted on any vote.
        let Some(tail) = caller_tail(history, epoch) else {
            return Ok(());
        };
        let refuses = give_way.refuses_a_vote(self.next_offset(), caller, tail);
        let Some((missing, left)) = refuses else {
            return Ok(());
        };
        Err((
            ErrorCode::Fenced,
            format!(
                "this replica gives no vote to a log that ends at offset {tail}: replica {} holds \
                 acknowledged records up to offset {} at least, which this replica lacks as well. \
                 A replica that holds them has to lead. This one votes as usual again once it has \
                 them, and in {} seconds at the latest",
                missing.held_by,
                missing.acknowledged,
                left.as_secs()
            ),
        ))
    }

    /// Discard anything written under a leadership `leader_epoch_starts` does
    /// not share, and report how many records that cost.
    ///
    /// Returns 0 without touching the log whenever the answer is not provable:
    ///
    /// * The caller's history is EMPTY — it cannot vouch for its own lineage.
    ///   Truncating here would delete data to satisfy a claim nobody made.
    /// * The two vectors share no common prefix at all (`divergence_point`
    ///   yields `None`). That is a lineage fault — two replicas of what should
    ///   be the same range with no provably identical history — and it is not
    ///   something truncation can repair. It needs an operator, not a deletion.
    /// * The divergence point is at or above this replica's tail: nothing it
    ///   holds is in dispute.
    /// * The caller does not prove that the disputed records were never
    ///   acknowledged (#611, [`crate::fencing_epochs::caller_supersedes_suffix`]).
    ///   The typical case is a divergence at the caller's own adoption of
    ///   `fencing_epoch` at its tail: the replica holds records the caller
    ///   never received, possibly acknowledged ones. They are kept, the
    ///   replica answers with its full offset, and the vote restriction
    ///   refuses the caller. The kept suffix is recorded as a
    ///   [`KeptDispute`] for the append path.
    ///
    /// A truncation that would cross the acknowledged high-water mark is an
    /// ERROR, not a silent no-op. Everything below that was acknowledged to a
    /// producer, so a caller asking for it is either wrong or reconciling
    /// against a log that is not this range's — and the fence must fail rather
    /// than let promotion proceed believing this replica agreed.
    fn reconcile_with(
        &self,
        leader_epoch_starts: &[crate::fencing_epochs::EpochStart],
        fencing_epoch: u64,
    ) -> Result<u64, (ErrorCode, String)> {
        // A NEWER fence judges this replica afresh (#616 review): a dispute
        // kept for an older epoch is retired here, and replaced below if this
        // fence keeps a suffix again. Left in place it capped this replica's
        // status and acks below records a newer caller agrees with. Retired
        // under the state lock, like every change to it.
        {
            let _state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut kept = self
                .kept_dispute
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if kept.is_some_and(|dispute| dispute.epoch < fencing_epoch) {
                // Durably too (#635): a restart must not restore a dispute a
                // newer fence retired. A failed clear fails the fence and
                // keeps the dispute, so memory and disk still agree.
                self.retire_kept_dispute_locked(&mut kept)
                    .map_err(|problem| {
                        (
                            ErrorCode::Storage,
                            format!(
                                "could not retire the dispute an older fence kept, which a \
                                 restart would otherwise restore (#635): {problem}"
                            ),
                        )
                    })?;
                self.drop_waiting_leader_lineage_before(fencing_epoch);
            }
        }
        if leader_epoch_starts.is_empty() {
            return Ok(0);
        }
        let verdict = {
            let guard = self
                .fencing_epoch_journal
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if self.fencing_epoch_history_broken.is_broken() {
                crate::fencing_epochs::Lineage::Unknown
            } else {
                guard
                    .as_ref()
                    .map_or(crate::fencing_epochs::Lineage::Unknown, |journal| {
                        journal.compare_lineage(leader_epoch_starts)
                    })
            }
        };
        let divergence = match verdict {
            // Agreed and Unknown discard nothing. One says there is nothing
            // to discard, the other says we cannot prove there is. They are
            // NOT the same fact to the candidate counting this replica's
            // answer, and it tells them apart from the history this fence
            // returns (#577, `promotion::fenced_lineage` in vtop-node): an
            // Unknown answer's offset counts records whatever wrote them, so
            // it is recorded but never counted toward the quorum.
            //
            // A replica that holds records but whose own history cannot be
            // compared is left exactly as it is here. A leader's session
            // refuses it instead (#649 review): it cannot tell which of its
            // records match, so it sends it nothing and takes no ack from it
            // until it is repaired. See `NetworkedReplicaSet`'s session fence.
            crate::fencing_epochs::Lineage::Agreed | crate::fencing_epochs::Lineage::Unknown => {
                return Ok(0)
            }
            crate::fencing_epochs::Lineage::DivergesAt(offset) => offset,
        };
        if divergence >= self.next_offset() {
            return Ok(0);
        }
        // A divergence verdict BELOW this replica's earliest offset points at
        // records retention reclaimed (#290): the epoch entries that produced
        // it describe history whose records neither party can compare any
        // more, and the truncation it would mandate is below the acknowledged
        // floor by construction — retention never reclaims above it. Failing
        // the fence over that would exclude a valid replica from every
        // promotion for a dispute about data it no longer holds. The honest
        // verdict is the journal-less one: unprovable, touch nothing. (The
        // journal is deliberately NOT compacted at retention: re-anchoring
        // surviving epochs at each replica's own retained base would give the
        // same epoch different start offsets on different replicas and
        // manufacture exactly the false divergence this guards against.)
        let base_offset = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.segment.base_offset()
        };
        if divergence < base_offset {
            // ...but "began below the base" is not "confined below the base"
            // (#408): DivergesAt marks everything at or above it suspect,
            // which includes every retained record. Whether the RETAINED
            // stretch is actually disputed is answerable — clamp both
            // histories to exactly the retained window [base, tail) and
            // compare those (review: bounded on BOTH sides, so the fencing
            // epoch's own tail adoption and a peer's idle-epoch future
            // cannot manufacture disagreements about records nobody holds,
            // and the comparison is exact equality with no asymmetric
            // prefix tolerance to excuse a real one). Equal clamps confine
            // the disagreement to records neither party holds any more:
            // unprovable, touch nothing, exactly the #290 reasoning above.
            // Unequal clamps mean retained records are attributed to
            // DIFFERENT leaderships, and admitting that silently would hand
            // back the split-brain read this vector exists to prevent — the
            // fence fails loudly and the replica needs repair. An empty
            // clamp on either side is "cannot vouch": unknown, touch
            // nothing, as everywhere else. An empty WINDOW is nothing to
            // dispute at all.
            let tail = self.next_offset();
            if tail <= base_offset {
                return Ok(0);
            }
            let confined = {
                let guard = self
                    .fencing_epoch_journal
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                guard.as_ref().is_none_or(|journal| {
                    let mine =
                        crate::fencing_epochs::clamp_lineage(journal.entries(), base_offset, tail);
                    let theirs = crate::fencing_epochs::clamp_lineage(
                        leader_epoch_starts,
                        base_offset,
                        tail,
                    );
                    mine.is_empty() || theirs.is_empty() || mine == theirs
                })
            };
            if confined {
                return Ok(0);
            }
            return Err((
                ErrorCode::WrongLineage,
                format!(
                    "the caller's history and this replica's disagree about who wrote records \
                     this replica still retains (base offset {base_offset}); the dispute is not \
                     confined to reclaimed records, so nothing can be silently admitted — this \
                     replica needs repair"
                ),
            ));
        }
        // A divergence point says where two histories stop agreeing, not
        // which side holds the acknowledged records (#611). Discard only when
        // the caller holds a record at the divergence point under an epoch
        // newer than every record disputed here. Otherwise keep them and
        // answer with the full offset, which refuses a caller behind it.
        let supersedes = {
            // Read before the journal lock, never under it: other paths take
            // the state lock first.
            let tail = self.next_offset();
            let guard = self
                .fencing_epoch_journal
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.as_ref().is_some_and(|journal| {
                crate::fencing_epochs::caller_supersedes_suffix(
                    journal.entries(),
                    leader_epoch_starts,
                    divergence,
                    tail,
                    fencing_epoch,
                )
            })
        };
        // NEVER a dispute below this replica's own high-water mark (#616
        // regression, found by the promotion crash sweep in the #640 shape).
        // Everything below the mark is committed, and a committed record is
        // never in dispute. A dispute kept from below the mark could never be
        // settled, because the truncation guard refuses it, so the replica
        // refused every append from then on. A divergence below the mark (a
        // caught-up stretch filed under a different epoch, #640) says nothing
        // about the committed records. Then only the records past both the
        // mark and the caller's own tail are kept in dispute, and if that
        // reaches this replica's tail, nothing is.
        //
        // Not a refusal, as before #616: a refused fence still adopts the
        // epoch and leaves the suffix past the caller's tail unreconciled.
        // The sweep showed that replica then acking the new leader's record
        // over an unacknowledged one it held (#261). Kept, the suffix is
        // discarded by the new leader's first append or mark over it, which
        // the guard can always do, because it starts at or above the mark. The candidate
        // still judges this answer itself: a divergence below both tails is
        // Unknown and never counted.
        if !supersedes {
            // Installed under the state lock (#616 review): a status snapshot
            // sees the log and the dispute together. Durable before this
            // fence returns (#635): the reply announces the kept suffix, and
            // a restart must not forget what it announced.
            let state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            // Below the mark, the divergence is no evidence about records
            // (#640 files identical bytes under different epochs). Keep in
            // dispute only what the caller provably LACKS, the records past
            // its own tail (#616 review, codex P2). The caller, once
            // established, starts appending at that tail, with its marker,
            // and can re-send nothing below it. A settle that discarded
            // records below the caller's tail stranded this replica with a
            // gap no leader fills. Without a tail in the caller's history,
            // nothing is kept, which is the answer before #616.
            let mark = self.cluster_committed.get();
            #[cfg(test)]
            Self::run_test_hook(&self.before_dispute_install);
            let (from, bounded_by) = if divergence >= mark {
                (divergence, 0)
            } else {
                caller_tail(leader_epoch_starts, fencing_epoch)
                    .map_or((u64::MAX, 0), |tail| (tail.max(mark), tail))
            };
            if from < state.segment.next_offset() {
                let mut kept = self
                    .kept_dispute
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                self.install_kept_dispute_locked(
                    &mut kept,
                    KeptDispute {
                        epoch: fencing_epoch,
                        from,
                        suffix_epoch: 0,
                        caller_tail: bounded_by,
                    },
                )
                .map_err(|problem| {
                    (
                        ErrorCode::Storage,
                        format!(
                            "could not record the suffix this fence keeps in dispute from \
                             {from}; a reply announcing it would not survive a restart \
                             (#635): {problem}"
                        ),
                    )
                })?;
            }
            return Ok(0);
        }
        match self.truncate_to(divergence) {
            Ok(outcome) => {
                // Said here, by the replica that did it: a later step of this
                // fence can still be refused, and the caller never hears the
                // count then (#727 review).
                if outcome.records_removed > 0 {
                    vtop_log::stderr_line!(
                        "replica {}: discarded {} record(s) from offset {divergence} at the \
                         epoch {fencing_epoch} fence. A newer leader wrote other records there, \
                         and these were never acknowledged. Nothing to do (#611)",
                        self.node_id,
                        outcome.records_removed
                    );
                }
                Ok(outcome.records_removed)
            }
            Err(BrokerError::TruncationBelowAcknowledged {
                requested,
                high_watermark,
            }) => Err((
                ErrorCode::InvalidRequest,
                format!(
                    "reconciling with the caller would discard acknowledged records: it puts \
                     divergence at {requested}, below this replica's high-water mark \
                     {high_watermark}"
                ),
            )),
            Err(problem) => Err((ErrorCode::Storage, problem.to_string())),
        }
    }

    pub fn set_online(&self, online: bool) {
        self.online.store(online, Ordering::SeqCst);
    }

    pub fn is_online(&self) -> bool {
        self.online.load(Ordering::SeqCst)
    }

    /// Delay promoting appended bytes to local durability until
    /// [`Self::flush_held_fsync`]. Orthogonal to [`Self::set_online`] and to
    /// network delivery faults on [`FaultInjectingReplicaSet`].
    pub fn set_hold_fsync(&self, hold: bool) {
        self.hold_fsync.store(hold, Ordering::SeqCst);
    }

    pub fn hold_fsync(&self) -> bool {
        self.hold_fsync.load(Ordering::SeqCst)
    }

    /// Commit any bytes held by [`Self::set_hold_fsync`].
    pub fn flush_held_fsync(&self) -> Result<u64, (ErrorCode, String)> {
        let committed = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let committed = state.segment.commit().map_err(|problem| {
                (
                    ErrorCode::Storage,
                    format!("follower {} flush_held_fsync: {problem}", self.node_id),
                )
            })?;
            // The flush is the moment held appends become durable, and it may
            // have rolled the tail — reclaim here too, or a follower flushed
            // after a hold keeps its now-durable sealed prefix until the next
            // append happens to arrive (#290).
            self.run_retention(&mut state.segment);
            committed
        };
        // A durability barrier like any committed append, so the floor rides
        // it too (#240) — an HWM observed during the hold would otherwise
        // wait for the next append or quiesce to become durable.
        self.persist_committed_floor();
        Ok(committed)
    }

    /// Replace on-disk state after a simulated crash/reboot recovery.
    ///
    /// Returns the previous handles so the caller can drop them before
    /// recovering the same paths. The follower Arc stays in the replica set.
    pub fn swap_storage(
        &self,
        segment: impl Into<SegmentSet>,
        mut producer_epochs: ProducerEpochJournal,
    ) -> BrokerResult<(SegmentSet, ProducerEpochJournal)> {
        let segment: SegmentSet = segment.into();
        let (seg_topic, seg_topic_epoch, seg_range_id, seg_generation) =
            if let Some(desc) = segment.active().descriptor_v2() {
                (
                    desc.topic.as_str(),
                    desc.topic_epoch,
                    desc.lineage.range_id,
                    desc.lineage.generation,
                )
            } else {
                let desc = segment.active().descriptor();
                (
                    desc.topic.as_str(),
                    desc.topic_epoch,
                    desc.lineage.range_id,
                    desc.lineage.generation,
                )
            };
        if seg_topic != self.range.topic
            || seg_topic_epoch != self.range.topic_epoch
            || seg_range_id != self.range.range_id
            || seg_generation != self.range.range_generation
        {
            return Err(BrokerError::InvalidConfig(format!(
                "recovered follower segment identity does not match range {}",
                self.range.topic
            )));
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        producer_epochs.beside_a_log_in(self.segment_format);
        let old_segment = std::mem::replace(&mut state.segment, segment);
        let old_epochs = std::mem::replace(&mut state.producer_epochs, producer_epochs);
        state.followed.clear();
        self.owed_cut.store(NO_CUT_OWED, Ordering::SeqCst);
        Ok((old_segment, old_epochs))
    }

    pub fn local_committed_offset(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .segment
            .committed_offset()
    }

    /// Where this follower's sealed prefix ends (#306): the next offset of
    /// its last sealed segment, `None` with nothing sealed. For the
    /// transition record a promotion from this replica reports (#240).
    pub fn sealed_prefix_end(&self) -> Option<u64> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .segment
            .sealed()
            .last()
            .map(|reader| reader.next_offset())
    }

    pub fn next_offset(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .segment
            .next_offset()
    }

    pub fn range(&self) -> &RangeIdentity {
        &self.range
    }

    /// Non-blocking `(local_committed_offset, next_offset)`, for observation
    /// only (#224).
    ///
    /// `None` while the replica append path holds the state lock. See
    /// [`crate::LocalBroker::try_local_offsets`] for why a metrics read must
    /// never block behind an fsync.
    pub fn try_local_offsets(&self) -> Option<(u64, u64)> {
        let state = match self.state.try_lock() {
            Ok(state) => state,
            Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return None,
        };
        Some((
            state.segment.committed_offset(),
            state.segment.next_offset(),
        ))
    }

    /// The first offset this replica still holds, without blocking: `None`
    /// while the state lock is held (see [`Self::try_local_offsets`]). A
    /// consumer whose position is below it is told `OffsetOutOfRange`; it is
    /// what retention moves (#571).
    pub fn try_log_start_offset(&self) -> Option<u64> {
        let state = match self.state.try_lock() {
            Ok(state) => state,
            Err(std::sync::TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return None,
        };
        Some(state.segment.base_offset())
    }

    /// Fetch capped at `min(local_committed, cluster_committed)`.
    pub fn fetch(
        &self,
        start_offset: u64,
        max_bytes: usize,
        max_records: usize,
    ) -> BrokerResult<FetchBatch> {
        let meta = self.meta_fencing_epoch.lock();
        check_follower_lease(&meta, self.held_fencing_epoch())?;
        let hwm = self.cluster_committed.get();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut fetched = state
            .segment
            .fetch_through(start_offset, max_bytes, max_records, hwm);
        if let Ok(batch) = &fetched {
            // The byte budget excluded even the first committed record —
            // the leader's wire path refetches exactly that record so the
            // consumer always makes progress, and the two fetch surfaces
            // must agree on when a cursor can move. Like the leader's
            // guard, this reads the RAW batch before the visibility filter
            // below: an all-marker batch arrives with an ADVANCED
            // next_offset, so it cannot re-trigger the refetch.
            if batch.records.is_empty()
                && batch.next_offset == start_offset
                && batch.next_offset < batch.high_watermark
            {
                fetched = state
                    .segment
                    .fetch_through(start_offset, usize::MAX, 1, hwm);
            }
        }
        fetched
            .map(|mut batch| {
                // The same visibility rule as the leader's wire mapping —
                // one predicate for both fetch surfaces (#240): the fault
                // harness compares the two views record-for-record across
                // failovers, and a marker visible on one side only would
                // read as divergence. The batch's next_offset still steps
                // over what the filter removed.
                batch
                    .records
                    .retain(|record| crate::consumer_visible(&record.record));
                batch
            })
            .map_err(|source| BrokerError::InvalidConfig(source.to_string()))
    }

    pub fn apply_append(
        &self,
        request: &ReplicaAppendRequest,
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        self.apply_append_sent_by(None, request)
    }

    /// [`Self::apply_append`], from `sender`: the UUID in the verified
    /// certificate of the peer that sent it, or `None` where there is none (a
    /// plaintext plane, an in-process leader), in which case the request's
    /// own `leader_node_id` stands for it. Refused unless that node is the
    /// one metadata names as the lease holder at the request's epoch, where
    /// this replica has observed one (R8).
    pub fn apply_append_sent_by(
        &self,
        sender: Option<Uuid>,
        request: &ReplicaAppendRequest,
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        let applied = self.apply_append_unmarked(sender, request);
        if applied.is_ok() {
            self.show_last_mark();
        }
        applied
    }

    /// Compare the records of `requests` with what this replica holds at the
    /// same offsets, and append nothing. Where the first one differs, this log
    /// is cut, as an append over it would do ([`Self::discard_conflicting_tail`]).
    /// Returns where the two logs first differ, or where the records end.
    ///
    /// An append cannot stand in for this. It looks a record up by its producer
    /// and sequence, wherever it is, because a leader may repeat an old one. And
    /// a leader of a v1 range may not know the producers of its own records:
    /// here they come as its log stores them.
    pub fn compare_sent_by(
        &self,
        sender: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        if !self.is_online() {
            return Err((
                ErrorCode::Overloaded,
                format!("follower {} is offline", self.node_id),
            ));
        }
        let meta = self.meta_fencing_epoch.lock();
        for request in requests {
            if request.range != self.range {
                return Err((
                    ErrorCode::WrongRange,
                    "replica comparison range identity does not match this follower".to_owned(),
                ));
            }
            let writer = Some(sender.unwrap_or(request.leader_node_id));
            self.check_write_fencing(&meta, request.fencing_epoch, writer, "replica comparison")?;
            self.check_lease_holder(&meta, request.fencing_epoch, writer, "replica comparison")?;
        }
        self.finish_owed_cut(&meta)?;
        self.history_ready()?;
        let mut same_through = 0;
        let mut differs_at = None;
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for request in requests {
                let base = request.expected_base_offset;
                differs_at = first_difference(&mut state.segment, request)?;
                same_through = differs_at.unwrap_or(base + request.records.len() as u64);
                if differs_at.is_some() {
                    break;
                }
            }
        }
        if let Some(offset) = differs_at {
            self.cut_what_the_leader_lacks(offset)?;
        }
        Ok(ReplicaAppendResponse {
            local_committed_offset: same_through,
        })
    }

    /// Show the last mark a leader sent over records appended since it
    /// arrived (#787). The leader could re-send that same mark at any moment
    /// and this replica would apply it the same way: it goes through
    /// [`Self::observe_hwm`] in full, so the fencing check refuses it once the
    /// epoch has moved on, a kept dispute is settled first, and nothing is
    /// shown above local durability.
    fn show_last_mark(&self) {
        let Some(update) = self
            .last_mark
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
        else {
            return;
        };
        let shown = self.cluster_committed.get();
        if update.committed_high_watermark > shown && self.local_committed_offset() > shown {
            let _ = self.observe_hwm(&update);
        }
    }

    fn apply_append_unmarked(
        &self,
        sender: Option<Uuid>,
        request: &ReplicaAppendRequest,
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        if !self.is_online() {
            return Err((
                ErrorCode::Overloaded,
                format!("follower {} is offline", self.node_id),
            ));
        }
        if request.range != self.range {
            return Err((
                ErrorCode::WrongRange,
                "replica append range identity does not match this follower".to_owned(),
            ));
        }
        let meta = self.meta_fencing_epoch.lock();
        let writer = Some(sender.unwrap_or(request.leader_node_id));
        self.check_write_fencing(&meta, request.fencing_epoch, writer, "replica append")?;
        self.check_lease_holder(&meta, request.fencing_epoch, writer, "replica append")?;
        self.finish_owed_cut(&meta)?;
        // Nothing lands that the epoch history cannot describe (#727).
        self.history_ready()?;
        // Before the duplicate check below can ack a record this replica
        // does not hold (#611, #261). The batch end is validated FIRST: a
        // malformed request must be refused before it can discard anything
        // (#616 review).
        let batch_end = request
            .expected_base_offset
            .checked_add(request.records.len() as u64)
            .ok_or((
                ErrorCode::InvalidRequest,
                "replica append batch end overflows u64".to_owned(),
            ))?;
        self.settle_kept_dispute(request.fencing_epoch, batch_end)?;
        self.discard_conflicting_tail(std::slice::from_ref(request))?;
        // Asked again: either may have cut the log and its history.
        self.ready_to_append()?;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let tip = state.segment.next_offset();
        if tip > request.expected_base_offset {
            // Idempotent retry / catch-up: this follower already applied through
            // the batch. Ack when local durability covers the batch end
            // (validated above, before the kept-dispute guard).
            // NOTE (#240): durability through the batch end is not the same
            // question as holding the SAME records, and this path cannot yet
            // tell them apart — see #261. An earlier attempt compared the epoch that wrote
            // the record against the request's fencing epoch and was wrong: a
            // newly promoted leader inherits its predecessor's prefix and
            // legitimately retransmits it under its own, newer epoch, so the
            // two differ constantly during ordinary catch-up. Live chaos
            // scenario 09 caught it — every post-failover produce lost its
            // quorum. The real comparison needs the epoch each record was
            // ORIGINALLY written under, which the request does not carry.
            if state.segment.committed_offset() >= batch_end {
                return Ok(ReplicaAppendResponse {
                    local_committed_offset: self.ack_through(state.segment.committed_offset()),
                });
            }
            return Err((
                ErrorCode::InvalidRequest,
                format!(
                    "follower next_offset {tip} is ahead of expected_base_offset {} but not durable through {batch_end}",
                    request.expected_base_offset
                ),
            ));
        }
        if tip != request.expected_base_offset {
            return Err((
                ErrorCode::InvalidRequest,
                format!(
                    "follower next_offset {tip} does not match expected_base_offset {}",
                    request.expected_base_offset
                ),
            ));
        }
        follow_producer_epoch(&mut state, self.segment_format, request)?;
        // A v1 frame stores the producer identity MERGED with the epoch, so
        // a promotion marker written here would lose the reserved identity
        // that keeps it invisible — and would surface as a phantom record if
        // this follower ever serves a fetch or is promoted. Refusing keeps a
        // mixed-format set honest: the marker stays unacked here and the
        // leader's quorum count says so, instead of a hidden visibility leak
        // saying nothing (#240).
        if self.segment_format == SegmentFormat::V1
            && request.producer_id == PROMOTION_MARKER_PRODUCER
        {
            return Err((
                ErrorCode::InvalidRequest,
                "a v1-format follower cannot store the promotion marker under its \
                 recognizable identity, so it refuses the marker rather than hide the loss"
                    .to_owned(),
            ));
        }
        let (stored_id, stored_epoch) = match self.segment_format {
            SegmentFormat::V1 => (
                storage_producer_id(request.producer_id, request.producer_epoch),
                0,
            ),
            SegmentFormat::V2 => (request.producer_id, request.producer_epoch),
        };
        let records = match records_from_wire(
            &request.records,
            stored_id,
            stored_epoch,
            request.first_sequence,
        ) {
            Ok(records) => records,
            Err(message) => return Err((ErrorCode::InvalidRequest, message.to_owned())),
        };
        let durability = if self.hold_fsync.load(Ordering::SeqCst) {
            Durability::Buffered
        } else {
            Durability::Fsync
        };
        // Rolls at the follower's own bound, mirroring the leader: the leader
        // replicates offsets, not files, so where each replica's boundaries
        // fall is local to that replica. EXCEPT under an fsync hold — a roll
        // seals the tail, and sealing makes bytes durable, which would
        // silently commit records the fault injection promised were still at
        // risk. Under a hold the bound refuses instead, the pre-roll
        // behaviour, so the harness's crash-loss guarantee stays exact.
        let appended = if self.hold_fsync() {
            state.segment.append_group_tail_only(&records, durability)
        } else {
            state.segment.append_group_minting(&records, durability)
        };
        self.log_health.note_append(&self.replica_name(), &appended);
        match appended {
            Ok(_) => {
                // Without this only the leader's retries try a refused producer
                // epoch again soon, and a new leader may not send that
                // producer's record. An atomic load while nothing is refused.
                if self.log_failing().producer_epoch {
                    state.producer_epochs.retry_refused();
                }
                // Not under an fsync hold: the branch above already refused
                // to roll there, and retention deletes files, which is even
                // less compatible with "held bytes die with a crash". The
                // floor persist rides the same condition — this append was a
                // durability barrier, held bytes were not — but runs after
                // the state lock drops: it reads only the shared cell and
                // its own file, and holding the follower's lock across a
                // sidecar fsync would serialize every other lock user.
                let barrier = !self.hold_fsync();
                if barrier {
                    self.run_retention(&mut state.segment);
                }
                let response = ReplicaAppendResponse {
                    local_committed_offset: self.ack_through(state.segment.committed_offset()),
                };
                let tail = state.segment.next_offset();
                drop(state);
                self.follow_leader_lineage_after_append(request.fencing_epoch, tail);
                if barrier {
                    self.persist_committed_floor();
                }
                Ok(response)
            }
            Err(problem) => Err((
                match problem {
                    vtop_log::LogError::FirstSequence { .. }
                    | vtop_log::LogError::SequenceGap { .. }
                    | vtop_log::LogError::SequenceConflict { .. }
                    | vtop_log::LogError::SequenceBelowWindow { .. } => ErrorCode::SequenceConflict,
                    vtop_log::LogError::ProducerFenced { .. } => ErrorCode::Fenced,
                    _ => ErrorCode::Storage,
                },
                problem.to_string(),
            )),
        }
    }

    /// Apply an ordered commit group with one local durability barrier.
    ///
    /// Members are appended with [`Durability::Buffered`] and then committed
    /// once so concurrent producer sessions share the follower fsync.
    pub fn apply_append_batch(
        &self,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        self.apply_append_batch_sent_by(None, requests)
    }

    /// [`Self::apply_append_batch`], from `sender`, judged as
    /// [`Self::apply_append_sent_by`] judges one append (R8).
    pub fn apply_append_batch_sent_by(
        &self,
        sender: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        let applied = self.apply_append_batch_unmarked(sender, requests);
        if applied.is_ok() {
            self.show_last_mark();
        }
        applied
    }

    fn apply_append_batch_unmarked(
        &self,
        sender: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        if requests.is_empty() {
            return Ok(ReplicaAppendResponse {
                local_committed_offset: self.replication_status().0,
            });
        }
        if requests.len() == 1 {
            return self.apply_append_unmarked(sender, &requests[0]);
        }
        if !self.is_online() {
            return Err((
                ErrorCode::Overloaded,
                format!("follower {} is offline", self.node_id),
            ));
        }
        let meta = self.meta_fencing_epoch.lock();
        // Every member from the lease holder (R8), before anything below can
        // write the journal, discard or append: a group from another node is
        // refused whole. One the loop below refuses for its range or its
        // epoch is left to it, as on the single-request path.
        for request in requests {
            if request.range == self.range
                && check_follower_fencing(&meta, self.held_fencing_epoch(), request.fencing_epoch)
                    .is_ok()
            {
                self.check_lease_holder(
                    &meta,
                    request.fencing_epoch,
                    Some(sender.unwrap_or(request.leader_node_id)),
                    "replica append",
                )?;
            }
        }
        self.finish_owed_cut(&meta)?;
        // The same guard as the single-request path (#611), once for the
        // whole group and before the state lock `truncate_to` needs. Only
        // for this range under an epoch the fencing check admits: a group
        // the loop below refuses must not discard anything.
        let first = &requests[0];
        if requests.iter().all(|request| {
            request.range == self.range && request.fencing_epoch == first.fencing_epoch
        }) && check_follower_fencing(&meta, self.held_fencing_epoch(), first.fencing_epoch)
            .is_ok()
        {
            // Every member's end validated before anything is discarded
            // (#616 review): a malformed group is refused, not half-acted on.
            let mut group_end = first.expected_base_offset;
            for request in requests {
                let end = request
                    .expected_base_offset
                    .checked_add(request.records.len() as u64)
                    .ok_or((
                        ErrorCode::InvalidRequest,
                        "replica append batch end overflows u64".to_owned(),
                    ))?;
                group_end = group_end.max(end);
            }
            self.history_ready()?;
            self.settle_kept_dispute(first.fencing_epoch, group_end)?;
            self.discard_conflicting_tail(requests)?;
        }
        // As on the single-request path (#727), and also for a group whose
        // later member is refused below: the members before it land. A group
        // whose FIRST member is refused lands nothing, and hears why.
        if first.range == self.range
            && check_follower_fencing(&meta, self.held_fencing_epoch(), first.fencing_epoch).is_ok()
        {
            self.ready_to_append()?;
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let tip_before = state.segment.next_offset();
        let applied = (|| {
            for request in requests {
                if request.range != self.range {
                    return Err((
                        ErrorCode::WrongRange,
                        "replica append range identity does not match this follower".to_owned(),
                    ));
                }
                self.check_write_fencing(
                    &meta,
                    request.fencing_epoch,
                    Some(sender.unwrap_or(request.leader_node_id)),
                    "replica append",
                )?;
                let tip = state.segment.next_offset();
                if tip > request.expected_base_offset {
                    let batch_end = request
                        .expected_base_offset
                        .checked_add(request.records.len() as u64)
                        .ok_or((
                            ErrorCode::InvalidRequest,
                            "replica append batch end overflows u64".to_owned(),
                        ))?;
                    if state.segment.committed_offset() >= batch_end {
                        continue;
                    }
                    return Err((
                        ErrorCode::InvalidRequest,
                        format!(
                            "follower next_offset {tip} is ahead of expected_base_offset {} but not durable through {batch_end}",
                            request.expected_base_offset
                        ),
                    ));
                }
                if tip != request.expected_base_offset {
                    return Err((
                        ErrorCode::InvalidRequest,
                        format!(
                            "follower next_offset {tip} does not match expected_base_offset {}",
                            request.expected_base_offset
                        ),
                    ));
                }
                follow_producer_epoch(&mut state, self.segment_format, request)?;
                // Same refusal as the single-request path: a v1 frame cannot
                // store the marker's reserved identity, and hiding that loss
                // would be worse than failing the ack (#240).
                if self.segment_format == SegmentFormat::V1
                    && request.producer_id == PROMOTION_MARKER_PRODUCER
                {
                    return Err((
                        ErrorCode::InvalidRequest,
                        "a v1-format follower cannot store the promotion marker under its \
                         recognizable identity, so it refuses the marker rather than hide the loss"
                            .to_owned(),
                    ));
                }
                let (stored_id, stored_epoch) = match self.segment_format {
                    SegmentFormat::V1 => (
                        storage_producer_id(request.producer_id, request.producer_epoch),
                        0,
                    ),
                    SegmentFormat::V2 => (request.producer_id, request.producer_epoch),
                };
                let records = match records_from_wire(
                    &request.records,
                    stored_id,
                    stored_epoch,
                    request.first_sequence,
                ) {
                    Ok(records) => records,
                    Err(message) => return Err((ErrorCode::InvalidRequest, message.to_owned())),
                };
                // A roll mid-batch commits the sealed tail early, which
                // strengthens the shared durability barrier for a HEALTHY
                // follower: nothing is acknowledged before the final commit
                // below. Under an fsync hold that same early commit would break
                // the injection's promise that held bytes die with a crash, so
                // the bound refuses instead of rolling there.
                let appended = if self.hold_fsync() {
                    state
                        .segment
                        .append_group_tail_only(&records, Durability::Buffered)
                } else {
                    state
                        .segment
                        .append_group_minting(&records, Durability::Buffered)
                };
                if let Err(problem) = appended {
                    self.log_health
                        .append_failed(&self.replica_name(), &problem);
                    return Err((
                        match problem {
                            vtop_log::LogError::FirstSequence { .. }
                            | vtop_log::LogError::SequenceGap { .. }
                            | vtop_log::LogError::SequenceConflict { .. }
                            | vtop_log::LogError::SequenceBelowWindow { .. } => {
                                ErrorCode::SequenceConflict
                            }
                            vtop_log::LogError::ProducerFenced { .. } => ErrorCode::Fenced,
                            _ => ErrorCode::Storage,
                        },
                        problem.to_string(),
                    ));
                }
            }
            Ok(())
        })();
        if let Err(refusal) = applied {
            // The members before the refused one were appended, buffered,
            // and passed every check a member gets. Left uncommitted they
            // stranded this replica (#881 soak): its tail ran past its
            // durable offset, and every later append at that offset was
            // refused as "ahead but not durable". Committed, the replica is
            // consistent again and reports where it really is; the leader
            // resumes from there.
            if !self.hold_fsync() && state.segment.next_offset() > tip_before {
                match state.segment.commit() {
                    Ok(_committed) => {
                        let tail = state.segment.next_offset();
                        drop(state);
                        self.follow_leader_lineage_after_append(requests[0].fencing_epoch, tail);
                    }
                    Err(problem) => {
                        self.log_health
                            .append_failed(&self.replica_name(), &problem);
                        self.give_up_uncommitted(&meta, state);
                    }
                }
            }
            return Err(refusal);
        }
        // Every member was checked against the held epoch above, so the
        // group is one leader's, and so is the lineage it is filed under
        // (#640).
        let epoch = requests[0].fencing_epoch;
        if self.hold_fsync.load(Ordering::SeqCst) {
            let response = ReplicaAppendResponse {
                local_committed_offset: self.ack_through(state.segment.committed_offset()),
            };
            let tail = state.segment.next_offset();
            drop(state);
            self.follow_leader_lineage_after_append(epoch, tail);
            return Ok(response);
        }
        match state.segment.commit() {
            Ok(local_committed_offset) => {
                let local_committed_offset = self.ack_through(local_committed_offset);
                let tail = state.segment.next_offset();
                // One pass per batch, after the commit, and never under an
                // fsync hold — the hold path returned above (#290). The floor
                // persist rides the same barrier (#240) but AFTER the state
                // lock drops: it reads only the shared cell and its own file,
                // and holding the follower's lock across a sidecar fsync
                // would serialize every other lock user behind it.
                self.run_retention(&mut state.segment);
                if tail > tip_before {
                    self.log_health.append_done(&self.replica_name());
                }
                if self.log_failing().producer_epoch {
                    state.producer_epochs.retry_refused();
                }
                drop(state);
                self.follow_leader_lineage_after_append(epoch, tail);
                self.persist_committed_floor();
                Ok(ReplicaAppendResponse {
                    local_committed_offset,
                })
            }
            Err(problem) => {
                self.log_health
                    .append_failed(&self.replica_name(), &problem);
                self.give_up_uncommitted(&meta, state);
                Err((ErrorCode::Storage, problem.to_string()))
            }
        }
    }

    pub fn observe_hwm(&self, update: &CommittedHwmUpdate) -> Result<(), (ErrorCode, String)> {
        self.observe_hwm_sent_by(None, update)
    }

    /// [`Self::observe_hwm`], from `sender` (see [`Self::fence_sent_by`]): a
    /// mark from a node other than the lease holder at its epoch is refused
    /// (R8). `None` judges the epoch only: a mark carries no leader id.
    pub fn observe_hwm_sent_by(
        &self,
        sender: Option<Uuid>,
        update: &CommittedHwmUpdate,
    ) -> Result<(), (ErrorCode, String)> {
        if update.range != self.range {
            return Err((
                ErrorCode::WrongRange,
                "committed HWM update range identity does not match this follower".to_owned(),
            ));
        }
        let meta = self.meta_fencing_epoch.lock();
        self.check_write_fencing(&meta, update.fencing_epoch, sender, "high-water mark")?;
        self.check_lease_holder(&meta, update.fencing_epoch, sender, "high-water mark")?;
        self.finish_owed_cut(&meta)?;
        // A mark past a kept dispute's start discards the suffix first
        // (#611, #616 review). Applied over it, the mark would expose the
        // kept records as committed and put them below a mark no truncation
        // may cross, wedging the replica.
        self.settle_kept_dispute(update.fencing_epoch, update.committed_high_watermark)?;
        // Kept for the appends that follow (#787): the newest epoch's
        // newest mark.
        {
            let mut last = self
                .last_mark
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let newer = last.as_ref().is_none_or(|kept| {
                (update.fencing_epoch, update.committed_high_watermark)
                    > (kept.fencing_epoch, kept.committed_high_watermark)
            });
            if newer {
                *last = Some(update.clone());
            }
        }
        #[cfg(test)]
        Self::run_test_hook(&self.after_mark_settle);
        // Never advertise above local durability.
        let local = self.local_committed_offset();
        let visible = update.committed_high_watermark.min(local);
        self.cluster_committed.advance_to(visible);
        self.arm_committed_floor();
        // The floor this update just advanced can make sealed segments
        // eligible, and on a range that then goes idle no later append
        // would ever reclaim them — the follower half of the leader's
        // post-publish pass (#408 review). NOT under an fsync hold, for
        // the same reason the apply barrier refuses there: deleting files
        // breaks the injection's promise that held bytes die with a crash.
        // (The floor-persist doctrine is untouched: nothing here fsyncs
        // the sidecar; retention is its own bounded I/O with its own
        // failure reporting.)
        if !self.hold_fsync() {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.run_retention(&mut state.segment);
        }
        Ok(())
    }
}

/// Deterministic RF=N in-process replica set (leader is external).
pub struct InProcessReplicaSet {
    followers: Vec<Arc<InProcessFollower>>,
}

impl InProcessReplicaSet {
    pub fn new(followers: Vec<Arc<InProcessFollower>>) -> Self {
        Self { followers }
    }

    pub fn followers(&self) -> &[Arc<InProcessFollower>] {
        &self.followers
    }
}

impl ReplicaSet for InProcessReplicaSet {
    fn replication_factor(&self) -> usize {
        1 + self.followers.len()
    }

    fn replicate_append_batch(
        &self,
        requests: &[ReplicaAppendRequest],
        leader_committed_offset: u64,
    ) -> ReplicaQuorumResult {
        let mut follower_acks = 0;
        for follower in &self.followers {
            let applied = if requests.len() <= 1 {
                requests
                    .first()
                    .map(|request| follower.apply_append(request))
                    .unwrap_or_else(|| {
                        Ok(ReplicaAppendResponse {
                            local_committed_offset: follower.local_committed_offset(),
                        })
                    })
            } else {
                follower.apply_append_batch(requests)
            };
            if let Ok(response) = applied {
                if response.local_committed_offset >= leader_committed_offset {
                    follower_acks += 1;
                }
            }
        }
        ReplicaQuorumResult {
            follower_acks,
            replication_factor: self.replication_factor(),
        }
    }

    fn propagate_committed_hwm(&self, update: &CommittedHwmUpdate) {
        for follower in &self.followers {
            let _ = follower.observe_hwm(update);
        }
    }
}

/// Where a fencing caller's log ends, when its history says so: the start of
/// its entry for `fencing_epoch`, the adoption it records at its own tail
/// before it fences anyone (#611). `None` when the history carries no such
/// entry.
///
/// Found wherever it sits, not only in last place (#649 review): a leader's
/// session fence (#641) reads its epoch before its history, so an epoch it
/// adopted in between can follow the entry. Read from the raw vector, not
/// the canonical one, which would fold the entry into a newer epoch adopted
/// idle at the same offset. An epoch starts once on any one replica, so
/// there is at most one such entry.
fn caller_tail(caller: &[crate::fencing_epochs::EpochStart], fencing_epoch: u64) -> Option<u64> {
    caller
        .iter()
        .rev()
        .find(|entry| entry.epoch == fencing_epoch)
        .map(|entry| entry.start_offset)
}

fn check_follower_lease(meta: &MetaLeaseState, held_fencing_epoch: u64) -> Result<(), BrokerError> {
    if !meta.lease_active || meta.fencing_epoch != held_fencing_epoch {
        return Err(BrokerError::InvalidConfig(INACTIVE_VIEW.to_owned()));
    }
    Ok(())
}

fn check_follower_fencing(
    meta: &MetaLeaseState,
    held_fencing_epoch: u64,
    request_epoch: u64,
) -> Result<(), (ErrorCode, &'static str)> {
    if request_epoch != held_fencing_epoch {
        return Err((ErrorCode::Fenced, ANOTHER_EPOCH));
    }
    if !meta.lease_active || meta.fencing_epoch != held_fencing_epoch {
        return Err((ErrorCode::Fenced, INACTIVE_VIEW));
    }
    Ok(())
}

/// What `replica` logs when it refuses a write because its view of the range's
/// lease is inactive (#727).
fn inactive_view_refusal(
    replica: &str,
    meta: &MetaLeaseState,
    writer: Option<Uuid>,
    what: &str,
) -> String {
    let writer = writer.map_or_else(|| "the leader".to_owned(), |writer| writer.to_string());
    let epoch = meta.fencing_epoch;
    let inactive_for = meta.inactive_since.map_or_else(
        || "an unknown time".to_owned(),
        |since| format!("{:.1?}", since.elapsed()),
    );
    format!(
        "{replica}: refused a {what} from {writer} at fencing epoch {epoch}, because its view of \
         the range's lease has been inactive for {inactive_for}: it has not read the lease yet or \
         could not read it from metadata, the lease has ended, or metadata no longer has the \
         range. Nothing was written, and the write counts no acknowledgement from this replica. \
         It takes writes again after its next read of a live lease. If this goes on, look in this \
         log for lease reads that fail, and check the connection to the metadata nodes (#727)"
    )
}

fn records_from_wire(
    records: &[ProduceRecord],
    stored_id: Uuid,
    stored_epoch: u64,
    first_sequence: u64,
) -> Result<Vec<LogRecord>, &'static str> {
    records
        .iter()
        .enumerate()
        .map(|(index, record)| {
            let sequence = first_sequence
                .checked_add(index as u64)
                .ok_or("producer sequence range overflows u64")?;
            Ok(LogRecord {
                producer_id: stored_id,
                producer_epoch: stored_epoch,
                sequence,
                timestamp_millis: record.timestamp_millis,
                attributes: 0,
                key: record.key.clone(),
                value: record.value.clone(),
            })
        })
        .collect()
}

#[cfg(test)]
mod write_quorum_tests {
    use super::*;

    /// The serving threshold and the ack threshold are the same number
    /// (#750): exactly `write_quorum_followers(rf)` follower acks make a
    /// quorum, and one fewer does not.
    #[test]
    fn the_write_quorum_is_the_number_of_acks_that_makes_a_quorum() {
        for rf in 1..=7 {
            let needed = write_quorum_followers(rf);
            let at = ReplicaQuorumResult {
                follower_acks: needed,
                replication_factor: rf,
            };
            assert!(
                at.has_quorum(),
                "rf {rf}: {needed} follower acks must be a quorum"
            );
            if needed > 0 {
                let below = ReplicaQuorumResult {
                    follower_acks: needed - 1,
                    replication_factor: rf,
                };
                assert!(
                    !below.has_quorum(),
                    "rf {rf}: {} acks must not be",
                    needed - 1
                );
            }
        }
        assert_eq!(
            write_quorum_followers(3),
            1,
            "three replicas: the leader and one peer"
        );
        assert_eq!(write_quorum_followers(5), 2);
        assert_eq!(
            write_quorum_followers(1),
            0,
            "a lone leader needs no stream"
        );
    }
}
