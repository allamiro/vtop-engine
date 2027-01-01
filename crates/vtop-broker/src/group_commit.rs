//! Adaptive cross-session group commit for shared durability barriers.
//!
//! Concurrent produce requests join a bounded queue. The first waiter becomes
//! the flush leader, seals the group when the first configured threshold is
//! met, and runs one local durability / quorum cycle for every member. Each
//! request is acknowledged only after that shared barrier succeeds for the
//! offsets that include its records.
//!
//! A leader flushes ONE group (#752). Its own request is always in it (a
//! leader is the front of the queue when it takes the lead), so once the
//! group is published the leader's answer is ready, and it hands the lead to
//! the next waiter instead of flushing the groups queued behind it. Leading
//! on until the queue emptied answered the first leader last: under steady
//! load the queue never empties, and an append that succeeded could reach the
//! client's produce timeout unanswered.
//!
//! With `max_delay` zero (natural batching) a leader seals whatever is queued
//! the moment it leads: a lone request pays nothing, and the requests that
//! arrive while one group's barrier runs form the next group, so a group is
//! exactly as large as the barrier is long.
//!
//! # Two stages, in order (#752, E3)
//!
//! A quorum flush has a local stage (append and fsync under the broker's
//! locks) and a replicate-and-commit stage (the replica round, the lease
//! re-check, the high-water mark). A flush run through
//! [`GroupCommitCoordinator::enqueue_and_wait_staged`] tells the coordinator
//! where one ends: [`GroupStage::appended`] takes a ticket under the broker's
//! state lock, so tickets follow offset order, and
//! [`GroupStage::begin_replicate`] waits until every group with a lower
//! ticket has finished its second stage, then hands the lead on. So the next
//! group's local append and fsync run while this group replicates, as they
//! do without group commit, where the state lock is released before the
//! replica round; and the replicate-and-commit stages still run one at a
//! time, in offset order, so a follower receives the groups in the order its
//! base-offset check requires.
//!
//! At most two groups are in flight: the lead passes only when a group
//! starts its second stage, and a group that finishes its local stage while
//! another is still replicating keeps the lead until its own turn. A path
//! that must not overlap (a group re-run request by request) calls
//! [`GroupStage::drain`] first and runs while no earlier group replicates.
//!
//! # Where the order of one producer's requests is fixed (#596)
//!
//! Records are appended in the order their requests were queued: a group is
//! taken from the front of the queue, and groups are appended one at a time.
//! So a caller that has several requests of one producer does not need to wait
//! for the first one's answer before it sends the second; it needs to wait
//! only until the first is queued.
//! [`GroupCommitCoordinator::enqueue_and_wait_ordered`] says when that is.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(not(vtop_loom))]
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

// The coordinator's own synchronisation, swapped for loom's under the model
// test (#752); see `loom_model` below. Everything else stays std.
#[cfg(vtop_loom)]
use loom::sync::{Arc, Condvar, Mutex, MutexGuard};
use vtop_protocol::{ErrorCode, Message, ProduceRequest, WireFrame};

/// Thresholds that seal a commit group. The first matched trigger wins.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupCommitConfig {
    /// Maximum time the flush leader waits for additional joiners.
    pub max_delay: Duration,
    /// Maximum records admitted into one commit group.
    pub max_records: usize,
    /// Maximum payload bytes (sum of key+value lengths) per commit group.
    pub max_bytes: u64,
    /// Hard ceiling on queued produce requests. Additional joins fail closed
    /// with [`ErrorCode::Overloaded`] rather than dropping silently.
    pub max_pending_requests: usize,
}

impl Default for GroupCommitConfig {
    fn default() -> Self {
        Self {
            max_delay: Duration::from_millis(5),
            max_records: 1_024,
            max_bytes: 1024 * 1024,
            max_pending_requests: 256,
        }
    }
}

impl GroupCommitConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.max_records == 0 {
            return Err("group commit max_records must be greater than zero".to_owned());
        }
        if self.max_bytes == 0 {
            return Err("group commit max_bytes must be greater than zero".to_owned());
        }
        if self.max_pending_requests == 0 {
            return Err("group commit max_pending_requests must be greater than zero".to_owned());
        }
        Ok(())
    }
}

/// Why a commit group sealed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlushReason {
    MaxDelay,
    MaxRecords,
    MaxBytes,
    MaxPending,
    SingleRequest,
    /// No window (`max_delay` zero): the leader sealed the requests already
    /// queued when it took the lead.
    Queued,
    /// The next queued request asked for a different durability, so the
    /// group sealed before it rather than acknowledge it at another (#752).
    Durability,
}

/// One sealed commit group's observed sizes and timings.
#[derive(Clone, Debug, Default)]
pub struct GroupCommitSample {
    pub requests: u64,
    pub records: u64,
    pub bytes: u64,
    pub sync_duration: Duration,
    pub max_queue_wait: Duration,
    pub flush_reason: Option<FlushReason>,
}

/// Process-local counters for group-commit observability.
#[derive(Debug, Default)]
pub struct GroupCommitMetrics {
    commits_total: AtomicU64,
    requests_total: AtomicU64,
    records_total: AtomicU64,
    bytes_total: AtomicU64,
    sync_nanos_total: AtomicU64,
    queue_wait_nanos_total: AtomicU64,
    /// Requests refused because the queue was full.
    overloaded_total: AtomicU64,
    /// Groups refused whole by the log and re-run request by request (#752).
    split_groups_total: AtomicU64,
    /// Groups sealed while an earlier group was in its replicate-and-commit
    /// stage, so their local stage overlapped its replication (#752, E3).
    overlapped_total: AtomicU64,
    // std's, not the model's: the metrics are not part of the protocol.
    last: std::sync::Mutex<GroupCommitSample>,
}

impl GroupCommitMetrics {
    pub fn record(&self, sample: GroupCommitSample) {
        self.commits_total.fetch_add(1, Ordering::Relaxed);
        self.requests_total
            .fetch_add(sample.requests, Ordering::Relaxed);
        self.records_total
            .fetch_add(sample.records, Ordering::Relaxed);
        self.bytes_total.fetch_add(sample.bytes, Ordering::Relaxed);
        self.sync_nanos_total.fetch_add(
            u64::try_from(sample.sync_duration.as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.queue_wait_nanos_total.fetch_add(
            u64::try_from(sample.max_queue_wait.as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        *self
            .last
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = sample;
    }

    pub fn commits_total(&self) -> u64 {
        self.commits_total.load(Ordering::Relaxed)
    }

    pub fn requests_total(&self) -> u64 {
        self.requests_total.load(Ordering::Relaxed)
    }

    pub fn records_total(&self) -> u64 {
        self.records_total.load(Ordering::Relaxed)
    }

    pub fn bytes_total(&self) -> u64 {
        self.bytes_total.load(Ordering::Relaxed)
    }

    pub fn sync_nanos_total(&self) -> u64 {
        self.sync_nanos_total.load(Ordering::Relaxed)
    }

    pub fn queue_wait_nanos_total(&self) -> u64 {
        self.queue_wait_nanos_total.load(Ordering::Relaxed)
    }

    /// Requests answered `Overloaded` because the queue was full.
    pub fn overloaded_total(&self) -> u64 {
        self.overloaded_total.load(Ordering::Relaxed)
    }

    /// Groups the log refused as a whole for a reason one member can cause,
    /// re-run request by request so only that member failed (#752).
    pub fn split_groups_total(&self) -> u64 {
        self.split_groups_total.load(Ordering::Relaxed)
    }

    /// Count a group re-run request by request.
    pub fn record_split(&self) {
        self.split_groups_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Groups sealed while an earlier group was replicating, so their local
    /// append and fsync overlapped its replica round (#752, E3). Zero with
    /// one producer whose requests reach the broker one at a time.
    pub fn overlapped_total(&self) -> u64 {
        self.overlapped_total.load(Ordering::Relaxed)
    }

    pub fn last_sample(&self) -> GroupCommitSample {
        self.last
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

/// A produce request waiting for (or participating in) a commit group.
#[derive(Debug)]
pub struct QueuedProduce {
    pub request_id: u64,
    pub stream_id: u64,
    pub request: ProduceRequest,
    pub enqueued_at: Instant,
    pub record_count: usize,
    pub payload_bytes: u64,
}

impl QueuedProduce {
    pub fn new(request_id: u64, stream_id: u64, request: ProduceRequest) -> Self {
        let record_count = request.records.len();
        let payload_bytes = request
            .records
            .iter()
            .map(|record| (record.key.len() + record.value.len()) as u64)
            .sum();
        Self {
            request_id,
            stream_id,
            request,
            enqueued_at: Instant::now(),
            record_count,
            payload_bytes,
        }
    }
}

#[derive(Debug)]
enum SlotState {
    Waiting,
    /// The previous leader handed this waiter the lead (#752).
    Lead,
    Ready(Box<WireFrame>),
}

/// What woke a waiting request.
enum Wake {
    /// Its group was flushed: this is its answer.
    Answer(Box<WireFrame>),
    /// It is the front of the queue and must flush the next group.
    Lead,
}

struct WaitSlot {
    state: Mutex<SlotState>,
    cv: Condvar,
}

impl WaitSlot {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(SlotState::Waiting),
            cv: Condvar::new(),
        })
    }

    fn publish(&self, frame: WireFrame) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *state = SlotState::Ready(Box::new(frame));
        self.cv.notify_one();
    }

    /// Wake this waiter to lead. Only a waiter still waiting can be handed
    /// the lead; one already answered is never at the front of the queue.
    fn hand_lead(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        debug_assert!(
            matches!(*state, SlotState::Waiting),
            "the lead is handed only to a queued, unanswered request"
        );
        *state = SlotState::Lead;
        self.cv.notify_one();
    }

    fn recv(&self) -> Wake {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        loop {
            match std::mem::replace(&mut *state, SlotState::Waiting) {
                SlotState::Ready(frame) => return Wake::Answer(frame),
                SlotState::Lead => return Wake::Lead,
                SlotState::Waiting => {
                    state = self
                        .cv
                        .wait(state)
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                }
            }
        }
    }
}

struct PendingEntry {
    item: QueuedProduce,
    slot: Arc<WaitSlot>,
}

struct CoordinatorState {
    pending: VecDeque<PendingEntry>,
    flushing: bool,
    /// The ticket the next appended group takes (#752, E3). Only the lead
    /// holder takes one, under the broker's state lock, so tickets follow
    /// offset order.
    next_ticket: u64,
    /// The ticket whose replicate-and-commit stage may run; every lower
    /// ticket has finished it.
    serving: u64,
    /// True while a group is in its replicate-and-commit stage.
    replicating: bool,
    /// Groups taken off the queue and not yet retired. At most
    /// [`MAX_GROUPS_IN_FLIGHT`].
    in_flight: usize,
}

/// Groups in flight at most: one in its replicate-and-commit stage, one in
/// its local stage (#752, E3).
pub const MAX_GROUPS_IN_FLIGHT: usize = 2;

/// Per-broker (active segment) group-commit coordinator.
pub struct GroupCommitCoordinator {
    config: GroupCommitConfig,
    metrics: Arc<GroupCommitMetrics>,
    state: Mutex<CoordinatorState>,
    cv: Condvar,
    /// Wakes a group waiting for its replicate-and-commit turn (#752, E3).
    turn: Condvar,
}

impl GroupCommitCoordinator {
    pub fn new(config: GroupCommitConfig) -> Result<Self, String> {
        config.validate()?;
        Ok(Self {
            config,
            metrics: Arc::new(GroupCommitMetrics::default()),
            state: Mutex::new(CoordinatorState {
                pending: VecDeque::new(),
                flushing: false,
                next_ticket: 0,
                serving: 0,
                replicating: false,
                in_flight: 0,
            }),
            cv: Condvar::new(),
            turn: Condvar::new(),
        })
    }

    pub fn config(&self) -> &GroupCommitConfig {
        &self.config
    }

    pub fn metrics(&self) -> &Arc<GroupCommitMetrics> {
        &self.metrics
    }

    /// Requests queued and not yet taken into a group.
    pub fn queued_requests(&self) -> usize {
        self.lock_state().pending.len()
    }

    /// Groups taken off the queue and not yet answered: at most
    /// [`MAX_GROUPS_IN_FLIGHT`] (#752, E3).
    pub fn groups_in_flight(&self) -> usize {
        self.lock_state().in_flight
    }

    /// Enqueue `item` and block until its commit group has been flushed.
    ///
    /// `flush` runs on the leader waiter for each sealed group and must return
    /// one response frame per queued member, in order. Groups flushed this
    /// way run one at a time, whole: [`Self::enqueue_and_wait_staged`] takes
    /// a flush that lets the next group's local stage overlap.
    pub fn enqueue_and_wait<F>(&self, item: QueuedProduce, mut flush: F) -> WireFrame
    where
        F: FnMut(&[QueuedProduce]) -> Vec<WireFrame>,
    {
        self.enqueue_and_wait_staged(item, |batch, _stage| flush(batch))
    }

    /// [`Self::enqueue_and_wait`], with a flush that reports its stages
    /// through the [`GroupStage`] it is given (#752, E3), so the next group
    /// can run its local stage while this one replicates. A flush that never
    /// calls [`GroupStage::begin_replicate`] keeps the lead to the end, as
    /// one given to [`Self::enqueue_and_wait`] does.
    pub fn enqueue_and_wait_staged<F>(&self, item: QueuedProduce, flush: F) -> WireFrame
    where
        F: FnMut(&[QueuedProduce], &mut GroupStage<'_>) -> Vec<WireFrame>,
    {
        self.enqueue_and_wait_ordered(item, || {}, flush)
    }

    /// [`Self::enqueue_and_wait_staged`], calling `on_queued` once the
    /// request has its place in the queue (#596). A request queued after that
    /// call is appended after this one, whoever flushes either of them, so the
    /// caller may send the producer's next request from inside it.
    ///
    /// It runs on this thread, before the thread flushes anything or waits:
    /// called after the flush it would say nothing a returned answer does not.
    /// It runs without the coordinator's lock, so it may take locks of its
    /// own. It is not called for a request the full queue refuses, because
    /// that request has no place to keep.
    ///
    /// A panic in `on_queued` is raised again once the request is answered
    /// and not before: this thread may already hold the lead, or be handed it,
    /// and every other request of the range would wait for a leader that had
    /// gone.
    pub fn enqueue_and_wait_ordered<Q, F>(
        &self,
        item: QueuedProduce,
        on_queued: Q,
        mut flush: F,
    ) -> WireFrame
    where
        Q: FnOnce(),
        F: FnMut(&[QueuedProduce], &mut GroupStage<'_>) -> Vec<WireFrame>,
    {
        let slot = WaitSlot::new();
        let become_leader = {
            let mut state = self.lock_state();
            if state.pending.len() >= self.config.max_pending_requests {
                let queued = state.pending.len();
                drop(state);
                return self.refuse_full(item, queued);
            }
            // A leader exists, or a lead is being handed over, exactly while
            // `flushing` is set; with no leader the queue is empty, because
            // a leader that leaves work queued hands the lead on.
            let lead = !state.flushing;
            debug_assert!(
                !lead || state.pending.is_empty(),
                "a queue with no leader must be empty"
            );
            if lead {
                state.flushing = true;
            }
            state.pending.push_back(PendingEntry {
                item,
                slot: Arc::clone(&slot),
            });
            self.cv.notify_all();
            lead
        };
        let hook = std::panic::catch_unwind(std::panic::AssertUnwindSafe(on_queued));

        if become_leader {
            self.lead_one_group(&mut flush);
        }
        let answer = loop {
            match slot.recv() {
                Wake::Answer(frame) => break *frame,
                Wake::Lead => self.lead_one_group(&mut flush),
            }
        };
        if let Err(panic) = hook {
            std::panic::resume_unwind(panic);
        }
        answer
    }

    /// Answer a request the full queue cannot take: `Overloaded`
    /// (retryable), nothing appended, and said so — rate-limited, with the
    /// count it suppressed — and counted.
    fn refuse_full(&self, item: QueuedProduce, queued: usize) -> WireFrame {
        self.metrics
            .overloaded_total
            .fetch_add(1, Ordering::Relaxed);
        vtop_meta::transport::warn_rate_limited(
            "group-commit-queue-full",
            &format!(
                "produce refused: {queued} requests are queued for the group commit and the \
                 limit is {}. This request was answered Overloaded (retryable) and nothing was \
                 appended. The range is receiving more than one barrier can drain; raise \
                 `group_commit.max_pending_requests` only if the disk and followers keep up, \
                 or add producers' back-off",
                self.config.max_pending_requests
            ),
        );
        overloaded_frame(
            item.request_id,
            item.stream_id,
            "group commit queue is full",
        )
    }

    /// Flush the group at the front of the queue, which holds this thread's
    /// own request, publish every member's answer, then hand the lead to
    /// the next waiter or, with nothing queued, give it up (#752). A staged
    /// flush hands the lead on earlier, when its replicate stage begins.
    fn lead_one_group<F>(&self, flush: &mut F)
    where
        F: FnMut(&[QueuedProduce], &mut GroupStage<'_>) -> Vec<WireFrame>,
    {
        let (members, slots, reason, max_queue_wait) = self.collect_group();
        // From here the group's answers, its place in the replicate order
        // and the lead are owed whatever the flush does: `duty` pays all
        // three when it is dropped, on the way out of this function or while
        // a panic in `flush` unwinds through it.
        let mut duty = LeaderDuty {
            coordinator: self,
            unanswered: members
                .iter()
                .zip(slots)
                .map(|(item, slot)| (item.request_id, item.stream_id, slot))
                .collect(),
            progress: StageProgress {
                took_group: !members.is_empty(),
                ..StageProgress::default()
            },
        };
        if !members.is_empty() {
            let started = Instant::now();
            let frames = flush(
                &members,
                &mut GroupStage {
                    coordinator: self,
                    progress: &mut duty.progress,
                },
            );
            let sync_duration = started.elapsed();
            let records = members.iter().map(|item| item.record_count as u64).sum();
            let bytes = members.iter().map(|item| item.payload_bytes).sum();
            self.metrics.record(GroupCommitSample {
                requests: members.len() as u64,
                records,
                bytes,
                sync_duration,
                max_queue_wait,
                flush_reason: Some(reason),
            });
            // A group is answered only once every group appended before it
            // has finished its second stage.
            duty.finish_stage();
            duty.publish(frames);
        }
    }

    /// Pass the lead to the front of the queue or, with nothing queued, give
    /// it up. Only [`LeaderDuty`]'s drop and [`GroupStage::begin_replicate`]
    /// call this, guarded by one flag per group, so a leader cannot leave
    /// without passing it and cannot pass it twice.
    fn pass_lead(&self, state: &mut CoordinatorState) {
        match state.pending.front() {
            // `flushing` stays set: the lead passes, it is not given up, so
            // no arriving request can become a second leader meanwhile.
            Some(next) => next.slot.hand_lead(),
            None => state.flushing = false,
        }
        self.cv.notify_all();
    }

    fn lock_state(&self) -> MutexGuard<'_, CoordinatorState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Block until `ticket` is the one being served.
    fn await_turn<'a>(
        &'a self,
        mut state: MutexGuard<'a, CoordinatorState>,
        ticket: u64,
    ) -> MutexGuard<'a, CoordinatorState> {
        while state.serving != ticket {
            debug_assert!(state.serving < ticket, "a ticket is served once, in order");
            state = self
                .turn
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        state
    }

    fn collect_group(
        &self,
    ) -> (
        Vec<QueuedProduce>,
        Vec<Arc<WaitSlot>>,
        FlushReason,
        Duration,
    ) {
        let mut state = self.lock_state();
        let deadline = Instant::now() + self.config.max_delay;
        let reason = loop {
            let (records, bytes) = pending_totals(&state.pending);
            if state.pending.len() >= self.config.max_pending_requests {
                break FlushReason::MaxPending;
            }
            if records >= self.config.max_records {
                break FlushReason::MaxRecords;
            }
            if bytes >= self.config.max_bytes {
                break FlushReason::MaxBytes;
            }
            // Natural batching: no window, so no wait — seal what is queued.
            if self.config.max_delay.is_zero() && !state.pending.is_empty() {
                break if state.pending.len() == 1 {
                    FlushReason::SingleRequest
                } else {
                    FlushReason::Queued
                };
            }
            if !state.pending.is_empty() && Instant::now() >= deadline {
                break if state.pending.len() == 1 {
                    FlushReason::SingleRequest
                } else {
                    FlushReason::MaxDelay
                };
            }
            let wait = deadline.saturating_duration_since(Instant::now());
            if wait.is_zero() {
                break FlushReason::MaxDelay;
            }
            let (guard, wait_result) = self
                .cv
                .wait_timeout(state, wait)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state = guard;
            if wait_result.timed_out() && !state.pending.is_empty() {
                break if state.pending.len() == 1 {
                    FlushReason::SingleRequest
                } else {
                    FlushReason::MaxDelay
                };
            }
        };

        let mut members: Vec<QueuedProduce> = Vec::new();
        let mut slots = Vec::new();
        let mut taken_records = 0usize;
        let mut taken_bytes = 0u64;
        let mut max_queue_wait = Duration::ZERO;
        let mut split_by_durability = false;
        while let Some(front) = state.pending.front() {
            // A group is homogeneous (#752, D8): the barrier it runs is the
            // one its members asked for, so a member asking for another
            // seals the group before it and leads the next one.
            if let Some(first) = members.first() {
                if front.item.request.durability != first.request.durability {
                    split_by_durability = true;
                    break;
                }
            }
            let next_records = taken_records + front.item.record_count;
            let next_bytes = taken_bytes + front.item.payload_bytes;
            if !members.is_empty()
                && (next_records > self.config.max_records || next_bytes > self.config.max_bytes)
            {
                // Fairness: leave the remainder for the next group rather than
                // letting an oversized tail monopolize this cycle. A single
                // request that alone exceeds the limits still flushes alone.
                break;
            }
            let entry = state.pending.pop_front().expect("front existed");
            max_queue_wait = max_queue_wait.max(entry.item.enqueued_at.elapsed());
            taken_records += entry.item.record_count;
            taken_bytes += entry.item.payload_bytes;
            members.push(entry.item);
            slots.push(entry.slot);
            if taken_records >= self.config.max_records || taken_bytes >= self.config.max_bytes {
                break;
            }
        }
        debug_assert!(
            members
                .iter()
                .all(|item| item.request.durability == members[0].request.durability),
            "a sealed group is homogeneous in durability"
        );
        if !members.is_empty() {
            state.in_flight += 1;
            debug_assert!(
                state.in_flight <= MAX_GROUPS_IN_FLIGHT,
                "at most {MAX_GROUPS_IN_FLIGHT} groups are in flight, found {}",
                state.in_flight
            );
            if state.replicating {
                self.metrics
                    .overlapped_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        let reason = if split_by_durability {
            FlushReason::Durability
        } else if matches!(reason, FlushReason::SingleRequest) && members.len() > 1 {
            FlushReason::MaxDelay
        } else if members.len() == 1 && matches!(reason, FlushReason::Queued) {
            FlushReason::SingleRequest
        } else {
            reason
        };
        (members, slots, reason, max_queue_wait)
    }
}

fn pending_totals(pending: &VecDeque<PendingEntry>) -> (usize, u64) {
    let records = pending.iter().map(|entry| entry.item.record_count).sum();
    let bytes = pending.iter().map(|entry| entry.item.payload_bytes).sum();
    (records, bytes)
}

fn overloaded_frame(request_id: u64, stream_id: u64, message: &str) -> WireFrame {
    retryable_error(request_id, stream_id, ErrorCode::Overloaded, message)
}

fn retryable_error(request_id: u64, stream_id: u64, code: ErrorCode, message: &str) -> WireFrame {
    WireFrame {
        request_id,
        stream_id,
        message: Message::Error(vtop_protocol::ErrorResponse {
            code,
            message: message.to_owned(),
            retryable: true,
        }),
    }
}

/// What a leader owes once it has taken a group off the queue: one answer to
/// every member, and the lead to the request behind them. Every other member
/// is blocked in [`WaitSlot::recv`] until it is answered, and every later
/// request on the range waits for the lead, so both are paid when this is
/// dropped, however the leader leaves. A flush that panicked, or one that
/// returned fewer frames than the group has members, left those members
/// waiting forever, and with the lead never passed on, every later request on
/// the range too (found while merging #780).
struct LeaderDuty<'a> {
    coordinator: &'a GroupCommitCoordinator,
    /// `(request_id, stream_id, slot)` of each member not yet answered, in
    /// group order.
    unanswered: VecDeque<(u64, u64, Arc<WaitSlot>)>,
    /// Where the group stands in the two stages (#752, E3).
    progress: StageProgress,
}

impl LeaderDuty<'_> {
    /// Retire the group, once: wait for its turn if the flush returned
    /// before taking it, let the next ticket run, and stop counting the
    /// group as in flight, all under one lock, so the group a retired
    /// ticket lets run can never find three in flight.
    fn finish_stage(&mut self) {
        if self.progress.finished {
            return;
        }
        self.progress.finished = true;
        let mut state = self.coordinator.lock_state();
        if let Some(ticket) = self.progress.ticket {
            state = self.coordinator.await_turn(state, ticket);
            state.serving += 1;
            // Only the group being served can have set it.
            state.replicating = false;
            self.coordinator.turn.notify_all();
        }
        if self.progress.took_group {
            state.in_flight -= 1;
        }
    }

    /// Hand each member its frame, in order. A member left without one is
    /// answered when `self` is dropped.
    fn publish(&mut self, frames: Vec<WireFrame>) {
        let expected = self.unanswered.len();
        let returned = frames.len();
        for frame in frames {
            let Some((_, _, slot)) = self.unanswered.pop_front() else {
                break;
            };
            slot.publish(frame);
        }
        if returned != expected {
            vtop_meta::transport::warn_rate_limited(
                "group-commit-frame-count",
                &format!(
                    "group commit: the flush of a group of {expected} requests returned \
                     {returned} answers. Each request left without one was answered with a \
                     retryable storage error, and whether its records were appended is unknown. \
                     This is a broker defect: report it with this line"
                ),
            );
        }
    }
}

impl Drop for LeaderDuty<'_> {
    fn drop(&mut self) {
        // Before any answer: a member is acknowledged only after the groups
        // appended before it have finished, and the next ticket must not
        // wait for a group that has left.
        self.finish_stage();
        if !self.unanswered.is_empty() {
            // The outcome is unknown either way: the flush may have stopped
            // after the fsync or the quorum ack. So the answer is retryable,
            // as a quorum miss is, and a retry is deduplicated by the
            // producer's sequence window.
            let message = if std::thread::panicking() {
                "the group commit's flush panicked before this request was answered; whether \
                 its records were appended is unknown, so retry it with the same producer \
                 sequence"
            } else {
                "the group commit's flush returned no answer for this request; whether its \
                 records were appended is unknown, so retry it with the same producer sequence"
            };
            for (request_id, stream_id, slot) in self.unanswered.drain(..) {
                slot.publish(retryable_error(
                    request_id,
                    stream_id,
                    ErrorCode::Storage,
                    message,
                ));
            }
        }
        if !self.progress.lead_passed {
            self.progress.lead_passed = true;
            let mut state = self.coordinator.lock_state();
            self.coordinator.pass_lead(&mut state);
        }
    }
}

/// Where one group stands in the two stages of a staged flush (#752, E3).
#[derive(Debug, Default)]
struct StageProgress {
    /// The group was taken off the queue, so it counts as in flight.
    took_group: bool,
    /// Its place in the replicate-and-commit order, once appended.
    ticket: Option<u64>,
    /// It has been retired: its ticket served, no longer in flight.
    finished: bool,
    /// The lead has been handed on, at `begin_replicate` or at the end.
    lead_passed: bool,
}

/// What a staged flush tells the coordinator about its group (#752, E3).
///
/// The flush calls [`Self::appended`] under the broker's state lock once
/// the group's records are appended and fsynced, then, with every broker
/// lock released, [`Self::begin_replicate`] before its replica round. A
/// flush that calls neither runs whole, holding the lead to the end.
pub struct GroupStage<'a> {
    coordinator: &'a GroupCommitCoordinator,
    progress: &'a mut StageProgress,
}

impl GroupStage<'_> {
    /// The group's records are on the local log. Call it under the lock the
    /// appends are made under: the ticket it takes then follows offset
    /// order, and the replicate-and-commit stages run in that order.
    pub fn appended(&mut self) {
        if self.progress.ticket.is_some() {
            return;
        }
        let mut state = self.coordinator.lock_state();
        self.progress.ticket = Some(state.next_ticket);
        state.next_ticket += 1;
    }

    /// Wait for this group's turn at replication, which comes once every
    /// group appended before it has finished its replicate-and-commit
    /// stage, then hand the lead to the next request, so the next group's
    /// local stage runs while this one replicates. Call it with no broker
    /// lock held: an earlier group's commit takes them.
    pub fn begin_replicate(&mut self) {
        if self.progress.ticket.is_none() {
            // Not reported under the lock. The lead has been held since the
            // append, so no other group has taken a ticket meanwhile, and
            // the order is still the offset order.
            self.appended();
        }
        let ticket = self.progress.ticket.expect("a ticket was just taken");
        let mut state = self
            .coordinator
            .await_turn(self.coordinator.lock_state(), ticket);
        state.replicating = true;
        if !self.progress.lead_passed {
            self.progress.lead_passed = true;
            self.coordinator.pass_lead(&mut state);
        }
    }

    /// Wait until no group appended before this one is still in its
    /// replicate-and-commit stage, for a path that must run alone (a group
    /// re-run request by request). This group keeps the lead, so nothing
    /// starts behind it until it ends.
    pub fn drain(&mut self) {
        let state = self.coordinator.lock_state();
        let up_to = self.progress.ticket.unwrap_or(state.next_ticket);
        drop(self.coordinator.await_turn(state, up_to));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::thread;
    use std::time::Duration;
    use uuid::Uuid;
    use vtop_protocol::{Durability, ProduceRecord, ProduceResponse, RangeIdentity};

    fn sample_request(sequence: u64) -> ProduceRequest {
        ProduceRequest {
            range: RangeIdentity {
                topic: "t".to_owned(),
                topic_epoch: 1,
                range_id: Uuid::from_u128(1),
                range_generation: 0,
            },
            fencing_epoch: 1,
            producer_id: Uuid::from_u128(u128::from(sequence) + 10),
            producer_epoch: 1,
            first_sequence: 0,
            durability: Durability::LocalFsync,
            records: vec![ProduceRecord {
                timestamp_millis: 1,
                key: b"k".to_vec(),
                value: format!("v{sequence}").into_bytes(),
            }],
        }
    }

    #[test]
    fn rejects_invalid_config() {
        let config = GroupCommitConfig {
            max_records: 0,
            ..Default::default()
        };
        assert!(GroupCommitCoordinator::new(config).is_err());
    }

    #[test]
    fn concurrent_waiters_share_one_flush() {
        let coord = Arc::new(
            GroupCommitCoordinator::new(GroupCommitConfig {
                max_delay: Duration::from_millis(50),
                max_records: 32,
                max_bytes: 1024 * 1024,
                max_pending_requests: 32,
            })
            .unwrap(),
        );
        let flush_count = Arc::new(AtomicU64::new(0));
        let mut handles = Vec::new();
        for index in 0..8u64 {
            let coord = Arc::clone(&coord);
            let flush_count = Arc::clone(&flush_count);
            handles.push(thread::spawn(move || {
                // Stagger slightly so several join before the delay seal.
                if index > 0 {
                    thread::sleep(Duration::from_millis(2));
                }
                let item = QueuedProduce::new(index + 1, 1, sample_request(index));
                coord.enqueue_and_wait(item, |batch| {
                    flush_count.fetch_add(1, Ordering::SeqCst);
                    batch
                        .iter()
                        .map(|item| WireFrame {
                            request_id: item.request_id,
                            stream_id: item.stream_id,
                            message: Message::ProduceResponse(ProduceResponse {
                                outcomes: Vec::new(),
                                committed_next_offset: batch.len() as u64,
                            }),
                        })
                        .collect()
                })
            }));
        }
        for handle in handles {
            let frame = handle.join().unwrap();
            assert!(matches!(frame.message, Message::ProduceResponse(_)));
        }
        assert_eq!(
            flush_count.load(Ordering::SeqCst),
            1,
            "concurrent producers must share one commit group flush"
        );
        assert_eq!(coord.metrics().commits_total(), 1);
        assert_eq!(coord.metrics().requests_total(), 8);
        assert_eq!(coord.metrics().last_sample().requests, 8);
    }

    #[test]
    fn full_queue_fails_closed_without_drop() {
        let coord = Arc::new(
            GroupCommitCoordinator::new(GroupCommitConfig {
                max_delay: Duration::from_millis(50),
                max_records: 1_000,
                max_bytes: 1024 * 1024,
                max_pending_requests: 1,
            })
            .unwrap(),
        );
        let gate = Arc::new(Mutex::new(()));
        let flush_hold = gate.lock().unwrap();
        let coord_leader = Arc::clone(&coord);
        let gate_leader = Arc::clone(&gate);
        let leader = thread::spawn(move || {
            let item = QueuedProduce::new(1, 1, sample_request(0));
            coord_leader.enqueue_and_wait(item, |batch| {
                let _hold = gate_leader.lock().unwrap();
                batch
                    .iter()
                    .map(|item| WireFrame {
                        request_id: item.request_id,
                        stream_id: item.stream_id,
                        message: Message::ProduceResponse(ProduceResponse {
                            outcomes: Vec::new(),
                            committed_next_offset: 1,
                        }),
                    })
                    .collect()
            })
        });
        thread::sleep(Duration::from_millis(20));
        let coord_second = Arc::clone(&coord);
        let second = thread::spawn(move || {
            let item = QueuedProduce::new(2, 1, sample_request(1));
            // The first leader hands this waiter the lead once its own
            // group is answered (#752), so it flushes its own group.
            coord_second.enqueue_and_wait(item, answer)
        });
        thread::sleep(Duration::from_millis(20));
        let rejected = coord.enqueue_and_wait(QueuedProduce::new(3, 1, sample_request(2)), |_| {
            unreachable!("overloaded join must not flush")
        });
        match rejected.message {
            Message::Error(error) => assert_eq!(error.code, ErrorCode::Overloaded),
            other => panic!("expected overloaded, got {other:?}"),
        }
        drop(flush_hold);
        assert!(matches!(
            leader.join().unwrap().message,
            Message::ProduceResponse(_)
        ));
        assert!(matches!(
            second.join().unwrap().message,
            Message::ProduceResponse(_)
        ));
    }

    fn answer(batch: &[QueuedProduce]) -> Vec<WireFrame> {
        batch
            .iter()
            .map(|item| WireFrame {
                request_id: item.request_id,
                stream_id: item.stream_id,
                message: Message::ProduceResponse(ProduceResponse {
                    outcomes: Vec::new(),
                    committed_next_offset: 0,
                }),
            })
            .collect()
    }

    fn zero_delay() -> GroupCommitConfig {
        GroupCommitConfig {
            max_delay: Duration::ZERO,
            ..GroupCommitConfig::default()
        }
    }

    /// How long a test waits for an answer before it calls the request
    /// unanswered. A member left waiting fails the test; it does not hang it.
    const ANSWER_DEADLINE: Duration = Duration::from_secs(10);

    /// The scenario for a leader that fails its group: request 1 leads a
    /// group of its own and holds it until requests 2 and 3 are queued, so
    /// those two are flushed together, by whichever of them is in front,
    /// with `second`. Returns 2's and 3's outcomes (`Err` with the panic
    /// message if its thread panicked), then checks that a fourth request is
    /// still served, so the lead was passed on after the failed group.
    fn second_group_outcomes(
        second: fn(&[QueuedProduce]) -> Vec<WireFrame>,
    ) -> Vec<(u64, Result<WireFrame, String>)> {
        let coord = Arc::new(GroupCommitCoordinator::new(zero_delay()).unwrap());
        let queued = |coord: &GroupCommitCoordinator| {
            coord
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .pending
                .len()
        };
        let (first_flushing, first_flush_started) = std::sync::mpsc::channel();
        let first = {
            let coord = Arc::clone(&coord);
            thread::spawn(move || {
                coord.enqueue_and_wait(QueuedProduce::new(1, 1, sample_request(1)), |batch| {
                    first_flushing.send(()).unwrap();
                    let deadline = Instant::now() + ANSWER_DEADLINE;
                    while queued(&coord) < 2 {
                        assert!(
                            Instant::now() < deadline,
                            "requests 2 and 3 were not queued behind request 1's group"
                        );
                        thread::sleep(Duration::from_millis(1));
                    }
                    answer(batch)
                })
            })
        };
        first_flush_started.recv_timeout(ANSWER_DEADLINE).unwrap();

        let (outcomes, outcome) = std::sync::mpsc::channel();
        for request_id in [2u64, 3] {
            let coord = Arc::clone(&coord);
            let outcomes = outcomes.clone();
            thread::spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    coord.enqueue_and_wait(
                        QueuedProduce::new(request_id, 1, sample_request(request_id)),
                        second,
                    )
                }))
                .map_err(|payload| {
                    payload
                        .downcast_ref::<&str>()
                        .map(|message| (*message).to_owned())
                        .or_else(|| payload.downcast_ref::<String>().cloned())
                        .unwrap_or_default()
                });
                outcomes.send((request_id, result)).unwrap();
            });
        }
        let mut answered: Vec<_> = (0..2)
            .map(|_| {
                outcome.recv_timeout(ANSWER_DEADLINE).unwrap_or_else(|_| {
                    panic!(
                        "a member of the failed group was still unanswered after \
                         {ANSWER_DEADLINE:?}: it was left waiting for an answer nobody owed it"
                    )
                })
            })
            .collect();
        answered.sort_by_key(|(request_id, _)| *request_id);
        assert_eq!(
            first.join().unwrap().request_id,
            1,
            "request 1 was answered with its own frame"
        );

        let (fourth_done, fourth) = std::sync::mpsc::channel();
        {
            let coord = Arc::clone(&coord);
            thread::spawn(move || {
                let frame =
                    coord.enqueue_and_wait(QueuedProduce::new(4, 1, sample_request(4)), answer);
                fourth_done.send(frame).unwrap();
            });
        }
        let frame = fourth.recv_timeout(ANSWER_DEADLINE).unwrap_or_else(|_| {
            panic!(
                "request 4, sent after the failed group, was unanswered after \
                 {ANSWER_DEADLINE:?}: the lead was never passed on"
            )
        });
        assert!(
            matches!(frame.message, Message::ProduceResponse(_)),
            "request 4 was served: {frame:?}"
        );
        answered
    }

    /// #596: the hook says the request has its place, so it must run before
    /// the thread goes on to flush the group itself. Called after the flush it
    /// would come as late as the answer, and the caller's next request could
    /// never share the broker with this one.
    ///
    /// Red with the call moved below `lead_one_group`: the flush runs first.
    #[test]
    fn the_hook_runs_once_the_request_is_queued_and_before_its_flush() {
        let coord = GroupCommitCoordinator::new(zero_delay()).unwrap();
        let events = Mutex::new(Vec::new());
        let frame = coord.enqueue_and_wait_ordered(
            QueuedProduce::new(1, 1, sample_request(1)),
            || {
                // The coordinator's lock is free, or this would deadlock.
                events
                    .lock()
                    .unwrap()
                    .push(format!("queued {}", coord.queued_requests()));
            },
            |batch, _stage| {
                events.lock().unwrap().push("flushed".to_owned());
                answer(batch)
            },
        );
        assert_eq!(frame.request_id, 1);
        assert_eq!(*events.lock().unwrap(), ["queued 1", "flushed"]);
    }

    /// #596: a request the full queue refuses never had a place, so the hook
    /// must stay silent: a caller that heard it would send the producer's next
    /// request believing this one goes before it.
    #[test]
    fn the_hook_is_not_called_for_a_request_the_full_queue_refuses() {
        let coord = Arc::new(
            GroupCommitCoordinator::new(GroupCommitConfig {
                max_pending_requests: 1,
                ..zero_delay()
            })
            .unwrap(),
        );
        let (flushing, flush_started) = std::sync::mpsc::channel();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let first = {
            let coord = Arc::clone(&coord);
            thread::spawn(move || {
                coord.enqueue_and_wait(QueuedProduce::new(1, 1, sample_request(1)), |batch| {
                    flushing.send(()).unwrap();
                    held.recv_timeout(ANSWER_DEADLINE).unwrap();
                    answer(batch)
                })
            })
        };
        flush_started.recv_timeout(ANSWER_DEADLINE).unwrap();
        let second = {
            let coord = Arc::clone(&coord);
            thread::spawn(move || {
                coord.enqueue_and_wait(QueuedProduce::new(2, 1, sample_request(2)), answer)
            })
        };
        let deadline = Instant::now() + ANSWER_DEADLINE;
        while coord.queued_requests() < 1 {
            assert!(Instant::now() < deadline, "request 2 was never queued");
            thread::sleep(Duration::from_millis(1));
        }
        let mut called = false;
        let refused = coord.enqueue_and_wait_ordered(
            QueuedProduce::new(3, 1, sample_request(3)),
            || called = true,
            |_, _| unreachable!("a refused request flushes nothing"),
        );
        assert!(
            matches!(&refused.message, Message::Error(error) if error.code == ErrorCode::Overloaded),
            "{refused:?}"
        );
        assert!(
            !called,
            "the hook was called for a request that was never queued"
        );
        release.send(()).unwrap();
        first.join().unwrap();
        second.join().unwrap();
    }

    /// #596: a hook that panics must not take the lead with it. The request
    /// leads (the queue was empty), so a panic that left at once would leave
    /// `flushing` set with nobody flushing, and every later request on the
    /// range would wait forever. The panic is still raised, after the answer.
    ///
    /// Red without the `catch_unwind`: request 2 is unanswered at the
    /// deadline.
    #[test]
    fn a_panic_in_the_hook_still_flushes_the_group_and_passes_the_lead() {
        let coord = Arc::new(GroupCommitCoordinator::new(zero_delay()).unwrap());
        let flushed = AtomicU64::new(0);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            coord.enqueue_and_wait_ordered(
                QueuedProduce::new(1, 1, sample_request(1)),
                || panic!("the hook under test panicked"),
                |batch, _stage| {
                    flushed.fetch_add(1, Ordering::SeqCst);
                    answer(batch)
                },
            )
        }));
        assert!(outcome.is_err(), "the panic reaches the caller");
        assert_eq!(
            flushed.load(Ordering::SeqCst),
            1,
            "the request was queued, so its group is flushed"
        );
        let (done, answered) = std::sync::mpsc::channel();
        {
            let coord = Arc::clone(&coord);
            thread::spawn(move || {
                let frame =
                    coord.enqueue_and_wait(QueuedProduce::new(2, 1, sample_request(2)), answer);
                done.send(frame).unwrap();
            });
        }
        let frame = answered
            .recv_timeout(ANSWER_DEADLINE)
            .expect("request 2 was unanswered: the lead left with the panic");
        assert_eq!(frame.request_id, 2);
    }

    fn is_retryable_storage_error(frame: &WireFrame, request_id: u64) -> bool {
        frame.request_id == request_id
            && matches!(
                &frame.message,
                Message::Error(error) if error.code == ErrorCode::Storage && error.retryable
            )
    }

    /// Found while merging #780: a leader whose flush panicked never
    /// answered the rest of its group and never passed the lead, so every
    /// other member, and every later request on the range, waited forever.
    /// Now the panic still reaches the leader's own thread, and every other
    /// member is answered with a retryable error.
    #[test]
    fn a_panic_in_the_flush_answers_every_other_member_and_passes_the_lead() {
        let answered = second_group_outcomes(|_| panic!("the flush under test panicked"));
        let panicked: Vec<_> = answered
            .iter()
            .filter(|(_, outcome)| outcome.is_err())
            .collect();
        assert_eq!(
            panicked.len(),
            1,
            "only the group's leader runs the flush, so only it panics: {answered:?}"
        );
        assert!(panicked[0]
            .1
            .as_ref()
            .unwrap_err()
            .contains("the flush under test panicked"));
        for (request_id, outcome) in &answered {
            if let Ok(frame) = outcome {
                assert!(
                    is_retryable_storage_error(frame, *request_id),
                    "request {request_id} was answered with a retryable storage error, \
                     not {frame:?}"
                );
            }
        }
    }

    /// Found while merging #780: a flush that returned fewer frames than its
    /// group had members left the members past the last frame waiting
    /// forever in a release build (and panicked the leader on a debug
    /// assertion in a debug one). Now each is answered with a retryable
    /// error, and the others get their own frames.
    #[test]
    fn a_flush_short_of_frames_answers_the_members_it_left_out() {
        let answered = second_group_outcomes(|batch| answer(&batch[..1]));
        let mut served = 0;
        let mut refused = 0;
        for (request_id, outcome) in &answered {
            let frame = outcome
                .as_ref()
                .unwrap_or_else(|message| panic!("request {request_id} panicked: {message}"));
            if matches!(frame.message, Message::ProduceResponse(_)) {
                assert_eq!(frame.request_id, *request_id);
                served += 1;
            } else {
                assert!(
                    is_retryable_storage_error(frame, *request_id),
                    "request {request_id} was answered with a retryable storage error, \
                     not {frame:?}"
                );
                refused += 1;
            }
        }
        assert_eq!(
            (served, refused),
            (1, 1),
            "the flush answered the first member of the group of two only: {answered:?}"
        );
    }

    /// D1 (#752), a guard: a request alone in the queue is flushed at once
    /// when the window is zero (natural batching), where the 5 ms default
    /// holds every solo request for the whole window. The best of five, so
    /// one preempted run cannot fail it.
    #[test]
    fn a_lone_request_is_not_delayed_by_the_window() {
        let lone = |config: GroupCommitConfig| {
            let coord = GroupCommitCoordinator::new(config).unwrap();
            (0..5u64)
                .map(|index| {
                    let started = Instant::now();
                    coord.enqueue_and_wait(
                        QueuedProduce::new(index, 1, sample_request(index)),
                        answer,
                    );
                    started.elapsed()
                })
                .min()
                .unwrap()
        };
        let windowed = lone(GroupCommitConfig::default());
        assert!(
            windowed >= Duration::from_millis(5),
            "the 5 ms default holds a lone request for its window: {windowed:?}"
        );
        let natural = lone(zero_delay());
        assert!(
            natural < Duration::from_millis(5),
            "with no window a lone request must not wait: {natural:?}"
        );
    }

    /// Defect 1 (#752, D7): the thread that leads a group is answered as
    /// soon as ITS group is flushed, not after it has gone on to flush every
    /// group that queued behind it. Six producers keep the queue busy, each
    /// re-joining 5 ms after its answer, so the queue is never empty when a
    /// group ends. Before the fix the first leader kept leading until a
    /// lull, which here never comes before the producers stop: its own
    /// append, flushed in the first group, was answered only after every
    /// group the run flushed, and in a node after up to the gateway's 30 s
    /// produce timeout. Groups hold three requests, so the six producers
    /// form two cohorts that keep each other's groups queued.
    ///
    /// Judged by how many groups had finished when the first leader was
    /// answered, not by a wall-clock bound: the runners' sleep and wake-up
    /// granularity differs (a macOS runner overshoots a 20 ms sleep by
    /// enough to fail a 100 ms bound, #724), while the defect shows as
    /// every group of the run finishing before the leader is answered.
    #[test]
    fn the_leader_is_answered_before_it_starts_another_group() {
        const GROUP: Duration = Duration::from_millis(20);
        // Groups the run must flush for the test to mean anything.
        const BUSY: u64 = 10;
        // Three requests a group: six producers form two cohorts, and the
        // one answered at the end of a group re-joins while the other's
        // group runs, so the queue is never empty when a group ends.
        let coord = Arc::new(
            GroupCommitCoordinator::new(GroupCommitConfig {
                max_records: 3,
                ..zero_delay()
            })
            .unwrap(),
        );
        let first_flush_started = Arc::new(std::sync::Barrier::new(2));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flushes = Arc::new(AtomicU64::new(0));
        // Groups whose flush has finished.
        let finished = Arc::new(AtomicU64::new(0));

        let leader = {
            let coord = Arc::clone(&coord);
            let first_flush_started = Arc::clone(&first_flush_started);
            let flushes = Arc::clone(&flushes);
            let finished = Arc::clone(&finished);
            thread::spawn(move || {
                let started = Instant::now();
                coord.enqueue_and_wait(QueuedProduce::new(1, 1, sample_request(1)), |batch| {
                    if flushes.fetch_add(1, Ordering::SeqCst) == 0 {
                        first_flush_started.wait();
                    }
                    thread::sleep(GROUP);
                    let answers = answer(batch);
                    finished.fetch_add(1, Ordering::SeqCst);
                    answers
                });
                // How many groups had finished when this leader was answered.
                (finished.load(Ordering::SeqCst), started.elapsed())
            })
        };
        first_flush_started.wait();
        let producers: Vec<_> = (0..6u64)
            .map(|index| {
                let coord = Arc::clone(&coord);
                let stop = Arc::clone(&stop);
                let flushes = Arc::clone(&flushes);
                let finished = Arc::clone(&finished);
                thread::spawn(move || {
                    while !stop.load(Ordering::SeqCst) {
                        coord.enqueue_and_wait(
                            QueuedProduce::new(100 + index, 1, sample_request(100 + index)),
                            |batch| {
                                flushes.fetch_add(1, Ordering::SeqCst);
                                thread::sleep(GROUP);
                                let answers = answer(batch);
                                finished.fetch_add(1, Ordering::SeqCst);
                                answers
                            },
                        );
                        thread::sleep(Duration::from_millis(5));
                    }
                })
            })
            .collect();
        // Run until the producers have flushed enough groups, however long
        // a runner's sleeps take to get there.
        let deadline = Instant::now() + Duration::from_secs(20);
        while finished.load(Ordering::SeqCst) < BUSY && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        stop.store(true, Ordering::SeqCst);
        let (finished_when_answered, leader_latency) = leader.join().unwrap();
        for producer in producers {
            producer.join().unwrap();
        }
        let total = finished.load(Ordering::SeqCst);
        assert!(
            total >= BUSY,
            "the producers must have kept the queue busy for the test to mean anything: \
             {total} groups flushed in 20 s"
        );
        // Its own group, and at most one more another leader finished
        // before this thread was scheduled to return. Leading on would have
        // finished every group of the run first.
        assert!(
            finished_when_answered <= 2,
            "the first leader's own append was flushed in the first group, and it was \
             answered only after {finished_when_answered} of the run's {total} groups had \
             finished ({leader_latency:?}): it kept leading the groups queued behind it \
             instead of answering itself"
        );
    }

    /// E3 (#752): a staged flush hands the lead on when its replicate
    /// stage begins, so the next group's local stage runs while it
    /// replicates; the second stages run one at a time, in ticket order;
    /// and a third group does not start while two are in flight. Groups
    /// hold one request each. Before the change a group held the lead until
    /// it was answered, so group 2 could not start its local stage while
    /// group 1 replicated.
    ///
    /// Groups 1 and 2 each wait at their own gate in their replicate stage,
    /// released by the test in turn, so every step below is reached by
    /// waiting for it and none by timing. An earlier version gated group 1
    /// only: group 2's replicate stage then ran straight through, and group
    /// 3 was sealed after group 2 had already finished whenever its thread
    /// was scheduled late, so the overlap count read 1 on a loaded runner.
    /// The count was right (group 3 had overlapped nothing); the test did
    /// not make the overlap happen.
    #[test]
    fn a_staged_group_hands_on_the_lead_at_its_replicate_turn_and_keeps_two_in_flight() {
        let coord = Arc::new(
            GroupCommitCoordinator::new(GroupCommitConfig {
                max_records: 1,
                ..zero_delay()
            })
            .unwrap(),
        );
        let events: Arc<Mutex<Vec<String>>> = Arc::default();
        // One gate per held group: a group in its replicate stage waits at
        // its gate until the test drops the guard.
        let gates: Arc<[Mutex<()>; 2]> = Arc::new([Mutex::new(()), Mutex::new(())]);
        let held_first = gates[0].lock().unwrap();
        let held_second = gates[1].lock().unwrap();
        let seen = |events: &Mutex<Vec<String>>, what: &str| {
            events.lock().unwrap().iter().any(|event| event == what)
        };
        let await_until = |what: &str, condition: &dyn Fn() -> bool| {
            let deadline = Instant::now() + ANSWER_DEADLINE;
            while !condition() {
                assert!(
                    Instant::now() < deadline,
                    "{what} did not happen within {ANSWER_DEADLINE:?}; events: {:?}",
                    events.lock().unwrap()
                );
                thread::sleep(Duration::from_millis(1));
            }
        };
        let await_event = |what: &str| await_until(what, &|| seen(&events, what));
        let send = |request_id: u64| {
            let coord = Arc::clone(&coord);
            let events = Arc::clone(&events);
            let gates = Arc::clone(&gates);
            thread::spawn(move || {
                coord.enqueue_and_wait_staged(
                    QueuedProduce::new(request_id, 1, sample_request(request_id)),
                    |batch, stage| {
                        let id = batch[0].request_id;
                        events.lock().unwrap().push(format!("local {id}"));
                        stage.appended();
                        stage.begin_replicate();
                        events.lock().unwrap().push(format!("replicate {id}"));
                        if let Some(gate) = usize::try_from(id - 1).ok().and_then(|i| gates.get(i))
                        {
                            drop(gate.lock().unwrap());
                        }
                        events.lock().unwrap().push(format!("done {id}"));
                        answer(batch)
                    },
                )
            })
        };

        let first = send(1);
        await_event("replicate 1");
        let second = send(2);
        // The handoff: group 2's local stage runs while group 1 replicates.
        await_event("local 2");
        // Group 2 cannot take its turn while group 1 waits at its gate; a
        // pause can only miss a violation here, never invent one.
        thread::sleep(Duration::from_millis(50));
        assert!(
            !seen(&events, "replicate 2"),
            "group 2 began replicating before group 1 finished: {:?}",
            events.lock().unwrap()
        );
        assert_eq!(coord.metrics().overlapped_total(), 1);
        let third = send(3);
        await_until("request 3 being queued", &|| coord.queued_requests() == 1);
        thread::sleep(Duration::from_millis(50));
        assert!(
            !seen(&events, "local 3"),
            "a third group started while two were in flight: {:?}",
            events.lock().unwrap()
        );
        assert_eq!(coord.groups_in_flight(), MAX_GROUPS_IN_FLIGHT);

        // Group 1 finishes; group 2 takes its turn and waits at its own
        // gate, and group 3 is sealed while it does.
        drop(held_first);
        await_event("replicate 2");
        await_event("local 3");
        assert_eq!(
            coord.metrics().overlapped_total(),
            2,
            "groups 2 and 3 were each sealed while the group before them replicated"
        );
        assert_eq!(coord.groups_in_flight(), MAX_GROUPS_IN_FLIGHT);

        drop(held_second);
        for (thread, request_id) in [(first, 1), (second, 2), (third, 3)] {
            assert_eq!(thread.join().unwrap().request_id, request_id);
        }
        let events = events.lock().unwrap().clone();
        let at = |what: &str| {
            events
                .iter()
                .position(|event| event == what)
                .unwrap_or_else(|| panic!("`{what}` never happened: {events:?}"))
        };
        assert!(
            at("done 1") < at("replicate 2") && at("done 2") < at("replicate 3"),
            "the replicate stages ran one at a time, in order: {events:?}"
        );
        assert!(
            at("done 1") < at("local 3"),
            "group 3 started only once group 1 had left: {events:?}"
        );
        assert_eq!(coord.metrics().overlapped_total(), 2);
        assert_eq!(coord.groups_in_flight(), 0);
    }

    /// D8 (#752): a group is homogeneous in durability. A member whose
    /// durability differs from the group's first seals the group before it
    /// and starts its own, in queue order, so no member is acknowledged at
    /// a durability weaker than it asked for. Before the fix a group took
    /// `batch[0]`'s durability for every member.
    #[test]
    fn a_group_never_mixes_durabilities() {
        let coord = Arc::new(GroupCommitCoordinator::new(zero_delay()).unwrap());
        let hold = Arc::new(Mutex::new(()));
        let held = hold.lock().unwrap();
        type Groups = Vec<Vec<(u64, Durability)>>;
        let groups: Arc<Mutex<Groups>> = Arc::default();
        let flush = {
            let hold = Arc::clone(&hold);
            let groups = Arc::clone(&groups);
            move |batch: &[QueuedProduce]| {
                let _hold = hold.lock().unwrap();
                groups.lock().unwrap().push(
                    batch
                        .iter()
                        .map(|item| (item.request_id, item.request.durability))
                        .collect(),
                );
                answer(batch)
            }
        };
        let durable = |request_id: u64, durability: Durability| {
            let mut request = sample_request(request_id);
            request.durability = durability;
            QueuedProduce::new(request_id, 1, request)
        };
        let mut threads = Vec::new();
        // The first holds the flush; the next three queue behind it.
        for (request_id, durability) in [
            (1, Durability::Quorum),
            (2, Durability::Quorum),
            (3, Durability::LocalFsync),
            (4, Durability::Quorum),
        ] {
            let coord = Arc::clone(&coord);
            let flush = flush.clone();
            let item = durable(request_id, durability);
            threads.push(thread::spawn(move || coord.enqueue_and_wait(item, flush)));
            thread::sleep(Duration::from_millis(30));
        }
        drop(held);
        for thread in threads {
            assert!(matches!(
                thread.join().unwrap().message,
                Message::ProduceResponse(_)
            ));
        }
        let groups = groups.lock().unwrap();
        for group in groups.iter() {
            assert!(
                group
                    .iter()
                    .all(|(_, durability)| *durability == group[0].1),
                "a group mixed durabilities: {group:?} (all groups: {groups:?})"
            );
        }
        let order: Vec<u64> = groups.iter().flatten().map(|(id, _)| *id).collect();
        assert_eq!(order, [1, 2, 3, 4], "queue order is kept across the split");
    }
}

/// Every interleaving of a small model of the coordinator (#752): lost
/// wake-ups and a lead handed to nobody would show as a deadlock, which loom
/// reports; an answer delivered to the wrong waiter or twice would fail the
/// assertions. Natural batching (no window), so no timed wait is involved.
///
/// Run with
/// `RUSTFLAGS="--cfg vtop_loom" cargo test -p vtop-broker --lib --release loom_model`.
#[cfg(all(test, vtop_loom))]
mod loom_model {
    use super::*;
    use uuid::Uuid;
    use vtop_protocol::{Durability, ProduceRecord, ProduceResponse, RangeIdentity};

    fn item(request_id: u64) -> QueuedProduce {
        QueuedProduce::new(
            request_id,
            1,
            ProduceRequest {
                range: RangeIdentity {
                    topic: "t".to_owned(),
                    topic_epoch: 1,
                    range_id: Uuid::from_u128(1),
                    range_generation: 0,
                },
                fencing_epoch: 1,
                producer_id: Uuid::from_u128(u128::from(request_id)),
                producer_epoch: 1,
                first_sequence: 0,
                durability: Durability::Quorum,
                records: vec![ProduceRecord {
                    timestamp_millis: 1,
                    key: Vec::new(),
                    value: Vec::new(),
                }],
            },
        )
    }

    /// Answers each member with its own request id as the offset, so a
    /// misdelivered answer is visible.
    fn echo(batch: &[QueuedProduce]) -> Vec<WireFrame> {
        batch
            .iter()
            .map(|item| WireFrame {
                request_id: item.request_id,
                stream_id: item.stream_id,
                message: Message::ProduceResponse(ProduceResponse {
                    outcomes: Vec::new(),
                    committed_next_offset: item.request_id,
                }),
            })
            .collect()
    }

    fn answered_with_its_own(frame: WireFrame, request_id: u64) {
        assert_eq!(frame.request_id, request_id);
        match frame.message {
            Message::ProduceResponse(response) => {
                assert_eq!(response.committed_next_offset, request_id)
            }
            other => panic!("request {request_id} was not answered: {other:?}"),
        }
    }

    #[test]
    fn three_producers_are_each_answered_once_and_the_lead_is_never_lost() {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(3);
        builder.check(|| {
            let coord = Arc::new(
                GroupCommitCoordinator::new(GroupCommitConfig {
                    max_delay: Duration::ZERO,
                    ..GroupCommitConfig::default()
                })
                .unwrap(),
            );
            let others: Vec<_> = [2u64, 3]
                .into_iter()
                .map(|request_id| {
                    let coord = Arc::clone(&coord);
                    loom::thread::spawn(move || {
                        answered_with_its_own(
                            coord.enqueue_and_wait(item(request_id), echo),
                            request_id,
                        )
                    })
                })
                .collect();
            answered_with_its_own(coord.enqueue_and_wait(item(1), echo), 1);
            for other in others {
                other.join().unwrap();
            }
            let state = coord.state.lock().unwrap();
            assert!(state.pending.is_empty(), "every request was taken");
            assert!(
                !state.flushing,
                "the lead was given up once the queue emptied"
            );
            assert_eq!(coord.metrics().requests_total(), 3);
        });
    }

    /// A flush that leaves its group's last member without a frame (found
    /// while merging #780): in every interleaving each request is answered
    /// once, with its own frame or a retryable storage error under its own
    /// request id, and the lead is never lost.
    #[test]
    fn a_flush_short_of_frames_still_answers_everyone_and_passes_the_lead() {
        fn short(batch: &[QueuedProduce]) -> Vec<WireFrame> {
            echo(&batch[..batch.len() - 1])
        }
        fn answered(frame: WireFrame, request_id: u64) {
            assert_eq!(frame.request_id, request_id);
            match frame.message {
                Message::ProduceResponse(response) => {
                    assert_eq!(response.committed_next_offset, request_id)
                }
                Message::Error(error) => {
                    assert_eq!(error.code, ErrorCode::Storage);
                    assert!(error.retryable);
                }
                other => panic!("request {request_id} was answered with {other:?}"),
            }
        }
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(3);
        builder.check(|| {
            let coord = Arc::new(
                GroupCommitCoordinator::new(GroupCommitConfig {
                    max_delay: Duration::ZERO,
                    ..GroupCommitConfig::default()
                })
                .unwrap(),
            );
            let others: Vec<_> = [2u64, 3]
                .into_iter()
                .map(|request_id| {
                    let coord = Arc::clone(&coord);
                    loom::thread::spawn(move || {
                        answered(coord.enqueue_and_wait(item(request_id), short), request_id)
                    })
                })
                .collect();
            answered(coord.enqueue_and_wait(item(1), short), 1);
            for other in others {
                other.join().unwrap();
            }
            let state = coord.state.lock().unwrap();
            assert!(state.pending.is_empty(), "every request was taken");
            assert!(
                !state.flushing,
                "the lead was given up once the queue emptied"
            );
        });
    }

    /// The staged flush (#752, E3): a group hands the lead on when its
    /// replicate stage begins. In every interleaving of three producers,
    /// each request is answered once with its own frame, no two leaders run
    /// a local stage at once, the replicate stages run in the order the
    /// local stages appended, at most two groups are in flight, and the
    /// lead is given up once the queue empties (no lost wake-up: a waiter
    /// left asleep is a deadlock loom reports). A preemption bound of 2 keeps
    /// the model inside the CI job's budget; the handoff it checks needs one.
    #[test]
    fn staged_groups_overlap_in_order_with_one_leader_and_two_in_flight() {
        use loom::sync::atomic::AtomicUsize;

        struct Log {
            next_offset: u64,
            replicated: Vec<u64>,
        }

        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(2);
        builder.check(|| {
            let coord = Arc::new(
                GroupCommitCoordinator::new(GroupCommitConfig {
                    max_delay: Duration::ZERO,
                    ..GroupCommitConfig::default()
                })
                .unwrap(),
            );
            // The broker's state lock, and the order the replicate stages ran.
            let log = Arc::new(Mutex::new(Log {
                next_offset: 0,
                replicated: Vec::new(),
            }));
            let leaders = Arc::new(AtomicUsize::new(0));
            let produce = |request_id: u64| {
                let coord = Arc::clone(&coord);
                let log = Arc::clone(&log);
                let leaders = Arc::clone(&leaders);
                move || {
                    let frame = coord.enqueue_and_wait_staged(item(request_id), |batch, stage| {
                        assert_eq!(
                            leaders.fetch_add(1, Ordering::SeqCst),
                            0,
                            "two leaders ran a local stage at once"
                        );
                        let base = {
                            let mut log = log.lock().unwrap();
                            let base = log.next_offset;
                            log.next_offset += batch.len() as u64;
                            stage.appended();
                            base
                        };
                        // The lead is still held here; it passes inside
                        // `begin_replicate`.
                        leaders.fetch_sub(1, Ordering::SeqCst);
                        stage.begin_replicate();
                        assert!(
                            coord.groups_in_flight() <= MAX_GROUPS_IN_FLIGHT,
                            "more than {MAX_GROUPS_IN_FLIGHT} groups in flight"
                        );
                        log.lock().unwrap().replicated.push(base);
                        echo(batch)
                    });
                    answered_with_its_own(frame, request_id);
                }
            };
            let others: Vec<_> = [2u64, 3]
                .into_iter()
                .map(|request_id| loom::thread::spawn(produce(request_id)))
                .collect();
            produce(1)();
            for other in others {
                other.join().unwrap();
            }
            let log = log.lock().unwrap();
            assert_eq!(log.next_offset, 3, "every request was appended once");
            assert!(
                log.replicated.windows(2).all(|pair| pair[0] < pair[1]),
                "the replicate stages ran out of offset order: {:?}",
                log.replicated
            );
            let state = coord.state.lock().unwrap();
            assert!(state.pending.is_empty(), "every request was taken");
            assert!(
                !state.flushing,
                "the lead was given up once the queue emptied"
            );
            assert_eq!(state.in_flight, 0, "every group was retired");
            assert_eq!(state.serving, state.next_ticket, "every ticket was served");
            assert!(!state.replicating);
        });
    }
}
