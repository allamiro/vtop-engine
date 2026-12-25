//! What the engine reads of a Kafka source while its memory is full.
//!
//! A buffer is held for each topic partition until it is sealed, and nothing
//! bounded the sum over the partitions: 500 partitions with a backlog of
//! 10 MB each are 5 GB before the first of them reaches `max_batch_age_seconds`.
//! Now one budget covers what is buffered and what is in flight, the width
//! times `batching.max_bytes`:
//!
//! - A pass ends once the budget is used up (`limit_next_pass_bytes`), so it is
//!   passed by one record at most.
//! - At the budget reading is HELD: no pass is made until an eighth of it is
//!   free again. Everything else goes on: buffers are sealed on their age,
//!   batches settle, other source types are read. The consumer is assigned its
//!   partitions and is in no group session, so a hold of any length causes no
//!   rebalance, and it reads on where it was.
//! - While held, the largest buffers are sealed early until what stays
//!   buffered is half the budget, never more at once than the pipeline takes.
//!   The largest first: that frees the most for each object, and a quiet
//!   partition keeps its small buffer until its age.
//! - A window being rebuilt (#626) is not sealed before its recorded end. More
//!   of them can be begun than fit: a start after a release without this bound
//!   finds one for each partition, and in an outage each partition's window
//!   fails in its turn. Once they leave too little room to read, the
//!   largest are given up as rebuilds until half the budget stays, and are
//!   sealed as they are.
//!
//! Files and spools are bounded by [`Engine::file_read_room`].

use super::*;
use vtop_adapters::base::held_bytes;

/// How often the operator is told that reading is held, over a hold or a run of
/// them, and how long without one ends a run.
const TELL_EVERY: Duration = Duration::from_secs(600);

/// Whether reading one source type is held.
#[derive(Default)]
pub(super) struct MemoryHold {
    held: bool,
    /// When the run of holds began, and when reading was last held in it. A
    /// backlog holds and releases reading many times a minute.
    run: Option<(Instant, Instant)>,
    /// Whether the operator was told of this run.
    told: bool,
    /// When the operator was last told of any.
    told_at: Option<Instant>,
}

/// What the operator is to be told of a [`MemoryHold`].
#[derive(Debug, PartialEq, Eq)]
pub(super) enum HoldNews {
    /// Reading is held, and has been on and off for this long.
    Held(Duration),
    /// The run of holds is over, after this long.
    Over(Duration),
}

impl MemoryHold {
    pub(super) fn observe(&mut self, held: usize, budget: usize, now: Instant) -> Option<HoldNews> {
        // Held until an eighth is free: a pass for the few bytes one small
        // batch gave back would cost as much as one that reads a hundred MiB.
        let free = if self.held { budget / 8 } else { 0 };
        self.held = held.saturating_add(free) >= budget;
        let since = |at: Instant| now.saturating_duration_since(at);
        if self.held {
            let (began, last) = self.run.get_or_insert((now, now));
            *last = now;
            let began = *began;
            if self.told_at.is_none_or(|at| since(at) >= TELL_EVERY) {
                self.told = true;
                self.told_at = Some(now);
                return Some(HoldNews::Held(since(began)));
            }
        } else if let Some((began, last)) = self.run {
            if held < budget / 2 || since(last) >= TELL_EVERY {
                self.run = None;
                return std::mem::take(&mut self.told).then(|| HoldNews::Over(since(began)));
            }
        }
        None
    }
}

/// Whether this bound is the one that applies to `source_type`.
fn is_bounded_here(source_type: &SourceType) -> bool {
    match source_type {
        SourceType::Kafka => true,
        // `limit_next_pass`, with a bound on the files as well.
        SourceType::File | SourceType::SyslogSpool => false,
    }
}

/// What `records` of `payload` bytes together count against the budget.
pub(super) fn counted_bytes(source_type: &SourceType, records: usize, payload: usize) -> usize {
    if is_bounded_here(source_type) {
        held_bytes(records, payload)
    } else {
        payload
    }
}

impl PendingBuffer {
    fn counted_bytes(&self) -> usize {
        counted_bytes(
            &self.source.source_type,
            self.batcher.len(),
            self.batcher.byte_len(),
        )
    }
}

impl Engine {
    /// The bytes that may be buffered and in flight together. By the configured
    /// width and not the one the controller is at (#102): a store that asks for
    /// less must not have what is buffered cut into smaller objects, which are
    /// more requests.
    pub(super) fn memory_budget(&self) -> usize {
        self.configured_width()
            .saturating_mul(self.config.batching.max_bytes.max(1))
    }

    fn buffers_of<'a>(
        &'a self,
        source_type: &'a SourceType,
    ) -> impl Iterator<Item = (&'a (SourceType, String), &'a PendingBuffer)> {
        self.pending
            .iter()
            .filter(move |((of, _), buf)| of == source_type && !buf.is_empty())
    }

    /// Bytes of `source_type` buffered and in flight.
    pub(super) fn memory_held(&self, source_type: &SourceType) -> usize {
        self.buffers_of(source_type)
            .map(|(_, buf)| buf.counted_bytes())
            .fold(self.inflight_bytes(source_type), usize::saturating_add)
    }

    /// Whether to read nothing of `source_type` now. `sealed` is what this
    /// cycle has taken out of the buffers and not yet put in flight.
    ///
    /// `process-once` is not held: it makes one pass, which its topic budgets
    /// and `source_poll_wait_ms` end.
    pub(super) fn hold_reading(
        &mut self,
        source_type: &SourceType,
        force_flush: bool,
        sealed: &[PendingBuffer],
    ) -> bool {
        if !is_bounded_here(source_type) || (force_flush && !self.shutting_down) {
            return false;
        }
        let budget = self.memory_budget();
        let held = sealed
            .iter()
            .map(PendingBuffer::counted_bytes)
            .fold(self.memory_held(source_type), usize::saturating_add);
        let hold = self.memory_holds.entry(source_type.clone()).or_default();
        let news = hold.observe(held, budget, Instant::now());
        let is_held = hold.held;
        match news {
            Some(HoldNews::Held(over)) => {
                let partitions = self.buffers_of(source_type).count();
                let in_flight = self.inflight.get(source_type).map_or(0, VecDeque::len);
                tracing::warn!(
                    event = "source_read_held",
                    source_type = %source_type,
                    held_bytes = held,
                    budget_bytes = budget,
                    buffers = partitions,
                    batches_in_flight = in_flight,
                    seconds = over.as_secs(),
                    "reading is held for memory: {held} bytes of {source_type} records are \
                     buffered or being archived, and the budget (upload width x \
                     batching.max_bytes) is {budget}. The largest buffers are sealed early, \
                     and reading goes on as batches are archived; nothing is lost. A backlog \
                     does this. If it lasts and the lag grows, either the store is slow, or \
                     the budget is small for {partitions} buffers, which makes objects small \
                     and the store busy with their number: raise \
                     batching.max_concurrent_batches or batching.max_bytes if the host has \
                     the memory. Said again every 10 minutes. vtop_source_held_bytes and \
                     vtop_source_read_held show it"
                );
            }
            Some(HoldNews::Over(after)) => tracing::info!(
                event = "source_read_resumed",
                source_type = %source_type,
                held_bytes = held,
                budget_bytes = budget,
                seconds = after.as_secs(),
                "reading is no longer held for memory"
            ),
            None => {}
        }
        is_held
    }

    /// Tell the adapter how much its next pass may add.
    pub(super) fn limit_pass_bytes(
        &self,
        adapter: &mut dyn SourceAdapter,
        source_type: &SourceType,
        force_flush: bool,
    ) {
        if is_bounded_here(source_type) {
            let room = self
                .memory_budget()
                .saturating_sub(self.memory_held(source_type));
            let bounded = !force_flush || self.shutting_down;
            adapter.limit_next_pass_bytes(bounded.then_some(room));
        }
    }

    /// The buffers to seal because reading is held, beside those in `sealed`,
    /// which are sealed anyway. `taken` is how many more batches this cycle has
    /// already cut.
    pub(super) fn sealed_for_memory(
        &self,
        source_type: &SourceType,
        sealed: &[(SourceType, String)],
        taken: usize,
    ) -> Vec<(SourceType, String)> {
        let sealed: std::collections::HashSet<_> = sealed.iter().collect();
        let mut buffers: Vec<_> = self
            .buffers_of(source_type)
            .filter(|(key, _)| !sealed.contains(key))
            .map(|(key, buf)| (buf.counted_bytes(), key, buf.rebuilding()))
            .collect();
        let mut left: usize = buffers.iter().map(|(bytes, ..)| bytes).sum();
        let batches =
            self.inflight.get(source_type).map_or(0, VecDeque::len) + taken + sealed.len();
        // One less than stops the cycle until a batch has ended
        // (`inflight_is_full`): the slots are kept busy, and what is not needed
        // yet stays buffered and grows.
        let most = self.upload_width().saturating_mul(2).saturating_sub(1);
        let keep = self.memory_budget() / 2;
        // A window being rebuilt is sealed at its recorded end only (#626).
        buffers.retain(|(.., rebuilding)| !rebuilding);
        buffers.sort_unstable_by(|(a, one, _), (b, other, _)| {
            b.cmp(a).then_with(|| one.1.cmp(&other.1))
        });
        let mut keys = Vec::new();
        for (bytes, key, _) in buffers
            .into_iter()
            .take(most.max(1).saturating_sub(batches))
        {
            if left <= keep {
                break;
            }
            left -= bytes;
            keys.push(key.clone());
        }
        keys
    }

    /// Reading is held, and the windows being rebuilt (#626) would hold it with
    /// everything else sealed and archived: none of them would ever get to its
    /// end. The largest are given up as rebuilds until half the budget stays,
    /// and are then sealed like other buffers. All at once: one for each time
    /// the pipeline had run empty would make the upload width 1 for as long as
    /// a backlog of such windows lasts.
    pub(super) fn release_rebuilds_for_memory(&mut self, source_type: &SourceType) {
        let budget = self.memory_budget();
        let mut windows: Vec<_> = self
            .buffers_of(source_type)
            .filter(|(_, buf)| buf.rebuilding())
            .map(|(key, buf)| (buf.counted_bytes(), key.clone()))
            .collect();
        let mut left: usize = windows.iter().map(|(bytes, _)| bytes).sum();
        if left.saturating_add(budget / 8) < budget {
            return;
        }
        windows.sort_unstable_by(|(a, one), (b, other)| b.cmp(a).then_with(|| one.1.cmp(&other.1)));
        let mut released = Vec::new();
        for (bytes, key) in windows {
            if left <= budget / 2 {
                break;
            }
            left -= bytes;
            let Some(buf) = self.pending.get_mut(&key) else {
                continue;
            };
            let bounds = buf.batcher.first_marker().cloned();
            let bounds = bounds.zip(buf.rebuild_end.take());
            if let Some(window) = bounds.and_then(|(start, end)| self.unbind_rebuild(&start, end)) {
                let (tenant, format) = self.replay_labels(source_type, window.source());
                crate::rebuild::count_released_for_memory([
                    tenant.as_str(),
                    source_type.as_str(),
                    format,
                ]);
                released.push(window);
            }
        }
        crate::rebuild::say_released_for_memory(&released, budget);
    }

    /// Whether nothing more is read of `source_type` for now: its memory is
    /// full, or as many batches are in flight as may be.
    pub(super) fn is_reading_held(&self, source_type: &SourceType) -> bool {
        let hold = self.memory_holds.get(source_type);
        hold.is_some_and(|hold| hold.held) || self.inflight_is_full(source_type)
    }

    /// Publish what is held of `source_type`, and whether that stops reading.
    pub(super) fn export_held(&self, source_type: &SourceType) {
        if let Some(mx) = telemetry::metrics() {
            let of = [source_type.as_str()];
            let held = self.is_reading_held(source_type);
            let bytes = i64::try_from(self.memory_held(source_type)).unwrap_or(i64::MAX);
            mx.source_held_bytes.with_label_values(&of).set(bytes);
            mx.source_read_held
                .with_label_values(&of)
                .set(i64::from(held));
        }
    }
}
