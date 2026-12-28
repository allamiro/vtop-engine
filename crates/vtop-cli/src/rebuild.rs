//! Replays that rebuild the window an earlier attempt sealed (#626).
//!
//! #688 made the same bytes resolve to the same object key: a replay that
//! produces the bytes an earlier attempt uploaded finds that object and
//! reuses it. The key also carries the time partition, and the partition is
//! taken from the instant the window's contents were fixed. A replay sealed
//! in a later hour therefore named another key for the same bytes, and wrote
//! a second object.
//!
//! What a failed window was is recorded here: its range, the instant it was
//! sealed and, where the ledger recorded one, the digest of the object the
//! earlier attempt uploaded. While the engine runs the record comes from
//! memory; after a restart from the ledger row recovery claims, which carries
//! the seal instant since #626 (`BatchRecord::sealed_at`). When a window that
//! covers exactly a recorded range is drained, it is sealed at the recorded
//! instant, so it is filed under the same hour and names the same key, and
//! what it came to is counted in `vtop_replay_rebuilds_total`.
//!
//! Nothing here parses an object key (#688): the key is derived again, from
//! the recorded instant, by the same code that derived it the first time.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use vtop_core::telemetry;
use vtop_core::types::{ProgressMarker, SourceType};
use vtop_state::BatchRecord;

use crate::engine::{
    end_position, generation_of, other_topic_incarnation, proven_other, start_position, unit_key,
};

/// How many recorded windows one source unit keeps. A window is forgotten
/// when a window at or above its start is drained, so the records of a unit
/// that is read again never accumulate; this bounds the rest (a unit whose
/// rewind was refused, or that is never read again).
const MAX_RECORDED_PER_UNIT: usize = 1024;

/// How many recorded windows the engine keeps in all. A unit that is never
/// read again (a deleted topic, a path dropped from the config, a file
/// rotated away with no descriptor left) keeps its windows until this
/// evicts the oldest-recorded one.
const MAX_RECORDED: usize = 16 * 1024;

/// A window an earlier attempt sealed and handed back to its source.
#[derive(Debug, Clone)]
pub(crate) struct RecordedWindow {
    /// The first read's start, as the ledger row's `progress_start`.
    pub(crate) start: ProgressMarker,
    /// The last read's end, as the ledger row's `progress_end`.
    pub(crate) end: ProgressMarker,
    /// When the earlier attempt fixed the window's contents; `None` for a row
    /// written before #626, whose replay is filed under the hour it runs in.
    pub(crate) sealed_at: Option<DateTime<Utc>>,
    /// The digest of the object the earlier attempt uploaded, as the ledger
    /// recorded it with OBJECT_UPLOADED; `None` when no object was recorded,
    /// or the batch was not checksummed.
    pub(crate) digest: Option<String>,
    /// The key of the object the earlier attempt uploaded, as the ledger
    /// recorded it with OBJECT_UPLOADED, beside `digest`; `None` when no
    /// object was recorded. A backend that cannot report an absent key
    /// adopts it when it verifies against the rebuilt batch (#773).
    pub(crate) object_uri: Option<String>,
    /// The earlier attempt's batch id, for the operator; `None` when its
    /// ledger row could not be written (#627).
    pub(crate) batch_id: Option<String>,
    /// How many records the window held, when known: for the cap on what a
    /// bounded replay may hold in memory.
    pub(crate) record_count: Option<u64>,
    /// Whether the source agreed to stop the re-read at the window's end
    /// ([`vtop_adapters::base::SourceAdapter::bound_replays`]). A window
    /// that is being rebuilt is held until it reaches that end.
    pub(crate) bounded: bool,
    /// The earlier attempt did not fail: it was read again only because a
    /// range of its unit below it was handed back, so it is held VERIFIED
    /// (or was still on the wire when the range below failed). Recorded so
    /// its re-read is cut where it was and names the object it already has,
    /// rather than being cut again by the thresholds into windows of its own
    /// that duplicate it; reported as such, not as a failure. One that was on
    /// the wire can have failed since: what is lost when a topic is recreated
    /// is told by [`crate::failed_ranges`], not by this.
    pub(crate) above_replay: bool,
}

impl RecordedWindow {
    /// The window a ledger row recorded.
    pub(crate) fn from_row(rec: &BatchRecord) -> Self {
        // A digest without a key is of an object that was not uploaded
        // (`Pipeline::is_covered`).
        let object_uri = recorded_object_uri(rec.object_uri.as_deref());
        Self {
            start: rec.progress_start.clone(),
            end: rec.progress_end.clone(),
            sealed_at: rec.sealed_at.as_deref().and_then(parse_sealed_at),
            digest: recorded_digest(rec.object_sha256.as_deref()).filter(|_| object_uri.is_some()),
            object_uri,
            batch_id: Some(rec.batch_id.clone()),
            record_count: rec.record_count.and_then(|n| u64::try_from(n).ok()),
            bounded: false,
            above_replay: false,
        }
    }

    /// The window of a VERIFIED row held back above a range that is being
    /// read again: see [`RecordedWindow::above_replay`].
    pub(crate) fn held_above_replay(rec: &BatchRecord) -> Self {
        Self {
            above_replay: true,
            ..Self::from_row(rec)
        }
    }

    /// What became of the earlier attempt, for the replay messages.
    fn history(&self) -> String {
        let earlier = self.batch_id.as_deref().unwrap_or("unrecorded");
        if self.above_replay {
            format!("was sealed earlier (batch {earlier}) above a range that was handed back")
        } else {
            format!("failed earlier (batch {earlier})")
        }
    }

    /// The window's range as the replay messages name it.
    pub(crate) fn range(&self) -> String {
        ProgressMarker::spanning(&self.start, &self.end).range_token()
    }

    /// The source the window was read from, for the replay messages.
    pub(crate) fn source(&self) -> &str {
        match &self.start {
            ProgressMarker::Kafka { topic, .. } => topic,
            ProgressMarker::File { path, .. } | ProgressMarker::SyslogSpool { path, .. } => path,
        }
    }

    /// How many bytes the window spans, for a byte-offset source.
    pub(crate) fn span_bytes(&self) -> Option<u64> {
        match &self.start {
            ProgressMarker::Kafka { .. } => None,
            _ => u64::try_from(end_position(&self.end) - start_position(&self.start)).ok(),
        }
    }

    /// Whether a drained window from `start` to `end` is this window: the
    /// same unit (source, partition or file and inode), the same first and
    /// last position, and content not proven to be another.
    fn is(&self, start: &ProgressMarker, end: &ProgressMarker) -> bool {
        unit_key(&self.start) == unit_key(start)
            && start_position(&self.start) == start_position(start)
            && end_position(&self.end) == end_position(end)
            && !proven_other(
                generation_of(&self.start).as_ref(),
                generation_of(start).as_ref(),
            )
            // The bytes ending at the window's end (#620): a file rewritten
            // or replaced at the same inode, shorter than a page, agrees with
            // the recorded window on everything above.
            && !proven_other(self.end.tail_fingerprint(), end.tail_fingerprint())
    }

    /// Whether `other` is the same window: the same unit and range, and
    /// content not proven other.
    fn same_window(&self, other: &RecordedWindow) -> bool {
        self.is(&other.start, &other.end)
    }
}

/// A seal instant as the ledger stores it (RFC 3339). One that does not
/// parse is unknown: its replay is filed as a row from before #626 is.
pub(crate) fn parse_sealed_at(stored: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(stored)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

/// A digest as the ledger stores it: empty when the batch was not
/// checksummed, which is no digest.
pub(crate) fn recorded_digest(stored: Option<&str>) -> Option<String> {
    stored.filter(|d| !d.is_empty()).map(str::to_owned)
}

/// An object key as the ledger stores it: absent until OBJECT_UPLOADED, and
/// empty is no key.
pub(crate) fn recorded_object_uri(stored: Option<&str>) -> Option<String> {
    stored.filter(|u| !u.is_empty()).map(str::to_owned)
}

/// The windows handed back to their sources and not yet read again.
#[derive(Debug, Default)]
pub(crate) struct RecordedWindows {
    /// Per unit, each window with the order it was recorded in.
    by_unit: HashMap<String, Vec<(u64, RecordedWindow)>>,
    next: u64,
    total: usize,
}

impl RecordedWindows {
    /// Record a window that is being handed back. A window already recorded
    /// at the same start is replaced. Only when it is the SAME window (the
    /// same end, content not proven other) does the new record keep what the
    /// earlier one knew and it does not: the digest of the object the
    /// earlier attempt uploaded, and its seal instant. A window with another
    /// end is another window, and inherits nothing.
    pub(crate) fn remember(&mut self, mut window: RecordedWindow) {
        let unit = self.by_unit.entry(unit_key(&window.start)).or_default();
        let start = start_position(&window.start);
        if let Some(i) = unit.iter().position(|(_, w)| {
            start_position(&w.start) == start && !other_topic_incarnation(&w.start, &window.start)
        }) {
            let (_, earlier) = unit.remove(i);
            self.total -= 1;
            if earlier.same_window(&window) {
                if window.digest.is_none() {
                    // The key goes with the digest it was recorded with, so
                    // the pair is never one attempt's key and another's
                    // digest.
                    window.digest = earlier.digest;
                    window.object_uri = earlier.object_uri;
                }
                if window.sealed_at.is_none() {
                    window.sealed_at = earlier.sealed_at;
                }
            }
        }
        let seq = self.next;
        self.next += 1;
        unit.push((seq, window));
        self.total += 1;
        if unit.len() > MAX_RECORDED_PER_UNIT {
            // The oldest-recorded, never the window just recorded.
            if let Some(i) = unit
                .iter()
                .enumerate()
                .min_by_key(|(_, (seq, _))| *seq)
                .map(|(i, _)| i)
            {
                unit.remove(i);
                self.total -= 1;
            }
        }
        while self.total > MAX_RECORDED {
            self.evict_oldest();
        }
    }

    /// Drop the oldest-recorded window of any unit.
    fn evict_oldest(&mut self) {
        let Some((key, seq)) = self
            .by_unit
            .iter()
            .flat_map(|(key, unit)| unit.iter().map(move |(seq, _)| (key, *seq)))
            .min_by_key(|(_, seq)| *seq)
            .map(|(key, seq)| (key.clone(), seq))
        else {
            return;
        };
        if let Some(unit) = self.by_unit.get_mut(&key) {
            unit.retain(|(s, _)| *s != seq);
            self.total -= 1;
            if unit.is_empty() {
                self.by_unit.remove(&key);
            }
        }
    }

    /// Forget the window recorded at `start`: its rewind was refused, so no
    /// re-read will rebuild it.
    pub(crate) fn forget(&mut self, start: &ProgressMarker) {
        let key = unit_key(start);
        let Some(unit) = self.by_unit.get_mut(&key) else {
            return;
        };
        let position = start_position(start);
        let before = unit.len();
        unit.retain(|(_, w)| {
            start_position(&w.start) != position || other_topic_incarnation(&w.start, start)
        });
        self.total -= before - unit.len();
        if unit.is_empty() {
            self.by_unit.remove(&key);
        }
    }

    /// Forget this window and no other one that starts there.
    pub(crate) fn forget_only(&mut self, window: &RecordedWindow) {
        let is_it = |w: &RecordedWindow| w.start == window.start && w.end == window.end;
        self.take_where(is_it);
    }

    /// The windows that failed and were not read again yet.
    pub(crate) fn failed(&self) -> impl Iterator<Item = &RecordedWindow> {
        let windows = self.by_unit.values().flatten().map(|(_, window)| window);
        windows.filter(|window| !window.above_replay)
    }

    /// Those of `source`, a path, that a source of this type read. Two types can be
    /// configured with one path.
    pub(crate) fn failed_of(&self, source_type: &SourceType, source: &str) -> Vec<RecordedWindow> {
        let failed = self.failed().filter(|window| {
            window.source() == source && window.start.source_type() == *source_type
        });
        failed.cloned().collect()
    }

    /// Take out the windows `gone` picks: no re-read will rebuild them.
    pub(crate) fn take_where(
        &mut self,
        gone: impl Fn(&RecordedWindow) -> bool,
    ) -> Vec<RecordedWindow> {
        let mut taken = Vec::new();
        self.by_unit.retain(|_, unit| {
            unit.retain(|(_, window)| {
                let take = gone(window);
                if take {
                    taken.push(window.clone());
                }
                !take
            });
            !unit.is_empty()
        });
        self.total -= taken.len();
        taken
    }

    /// The recorded window a drained window from `start` to `end` rebuilds,
    /// if any. Every window of the unit that starts at or below `start` is
    /// forgotten: the read has reached it, so it is either this one or one a
    /// rewind could not land on. So is one that ends at or below `end`: it was
    /// read again under another cut.
    pub(crate) fn take(
        &mut self,
        start: &ProgressMarker,
        end: &ProgressMarker,
    ) -> Option<RecordedWindow> {
        let key = unit_key(start);
        let unit = self.by_unit.get_mut(&key)?;
        let (position, through) = (start_position(start), end_position(end));
        let mut found = None;
        let before = unit.len();
        unit.retain(|(_, w)| {
            if start_position(&w.start) > position {
                return end_position(&w.end) > through;
            }
            if found.is_none() && w.is(start, end) {
                found = Some(w.clone());
            }
            false
        });
        self.total -= before - unit.len();
        if unit.is_empty() {
            self.by_unit.remove(&key);
        }
        found
    }

    /// The end of the bounded window that starts where a read starting at
    /// `start` does, if one is being rebuilt there.
    pub(crate) fn bounded_end(&self, start: &ProgressMarker) -> Option<i128> {
        let position = start_position(start);
        self.by_unit
            .get(&unit_key(start))?
            .iter()
            .map(|(_, w)| w)
            .find(|w| {
                w.bounded
                    && start_position(&w.start) == position
                    && !proven_other(
                        generation_of(&w.start).as_ref(),
                        generation_of(start).as_ref(),
                    )
            })
            .map(|w| end_position(&w.end))
    }

    /// The sources with a recorded window.
    pub(crate) fn sources(&self) -> std::collections::HashSet<&str> {
        self.by_unit
            .values()
            .flatten()
            .map(|(_, w)| w.source())
            .collect()
    }

    /// Record whether the source bounds the re-read of the window recorded at
    /// `start`.
    pub(crate) fn set_bounded(&mut self, start: &ProgressMarker, bounded: bool) {
        let position = start_position(start);
        if let Some(w) = self.by_unit.get_mut(&unit_key(start)).and_then(|unit| {
            unit.iter_mut()
                .map(|(_, w)| w)
                .find(|w| start_position(&w.start) == position)
        }) {
            w.bounded = bounded;
        }
    }

    /// Stop holding the window of `source` (of its Kafka `partition`, for a
    /// topic) recorded from `start` to `end`: its re-read could not stop at
    /// its end. Returns it, if it was held.
    pub(crate) fn unbind(
        &mut self,
        source: &str,
        partition: Option<i32>,
        start: u64,
        end: u64,
    ) -> Option<RecordedWindow> {
        let w = self
            .by_unit
            .values_mut()
            .flatten()
            .map(|(_, w)| w)
            .find(|w| {
                w.bounded
                    && w.source() == source
                    && partition_of(&w.start) == partition
                    && start_position(&w.start) == i128::from(start)
                    && end_position(&w.end) == i128::from(end)
            })?;
        w.bounded = false;
        Some(w.clone())
    }

    /// Whether every window handed back has been read again, or given up.
    pub(crate) fn is_empty(&self) -> bool {
        self.total == 0
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        debug_assert_eq!(
            self.total,
            self.by_unit.values().map(Vec::len).sum::<usize>()
        );
        self.total
    }
}

/// Count and report what a replay of `window` came to (#626), once its key
/// has been decided: `digest` is this attempt's, `key` the object it names,
/// and `key_is_derived` whether that is the derived key (or the earlier
/// attempt's own object, adopted: `object_key_adopted`, #773) or the attempt
/// key a fallback took (`object_key_fallback`, `object_key_per_attempt`). Only what
/// happened is claimed: a fallback named another key, so it is not `exact`.
#[expect(
    clippy::too_many_arguments,
    reason = "each is a field of the operator message; a struct would only name them twice"
)]
pub(crate) fn note_rebuilt(
    window: &RecordedWindow,
    batch_id: &str,
    source: &str,
    range: &str,
    key: &str,
    digest: Option<&str>,
    key_is_derived: bool,
    records: usize,
    labels: [&str; 3],
) {
    let earlier = window.batch_id.as_deref().unwrap_or("unrecorded");
    let differs = window.digest.as_deref().zip(digest).filter(|(a, b)| a != b);
    // A window with no recorded instant (a row from before #626, or one a
    // v0.9.0 engine wrote to a shared ledger) was sealed when it was read
    // again, so nothing can be claimed about its hour or its key: only a
    // digest that differs is reported.
    let result = match (differs, window.sealed_at, key_is_derived) {
        (Some(_), _, _) => "bytes_differ",
        (None, None, _) => {
            tracing::debug!(
                batch_id,
                earlier_batch_id = earlier,
                range,
                "replay of a window that recorded no seal instant; filed under the hour it was \
                 read again"
            );
            return;
        }
        (None, Some(_), false) => "fallback",
        (None, Some(_), true) => "exact",
    };
    debug_assert!(
        telemetry::REPLAY_REBUILD_RESULTS.contains(&result),
        "{result} is not a pinned replay result"
    );
    if let Some(mx) = telemetry::metrics() {
        mx.replay_rebuilds_total
            .with_label_values(&[labels[0], labels[1], labels[2], result])
            .inc();
    }
    let sealed_at = window
        .sealed_at
        .map(|t| t.to_rfc3339())
        .unwrap_or_else(|| "unknown".to_owned());
    let recorded_digest = window.digest.as_deref().unwrap_or("unknown");
    let history = window.history();
    // The range is the same whatever `differs` says. The bytes are known to be
    // only where both attempts have a digest: a source can hold other content
    // at the same positions by now.
    let cut = if window.digest.is_some() && digest.is_some() {
        format!("rebuilt exactly as first cut ({records} records)")
    } else {
        format!(
            "read over the same range ({records} records; whether they are the same as first cut \
             was not checked, because no digest of both attempts is recorded)"
        )
    };
    match differs {
        None if !key_is_derived => tracing::info!(
            event = "replay_key_fallback",
            batch_id,
            earlier_batch_id = earlier,
            source,
            range,
            key,
            records,
            sealed_at = %sealed_at,
            "range {range} of {source} {history} and was {cut} \
             and sealed at the instant first recorded ({sealed_at}), but \
             its derived key could not be used, so it was written under {key}, a second object \
             (nothing is lost); the object_key_fallback or object_key_per_attempt event for \
             this batch says why and what to do"
        ),
        None => {
            // What can be said of the object depends on whether the ledger
            // recorded the earlier attempt's digest.
            let object = if window.digest.is_some() && digest.is_some() {
                "the object the earlier attempt uploaded, with the same bytes"
            } else {
                "the object for the bytes read this time"
            };
            tracing::info!(
                event = "replay_rebuilt",
                batch_id,
                earlier_batch_id = earlier,
                source,
                range,
                key,
                records,
                sealed_at = %sealed_at,
                recorded_digest,
                "range {range} of {source} {history} and was read again: it was {cut} \
                 and sealed at the instant first \
                 recorded ({sealed_at}), so under `partitioning.time_source: seal` it is filed \
                 under the same hour and names {object}: {key}; nothing to do"
            )
        }
        Some((recorded, rebuilt)) => tracing::warn!(
            event = "replay_bytes_differ",
            batch_id,
            earlier_batch_id = earlier,
            source,
            range,
            key,
            recorded_digest = recorded,
            digest = rebuilt,
            "range {range} of {source} was rebuilt as first cut, but its bytes differ from the \
             object the earlier attempt (batch {earlier}) uploaded (digest {recorded}, now \
             {rebuilt}); the batch is written under {key} and the earlier object is left \
             untouched, so it may stay unreferenced (nothing is lost); if compression, format or \
             checksum settings changed since, nothing to do, otherwise the source's content \
             changed under the range: run `vtopctl scrub`"
        ),
    }
}

/// The Kafka partition a marker is in; `None` for a file or spool, whose
/// path names the unit on its own.
pub(crate) fn partition_of(marker: &ProgressMarker) -> Option<i32> {
    match marker {
        ProgressMarker::Kafka { partition, .. } => Some(*partition),
        ProgressMarker::File { .. } | ProgressMarker::SyslogSpool { .. } => None,
    }
}

/// How much larger than the current batching limits a recorded window may be
/// and still be rebuilt exactly (#626). A rebuilt window is held, whatever
/// the thresholds say, until it reaches its recorded end; the cap keeps that
/// bounded when the limits were lowered since the window was cut.
pub(crate) const REBUILD_CAP_FACTOR: u64 = 4;

/// Count one replay result that is not decided at the key (#626).
fn count(result: &'static str, labels: [&str; 3]) {
    debug_assert!(
        telemetry::REPLAY_REBUILD_RESULTS.contains(&result),
        "{result} is not a pinned replay result"
    );
    if let Some(mx) = telemetry::metrics() {
        mx.replay_rebuilds_total
            .with_label_values(&[labels[0], labels[1], labels[2], result])
            .inc();
    }
}

/// Count a window whose re-read was to stop at its recorded end, and that is
/// reported as a lost range instead.
pub(crate) fn count_refused(labels: [&str; 3]) {
    count("refused", labels);
}

/// The window's re-read could not stop at its recorded end (`refused`), and
/// why. `gone`: the source may no longer have the range, or a part of it.
/// Rate-limited by the caller: `suppressed` is how many were not logged since
/// the last notice for this source.
pub(crate) fn note_refused(
    window: &RecordedWindow,
    (why, gone): (&str, bool),
    labels: [&str; 3],
    suppressed: Option<u64>,
) {
    count("refused", labels);
    let Some(suppressed) = suppressed else {
        return;
    };
    let (range, source) = (window.range(), window.source());
    let earlier = window.batch_id.as_deref().unwrap_or("unrecorded");
    if gone {
        tracing::warn!(
            event = "replay_bound_refused",
            earlier_batch_id = earlier,
            source,
            range,
            reason = why,
            suppressed,
            "range {range} of {source} (batch {earlier}) was to be read again, and may be gone: \
             {why}. What the source still has of it under this name is read. The rest is missing \
             from the archive, unless batch {earlier} stored its object: it is still committed if \
             the batch is VERIFIED, and otherwise no ledger row counts it. `vtopctl audit-coverage` \
             shows the range as a hole, unless the source has other bytes there by now \
             ({suppressed} more like this suppressed since the last notice)"
        );
        return;
    }
    tracing::warn!(
        event = "replay_bound_refused",
        earlier_batch_id = earlier,
        source,
        range,
        reason = why,
        suppressed,
        "range {range} of {source} (batch {earlier}) cannot be rebuilt as first cut: {why}; it is \
         read from its start to the current end as before, so a second object may be written for \
         bytes already archived (the first stays, nothing is lost); find what rewrote or \
         truncated the source, and run `vtopctl audit-coverage` ({suppressed} more like this \
         suppressed since the last notice)"
    );
}

/// The source no longer has the window, or a part of it, and a VERIFIED batch
/// that waits for the object store holds it (`refused`): not lost by that.
pub(crate) fn note_gone_and_held(window: &RecordedWindow, why: &str, labels: [&str; 3]) {
    count("refused", labels);
    let (range, source) = (window.range(), window.source());
    let earlier = window.batch_id.as_deref().unwrap_or("unrecorded");
    tracing::info!(
        event = "replay_bound_held",
        earlier_batch_id = earlier,
        source,
        range,
        reason = why,
        "range {range} of {source} cannot be read again: {why}. A VERIFIED batch holds it and \
         waits for the object store, which decides: the batch is committed if its object is good"
    );
}

/// The window is over [`REBUILD_CAP_FACTOR`] times the current limits and is
/// not bounded (`too_large`).
pub(crate) fn note_too_large(window: &RecordedWindow, limits: (usize, usize), labels: [&str; 3]) {
    count("too_large", labels);
    let (range, source) = (window.range(), window.source());
    let earlier = window.batch_id.as_deref().unwrap_or("unrecorded");
    let records = window
        .record_count
        .map(|n| n.to_string())
        .unwrap_or_else(|| "?".into());
    let bytes = window
        .span_bytes()
        .map(|n| n.to_string())
        .unwrap_or_else(|| "?".into());
    let (max_records, max_bytes) = limits;
    tracing::warn!(
        event = "replay_bound_too_large",
        earlier_batch_id = earlier,
        source,
        range,
        records = %records,
        bytes = %bytes,
        "range {range} of {source} (batch {earlier}, {records} records, {bytes} bytes) is over \
         {REBUILD_CAP_FACTOR}x the current batching.max_records ({max_records}) or \
         batching.max_bytes ({max_bytes}); it is not rebuilt as first cut, so memory stays \
         bounded, and a second object may be written for bytes already archived (nothing is \
         lost); raise the limits back, or accept it"
    );
}

/// The engine is stopping inside the rebuild of a window (`dropped_at_stop`).
pub(crate) fn note_dropped_at_stop(source: &str, range: &str, labels: [&str; 3]) {
    count("dropped_at_stop", labels);
    tracing::warn!(
        event = "replay_window_dropped",
        source,
        range,
        "the engine is stopping inside the rebuild of range {range} of {source}; the partial \
         window was not flushed, because flushing it would write an object the next start \
         duplicates; the range was never committed, so the next start reads it again; nothing \
         to do"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(start: u64, end: u64, inode: u64) -> ProgressMarker {
        ProgressMarker::File {
            path: "/var/log/a.log".into(),
            inode: Some(inode),
            start_byte: start,
            end_byte: end,
            file_size: end,
            mtime: String::new(),
            ctime: None,
            prefix_digest: None,
            content_fingerprint: None,
            tail_fingerprint: None,
            born: None,
        }
    }

    fn window(start: u64, end: u64) -> RecordedWindow {
        RecordedWindow {
            start: file(start, start, 7),
            end: file(start, end, 7),
            sealed_at: parse_sealed_at("2026-01-02T03:04:05Z"),
            digest: None,
            object_uri: None,
            batch_id: Some(format!("b{start}")),
            record_count: None,
            bounded: false,
            above_replay: false,
        }
    }

    /// The row of a batch that failed before its upload can have the digest of
    /// its object. No object at a recorded key is held against that one.
    #[test]
    fn a_row_without_an_object_key_records_no_object() {
        let mut row = vtop_state::test_battery::sample_record("a");
        row.object_sha256 = Some("0".repeat(64));
        for (uri, has_digest) in [(None, false), (Some("s3://b/k"), true)] {
            row.object_uri = uri.map(str::to_owned);
            let window = RecordedWindow::from_row(&row);
            assert_eq!(window.digest.is_some(), has_digest, "{uri:?}");
            assert_eq!(window.object_uri.is_some(), has_digest, "{uri:?}");
        }
    }

    /// A drained window is the recorded one only over exactly its range, in
    /// its own file; reaching a recorded start forgets it either way, and a
    /// window above is kept for its own re-read.
    #[test]
    fn a_window_is_found_only_by_its_exact_range_and_is_forgotten_once_reached() {
        let mut windows = RecordedWindows::default();
        windows.remember(window(0, 10));
        windows.remember(window(10, 20));
        assert!(
            windows.take(&file(0, 0, 8), &file(0, 10, 8)).is_none(),
            "another inode is another file"
        );
        assert!(
            windows.take(&file(0, 0, 7), &file(0, 15, 7)).is_none(),
            "a longer window is not the recorded one"
        );
        assert_eq!(windows.len(), 1, "reaching a start forgets it");
        let found = windows.take(&file(10, 10, 7), &file(10, 20, 7)).unwrap();
        assert_eq!(found.batch_id.as_deref(), Some("b10"));
        assert_eq!(windows.len(), 0);
    }

    /// A window handed back again keeps the digest of the object the first
    /// attempt uploaded when the second attempt recorded none: that object is
    /// the one that may be in the store.
    #[test]
    fn a_window_handed_back_twice_keeps_the_first_known_digest() {
        let mut windows = RecordedWindows::default();
        let mut first = window(0, 10);
        first.digest = Some("aa".into());
        windows.remember(first);
        windows.remember(window(0, 10));
        let found = windows.take(&file(0, 0, 7), &file(0, 10, 7)).unwrap();
        assert_eq!(found.digest.as_deref(), Some("aa"));
    }

    /// Review of #755: a window recorded at the same start with ANOTHER end
    /// is another window, and inherits neither the digest nor the instant of
    /// the one it replaces. Inheriting the digest made a grown replay report
    /// `bytes_differ` against an object of a shorter range.
    #[test]
    fn a_window_with_another_end_inherits_nothing() {
        let mut windows = RecordedWindows::default();
        let mut first = window(0, 10);
        first.digest = Some("aa".into());
        windows.remember(first);
        let mut grown = window(0, 15);
        grown.sealed_at = None;
        windows.remember(grown);
        let found = windows.take(&file(0, 0, 7), &file(0, 15, 7)).unwrap();
        assert_eq!(found.digest, None);
        assert_eq!(found.sealed_at, None);
    }

    /// Review of #755: two windows over one range whose bytes before the end
    /// differ (a small file rewritten at the same inode) are not the same.
    #[test]
    fn a_window_whose_end_bytes_differ_is_not_the_recorded_one() {
        let tail = |bytes: &[u8]| ProgressMarker::File {
            path: "/var/log/a.log".into(),
            inode: Some(7),
            start_byte: 0,
            end_byte: 10,
            file_size: 10,
            mtime: String::new(),
            ctime: None,
            prefix_digest: None,
            content_fingerprint: None,
            tail_fingerprint: vtop_core::types::ContentFingerprint::of(bytes),
            born: None,
        };
        let mut windows = RecordedWindows::default();
        let mut w = window(0, 10);
        w.end = tail(b"0123456789");
        windows.remember(w);
        assert!(windows.take(&file(0, 0, 7), &tail(b"abcdefghij")).is_none());
    }

    /// A window that lies in what was read again under another cut is archived
    /// with it. One that goes on above that is not, and is still waited for.
    #[test]
    fn a_window_read_again_under_another_cut_is_forgotten() {
        let mut windows = RecordedWindows::default();
        for (start, end) in [(10, 20), (20, 30), (30, 40)] {
            windows.remember(window(start, end));
        }
        assert!(windows.take(&file(0, 0, 7), &file(0, 30, 7)).is_none());
        let left = windows.failed_of(&SourceType::File, "/var/log/a.log");
        let left: Vec<_> = left.iter().map(|w| w.batch_id.as_deref()).collect();
        assert_eq!(left, [Some("b30")]);
        assert_eq!(windows.len(), 1);
    }

    /// The failed windows of one path, whatever file they are of. One that is
    /// only read again above a failed one is archived already.
    #[test]
    fn the_failed_windows_of_a_path_are_found_and_forgotten_one_by_one() {
        let mut windows = RecordedWindows::default();
        windows.remember(window(0, 10));
        let mut above = window(10, 20);
        above.above_replay = true;
        windows.remember(above);
        let mut other_file = window(0, 10);
        (other_file.start, other_file.end) = (file(0, 0, 8), file(0, 10, 8));
        windows.remember(other_file.clone());
        let of = SourceType::File;
        assert_eq!(windows.failed_of(&of, "/var/log/a.log").len(), 2);
        assert!(windows.failed_of(&of, "/var/log/b.log").is_empty());
        // The spool source reads the same path. It cannot judge a range of the file
        // source, which may hold the file open.
        let of_spools = windows.failed_of(&SourceType::SyslogSpool, "/var/log/a.log");
        assert!(of_spools.is_empty(), "{of_spools:?}");

        let mut longer = window(0, 10);
        longer.end = file(0, 15, 7);
        windows.forget_only(&longer);
        assert_eq!(windows.len(), 3, "another window starts there");
        windows.forget_only(&window(0, 10));
        let left = windows.failed_of(&of, "/var/log/a.log");
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].start, other_file.start);
        assert_eq!(windows.len(), 2);
    }

    /// Review of #755: forgetting a window whose rewind was refused, and the
    /// bound on every unit together.
    #[test]
    fn a_refused_window_is_forgotten_and_the_total_is_bounded() {
        let mut windows = RecordedWindows::default();
        windows.remember(window(0, 10));
        windows.forget(&file(0, 0, 7));
        assert_eq!(windows.len(), 0);
        for i in 0..(MAX_RECORDED as u64 + 3) {
            let mut w = window(0, 10);
            w.start = ProgressMarker::File {
                path: format!("/var/log/{i}.log"),
                inode: Some(i),
                start_byte: 0,
                end_byte: 0,
                file_size: 0,
                mtime: String::new(),
                ctime: None,
                prefix_digest: None,
                content_fingerprint: None,
                tail_fingerprint: None,
                born: None,
            };
            windows.remember(w);
        }
        assert_eq!(windows.len(), MAX_RECORDED);
    }

    /// The records of one unit are bounded.
    #[test]
    fn a_unit_keeps_a_bounded_number_of_windows() {
        let mut windows = RecordedWindows::default();
        for i in 0..(MAX_RECORDED_PER_UNIT as u64 + 5) {
            windows.remember(window(i * 10, i * 10 + 10));
        }
        assert_eq!(windows.len(), MAX_RECORDED_PER_UNIT);
    }

    #[test]
    fn a_stored_digest_or_instant_that_is_not_one_is_unknown() {
        assert_eq!(recorded_digest(Some("")), None);
        assert_eq!(recorded_digest(None), None);
        assert_eq!(recorded_digest(Some("ab")).as_deref(), Some("ab"));
        assert!(parse_sealed_at("not a time").is_none());
        assert_eq!(
            parse_sealed_at("2026-01-02T03:04:05+00:00").map(|t| t.to_rfc3339()),
            Some("2026-01-02T03:04:05+00:00".to_owned())
        );
    }

    /// #626 (Kafka): a refused cut names its topic, partition and offsets.
    /// Two partitions of one topic can hold windows over the same offsets
    /// (a store outage fails both), and only the refused partition's window
    /// stops being held.
    #[test]
    fn a_refused_kafka_cut_unbinds_only_its_own_partition() {
        let kafka = |partition: i32, start: i64, end: i64| ProgressMarker::Kafka {
            topic: "events".into(),
            partition,
            start_offset: start,
            end_offset: end,
            consumer_group: "g".into(),
            topic_id: None,
        };
        let mut windows = RecordedWindows::default();
        for partition in [0, 1] {
            windows.remember(RecordedWindow {
                start: kafka(partition, 0, 0),
                end: kafka(partition, 0, 19),
                sealed_at: None,
                digest: None,
                object_uri: None,
                batch_id: Some(format!("p{partition}")),
                record_count: Some(20),
                bounded: false,
                above_replay: false,
            });
            windows.set_bounded(&kafka(partition, 0, 0), true);
        }
        let unbound = windows.unbind("events", Some(1), 0, 20).unwrap();
        assert_eq!(unbound.batch_id.as_deref(), Some("p1"));
        assert_eq!(
            windows.bounded_end(&kafka(0, 0, 0)),
            Some(20),
            "partition 0 is still rebuilding its window"
        );
        assert_eq!(windows.bounded_end(&kafka(1, 0, 0)), None);
        assert!(windows.unbind("events", Some(1), 0, 20).is_none());
    }

    /// The windows of a deleted topic and of the one created in its place can
    /// start at the same offset. They are two windows, and those of the old
    /// topic can be taken out alone.
    #[test]
    fn a_recreated_topics_windows_are_not_the_old_ones() {
        let kafka = |id: &str, start: i64, end: i64| ProgressMarker::Kafka {
            topic: "events".into(),
            partition: 0,
            start_offset: start,
            end_offset: end,
            consumer_group: "g".into(),
            topic_id: Some(id.into()),
        };
        let mut windows = RecordedWindows::default();
        for id in ["old", "new"] {
            windows.remember(RecordedWindow {
                start: kafka(id, 0, 0),
                end: kafka(id, 0, 19),
                sealed_at: None,
                digest: None,
                object_uri: None,
                batch_id: Some(id.into()),
                record_count: Some(20),
                bounded: false,
                above_replay: false,
            });
        }
        assert_eq!(windows.len(), 2);
        let taken = windows.take_where(|w| w.batch_id.as_deref() == Some("old"));
        assert_eq!(taken.len(), 1);
        assert_eq!(windows.len(), 1);
        assert!(windows
            .take(&kafka("old", 0, 0), &kafka("old", 0, 19))
            .is_none());
    }
}
