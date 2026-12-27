//! Whether a replica can write and read its own log, for the metrics endpoint
//! and the node's log (#727).
//!
//! A leader whose disk is full or failing keeps its lease: it answers every
//! request, with an error. Nothing but the clients said so. This remembers the
//! failure from the first refused request to the first that proves it over,
//! reports both once, and answers a scrape without a lock.
//!
//! Only storage errors count. What a client can cause (a sequence gap, a
//! record over the limit, an offset that retention removed) does not.

use crate::fencing_epochs::ReplicaName;
use crate::member_can_cause;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use vtop_log::{AppendOutcome, FetchBatch, LogError, SegmentSet};

/// A failure that starts again this soon after the last line about one is not
/// reported again until it has lasted. On a disk that is almost full, small
/// records still fit and large ones do not.
const QUIET: Duration = Duration::from_secs(60);

/// What a replica's storage refuses now. Exported as
/// `vtop_broker_log_failing`, one series per field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogFailing {
    /// The last write to the log failed.
    pub append: bool,
    /// A read of the log failed and has not succeeded since. `None` on a
    /// follower, which serves no reads.
    pub read: Option<bool>,
    /// The disk refused a new producer epoch, so new producers are refused
    /// before the log is asked.
    pub producer_epoch: bool,
    /// The file with the history of the replica's last leader is damaged. A
    /// start finds it, and the leader's next session writes it anew.
    pub leader_history: bool,
}

/// One read of the log, as a client or a follower's catch-up asked for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LogRead {
    pub(crate) from: u64,
    pub(crate) max_bytes: usize,
    pub(crate) max_records: usize,
    /// The offset it stops at, whatever the budgets.
    pub(crate) through: u64,
}

impl LogRead {
    /// Whether this read, done, shows that `failed` would work too. A read
    /// from another offset may not touch the damage, and a shorter one may
    /// stop in front of it.
    fn covers(&self, failed: &Self) -> bool {
        self.from == failed.from
            && self.max_bytes >= failed.max_bytes
            && self.max_records >= failed.max_records
            && self.through >= failed.through
    }

    /// Read what is asked for. When the byte budget
    /// excludes even the first record, read exactly that one, so that the
    /// reader always makes progress; the session layer enforces the
    /// negotiated wire-frame cap on the actual response.
    pub(crate) fn run(&self, segment: &mut SegmentSet) -> Result<FetchBatch, LogError> {
        let batch =
            segment.fetch_through(self.from, self.max_bytes, self.max_records, self.through)?;
        // Judged on the RAW log batch, before any visibility filter, which is
        // what keeps the two from feeding back: a batch that was all markers
        // arrives here with an ADVANCED next_offset, so it is not read again;
        // the consumer sees an empty response whose cursor moved, which IS
        // progress.
        if batch.records.is_empty()
            && batch.next_offset == self.from
            && batch.next_offset < batch.high_watermark
        {
            return segment.fetch_through(self.from, usize::MAX, 1, self.through);
        }
        Ok(batch)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LogRole {
    Leader,
    Follower,
}

/// See the module docs. One per role object, so a role change starts anew.
pub(crate) struct LogHealth {
    role: LogRole,
    append: Failure,
    read: Failure,
    /// The first read that failed, while `read` does.
    failed_read: Mutex<Option<LogRead>>,
    /// Set by the producer epoch journal, which reports it itself.
    producer_epoch: Arc<AtomicBool>,
}

impl LogHealth {
    pub(crate) fn new(role: LogRole, producer_epoch: Arc<AtomicBool>) -> Self {
        Self {
            role,
            append: Failure::default(),
            read: Failure::default(),
            failed_read: Mutex::new(None),
            producer_epoch,
        }
    }

    /// Atomic loads only, so a scrape never waits for a disk. `leader_history` is
    /// known to the epoch journal.
    pub(crate) fn failing(&self, leader_history: bool) -> LogFailing {
        LogFailing {
            append: self.append.now(),
            read: (self.role == LogRole::Leader).then(|| self.read.now()),
            producer_epoch: self.producer_epoch.load(Ordering::SeqCst),
            leader_history,
        }
    }

    /// What a write to the log came to.
    pub(crate) fn note_append(
        &self,
        replica: &ReplicaName<'_>,
        appended: &Result<Vec<AppendOutcome>, LogError>,
    ) {
        match appended {
            // Records the log held already are acknowledged without a write,
            // so they say nothing about the disk.
            Ok(outcomes) => {
                if self.append.now()
                    && outcomes
                        .iter()
                        .any(|outcome| matches!(outcome, AppendOutcome::Appended { .. }))
                {
                    self.append_done(replica);
                }
            }
            Err(problem) => self.append_failed(replica, problem),
        }
    }

    pub(crate) fn append_failed(&self, replica: &ReplicaName<'_>, problem: &LogError) {
        if !member_can_cause(problem) && self.append.started(Instant::now()) {
            vtop_log::stderr_line!("error: {}", append_message(self.role, replica, problem));
        }
    }

    pub(crate) fn append_done(&self, replica: &ReplicaName<'_>) {
        if let Some(lasted) = self.append.ended(Instant::now()) {
            vtop_log::stderr_line!(
                "{}: its log is written again, {} s after a write first failed; there is \
                 nothing to do (#727)",
                named(replica),
                lasted.as_secs()
            );
        }
    }

    /// What `read` came to.
    pub(crate) fn note_read(
        &self,
        replica: &ReplicaName<'_>,
        read: LogRead,
        fetched: &Result<FetchBatch, LogError>,
    ) {
        let now = Instant::now();
        let over = match fetched {
            Ok(_) if !self.read.now() => return,
            Ok(_) => {
                let failed = self.failed_read();
                failed.filter(|failed| read.covers(failed))
            }
            // Retention removed the start of what could not be read. The
            // damage can be behind it, so the rest is read before it is over.
            Err(LogError::OffsetBelowRange { earliest, .. }) => {
                if let Some(failed) = self.lock_failed_read().as_mut() {
                    failed.from = failed.from.max(*earliest);
                }
                return;
            }
            Err(problem) => {
                self.lock_failed_read().get_or_insert(read);
                if self.read.started(now) {
                    vtop_log::stderr_line!("error: {}", read_message(replica, read.from, problem));
                }
                return;
            }
        };
        let Some(over) = over else {
            return;
        };
        *self.lock_failed_read() = None;
        if let Some(lasted) = self.read.ended(now) {
            vtop_log::stderr_line!(
                "{}: the read that failed from offset {} is over, {} s after it first failed: it \
                 works again, or retention has removed those records (#727)",
                named(replica),
                over.from,
                lasted.as_secs()
            );
        }
    }

    /// The read that has to work again.
    pub(crate) fn failed_read(&self) -> Option<LogRead> {
        *self.lock_failed_read()
    }

    fn lock_failed_read(&self) -> MutexGuard<'_, Option<LogRead>> {
        self.failed_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

fn named(replica: &ReplicaName<'_>) -> String {
    format!(
        "replica {} of range {}/{}",
        replica.node_id, replica.topic, replica.range_id
    )
}

fn append_message(role: LogRole, replica: &ReplicaName<'_>, problem: &LogError) -> String {
    let what = match role {
        LogRole::Leader => {
            "it leads the range and cannot write its log. It refuses the writes that fail and \
             tries again with each new one. It keeps the lease, so no other replica takes over"
        }
        LogRole::Follower => {
            "it follows the range's leader and cannot write its log. It takes no new record, so \
             the range has one copy less until it does. The leader sends the records again by \
             itself"
        }
    };
    let remedy = match role {
        LogRole::Leader => {
            "If the disk is full, free space on the data directory: no restart is needed. If the \
             disk is failing, stop this node: where the replicas elect their leader, another one \
             takes over"
        }
        LogRole::Follower => {
            "If the disk is full, free space on the data directory, and restart this node if it \
             still takes nothing some minutes later. If the disk is failing, stop this node and \
             replace the disk"
        }
    };
    format!(
        "{}: {what} ({problem}). No acknowledged record is lost. {remedy} (runbook: \
         VtopRangeLogFailing, #727)",
        named(replica)
    )
}

fn read_message(replica: &ReplicaName<'_>, from: u64, problem: &LogError) -> String {
    format!(
        "{}: it leads the range and cannot read its log from offset {from} ({problem}). A \
         consumer that asks for these records gets an error, and a follower that lacks them \
         cannot catch up. The node keeps the lease and tries the read again by itself. Look at \
         the disk; another replica may hold a good copy, so delete nothing (runbook: \
         VtopRangeLogFailing, #727)",
        named(replica)
    )
}

/// One kind of failure, from its first occurrence to its end.
#[derive(Default)]
struct Failure {
    failing: AtomicBool,
    told: Mutex<Told>,
}

#[derive(Default)]
struct Told {
    since: Option<Instant>,
    /// Whether the log has a line about the failure that lasts now.
    said: bool,
    last_said: Option<Instant>,
}

impl Failure {
    fn now(&self) -> bool {
        self.failing.load(Ordering::SeqCst)
    }

    /// It failed. Returns whether to say so.
    fn started(&self, now: Instant) -> bool {
        let mut told = self.told.lock().unwrap_or_else(PoisonError::into_inner);
        self.failing.store(true, Ordering::SeqCst);
        if told.since.is_none() {
            told.since = Some(now);
            told.said = false;
        }
        let too_soon = told
            .last_said
            .is_some_and(|at| now.saturating_duration_since(at) < QUIET);
        if told.said || too_soon {
            return false;
        }
        told.said = true;
        told.last_said = Some(now);
        true
    }

    /// It works. Returns how long it did not, if that was reported.
    fn ended(&self, now: Instant) -> Option<Duration> {
        if !self.now() {
            return None;
        }
        let mut told = self.told.lock().unwrap_or_else(PoisonError::into_inner);
        self.failing.store(false, Ordering::SeqCst);
        let since = told.since.take()?;
        told.said.then(|| now.saturating_duration_since(since))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn health(role: LogRole) -> LogHealth {
        LogHealth::new(role, Arc::new(AtomicBool::new(false)))
    }

    fn replica() -> ReplicaName<'static> {
        ReplicaName {
            node_id: Uuid::from_u128(0xA1),
            topic: "events.v1",
            range_id: Uuid::from_u128(0xC1),
        }
    }

    fn full_disk() -> LogError {
        LogError::Io {
            path: "/range/0.active".into(),
            source: std::io::Error::new(std::io::ErrorKind::StorageFull, "no space left"),
        }
    }

    fn read(from: u64, max_bytes: usize, max_records: usize) -> LogRead {
        LogRead {
            from,
            max_bytes,
            max_records,
            through: 100,
        }
    }

    fn batch() -> FetchBatch {
        FetchBatch {
            records: Vec::new(),
            encoded_bytes: 0,
            next_offset: 0,
            high_watermark: 0,
        }
    }

    /// One line when it starts and one when it ends, whatever the number of
    /// requests in between.
    #[test]
    fn a_failure_is_reported_once_and_so_is_its_end() {
        let failure = Failure::default();
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let said: Vec<u64> = (0..1_000)
            .filter(|second| failure.started(at(*second)))
            .collect();
        assert_eq!(said, [0]);
        assert!(failure.now());
        assert_eq!(failure.ended(at(1_000)), Some(Duration::from_secs(1_000)));
        assert!(!failure.now());
        assert_eq!(failure.ended(at(1_001)), None);
    }

    /// A disk that is almost full refuses one write and takes the next. That
    /// must not be a line per request, and a failure that then stays must
    /// still be reported.
    #[test]
    fn a_failure_that_comes_and_goes_does_not_fill_the_log() {
        let failure = Failure::default();
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let mut lines = 0;
        for second in 0..600 {
            lines += u32::from(failure.started(at(second)));
            lines += u32::from(failure.ended(at(second)).is_some());
        }
        assert_eq!(
            lines, 20,
            "a line for the start and one for the end, a minute"
        );

        let said: Vec<u64> = (600..1_000)
            .filter(|second| failure.started(at(*second)))
            .collect();
        assert_eq!(said, [600]);
    }

    #[test]
    fn what_a_client_can_cause_is_not_a_failing_log() {
        let health = health(LogRole::Leader);
        for problem in [
            LogError::RecordTooLarge {
                actual: 2,
                maximum: 1,
            },
            LogError::FirstSequence {
                producer_id: Uuid::nil(),
                actual: 4,
            },
        ] {
            health.note_append(&replica(), &Err(problem));
        }
        health.note_read(
            &replica(),
            read(3, 1, 1),
            &Err(LogError::OffsetBelowRange {
                requested: 3,
                earliest: 9,
            }),
        );
        let healthy = LogFailing {
            append: false,
            read: Some(false),
            producer_epoch: false,
            leader_history: false,
        };
        assert_eq!(health.failing(false), healthy);
    }

    /// A retry of a record the log holds is acknowledged without a write.
    #[test]
    fn only_a_record_that_was_written_ends_a_failed_write() {
        let health = health(LogRole::Follower);
        health.note_append(&replica(), &Err(full_disk()));
        health.note_append(
            &replica(),
            &Ok(vec![AppendOutcome::Duplicate { offset: 0 }]),
        );
        assert!(health.failing(false).append);
        assert_eq!(
            health.failing(false).read,
            None,
            "a follower serves no reads"
        );
        health.note_append(
            &replica(),
            &Ok(vec![
                AppendOutcome::Duplicate { offset: 0 },
                AppendOutcome::Appended { offset: 1 },
            ]),
        );
        assert!(!health.failing(false).append);
    }

    /// Damage at one offset is not over because another offset reads.
    #[test]
    fn only_the_read_that_failed_ends_a_failed_read() {
        let health = health(LogRole::Leader);
        let failing = || health.failing(false).read == Some(true);
        health.note_read(&replica(), read(5, 100, 10), &Err(full_disk()));
        health.note_read(&replica(), read(90, 100, 10), &Err(full_disk()));
        assert_eq!(health.failed_read(), Some(read(5, 100, 10)));
        let shorter = LogRead {
            through: 99,
            ..read(5, 100, 10)
        };
        let others = [read(6, 100, 10), read(5, 99, 10), read(5, 100, 9), shorter];
        for elsewhere in others {
            health.note_read(&replica(), elsewhere, &Ok(batch()));
            assert!(failing(), "{elsewhere:?}");
        }
        health.note_read(&replica(), read(5, 100, 10), &Ok(batch()));
        assert!(!failing());
        assert_eq!(health.failed_read(), None);

        // Retention takes the records from the front, and the damage can be
        // behind what it has taken: the rest has to be read.
        health.note_read(&replica(), read(5, 100, 10), &Err(full_disk()));
        let gone = |earliest| {
            Err(LogError::OffsetBelowRange {
                requested: 0,
                earliest,
            })
        };
        health.note_read(&replica(), read(0, 100, 10), &gone(3));
        assert_eq!(health.failed_read(), Some(read(5, 100, 10)));
        health.note_read(&replica(), read(0, 100, 10), &gone(8));
        assert!(failing(), "nothing has read offset 8");
        assert_eq!(health.failed_read(), Some(read(8, 100, 10)));
        health.note_read(&replica(), read(8, 100, 10), &Ok(batch()));
        assert!(!failing());
    }

    /// Each line names the replica, the range and the cause, and what to do.
    #[test]
    fn the_lines_say_what_happened_and_what_to_do() {
        let leader = append_message(LogRole::Leader, &replica(), &full_disk());
        let follower = append_message(LogRole::Follower, &replica(), &full_disk());
        let read = read_message(&replica(), 41, &full_disk());
        for line in [&leader, &follower, &read] {
            for part in [
                "replica 00000000-0000-0000-0000-0000000000a1",
                "range events.v1/00000000-0000-0000-0000-0000000000c1",
                "no space left",
                "runbook: VtopRangeLogFailing",
            ] {
                assert!(line.contains(part), "{part:?} is missing: {line}");
            }
        }
        assert!(leader.contains("keeps the lease") && leader.contains("free space"));
        assert!(!follower.contains("lease") && follower.contains("free space"));
        assert!(read.contains("from offset 41") && read.contains("delete nothing"));
    }
}
