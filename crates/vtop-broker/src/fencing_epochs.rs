//! Which fencing epoch wrote each stretch of the log (#240).
//!
//! Promotion establishes a committed boundary by asking replicas where their
//! disks are and taking the offset a majority can vouch for. That is sound
//! arithmetic over unsound inputs: an offset is a bare integer, and two
//! replicas both reporting 90 need not hold the same record at 90. One may
//! have taken 90 from a leader whose writes never reached a quorum before it
//! was deposed; the other from the leader that replaced it. Comparing them by
//! number alone cannot tell those apart.
//!
//! Kafka shipped exactly this bug and fixed it in KIP-101: give every replica a
//! leader-epoch → start-offset vector, and reconcile against the epoch rather
//! than the high-water mark. This is that vector.
//!
//! # What an entry means
//!
//! `(epoch, start_offset)` records that this replica's first record written
//! under `epoch` sits at `start_offset`. Together the entries partition the
//! log: epoch `e` owns `[start_offset(e), start_offset(next epoch))`.
//!
//! Two replicas agree on a prefix exactly as far as their vectors agree. The
//! first epoch at which they differ bounds divergence: everything below the
//! smaller of the two start offsets for that epoch was written under identical
//! leadership and is therefore identical, and everything above is suspect.
//! That is the fact truncation needs and a bare offset cannot supply.
//!
//! # Why it is durable
//!
//! The vector must survive the crash it exists to recover from. A replica that
//! forgot which epoch wrote its tail would be back to comparing bare offsets
//! at precisely the moment the answer matters, so entries are appended and
//! fsynced before the epoch they describe is used.
//!
//! A range without a lease has its epoch from the configuration, and a replica
//! that starts at it adopts nothing. A leader files it at its tail when it
//! attaches its history. A follower files it when the leader's fence names it,
//! or before its first record on a plane without fences. While the leader is of
//! a release that does not file it, a follower that holds records does not
//! either, and what it takes stays filed under the older epoch, as on the
//! leader. The same goes for a leader whose history is empty: it names nothing.
//! A follower with an empty log is the exception. It has no older epoch to file
//! under, and names the one it starts at from offset 0.
//!
//! # Whose epoch a follower's records carry (#640)
//!
//! An entry names the epoch that WROTE the records from its start, which on
//! a leader is the epoch it adopted at its own tail: a leader writes under an
//! epoch only from where its log stood when it took it. A follower that
//! adopts the same epoch at ITS tail is right only when that tail is the
//! leader's. When it is behind, the records the new leader then catches it up
//! on were written under older epochs, and an adoption entry at the
//! follower's tail filed them under the new one. Two replicas holding the
//! same bytes then disagreed about who wrote them, below both their tails,
//! and since #577 such an answer is Unknown and never counted: after one more
//! failover no candidate could be established.
//!
//! So an entry AT a follower's tail is provisional. It owns no record, and
//! the fence that installs a leader also hands the follower that leader's
//! history: the candidate's vector, which IS the leader's, since a leader
//! writes under its epoch only from the tail it sent. That holds only when
//! the vector ends with the new epoch at the candidate's tail, so a vector
//! that does not name it is not taken; the lease agent's probe adds the
//! entry for a candidate that adopts its grant only after the probe. When
//! the follower's own history agrees with it below the follower's tail, the
//! follower keeps it as
//! its LEADER LINEAGE ([`FencingEpochJournal::take_leader_lineage`]) and
//! files every record that leader sends it under the leader's own entries
//! ([`FencingEpochJournal::follow_leader_lineage`]), dropping its provisional
//! ones. After a catch-up its vector equals the leader's for the caught-up
//! range. A follower with no lineage for the epoch it appends under (one the
//! fence did not reach, or one whose history disagreed) keeps the tail
//! adoption: the pre-#640 behaviour, which costs a later election an Unknown
//! answer, never a wrong one.
//!
//! The lineage is persisted beside the journal in `<journal>.leader`, so a
//! restart between the fence and the catch-up does not lose it. That file is
//! a separate sidecar and the journal's own format is unchanged (see
//! "Compatibility" below).
//!
//! # Compatibility (#640)
//!
//! * **The journal format is unchanged** (`VTOPFNC1`, version 1). Re-deriving
//!   a follower's entries truncates and appends exactly as truncation and
//!   adoption always have, and keeps the invariants every reader checks:
//!   epochs strictly increase, starts never decrease, nothing starts past the
//!   log's tail. An older binary reads a journal written here as it reads its
//!   own, and simply goes back to adopting at its tail.
//! * **The sidecar is new, and only this code reads it.** An older binary does
//!   not know the name, and range discovery ignores names it does not
//!   recognise, so it is never misread. This code reads it with its own magic,
//!   version and BLAKE3 checksum, after bounding its length; a missing, torn,
//!   oversized, foreign or newer-version sidecar reads as "no lineage", which
//!   is the pre-#640 behaviour, not a
//!   refusal to open. A lineage is applied only to the epoch it names, and
//!   only after the follower's own history was checked to agree with it.
//! * **Journals mislabelled before this fix are not rewritten.** Nothing on a
//!   replica can tell a record it was caught up on under epoch `e` from one
//!   `e`'s leader wrote: both are a stretch filed under `e`. So an existing
//!   mislabel stays, and a candidate comparing it with a correctly labelled
//!   history finds a divergence below both tails and judges that answer
//!   Unknown, which #577/#607 never counts. That is the behaviour such a
//!   replica already has; it is repaired the way any unprovable replica is
//!   (`vtopctl node repair` from the range's leader, #315), or
//!   by a truncation that cuts below the mislabel. Replicas mislabelled the
//!   SAME way (each caught up from the same leader at the same offset) still
//!   agree with each other.
//!
//! # A write the disk refuses (#727)
//!
//! A failed write is not a hole. The rule that keeps it from becoming one: NO
//! RECORD IS APPENDED WHILE THE JOURNAL OWES A WRITE. The journal remembers
//! what it owes and the log tail it owes it at ([`Owed`], whose invariant is
//! the other half of this rule), and the replica takes no append, gives no
//! vote and offers no history until [`FencingEpochJournal::catch_up`] has
//! done it ([`EpochHistoryHealth`] is the gate and paces the retries). Since
//! the log cannot move meanwhile, the write that is done late says exactly
//! what it would have said in time.
//!
//! The one write that comes AFTER records is the filing of records a leader
//! sent under its lineage. Those records are described before they arrive, by
//! the lineage sidecar, which is durable before the fence that brought it is
//! answered. A crash before the filing is what the replay at open is for.
//!
//! The retry never builds on what the failed write may have left. A torn
//! entry would misalign the next one, and after a failed fsync the bytes can
//! read back from the page cache while the disk does not have them, and a
//! second fsync reports success without writing them. So a retry writes the
//! whole journal anew and renames it into place. For the same reason a
//! journal found on disk is written anew once when a replica attaches it,
//! before anything is appended over it: the process that wrote it may have
//! died after such a failure. A role change in one process skips that when
//! the previous holder of the file left it whole ([`JournalHandle`]).
//!
//! Only a disk's refusal is retried. An entry the journal itself refuses (a
//! conflicting start, the entry bound) and a log that is not where it stood
//! when the write failed still mark the history broken.
//!
//! # Determinism
//!
//! Pure over its inputs: encoding, recovery, and lookup are byte-deterministic
//! and depend on nothing but the file. Only the surrounding I/O is not.

use crate::kept_dispute::KeptDisputeFile;
use crate::{BrokerError, BrokerResult};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use vtop_log::env::{Env, OpenMode, StorageFile};

/// Whether a replica's epoch history can be used: whole, waiting for a write
/// its disk refused (#727), or broken, and why (#881).
///
/// WAITING. The disk refused a journal write. The history has no hole, since
/// the replica takes no record until the write is done, and it is done by
/// itself: the next append, fence, watcher poll or read of the history
/// retries it, the first at once and then at most one a second. Until then
/// the replica refuses appends, fences and votes with a retryable error and
/// answers that its history is unknown. One WARN says so when it starts, a
/// reminder repeats while it lasts, and one line says when it is over.
/// Exported as `vtop_broker_epoch_history_write_pending`.
///
/// BROKEN. The journal refused an entry for a reason no free space cures, so
/// the vector this replica would offer may have a hole: it must not be
/// reconciled against, and the replica answers every fence and promotion
/// probe with no history at all. The first failure prints one ERROR line
/// naming the replica, what failed, what the replica now does, and what an
/// operator must do; the reason is kept for the exporter's
/// `vtop_broker_epoch_history_broken` gauge and for anyone who asks.
///
/// THE MARK IS DURABLE. It is written beside the journal
/// ([`BreakMarker`], `fencing-epochs.broken`), atomically and fsynced as the
/// journal's own sidecars are, and read back when the journal is attached
/// at the next open: a restart keeps refusing. Before this, the mark lived
/// in memory only, and a restart reopened the journal without the failed
/// write and offered the surviving entries as if they were whole - the one
/// way a broken history could be served again. Only `vtopctl node repair`,
/// which rebuilds the directory, clears it.
///
/// A full disk can refuse the mark's own write. The mark then stays
/// pending, and every later consultation of the history and every append
/// tries again (at most once a second). No record is appended before it is on
/// disk (#727), so a crash before it lands leaves no mark and no record
/// appended after the failure either, which is the state ordinary journal
/// recovery already handles; see docs/EPOCH_HISTORY_AFTER_A_FAILED_WRITE.md.
#[derive(Debug, Default)]
pub struct EpochHistoryHealth {
    broken: std::sync::atomic::AtomicBool,
    reason: std::sync::Mutex<Option<String>>,
    /// Where the mark is persisted, once a journal is attached.
    marker: std::sync::Mutex<Option<BreakMarker>>,
    /// Whether the mark is on disk.
    durable: std::sync::atomic::AtomicBool,
    /// When a pending mark was last tried, so a full disk is not hammered.
    last_attempt: std::sync::Mutex<Option<std::time::Instant>>,
    /// The attached journal owes a write (#727). Kept by the journal itself
    /// ([`FencingEpochJournal::refresh`]), read here without its lock: the
    /// append path costs two atomic loads while all is well.
    behind: Arc<AtomicBool>,
    /// How many epochs the attached journal holds, kept and read the same way.
    entries: Arc<AtomicU64>,
    /// Whether the file with the leader's history is damaged, the same way.
    leader_history_damaged: Arc<AtomicBool>,
    /// The episode being waited out, if any was reported.
    waiting: Mutex<Option<WaitingWrite>>,
    /// When the owed write was last tried; `None` if not yet.
    last_catch_up: Mutex<Option<Instant>>,
}

#[derive(Debug)]
struct WaitingWrite {
    since: Instant,
    /// What failed, and the error.
    cause: String,
}

/// How often a pending mark is retried.
const MARK_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

/// How often a write the disk refused is retried, after the first retry.
const CATCH_UP_RETRY: Duration = Duration::from_secs(1);

/// How long a write is owed before the first line about it is repeated.
const REMIND_AFTER: Duration = Duration::from_secs(10);

impl EpochHistoryHealth {
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the history is broken. A broken history whose mark is not on
    /// disk yet tries to put it there (rate-limited).
    pub fn is_broken(&self) -> bool {
        let broken = self.broken.load(std::sync::atomic::Ordering::SeqCst);
        if broken {
            self.persist_pending();
        }
        broken
    }

    /// Whether the mark is on disk; `false` while it is healthy.
    pub fn mark_is_durable(&self) -> bool {
        self.durable.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The operator message the break was reported with, if it is broken.
    pub fn reason(&self) -> Option<String> {
        self.reason
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Attach the journal's mark: a mark an earlier run persisted breaks the
    /// history now, and a break already noted in memory is persisted. A
    /// directory without a mark changes nothing.
    pub(crate) fn attach(&self, marker: BreakMarker, replica: &ReplicaName<'_>) {
        // Read again, for a mark set since the journal was opened. If that
        // fails, the open's answer stands: it could read the mark.
        let persisted = marker.read().unwrap_or_else(|_| marker.at_open.clone());
        // The run that wrote it may have failed at the last step, the fsync of
        // the directory. The mark then reads back, and a power loss takes it.
        // What is written again below is the mark's own text, never an error of
        // this read: a history that is whole must not get a mark.
        let on_disk = persisted.is_some() && marker.sync_name().is_ok();
        *self
            .marker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(marker);
        if let Some(earlier) = persisted {
            self.durable
                .store(on_disk, std::sync::atomic::Ordering::SeqCst);
            let mut message = None;
            if !self.broken.swap(true, std::sync::atomic::Ordering::SeqCst) {
                message = Some(format!(
                    "replica {} of range {}/{}: its epoch history was marked broken in an \
                     earlier run and is still refused; nothing has repaired it. The mark said: \
                     {earlier}",
                    replica.node_id, replica.topic, replica.range_id
                ));
                *self
                    .reason
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(earlier);
            }
            let saved = if on_disk { None } else { self.persist() };
            Self::say(message.as_deref(), saved);
            return;
        }
        if self.broken.load(std::sync::atomic::Ordering::SeqCst) {
            self.persist_now();
        }
    }

    /// Mark the history broken because `what` failed, with `error` if the
    /// failure carried one, and persist the mark. Idempotent; only the first
    /// break is reported, so a replica that keeps failing does not repeat
    /// itself. The line comes after the mark: a write to stderr can wait for
    /// whoever reads it, and a kill in that time must not lose the mark.
    pub(crate) fn mark(
        &self,
        replica: &ReplicaName<'_>,
        what: &str,
        error: Option<&dyn std::fmt::Display>,
    ) {
        if self.broken.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        let cause = match error {
            Some(error) => format!("{what}: {error}"),
            None => what.to_owned(),
        };
        let message = format!(
            "replica {} of range {}/{}: its epoch history is broken ({cause}). The history may \
             have a hole, so this replica answers every fence and promotion probe with no \
             history: no leader gives it a replication session and no promotion counts its \
             offset, and it stays out of the range until it is repaired. The mark is kept \
             beside the journal (fencing-epochs.broken), so a restart keeps refusing, and free \
             space alone does not help. Stop it and rebuild it from the range's leader, the only \
             replica that serves a repair, with `vtopctl node repair --seal-tail` (#881)",
            replica.node_id, replica.topic, replica.range_id
        );
        *self
            .reason
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(message.clone());
        let saved = self.persist();
        Self::say(Some(&message), saved);
    }

    /// Whether a journal write is owed (#727). Never while the history is
    /// broken: then nothing waits for it.
    pub fn write_pending(&self) -> bool {
        self.behind.load(Ordering::SeqCst) && !self.broken.load(Ordering::SeqCst)
    }

    /// Whether the file with the history of this replica's last leader could not
    /// be read, and none was written since. One atomic load.
    pub(crate) fn leader_history_damaged(&self) -> bool {
        self.leader_history_damaged.load(Ordering::SeqCst)
    }

    /// How many epochs the journal holds. One atomic load.
    pub(crate) fn entries(&self) -> u64 {
        self.entries.load(Ordering::SeqCst)
    }

    /// Whether a record may be appended: no write is owed, and a broken
    /// history says so on disk already. Atomic loads only.
    pub(crate) fn may_append(&self) -> bool {
        if self.broken.load(Ordering::SeqCst) {
            self.durable.load(Ordering::SeqCst)
        } else {
            !self.behind.load(Ordering::SeqCst)
        }
    }

    /// What a request is refused with while [`Self::may_append`] says no.
    pub(crate) fn refusal(&self) -> String {
        if self.broken.load(Ordering::SeqCst) {
            return "the epoch history of this replica is broken and the mark that says so is \
                    not on disk yet; it takes no record until it is (#881)"
                .to_owned();
        }
        let waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        let cause = waiting
            .as_ref()
            .map_or("the epoch journal owes a write", |waiting| {
                waiting.cause.as_str()
            });
        format!(
            "this replica takes nothing until its epoch history is written ({cause}); it \
             retries the write by itself. If its disk is full, free space (#727)"
        )
    }

    /// Attach `journal` to the log it describes, before anything reads or
    /// extends it: cut what a crash left claiming records past the tail, file
    /// what a crash left unfiled, and record `first` as the epoch of an empty
    /// log with no history. What the disk refuses stays owed.
    ///
    /// `served` is an epoch that a leader serves from here on without adopting
    /// it, because it starts at it: one raised in the configuration. It is
    /// recorded at the tail, as an adoption is, and before the replica takes a
    /// record. A history that already names it, or a later one, stays as it
    /// is, and so does an empty one over records and a broken one.
    pub(crate) fn open_journal(
        &self,
        journal: &mut FencingEpochJournal,
        replica: &ReplicaName<'_>,
        log: LogView,
        first: Option<u64>,
        served: Option<u64>,
    ) {
        journal.held = Arc::clone(&self.entries);
        journal.damaged = Arc::clone(&self.leader_history_damaged);
        journal.attach(Arc::clone(&self.behind));
        journal.owe(Owed {
            first,
            adopt: served.filter(|_| !self.broken.load(Ordering::SeqCst)),
            ..Owed::at(log.tail)
        });
        if let Err(error) = journal.catch_up(log) {
            self.failed(
                journal,
                replica,
                "attaching the journal to the log",
                &error,
                None,
            );
        }
    }

    /// A journal write failed. One the disk refused is owed, as `owed` says,
    /// and retried; anything else marks the history broken.
    pub(crate) fn failed(
        &self,
        journal: &mut FencingEpochJournal,
        replica: &ReplicaName<'_>,
        what: &str,
        error: &BrokerError,
        owed: Option<Owed>,
    ) {
        let refused_by_the_disk = matches!(
            error,
            BrokerError::Io { .. } | BrokerError::EpochHistoryBehind(_)
        );
        if !refused_by_the_disk || self.broken.load(Ordering::SeqCst) {
            self.mark(replica, what, Some(error));
            return;
        }
        if let Some(owed) = owed {
            journal.owe(owed);
        }
        self.report_waiting(replica, what, error);
    }

    /// Do what the journal owes, if it owes anything and a try is due.
    /// Returns whether nothing is owed any more. The caller holds the lock
    /// that keeps the log where `log` says it stands.
    pub(crate) fn catch_up(
        &self,
        journal: &mut FencingEpochJournal,
        replica: &ReplicaName<'_>,
        log: LogView,
    ) -> bool {
        if self.broken.load(Ordering::SeqCst) {
            return false;
        }
        if !self.behind.load(Ordering::SeqCst) {
            return true;
        }
        {
            let mut last = self
                .last_catch_up
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let now = Instant::now();
            if last.is_some_and(|at| now.saturating_duration_since(at) < CATCH_UP_RETRY) {
                return false;
            }
            *last = Some(now);
        }
        match journal.catch_up(log) {
            Ok(()) => {
                *self
                    .last_catch_up
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = None;
                let waited = self
                    .waiting
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
                if let Some(waited) = waited {
                    vtop_log::stderr_line!(
                        "replica {} of range {}/{}: its epoch history is written, {} s after the \
                         disk first refused it. No record was taken meanwhile, so it has no hole; \
                         the replica takes part in the range again, with nothing to do (#727)",
                        replica.node_id,
                        replica.topic,
                        replica.range_id,
                        waited.since.elapsed().as_secs()
                    );
                }
                true
            }
            Err(error) => {
                self.failed(journal, replica, "writing the history again", &error, None);
                false
            }
        }
    }

    fn report_waiting(&self, replica: &ReplicaName<'_>, what: &str, error: &BrokerError) {
        let cause = format!("{what}: {error}");
        let message = format!(
            "replica {} of range {}/{}: its epoch history could not be written ({cause}). Nothing \
             is lost and the history has no hole: the replica takes no record, gives no vote and \
             leads nothing until the write succeeds, and retries it by itself about once a \
             second. If the disk is full, free space on its data directory, then wait; do not \
             repair it (#727)",
            replica.node_id, replica.topic, replica.range_id
        );
        let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        let key = format!(
            "epoch-history-write-{}-{}",
            replica.node_id, replica.range_id
        );
        match waiting.as_mut() {
            None => {
                *waiting = Some(WaitingWrite {
                    since: Instant::now(),
                    cause,
                });
                drop(waiting);
                vtop_log::stderr_line!("warning: {message}");
            }
            Some(waiting) => {
                let since = waiting.since.elapsed().as_secs();
                waiting.cause = cause;
                if since >= REMIND_AFTER.as_secs() {
                    let _ = vtop_meta::transport::warn_rate_limited(
                        &key,
                        &format!("{message}. It has waited {since} s"),
                    );
                }
            }
        }
    }

    /// Persist a pending mark, at most once per [`MARK_RETRY`]. Cheap when
    /// there is nothing pending: one atomic load.
    pub(crate) fn persist_pending(&self) {
        if self.durable.load(std::sync::atomic::Ordering::SeqCst)
            || !self.broken.load(std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        {
            let mut last = self
                .last_attempt
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let now = std::time::Instant::now();
            if last.is_some_and(|at| now.saturating_duration_since(at) < MARK_RETRY) {
                return;
            }
            *last = Some(now);
        }
        self.persist_now();
    }

    fn persist_now(&self) {
        Self::say(None, self.persist());
    }

    /// Say that the history is broken, if that is news, and what became of the
    /// mark ([`Self::persist`]).
    fn say(broken: Option<&str>, saved: Option<Result<String, String>>) {
        if let Some(message) = broken {
            vtop_log::stderr_line!("error: {}", Self::broken_line(message, saved.as_ref()));
        }
        match saved {
            Some(Ok(line)) => vtop_log::stderr_line!("warning: {line}"),
            // The line above has it.
            Some(Err(_)) if broken.is_some() => {}
            Some(Err(line)) => {
                let _ =
                    vtop_meta::transport::warn_rate_limited("epoch-history-mark-pending", &line);
            }
            None => {}
        }
    }

    /// `message` says that a restart keeps refusing the replica. That is not so
    /// while the mark is not on disk.
    fn broken_line(message: &str, saved: Option<&Result<String, String>>) -> String {
        match saved {
            Some(Err(problem)) => format!("{message}. The mark is not safe on disk yet: {problem}"),
            _ => message.to_owned(),
        }
    }

    /// Write the mark. Returns what there is to say: that it is on disk now,
    /// or why it is not. Nothing if it was on disk before, or if there is no
    /// break or no journal to write it beside.
    fn persist(&self) -> Option<Result<String, String>> {
        let reason = self.reason()?;
        let marker = self
            .marker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        // No journal attached yet: attaching one persists it.
        let marker = marker?;
        if let Err(error) = marker.write(&reason) {
            return Some(Err(format!(
                "the broken-history mark could not be written to {} ({error}); it is retried \
                 on every fence and append. Until it is on disk a restart would forget the \
                 break: free space and leave the replica running until this clears (#881)",
                marker.path.display()
            )));
        }
        let before = self.durable.swap(true, std::sync::atomic::Ordering::SeqCst);
        (!before).then(|| {
            Ok(format!(
                "the broken-history mark is on disk at {}; a restart keeps refusing this \
                 replica until it is repaired (#881)",
                marker.path.display()
            ))
        })
    }
}

/// The persisted form of a broken epoch history (#881): a sidecar beside the
/// journal holding the operator message, written the way the journal's other
/// sidecars are (staged, fsynced, renamed over, the directory fsynced), so a
/// reader sees the whole mark or none.
#[derive(Clone)]
pub struct BreakMarker {
    env: Env,
    path: PathBuf,
    /// What the mark said when the journal was opened.
    at_open: Option<String>,
}

impl std::fmt::Debug for BreakMarker {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BreakMarker")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl BreakMarker {
    /// The mark beside the journal at `journal_path`.
    pub fn beside(env: &Env, journal_path: impl AsRef<Path>) -> Self {
        Self {
            env: env.clone(),
            path: break_path(journal_path.as_ref()),
            at_open: None,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The persisted message, if a mark is on disk.
    ///
    /// A read that FAILS is an error (#727): it says neither that the history
    /// is broken nor that it is whole. A leader that took it for broken would
    /// have no history to hold against its followers.
    pub fn read(&self) -> BrokerResult<Option<String>> {
        let failed = |source| FencingEpochJournal::io(&self.path, source);
        if !self.env.storage.exists(&self.path).map_err(failed)? {
            return Ok(None);
        }
        let bytes = self.env.storage.read(&self.path).map_err(failed)?;
        Ok(Some(String::from_utf8_lossy(&bytes).into_owned()))
    }

    fn write(&self, reason: &str) -> BrokerResult<()> {
        let scratch = rewrite_path(&self.path);
        self.env
            .storage
            .open(&scratch, OpenMode::CreateAppend)
            .and_then(|mut file| {
                file.set_len(0)?;
                file.seek(SeekFrom::Start(0))?;
                file.write_all(reason.as_bytes())?;
                file.sync_data()
            })
            .and_then(|()| self.env.storage.rename(&scratch, &self.path))
            .map_err(|source| FencingEpochJournal::io(&self.path, source))?;
        self.sync_name()
    }

    /// Make the mark's directory entry durable. Its bytes are: they are
    /// fsynced before the rename.
    fn sync_name(&self) -> BrokerResult<()> {
        FencingEpochJournal::sync_parent(&self.env, &self.path)
    }

    /// Remove the mark, durably. Only a repair, which rebuilds the
    /// directory's history from an intact replica, may call this.
    pub fn clear(&self) -> BrokerResult<()> {
        if !self
            .env
            .storage
            .exists(&self.path)
            .map_err(|source| FencingEpochJournal::io(&self.path, source))?
        {
            return Ok(());
        }
        self.env
            .storage
            .remove_file(&self.path)
            .map_err(|source| FencingEpochJournal::io(&self.path, source))?;
        FencingEpochJournal::sync_parent(&self.env, &self.path)
    }
}

/// Where the broken-history mark of the journal at `path` lives.
fn break_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .map(std::ffi::OsStr::to_os_string)
        .unwrap_or_default();
    name.push(".broken");
    path.with_file_name(name)
}

/// Which replica an [`EpochHistoryHealth`] message is about.
pub(crate) struct ReplicaName<'a> {
    pub(crate) node_id: uuid::Uuid,
    pub(crate) topic: &'a str,
    pub(crate) range_id: uuid::Uuid,
}

const MAGIC: &[u8; 8] = b"VTOPFNC1";
const VERSION: u16 = 1;
/// The same layout as [`VERSION`], with a kept dispute recorded beside the
/// journal (#635, [`crate::kept_dispute`]). Raised while one is pending,
/// lowered once it is cleared. Every release before #635 refuses any version
/// but 1, so an older binary refuses this directory whenever it could
/// otherwise serve the disputed suffix with no record of the dispute. A crash
/// between clearing the record and lowering the gate can leave the gate up
/// with no record; this release lowers it at its next open.
/// The two versions differ only in their low byte, so raising and lowering
/// the gate is a one-byte write, which a crash cannot tear.
const VERSION_DISPUTE_PENDING: u16 = 2;
/// Where the version's low byte sits: after the 8-byte magic and the high
/// byte.
const GATE_BYTE_OFFSET: u64 = 9;
const HEADER_BYTES: u64 = 10;
/// The leader-lineage sidecar (#640): `magic | version u16 | epoch u64 |
/// anchor u64 | state u8 | count u32 | count x (epoch u64, start u64) |
/// BLAKE3-32 over everything before it`, big-endian like the journal. `state`
/// is [`LINEAGE_FOLLOWING`] or [`LINEAGE_WAITING_ON_DISPUTE`].
const LINEAGE_MAGIC: &[u8; 8] = b"VTOPFLN1";
const LINEAGE_VERSION: u16 = 1;
const LINEAGE_HEADER_BYTES: usize = 8 + 2 + 8 + 8 + 1 + 4;
/// The lineage is followed: appends under its epoch are filed by it.
const LINEAGE_FOLLOWING: u8 = 0;
/// The fence that carried it kept a dispute; it is taken once that settles.
const LINEAGE_WAITING_ON_DISPUTE: u8 = 1;
const LINEAGE_CHECKSUM_BYTES: usize = 32;
/// The longest sidecar a lineage of `MAX_ENTRIES` entries encodes to. A
/// longer file is refused before it is read (#648 review).
const MAX_LINEAGE_BYTES: u64 =
    (LINEAGE_HEADER_BYTES + MAX_ENTRIES * ENTRY_BYTES + LINEAGE_CHECKSUM_BYTES) as u64;
/// Appended to the journal's file name to name its lineage sidecar.
const LINEAGE_SUFFIX: &str = ".leader";
/// `(epoch, start_offset)`, both big-endian u64.
const ENTRY_BYTES: usize = 16;
/// A range would need this many leadership changes to reach the bound; far
/// past that, something is flapping and the operator needs to know rather
/// than have the file grow without limit.
///
/// Deliberately the SAME bound the wire enforces, taken from there rather than
/// chosen here. A vector exists to be compared against a peer's, so one too
/// large to transmit cannot do the only job it has: the replica would hold a
/// perfectly valid local history, fail to encode it, and report "unknown" to
/// every peer forever. Sharing the constant makes "locally recoverable" imply
/// "transmittable" by construction instead of by coincidence.
pub(crate) const MAX_ENTRIES: usize = vtop_protocol::MAX_REPLICA_EPOCH_STARTS;

/// What comparing two replicas' lineages established (#240).
///
/// Three outcomes, not two, because "we could not tell" and "we agree" license
/// completely different actions and must not share a representation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lineage {
    /// Every position both replicas recorded matches. Nothing to discard.
    Agreed,
    /// They disagree; everything at or above this offset is suspect and must
    /// go before the replicas can share a log again.
    DivergesAt(u64),
    /// No provable common history — at least one side cannot vouch for its own
    /// lineage. Not a licence to truncate anything.
    Unknown,
}

/// One epoch's first offset on this replica.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EpochStart {
    pub epoch: u64,
    pub start_offset: u64,
}

/// The history of the leader this replica follows under `epoch` (#640): see
/// the module docs.
#[derive(Clone, Debug, PartialEq, Eq)]
struct LeaderLineage {
    epoch: u64,
    /// This replica's tail when it took the lineage. Below it, its own
    /// history agreed with `entries`; from it, every record it holds came
    /// from `epoch`'s leader. Only ever lowered (a truncation, or records a
    /// crash lost), never raised.
    anchor: u64,
    /// The fence that carried it kept a dispute at `epoch` (#640, with
    /// #635): the replica holds records the caller does not, so the vector
    /// says nothing about who wrote those. Waiting, it is never followed;
    /// once the dispute settles it is taken afresh at the tail the
    /// settlement leaves ([`FencingEpochJournal::take_leader_lineage`]), with
    /// the same agreement check as at a fence. `anchor` means nothing while
    /// it waits.
    waiting_on_dispute: bool,
    /// The leader's vector as it sent it with the fence.
    entries: Vec<EpochStart>,
}

/// What [`FencingEpochJournal::follow_leader_lineage`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LineageFollow {
    /// No lineage for that epoch: attribute the way adoption always has.
    NotHeld,
    /// The records through the tail are filed under the leader's entries.
    /// `complete` once the tail has reached the leader's last entry, after
    /// which further appends under the epoch change nothing.
    Following { complete: bool },
}

/// Where the log a journal describes stands, for
/// [`FencingEpochJournal::catch_up`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct LogView {
    pub(crate) tail: u64,
    pub(crate) base: u64,
    /// Take a lineage that waited for a dispute, unless the dispute kept at
    /// this epoch is still open. `None` leaves it waiting: a leader's broker
    /// follows nobody.
    pub(crate) take_waiting_unless: Option<Option<u64>>,
}

/// What the journal owes since the disk refused a write (#727).
///
/// # Invariant
///
/// WHAT IS OWED IS THE NEW STATE, NEVER THE ONE BEFORE IT. A step whose write
/// was refused has been decided: the epoch is adopted, the log is cut, the
/// fence brought its leader's history. So the retry must end where the write
/// would have, and nobody is told the step is done before it does:
///
/// * The leader's lineage, held, followed or dropped, is the decided one in
///   memory from the moment it is decided, whatever the disk said
///   ([`FencingEpochJournal::set_lineage`], the one place that writes it).
///   The retry writes what memory holds. Memory kept at the state before
///   would make the retry write THAT, succeed, and open the gate with the
///   new leader's history gone; what it sent would then be filed under the
///   wrong epoch, with nothing to show for it.
/// * The entries in memory are those the disk last acknowledged, and every
///   change to them that was refused is named here (`adopt`, `first`), or
///   follows from the log's tail (a cut) or from the lineage (a filing).
/// * A kept dispute is not owed. Its write returns the error, which refuses
///   the fence or the append that asked for it, and the next one starts that
///   step again.
/// * [`FencingEpochJournal::catch_up`] succeeds only when all of it is on
///   disk, and a fence, a vote, an append and a listing for a repair are
///   answered only then.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Owed {
    /// Where the log stood. Nothing is appended while a write is owed, so it
    /// stands there still; a log that does not is one this journal can no
    /// longer vouch for.
    pub(crate) tail: u64,
    /// Record this epoch at the tail, as an adoption does.
    pub(crate) adopt: Option<u64>,
    /// Record this epoch from offset 0 if there is no history: the first
    /// epoch of an empty log, or an operator's attestation (#636).
    pub(crate) first: Option<u64>,
}

impl Owed {
    /// Only what the log itself says: entries past `tail` go, and records up
    /// to it are filed under the lineage they came with.
    pub(crate) fn at(tail: u64) -> Self {
        Self {
            tail,
            adopt: None,
            first: None,
        }
    }
}

/// One open journal, as the other handles of its file see it.
///
/// A role change reopens the journal in the same process, and a call still
/// running can keep the previous object alive. Two things follow (#727):
/// the new handle must know whether the old one left the file whole, or it
/// has to write it anew; and the old one must never write again, or a retry
/// it still owed would rename an older history over the current one. A write
/// holds `superseded` to its end, and the next open sets it before it reads
/// anything, so it sees a write that was under way, and nothing it reads or
/// writes itself, the kept dispute included, meets a later write of the old
/// one.
#[derive(Default)]
struct JournalHandle {
    /// The file was opened again since. Held for the length of a write, and
    /// of the open.
    superseded: Mutex<bool>,
    /// The disk is known to have the journal, and it owes no write.
    journal_whole: AtomicBool,
    /// The disk is known to have the kept dispute beside it.
    dispute_whole: AtomicBool,
}

/// What the previous handle of this process left whole on disk. Nothing, if
/// there was none.
#[derive(Clone, Copy, Default)]
struct LeftWhole {
    journal: bool,
    dispute: bool,
}

impl JournalHandle {
    /// Stop this handle from writing, after a write that is under way.
    /// Returns what it left whole.
    fn supersede(&self) -> LeftWhole {
        let mut superseded = self
            .superseded
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *superseded = true;
        if self.superseded.is_poisoned() {
            // A panic in the middle of a write leaves nothing to rely on.
            return LeftWhole::default();
        }
        LeftWhole {
            journal: self.journal_whole.load(Ordering::SeqCst),
            dispute: self.dispute_whole.load(Ordering::SeqCst),
        }
    }
}

/// The newest open handle of each journal on the real filesystem, where a
/// path names one file for the process.
static OPEN_JOURNALS: Mutex<std::collections::BTreeMap<PathBuf, Arc<JournalHandle>>> =
    Mutex::new(std::collections::BTreeMap::new());

/// What a replica can say about the fencing epochs it has seen.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KnownEpochs {
    /// Its epoch history. Empty means unknown, never "no leadership changes".
    pub epoch_starts: Vec<EpochStart>,
    /// The highest epoch it knows: the one it holds, or one on disk, in its
    /// history or in the lineage of a leader that is still catching it up
    /// (#640). `Some(0)` when it knows none, and `None` when it cannot tell.
    ///
    /// Metadata restored from an older copy grants epochs a second time, and
    /// only the replicas still know that an epoch was used. The number means "at
    /// least this one". It can be too low after a restart that was followed by a
    /// fence at a lower epoch, after a repair from a replica that names it above
    /// what was copied, and after a crash between a cut and the entry filed
    /// again at the cut.
    pub highest_epoch: Option<u64>,
}

/// What a replica that holds `held` answers from its journal. One body for
/// [`crate::LocalBroker`] and [`crate::replication::InProcessFollower`], so the
/// guards cannot drift. `holds_records` looks at the log, whose lock a leader
/// keeps over an fsync: it is asked only where no epoch is filed, and never
/// under the lock of the journal.
pub(crate) fn known_epochs_in(
    journal: &Mutex<Option<FencingEpochJournal>>,
    health: &EpochHistoryHealth,
    held: &AtomicU64,
    holds_records: impl FnOnce() -> bool,
) -> KnownEpochs {
    let known = {
        // Flags read UNDER the lock; see `LocalBroker::epoch_starts`.
        let guard = journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if health.is_broken() || health.write_pending() {
            return KnownEpochs::default();
        }
        guard.as_ref().map(FencingEpochJournal::known_epochs)
    };
    let mut known = known.unwrap_or_default();
    // Records that no epoch is filed for came from one, and no lineage beside
    // them says that it was the last.
    if known.epoch_starts.is_empty() && holds_records() {
        known.highest_epoch = None;
    }
    let held = held.load(Ordering::SeqCst);
    known.highest_epoch = known.highest_epoch.map(|epoch| epoch.max(held));
    known
}

/// A replica that leads at `epoch` no longer needs what a leader's history that
/// cannot be read may name, so the damaged file is emptied and the replica can
/// tell its highest epoch again. `Ok(false)` if there was no such file, or if
/// `epoch` is not the last entry of its own history on disk. One body for
/// [`crate::LocalBroker`] and [`crate::replication::InProcessFollower`].
///
/// PRECONDITION, on every caller: metadata has recorded the promotion of this
/// replica at `epoch`, and before `epoch` was requested this replica counted as
/// one that was not heard, and every answer that was counted named an epoch.
/// Then no epoch from `epoch` on had a majority before, whatever the file names.
pub(crate) fn drop_refused_lineage_in(
    journal: &Mutex<Option<FencingEpochJournal>>,
    health: &EpochHistoryHealth,
    epoch: u64,
) -> BrokerResult<bool> {
    let mut guard = journal
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if health.is_broken() {
        return Ok(false);
    }
    if health.write_pending() {
        return Err(BrokerError::EpochHistoryBehind(health.refusal()));
    }
    guard
        .as_mut()
        .map_or(Ok(false), |journal| journal.drop_refused_lineage(epoch))
}

/// Durable `(epoch → start offset)` vector for one range replica.
pub struct FencingEpochJournal {
    env: Env,
    path: PathBuf,
    file: Box<dyn StorageFile>,
    entries: Vec<EpochStart>,
    /// See [`LeaderLineage`]; `None` when there is none, or its sidecar did
    /// not read back.
    lineage: Option<LeaderLineage>,
    /// The sidecar was there at the open and did not read back, and none was
    /// written since: it may name a higher epoch than anything else here.
    lineage_refused: bool,
    /// Says so without the journal's lock.
    damaged: Arc<AtomicBool>,
    /// The file may not say what `entries` and `dispute_gate` say, or may say
    /// it only in the page cache: a write or fsync failed, or another process
    /// wrote it and may have died after one that did. The next write is then
    /// the whole journal, to a new file ([`Self::replace_entries`]); nothing
    /// is appended to this one.
    unsettled: bool,
    /// The same for the lineage sidecar and `lineage`.
    lineage_unsettled: bool,
    /// What a refused write left to do, while a replica holds the journal.
    owed: Option<Owed>,
    /// Whether a write is owed, for the [`EpochHistoryHealth`] of the replica
    /// that holds the journal.
    behind: Option<Arc<AtomicBool>>,
    /// How many entries it holds, for the same reader.
    held: Arc<AtomicU64>,
    /// Only for a file on the real filesystem.
    handle: Option<Arc<JournalHandle>>,
    /// The disk is known to have the file: this handle created it or wrote it
    /// anew, or an earlier one of this process left it whole.
    confirmed: bool,
    /// The header says [`VERSION_DISPUTE_PENDING`] (#635).
    dispute_gate: bool,
    /// The kept-dispute record beside this journal (#635).
    kept_dispute: KeptDisputeFile,
    /// The mark of a broken history beside this journal (#881).
    break_marker: BreakMarker,
}

impl FencingEpochJournal {
    /// Open the journal at `path` for a replica of this process. A replica
    /// that still holds it cannot write it any more: to look at the file
    /// beside a live replica, use [`Self::open_in`].
    pub fn open(path: impl AsRef<Path>) -> BrokerResult<Self> {
        // The last one opened may write, whichever is attached first.
        let handle = Arc::new(JournalHandle::default());
        // Held until the file is recovered, so opens of one path that overlap
        // queue behind each other and behind a write under way. It cannot
        // deadlock. This one is free: nobody else has the handle yet. The
        // registry is locked for the insert only, and nobody waits for a
        // handle while holding it. The one lock waited for with this one held
        // is the previous handle's, and every wait goes to an older handle: a
        // writer holds its own and waits for none. An error or a panic below
        // releases it, with nothing marked whole.
        let _recovering = handle
            .superseded
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let previous = OPEN_JOURNALS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(path.as_ref().to_path_buf(), Arc::clone(&handle));
        let left = previous.map_or_else(LeftWhole::default, |previous| previous.supersede());
        let mut journal = Self::open_over(&Env::real(), path, left)?;
        journal.handle = Some(Arc::clone(&handle));
        journal.refresh();
        Ok(journal)
    }

    /// Open the journal at `path`, creating it if it is missing.
    ///
    /// A full disk does not keep a node down (#727): where the open has
    /// something to write (a header, a cut) and the disk refuses, the journal
    /// opens with what the file is known to hold and the write is owed, so a
    /// replica that attaches it takes nothing until it is done.
    pub fn open_in(env: &Env, path: impl AsRef<Path>) -> BrokerResult<Self> {
        Self::open_over(env, path, LeftWhole::default())
    }

    fn open_over(env: &Env, path: impl AsRef<Path>, left: LeftWhole) -> BrokerResult<Self> {
        let path = path.as_ref().to_path_buf();
        let mut break_marker = BreakMarker::beside(env, &path);
        break_marker.at_open = break_marker.read()?;
        let mut file = env
            .storage
            .open(&path, OpenMode::CreateAppend)
            .map_err(|source| Self::io(&path, source))?;
        let DecodedJournal {
            len,
            valid_bytes,
            entries,
            dispute_gate,
        } = read_journal(file.as_mut(), &path)?;
        if len > 0 && valid_bytes == 0 {
            vtop_log::stderr_line!(
                "warning: fencing-epoch journal {} held only {len} of its {HEADER_BYTES} header \
                 bytes, left by a creation that a crash or a full disk cut short. It never held \
                 an epoch, so the node writes the header again and is starting with an empty \
                 history, as a new replica does; nothing is lost. Nothing to do, unless the \
                 disk is still full: then free space (#727)",
                path.display()
            );
        }
        if valid_bytes == 0 {
            // Cut first: a short header found above is written over whole.
            // fsync of the file is not enough: without syncing the directory,
            // a power loss can lose the directory entry itself and take the
            // whole history with it, putting this replica back to "unknown"
            // after a crash — the one moment the vector exists for.
            let created = file
                .set_len(0)
                .and_then(|()| file.seek(SeekFrom::Start(0)).map(drop))
                .and_then(|()| file.write_all(MAGIC))
                .and_then(|()| file.write_all(&VERSION.to_be_bytes()))
                .and_then(|()| file.sync_data())
                .map_err(|source| Self::io(&path, source))
                .and_then(|()| Self::sync_parent(env, &path));
            if let Err(problem) = &created {
                vtop_log::stderr_line!(
                    "warning: the header of fencing-epoch journal {} could not be written \
                     ({problem}); the node starts, and takes no record for this range until it \
                     is. If the disk is full, free space, then wait (#727)",
                    path.display()
                );
            }
            // Two sidecars, each with its own name and magic: the leader
            // lineage (#640) and the kept dispute (#635).
            let (lineage, lineage_refused) = read_lineage(env, &lineage_path(&path))?;
            let kept_dispute = KeptDisputeFile::open_in(
                env,
                crate::kept_dispute::sidecar_path(&path),
                left.dispute,
            )?;
            return Ok(Self {
                env: env.clone(),
                path,
                file,
                entries: Vec::new(),
                lineage,
                lineage_refused,
                unsettled: created.is_err(),
                lineage_unsettled: false,
                owed: None,
                behind: None,
                held: Arc::default(),
                damaged: Arc::default(),
                handle: None,
                confirmed: created.is_ok(),
                dispute_gate: false,
                kept_dispute,
                break_marker,
            });
        }
        let whole = entries.len();
        // A torn tail must be removed from the FILE, not just from memory.
        // Leaving the fragment means the next append lands after it, so every
        // entry from then on is misaligned by however many bytes it held — and
        // the restart after that reads (epoch, start) pairs straddling entry
        // boundaries. That either refuses to open, permanently losing a
        // history this code had already recovered once, or silently yields
        // wrong offsets. Same rule the segment recovery path applies.
        let mut unsettled = false;
        if valid_bytes != len {
            // A cut the disk refuses is made by the next write, which is the
            // whole journal: nothing is appended after the fragment.
            unsettled = file
                .set_len(valid_bytes)
                .and_then(|()| file.sync_data())
                .is_err();
            // Said, not done silently (#727): the same cut on the producer
            // epoch journal prints the same kind of line.
            vtop_log::stderr_line!(
                "warning: fencing-epoch journal {} ended in a partial entry ({} bytes at byte \
                 {valid_bytes}), left by an append that a crash or a full disk cut short. That \
                 append never completed, so the node removes the bytes, keeps the {whole} whole \
                 {} before them, and is starting normally. Nothing to do, unless the disk is \
                 still full: then free space (#727)",
                path.display(),
                len - valid_bytes,
                if whole == 1 { "entry" } else { "entries" },
            );
        }
        file.seek(SeekFrom::End(0))
            .map_err(|source| Self::io(&path, source))?;
        let (lineage, lineage_refused) = read_lineage(env, &lineage_path(&path))?;
        let kept_dispute =
            KeptDisputeFile::open_in(env, crate::kept_dispute::sidecar_path(&path), left.dispute)?;
        let mut journal = Self {
            env: env.clone(),
            path,
            file,
            entries,
            lineage,
            lineage_refused,
            unsettled,
            lineage_unsettled: false,
            owed: None,
            behind: None,
            held: Arc::default(),
            damaged: Arc::default(),
            handle: None,
            confirmed: left.journal,
            dispute_gate,
            kept_dispute,
            break_marker,
        };
        // A raised gate with no record is a crash between clearing the record
        // and lowering the gate (#643 review). Lowered here, by every open,
        // so older binaries are kept out only while a record may be pending.
        // A failure is reported, not fatal: a gate left up only keeps older
        // binaries out a little longer, and the next open retries.
        if journal.dispute_gate && journal.kept_dispute.current().is_none() {
            if let Err(problem) = journal.clear_kept_dispute() {
                vtop_log::stderr_line!(
                    "fencing-epoch journal {}: could not lower the dispute gate left up with no \
                     dispute recorded; older binaries stay refused until an open lowers it \
                     (#635): {problem}",
                    journal.path.display()
                );
            }
        }
        Ok(journal)
    }

    /// Hand the journal to a replica, whose [`EpochHistoryHealth`] reads
    /// `behind`. A file this handle did not create, and that no handle of
    /// this process left whole, is written anew by the next catch-up: what it
    /// reads back may not be on disk (see the module docs).
    ///
    /// That costs one file of at most 64 KiB written and fsynced, a rename
    /// and a directory fsync, once per process start and range. A role change
    /// finds the file whole and pays nothing.
    fn attach(&mut self, behind: Arc<AtomicBool>) {
        self.behind = Some(behind);
        if !self.confirmed {
            self.unsettled = true;
        }
        self.refresh();
    }

    fn is_behind(&self) -> bool {
        self.unsettled || self.lineage_unsettled || self.owed.is_some()
    }

    /// Publish whether a write is owed, how many entries there are, and what
    /// the next handle finds whole.
    /// Called after every change to what says so.
    fn refresh(&self) {
        let is_behind = self.is_behind();
        if let Some(behind) = &self.behind {
            behind.store(is_behind, Ordering::SeqCst);
        }
        self.held.store(self.entries.len() as u64, Ordering::SeqCst);
        self.damaged.store(self.lineage_refused, Ordering::SeqCst);
        if let Some(handle) = &self.handle {
            handle
                .journal_whole
                .store(self.confirmed && !is_behind, Ordering::SeqCst);
            handle
                .dispute_whole
                .store(self.kept_dispute.is_whole(), Ordering::SeqCst);
        }
    }

    /// Refuse to write through a handle another one has replaced.
    fn writable(&self) -> BrokerResult<()> {
        Self::hold(self.handle.as_ref(), &self.path).map(drop)
    }

    /// [`Self::writable`] for the length of one write: until the guard is
    /// dropped no other handle takes the file over.
    fn hold<'a>(
        handle: Option<&'a Arc<JournalHandle>>,
        path: &Path,
    ) -> BrokerResult<Option<MutexGuard<'a, bool>>> {
        let Some(handle) = handle else {
            return Ok(None);
        };
        let superseded = handle
            .superseded
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if *superseded {
            return Err(BrokerError::EpochHistoryBehind(format!(
                "{} was opened again since, after a role change; this copy no longer writes it",
                path.display()
            )));
        }
        Ok(Some(superseded))
    }

    /// The file may no longer say what memory does.
    fn unsettle(&mut self) {
        self.unsettled = true;
        self.refresh();
    }

    /// Add `owed` to what [`Self::catch_up`] does. The first refusal says
    /// where the log stood; a newer epoch replaces an older one, which owns
    /// no record.
    pub(crate) fn owe(&mut self, owed: Owed) {
        self.owed = Some(match self.owed {
            None => owed,
            Some(before) => Owed {
                tail: before.tail,
                adopt: before.adopt.max(owed.adopt),
                first: before.first.or(owed.first),
            },
        });
        self.refresh();
    }

    /// Do everything a refused write left undone (#727). Every step is one
    /// the journal takes anyway, in the order the open takes them, and each
    /// is a no-op once done, so a failure anywhere is retried from the top.
    ///
    /// A log that is not where it stood when the write failed is refused:
    /// records came or went that this journal was never told about, and that
    /// is a hole.
    pub(crate) fn catch_up(&mut self, log: LogView) -> BrokerResult<()> {
        if !self.is_behind() {
            return Ok(());
        }
        self.writable()?;
        if let Some(owed) = self.owed.filter(|owed| owed.tail != log.tail) {
            return Err(Self::corrupt(format!(
                "a write was refused with the log at {} and the log is at {} now; the records \
                 between them were never described",
                owed.tail, log.tail
            )));
        }
        if self.lineage_unsettled {
            let lineage = self.lineage.clone();
            self.set_lineage(lineage)?;
        }
        if self.owed.is_some() {
            // Entries past the tail claim records the log does not hold: a
            // truncation shortened the log first (#240). One AT the tail is
            // an epoch adopted and not yet written under, and stays. The
            // anchor comes down before the entries, as in `truncate_to`.
            self.lower_lineage_anchor(log.tail)?;
            let keep = self
                .entries
                .iter()
                .take_while(|entry| entry.start_offset <= log.tail)
                .count();
            self.truncate_entries(keep)?;
        }
        if self.unsettled {
            let entries = self.entries.clone();
            self.replace_entries(&entries)?;
        }
        if let Some(owed) = self.owed {
            if let Some(epoch) = owed.first.filter(|_| self.entries.is_empty()) {
                self.record(epoch, 0)?;
            }
            // A history held while its fence's dispute was open, whose
            // dispute is gone: a settlement a crash or a refused write cut
            // short, or a record judged stale. Taken at the tail, as the
            // settlement would have: the agreement check below the tail
            // refuses it while any record held is still this replica's own.
            if let Some((epoch, disputed)) = self
                .waiting_leader_lineage_epoch()
                .zip(log.take_waiting_unless)
            {
                if disputed != Some(epoch) {
                    let leader = self.waiting_leader_lineage(epoch).unwrap_or_default();
                    self.take_leader_lineage(epoch, &leader, log.tail, log.base)?;
                }
            }
            match owed.adopt {
                Some(epoch) => self.adopt(epoch, log.tail).map(drop)?,
                None => self.follow_held_leader_lineage(log.tail).map(drop)?,
            }
            self.owed = None;
        }
        self.refresh();
        Ok(())
    }

    /// Adopt `epoch` with the log at `tail`: by the lineage of its leader if
    /// this replica holds it, or else at the tail, after the records already
    /// in the log are filed under the lineage it does hold. An append group
    /// refused after its earlier members were applied returned before
    /// following it, and the newer epoch recorded at the tail would seal them
    /// under whatever the journal said (#648 review).
    ///
    /// Returns whether the lineage still has entries the log has not reached.
    pub(crate) fn adopt(&mut self, epoch: u64, tail: u64) -> BrokerResult<bool> {
        if let LineageFollow::Following { complete } = self.follow_leader_lineage(epoch, tail)? {
            return Ok(!complete);
        }
        self.follow_held_leader_lineage(tail)?;
        self.record_adoption(epoch, tail)?;
        Ok(false)
    }

    /// Whether the newest epoch this history names is older than `epoch`: what
    /// is written under `epoch` would be filed under that older one. `false`
    /// for an empty history, which is unknown and stays so.
    pub(crate) fn ends_before(&self, epoch: u64) -> bool {
        self.entries.last().is_some_and(|last| last.epoch < epoch)
    }

    /// Record an epoch adoption, honoring what the journal already knows.
    ///
    /// The append path's [`Self::record`] is the right tool when this replica
    /// itself is living through the epoch change. Adoption — a lease watcher
    /// or fence observing the current epoch — has two extra cases that
    /// `record` must refuse but adoption must survive (#315):
    ///
    /// * **The epoch is already in the vector.** An installed history from a
    ///   repair ends with the source's current epoch at the offset it truly
    ///   began; the replica then re-observes that same epoch at its own tail.
    ///   Re-recording at the tail would be refused as a conflicting start and
    ///   latch the journal broken — destroying the transferred lineage at the
    ///   first metadata poll. The recorded start is the truth; the adoption
    ///   is a no-op.
    /// * **The vector is empty over a log that has records.** A first entry
    ///   at a non-zero tail is not lineage, it is ignorance dressed as
    ///   history: a lone `(epoch, tail)` entry compares as divergence at
    ///   offset zero against any real vector, and the reconciliation it
    ///   feeds would truncate everything below it. The journal stays empty —
    ///   honestly "unknown" — until a complete history is installed or the
    ///   log is truncated to its base. This mirrors the seeding rule in
    ///   `set_fencing_epoch_journal`, now held on every adoption instead of
    ///   only the first attach.
    pub fn record_adoption(&mut self, epoch: u64, start_offset: u64) -> BrokerResult<()> {
        if self.entries.iter().any(|entry| entry.epoch == epoch) {
            return Ok(());
        }
        if self.entries.is_empty() && start_offset > 0 {
            return Ok(());
        }
        self.record(epoch, start_offset)
    }

    /// Make this replica's log the range's history on an operator's word
    /// (#636): after metadata recorded a promotion made under an attestation
    /// naming this replica, a journal that is EMPTY over a log with records
    /// gets `(epoch, 0)` - every record it holds owned by the attested epoch.
    ///
    /// The one place a first entry below the tail is written without a
    /// history to copy, and the exception [`Self::record_adoption`] refuses
    /// everywhere else: without proof, such an entry is ignorance dressed as
    /// history. Here it is the operator's statement, recorded in metadata,
    /// and it is what makes the override recover anything - without it the
    /// promoted replica still has no history, repair from it installs none,
    /// and the next failover refuses again with the attestation used up.
    ///
    /// A journal that already holds a history is left as it is (`Ok(false)`):
    /// the override never rewrites a history that exists.
    pub fn seed_attested_history(&mut self, epoch: u64) -> BrokerResult<bool> {
        if !self.entries.is_empty() {
            return Ok(false);
        }
        self.record(epoch, 0)?;
        Ok(true)
    }

    /// [`Self::seed_attested_history`] on the journal a replica holds, with
    /// the guards every holder needs (#636): a broken history refuses (a
    /// seed over a vector with a hole would hide the hole), a replica with no
    /// journal refuses (there is nowhere to write), and a write the disk
    /// refuses is an error now and is owed (#727). One body for [`crate::LocalBroker`] and
    /// [`crate::replication::InProcessFollower`], so the guards cannot drift.
    ///
    /// PRECONDITION, on every caller: metadata has recorded a promotion of
    /// this replica made under an attestation naming it. Written before that
    /// record, the seed is lineage nobody authorized.
    pub(crate) fn seed_attested_history_in(
        journal: &std::sync::Mutex<Option<FencingEpochJournal>>,
        broken: &EpochHistoryHealth,
        replica: &ReplicaName<'_>,
        epoch: u64,
        log: LogView,
    ) -> BrokerResult<bool> {
        let mut guard = journal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if broken.is_broken() {
            return Err(BrokerError::EpochJournalCorrupt(
                "this replica's epoch history is broken; an attested history cannot be written \
                 over it"
                    .to_owned(),
            ));
        }
        let Some(journal) = guard.as_mut() else {
            return Err(BrokerError::EpochJournalCorrupt(
                "no epoch journal is attached to this replica".to_owned(),
            ));
        };
        let owed = Owed {
            first: Some(epoch),
            ..Owed::at(log.tail)
        };
        if broken.write_pending() {
            let was_empty = journal.entries.is_empty();
            journal.owe(owed);
            if !broken.catch_up(journal, replica, log) {
                return Err(BrokerError::EpochHistoryBehind(broken.refusal()));
            }
            return Ok(was_empty && !journal.entries.is_empty());
        }
        journal.seed_attested_history(epoch).inspect_err(|error| {
            broken.failed(
                journal,
                replica,
                "writing an attested history",
                error,
                Some(owed),
            );
        })
    }

    /// Record that `epoch` begins at `start_offset` on this replica.
    ///
    /// Idempotent for an epoch already recorded, so a replica that re-observes
    /// its own current epoch — which a polling watcher does constantly — does
    /// not append a duplicate. Recording the SAME epoch at a different offset
    /// is refused rather than merged: it would mean this replica wrote under
    /// one epoch from two different positions, which cannot happen, and
    /// accepting it would corrupt every later comparison.
    pub fn record(&mut self, epoch: u64, start_offset: u64) -> BrokerResult<()> {
        if let Some(last) = self.entries.last().copied() {
            if epoch == last.epoch {
                if start_offset != last.start_offset {
                    return Err(Self::corrupt(format!(
                        "epoch {epoch} already starts at {} on this replica; refusing to \
                         re-record it at {start_offset}",
                        last.start_offset
                    )));
                }
                return Ok(());
            }
            if epoch < last.epoch {
                // Stale observation. Epochs are minted strictly increasing, so
                // this is a late-arriving read, not a rewind — ignore it
                // rather than corrupt the vector.
                return Ok(());
            }
            if start_offset < last.start_offset {
                return Err(Self::corrupt(format!(
                    "epoch {epoch} would start at {start_offset}, below epoch {}'s start {}",
                    last.epoch, last.start_offset
                )));
            }
        }
        if self.entries.len() >= MAX_ENTRIES {
            return Err(Self::corrupt(format!(
                "journal holds {MAX_ENTRIES} epochs; a range changing leadership this often \
                 needs an operator, not a larger file"
            )));
        }
        if self.unsettled {
            let mut target = self.entries.clone();
            target.push(EpochStart {
                epoch,
                start_offset,
            });
            return self.replace_entries(&target);
        }
        let handle = self.handle.clone();
        let _current = Self::hold(handle.as_ref(), &self.path)?;
        let mut record = [0_u8; ENTRY_BYTES];
        record[0..8].copy_from_slice(&epoch.to_be_bytes());
        record[8..16].copy_from_slice(&start_offset.to_be_bytes());
        // fsync before returning: the caller is about to serve under this
        // epoch, and a vector that loses its newest entry in a crash is back
        // to comparing bare offsets exactly when the answer matters.
        if let Err(source) = self
            .file
            .write_all(&record)
            .and_then(|()| self.file.sync_data())
        {
            // The file may now hold a partial record. Appending after it would
            // misalign every later entry, so the next write is a new file
            // rather than a retry onto uncertain bytes.
            self.unsettle();
            return Err(Self::io(&self.path, source));
        }
        self.entries.push(EpochStart {
            epoch,
            start_offset,
        });
        self.refresh();
        Ok(())
    }

    /// Drop every epoch that begins at or above `offset`, because the records
    /// it described have been truncated away.
    ///
    /// The vector's entries are claims about where records sit. Truncating the
    /// log without truncating this leaves entries pointing past the tail —
    /// claims about records that no longer exist. A peer comparing against them
    /// would compute a divergence point beyond the end of our log, and the next
    /// reconciliation would be arithmetic over a fiction.
    ///
    /// An epoch that STRADDLES the truncation point is kept, not dropped: it
    /// still owns the surviving records below `offset`, and its start offset is
    /// still where it began. Only epochs that begin at or above the cut lose
    /// their entire extent.
    ///
    /// Rewriting is a truncate-in-place: the surviving entries are a prefix of
    /// the file (entries are appended in increasing start offset), so shortening
    /// the file to the survivors' length is the whole edit. Unlike the segment,
    /// there is no separate boundary sidecar to order against — the file length
    /// IS the record count, so one `set_len` plus one fsync is atomic enough. A
    /// crash before the fsync leaves the longer file, which reads back as the
    /// pre-truncation vector: stale, but never a partial entry, because the
    /// length only ever moves between entry boundaries.
    pub fn truncate_to(&mut self, offset: u64) -> BrokerResult<usize> {
        // A leader lineage anchored above the cut now starts at it (#640):
        // the records the replica takes from here on come from the leader of
        // the epoch it holds, and below the cut it agreed with that leader
        // already. Lowering is always safe; only raising could re-attribute
        // records some other leadership wrote. Durable first (#648 review):
        // the records written from the cut on will be, too.
        self.lower_lineage_anchor(offset)?;
        let keep = self
            .entries
            .iter()
            .take_while(|entry| entry.start_offset < offset)
            .count();
        self.truncate_entries(keep)
    }

    /// Shorten the vector to its first `keep` entries, durably. The shared
    /// body of [`Self::truncate_to`] and the lineage re-derivation.
    fn truncate_entries(&mut self, keep: usize) -> BrokerResult<usize> {
        let dropped = self.entries.len().saturating_sub(keep);
        if dropped == 0 {
            return Ok(0);
        }
        if self.unsettled {
            let target = self.entries[..keep].to_vec();
            return self.replace_entries(&target).map(|()| dropped);
        }
        let handle = self.handle.clone();
        let _current = Self::hold(handle.as_ref(), &self.path)?;
        let new_len = HEADER_BYTES + (keep as u64) * ENTRY_BYTES as u64;
        if let Err(source) = self
            .file
            .set_len(new_len)
            .and_then(|()| self.file.sync_data())
        {
            self.unsettle();
            return Err(Self::io(&self.path, source));
        }
        if let Err(source) = self.file.seek(SeekFrom::Start(new_len)) {
            self.unsettle();
            return Err(Self::io(&self.path, source));
        }
        self.entries.truncate(keep);
        self.refresh();
        Ok(dropped)
    }

    /// Re-anchor the currently held epoch at `offset` after a truncation.
    ///
    /// Truncation can remove the entry that said where the held epoch began —
    /// it started above the cut, so its records are gone. The replica still
    /// holds that epoch and will write under it next, but the vector no longer
    /// says so, and the records it goes on to write would be attributed to
    /// whichever older epoch now sits at the end of the vector. That is a
    /// misattribution, and it is precisely what this file exists to prevent, so
    /// truncation has to close the hole it opened.
    ///
    /// A no-op when the vector already ends at or above `epoch`, and for epoch
    /// 0 — the "no grant yet" sentinel, which never wrote a record.
    pub fn record_held_epoch_at(&mut self, epoch: u64, offset: u64) -> BrokerResult<()> {
        if epoch == 0 {
            return Ok(());
        }
        if self.entries.last().is_some_and(|last| last.epoch >= epoch) {
            return Ok(());
        }
        self.record(epoch, offset)
    }

    /// Take `leader` as the history of the leader this replica follows under
    /// `epoch`, from `anchor` (this replica's tail) on (#640; see the module
    /// docs). Returns whether it was taken.
    ///
    /// `leader` is the vector the fence for `epoch` carried. It is taken only
    /// when it agrees with this replica's own history about every record the
    /// replica retains below `anchor`, compared on the retained window
    /// `[base, anchor)` exactly as reconciliation compares it
    /// ([`clamp_lineage`]). A replica with records the leader attributes
    /// otherwise, or a history either side cannot vouch for, keeps
    /// attributing the old way: the lineage tells it who wrote the records
    /// the leader SENDS it, and is no evidence about the ones it already has.
    ///
    /// Persisted before anything is re-derived from it, so a crash after this
    /// call finds the lineage again at the next open. One the disk refuses is
    /// owed (#727, the invariant at [`Owed`]). The caller re-derives with
    /// [`Self::follow_leader_lineage`].
    pub fn take_leader_lineage(
        &mut self,
        epoch: u64,
        leader: &[EpochStart],
        anchor: u64,
        base: u64,
    ) -> BrokerResult<bool> {
        // The leader's vector must be one this file could hold: the same
        // bound and the same ordering `open` enforces. Anything else is not
        // a history and is ignored, never half-applied.
        let well_formed = !leader.is_empty()
            && leader.len() <= MAX_ENTRIES
            && leader.windows(2).all(|pair| {
                pair[1].epoch > pair[0].epoch && pair[1].start_offset >= pair[0].start_offset
            });
        // The vector must name `epoch` itself, as its last epoch: the entry
        // the caller recorded at its own tail, where its records under
        // `epoch` will begin (#648 review). Without it the history says where
        // every older epoch began and nothing about the new one, and taking
        // it would drop this replica's adoption of `epoch` and put nothing in
        // its place, filing the new leader's records under an older epoch. A
        // caller that fences before adopting (a lease-driven broker adopts
        // its grant after the probe) sends exactly that.
        let names_the_epoch = ends_with(leader, epoch);
        let vouches_for_anchor = leader.iter().any(|entry| entry.start_offset <= anchor);
        let agrees_below = anchor <= base || {
            let mine = clamp_lineage(&self.entries, base, anchor);
            let theirs = clamp_lineage(leader, base, anchor);
            !mine.is_empty() && mine == theirs
        };
        if !(well_formed && names_the_epoch && vouches_for_anchor && agrees_below) {
            self.drop_leader_lineage(epoch)?;
            return Ok(false);
        }
        let lineage = LeaderLineage {
            epoch,
            anchor,
            waiting_on_dispute: false,
            entries: leader.to_vec(),
        };
        if self.lineage_unsettled || self.lineage.as_ref() != Some(&lineage) {
            self.set_lineage(Some(lineage))?;
        }
        Ok(true)
    }

    /// Keep `leader`, the history a fence at `epoch` carried, while that
    /// fence's kept dispute is pending (#640, with #635). Returns whether it
    /// was kept: a vector that is not a history, or does not name `epoch`,
    /// is not (see [`Self::take_leader_lineage`]).
    ///
    /// It is persisted, as the dispute is, so a restart between the fence and
    /// the settlement changes nothing: the settlement then takes it at the
    /// tail it leaves ([`Self::waiting_leader_lineage`]). It is never
    /// followed while it waits, so it cannot file the kept records, which are
    /// this replica's own, under the leader's entries.
    pub fn hold_leader_lineage_until_settled(
        &mut self,
        epoch: u64,
        leader: &[EpochStart],
    ) -> BrokerResult<bool> {
        let usable = !leader.is_empty()
            && leader.len() <= MAX_ENTRIES
            && leader.windows(2).all(|pair| {
                pair[1].epoch > pair[0].epoch && pair[1].start_offset >= pair[0].start_offset
            })
            && ends_with(leader, epoch);
        if !usable {
            self.drop_leader_lineage(epoch)?;
            return Ok(false);
        }
        let lineage = LeaderLineage {
            epoch,
            anchor: 0,
            waiting_on_dispute: true,
            entries: leader.to_vec(),
        };
        if self.lineage_unsettled || self.lineage.as_ref() != Some(&lineage) {
            self.set_lineage(Some(lineage))?;
        }
        Ok(true)
    }

    /// The history held for `epoch` while its fence's dispute is pending, if
    /// any (see [`Self::hold_leader_lineage_until_settled`]).
    pub fn waiting_leader_lineage(&self, epoch: u64) -> Option<Vec<EpochStart>> {
        self.lineage
            .as_ref()
            .filter(|lineage| lineage.waiting_on_dispute && lineage.epoch == epoch)
            .map(|lineage| lineage.entries.clone())
    }

    /// The epoch of a history held while its fence's dispute is pending.
    pub fn waiting_leader_lineage_epoch(&self) -> Option<u64> {
        self.lineage
            .as_ref()
            .filter(|lineage| lineage.waiting_on_dispute)
            .map(|lineage| lineage.epoch)
    }

    /// Forget a lineage held for `epoch`, durably (#640). A no-op for any
    /// other epoch's: a lineage applies only to the epoch it names, so an
    /// older one left on disk is never used again.
    ///
    /// Durable on purpose. A fence that keeps a disputed suffix at `epoch`
    /// must not leave behind a lineage for `epoch` that a restart would
    /// reload: the kept records are this replica's own, and filing them
    /// under the leader's entries would make them look like the leader's.
    pub fn drop_leader_lineage(&mut self, epoch: u64) -> BrokerResult<()> {
        if self
            .lineage
            .as_ref()
            .is_some_and(|held| held.epoch == epoch)
        {
            self.set_lineage(None)?;
        }
        Ok(())
    }

    /// The epoch whose leader's lineage this replica holds, if any.
    pub fn leader_lineage_epoch(&self) -> Option<u64> {
        self.lineage.as_ref().map(|lineage| lineage.epoch)
    }

    /// Replay a persisted lineage over the log as it opened (#640, #648
    /// review), before the journal is answered from or written to. Returns
    /// whether the lineage still has entries the log has not reached.
    ///
    /// The journal and the log are made durable separately: an append is
    /// fsynced, then the journal is re-derived from the lineage. A crash
    /// between the two leaves records filed under whatever the journal said
    /// before, and nothing later is sure to repair it. The restart's adoption
    /// and the next append re-derive only under the lineage's own epoch, and
    /// metadata may have moved past it while the replica was down. So the
    /// open replays the lineage itself, up to the tail and never past an
    /// entry of a later epoch (see [`Self::follow_leader_lineage`]).
    ///
    /// The anchor first comes down to the tail: a crash can lose records the
    /// replica held when it took the lineage, and the records it takes from
    /// the new tail on still come from the same leader. That is in memory
    /// only; every open recomputes it.
    pub fn replay_leader_lineage_at_open(&mut self, tail: u64) -> BrokerResult<bool> {
        self.follow_held_leader_lineage(tail)
    }

    /// File the records through `tail` by the lineage this replica holds,
    /// under that lineage's own epoch, whatever epoch is being adopted now
    /// (#640, #648 review). Returns whether the lineage still has entries
    /// the log has not reached; `false` with none held, or one waiting on a
    /// dispute.
    ///
    /// The open's replay, and the first step of adopting a newer epoch: every
    /// path that left records in the log without following the lineage (a
    /// crash before the journal was re-derived, an append group refused
    /// after its earlier members were applied) is completed before the
    /// newer epoch is recorded at the tail, which would otherwise seal those
    /// records under whatever the journal said. Never past an entry of a
    /// later epoch, so it cannot re-file records another leader sent.
    pub fn follow_held_leader_lineage(&mut self, tail: u64) -> BrokerResult<bool> {
        let Some(lineage) = self.lineage.as_ref() else {
            return Ok(false);
        };
        if lineage.waiting_on_dispute {
            return Ok(false);
        }
        let epoch = lineage.epoch;
        Ok(matches!(
            self.follow_leader_lineage(epoch, tail)?,
            LineageFollow::Following { complete: false }
        ))
    }

    /// File this replica's records from the lineage's anchor through `tail`
    /// under the entries of `epoch`'s leader (#640), replacing whatever the
    /// replica recorded there itself. Called after each append under
    /// `epoch`, and at adoption of `epoch` instead of recording it at the
    /// tail.
    ///
    /// The result is this replica's own entries below the anchor, then every
    /// entry of the leader's starting from the anchor through `tail`. An
    /// entry exactly AT `tail` is kept, as an adoption at the tail always
    /// was: it names where an epoch begins and owns no record yet. Nothing
    /// past `tail` is written, so the journal never claims records it does
    /// not hold.
    ///
    /// Only entries at or above the anchor are rewritten, and those own
    /// records that came from `epoch`'s leader, or nothing at all. A crash
    /// between the truncation and the appends leaves a shorter vector, which
    /// the next call (the restart's adoption of `epoch`, or its next append)
    /// completes.
    pub fn follow_leader_lineage(&mut self, epoch: u64, tail: u64) -> BrokerResult<LineageFollow> {
        let Some(lineage) = self.lineage.as_ref() else {
            return Ok(LineageFollow::NotHeld);
        };
        if lineage.epoch != epoch || lineage.waiting_on_dispute {
            return Ok(LineageFollow::NotHeld);
        }
        self.lower_lineage_anchor(tail)?;
        let Some(lineage) = self.lineage.as_ref() else {
            return Ok(LineageFollow::NotHeld);
        };
        let anchor = lineage.anchor;
        let leader = lineage.entries.clone();
        let complete = leader.last().is_none_or(|last| last.start_offset <= tail);
        let keep = self
            .entries
            .iter()
            .take_while(|entry| entry.start_offset < anchor)
            .count();
        let mut target: Vec<EpochStart> = self.entries[..keep].to_vec();
        // Who owns the anchor itself. With the histories agreeing below the
        // anchor (checked when the lineage was taken), the leader's owner of
        // the record before it is this replica's last kept entry, so either
        // that same epoch carries on or the leader has an entry exactly at
        // the anchor, which the loop below adds. The one other shape is an
        // anchor at the retained base whose owner began in records both
        // sides reclaimed: it is anchored at the base, as `clamp_lineage`
        // anchors it.
        if let Some(owner) = leader
            .iter()
            .rev()
            .find(|entry| entry.start_offset <= anchor)
            .filter(|owner| owner.start_offset < anchor)
        {
            match target.last() {
                Some(last) if last.epoch == owner.epoch => {}
                Some(last) if last.epoch > owner.epoch => {
                    // Not the history it was checked against. Stop following
                    // rather than write a vector that goes backwards.
                    self.lineage = None;
                    return Ok(LineageFollow::NotHeld);
                }
                _ => target.push(EpochStart {
                    epoch: owner.epoch,
                    start_offset: anchor,
                }),
            }
        }
        // The lineage governs records only until this replica moved on to a
        // later epoch: an entry of a newer epoch at or above the anchor (an
        // adoption, or a truncation's re-anchoring) begins records that came
        // from some other leader. They and everything after them are kept as
        // they are, and the leader's entries are applied only below them.
        // While the replica follows `epoch` there is no such entry; it
        // matters to the replay at open, when the replica may have moved on
        // before a crash.
        let later = self
            .entries
            .iter()
            .position(|entry| entry.start_offset >= anchor && entry.epoch > epoch);
        let window_end = later.map_or(tail, |index| tail.min(self.entries[index].start_offset));
        for entry in leader
            .iter()
            .filter(|entry| entry.start_offset >= anchor && entry.start_offset <= window_end)
        {
            if target.last().is_none_or(|last| entry.epoch > last.epoch) {
                target.push(*entry);
            }
        }
        if let Some(index) = later {
            for entry in &self.entries[index..] {
                if target.last().is_none_or(|last| entry.epoch > last.epoch) {
                    target.push(*entry);
                }
            }
        }
        if target != self.entries {
            let common = self
                .entries
                .iter()
                .zip(&target)
                .take_while(|(have, want)| have == want)
                .count();
            if common == self.entries.len() {
                // Only additions: each append is durable on its own, and a
                // crash between two leaves a prefix of the target, which the
                // next follow (the open's replay at the latest) completes.
                for entry in &target[common..] {
                    self.record(entry.epoch, entry.start_offset)?;
                }
            } else {
                // Entries must come out, and some of what follows them may
                // have to go back in: a later epoch's start kept above the
                // leader's entries (#648 review). Truncating and re-appending
                // is two durable steps, and a crash between them lost that
                // start, filing its records under the lineage's epoch. The
                // whole new journal replaces the old one in one rename.
                self.replace_entries(&target)?;
            }
        }
        Ok(LineageFollow::Following { complete })
    }

    /// Replace the whole vector with `target`, atomically (#648 review):
    /// written in full to `<journal>.rewrite`, fsynced, renamed over the
    /// journal, and the directory fsynced, so a crash at any point leaves the
    /// old journal or the new one, never a mix. The header keeps the version
    /// it has, so #635's dispute gate is carried over unchanged.
    ///
    /// `target` must be a valid vector (epochs strictly increasing, starts
    /// non-decreasing); its callers build it that way, and it is checked
    /// before anything is written. A failure leaves the journal unsettled:
    /// past the rename the open handle names the replaced file, and appending
    /// through it would write nowhere the next open looks. So this is also
    /// what settles an unsettled journal: it reads nothing back from the file
    /// it replaces.
    fn replace_entries(&mut self, target: &[EpochStart]) -> BrokerResult<()> {
        let handle = self.handle.clone();
        let _current = Self::hold(handle.as_ref(), &self.path)?;
        if target.len() > MAX_ENTRIES
            || !target.windows(2).all(|pair| {
                pair[1].epoch > pair[0].epoch && pair[1].start_offset >= pair[0].start_offset
            })
        {
            return Err(Self::corrupt(format!(
                "refusing to rewrite the journal with a vector that does not advance: \
                 {target:?}"
            )));
        }
        let version = if self.dispute_gate {
            VERSION_DISPUTE_PENDING
        } else {
            VERSION
        };
        let mut bytes = Vec::with_capacity(HEADER_BYTES as usize + target.len() * ENTRY_BYTES);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&version.to_be_bytes());
        for entry in target {
            bytes.extend_from_slice(&entry.epoch.to_be_bytes());
            bytes.extend_from_slice(&entry.start_offset.to_be_bytes());
        }
        let scratch = rewrite_path(&self.path);
        let replaced = self
            .env
            .storage
            .open(&scratch, OpenMode::CreateAppend)
            .and_then(|mut file| {
                file.set_len(0)?;
                file.seek(SeekFrom::Start(0))?;
                file.write_all(&bytes)?;
                file.sync_data()
            })
            .and_then(|()| self.env.storage.rename(&scratch, &self.path))
            .map_err(|source| Self::io(&self.path, source))
            .and_then(|()| Self::sync_parent(&self.env, &self.path))
            .and_then(|()| {
                let mut file = self
                    .env
                    .storage
                    .open(&self.path, OpenMode::CreateAppend)
                    .map_err(|source| Self::io(&self.path, source))?;
                file.seek(SeekFrom::End(0))
                    .map_err(|source| Self::io(&self.path, source))?;
                Ok(file)
            });
        match replaced {
            Ok(file) => {
                self.file = file;
                self.entries = target.to_vec();
                self.unsettled = false;
                self.confirmed = true;
                self.refresh();
                Ok(())
            }
            Err(problem) => {
                self.unsettle();
                Err(problem)
            }
        }
    }

    /// Lower the followed lineage's anchor to `to`, durably (#648 review).
    /// A no-op when it is already at or below `to`, or when the lineage
    /// waits on a dispute (its anchor means nothing until it is taken).
    ///
    /// Durable before it returns, and every caller lowers it before records
    /// past it can become durable: recovery at open, before anything is
    /// appended; truncation, before the records written from the cut. Kept
    /// in memory only, a crash after such a record reloaded the old, higher
    /// anchor, the re-derivation began at the new tail, and the leader's
    /// entries between the two were filed under the epoch below them.
    fn lower_lineage_anchor(&mut self, to: u64) -> BrokerResult<()> {
        let Some(lineage) = self.lineage.as_ref() else {
            return Ok(());
        };
        if lineage.waiting_on_dispute || lineage.anchor <= to {
            return Ok(());
        }
        let lowered = LeaderLineage {
            anchor: to,
            ..lineage.clone()
        };
        self.set_lineage(Some(lowered))
    }

    /// Make `lineage`, or none, the lineage this replica holds, in memory
    /// and in the sidecar.
    ///
    /// The sidecar is replaced atomically (#648 review): written in full to
    /// `<sidecar>.rewrite`, fsynced, renamed over the sidecar, and the
    /// directory fsynced, so a crash at any point leaves the old record or
    /// the new one. An overwrite in place could tear and lose the record
    /// whole, and the lineage is now relied on across crashes (the anchor, a
    /// waiting history), not only as a best effort.
    ///
    /// Memory takes it also when the disk refuses it: that is what makes the
    /// retry write this state and not the one before it (the invariant at
    /// [`Owed`]). The sidecar is then unsettled, it may say either, and
    /// nothing is answered or appended before [`Self::catch_up`] has written
    /// it. A crash before that finds one or the other, over a log that holds
    /// no record either of them describes wrongly.
    fn set_lineage(&mut self, lineage: Option<LeaderLineage>) -> BrokerResult<()> {
        let handle = self.handle.clone();
        let _current = Self::hold(handle.as_ref(), &self.path)?;
        let written = self.stage_lineage(lineage.as_ref());
        self.lineage = lineage;
        self.lineage_unsettled = written.is_err();
        self.lineage_refused &= written.is_err();
        self.refresh();
        written
    }

    fn stage_lineage(&self, lineage: Option<&LeaderLineage>) -> BrokerResult<()> {
        let path = lineage_path(&self.path);
        let bytes = lineage.map(encode_lineage).unwrap_or_default();
        if bytes.is_empty()
            && !self
                .env
                .storage
                .exists(&path)
                .map_err(|source| Self::io(&path, source))?
        {
            return Ok(());
        }
        let scratch = rewrite_path(&path);
        self.env
            .storage
            .open(&scratch, OpenMode::CreateAppend)
            .and_then(|mut file| {
                file.set_len(0)?;
                file.seek(SeekFrom::Start(0))?;
                file.write_all(&bytes)?;
                file.sync_data()
            })
            .and_then(|()| self.env.storage.rename(&scratch, &path))
            .map_err(|source| Self::io(&path, source))?;
        Self::sync_parent(&self.env, &path)
    }

    pub fn entries(&self) -> &[EpochStart] {
        &self.entries
    }

    /// Empty a sidecar that did not read back, once this replica leads at
    /// `epoch`; `Ok(true)` if there was one. What it named is not needed then,
    /// see [`drop_refused_lineage_in`]. A disk that refuses changes nothing: the
    /// file goes on being refused, and the next call tries again.
    fn drop_refused_lineage(&mut self, epoch: u64) -> BrokerResult<bool> {
        if !self.lineage_refused || self.lineage.is_some() || self.unsettled {
            return Ok(false);
        }
        if self.entries.last().map(|last| last.epoch) != Some(epoch) {
            return Ok(false);
        }
        let handle = self.handle.clone();
        let _current = Self::hold(handle.as_ref(), &self.path)?;
        self.stage_lineage(None)?;
        self.lineage_refused = false;
        self.refresh();
        Ok(true)
    }

    /// What the files say about the epochs the replica has seen. The log and
    /// the held epoch are looked at in [`known_epochs_in`].
    fn known_epochs(&self) -> KnownEpochs {
        // The lineage of a leader whose records are still to come: a fence
        // takes that epoch out of the entries until the log reaches its start.
        let named = self.entries.last().map(|last| last.epoch);
        let named = named.max(self.leader_lineage_epoch());
        KnownEpochs {
            epoch_starts: self.entries.clone(),
            highest_epoch: (!self.lineage_refused).then_some(named.unwrap_or(0)),
        }
    }

    /// The broken-history mark beside this journal (#881).
    pub fn break_marker(&self) -> BreakMarker {
        self.break_marker.clone()
    }

    /// The kept dispute recorded beside this journal, if any (#635). Read
    /// back at open; whether it still describes the log is the replica's
    /// call, since the replica holds the log.
    pub fn kept_dispute(&self) -> Option<crate::kept_dispute::KeptDisputeRecord> {
        self.kept_dispute.current()
    }

    /// Durably record a suffix a fence kept in dispute (#635), before the
    /// fence reply that announces it. The gate goes up first, so a record is
    /// never on disk while an older binary could open the directory.
    pub fn record_kept_dispute(
        &mut self,
        record: crate::kept_dispute::KeptDisputeRecord,
    ) -> BrokerResult<()> {
        self.set_dispute_gate(true)?;
        self.change_kept_dispute(|file| file.record(record))
    }

    /// Durably record that no dispute is pending (#635). The record goes
    /// first and the gate comes down last, so the gate is up whenever a
    /// record may be on disk. A no-op when neither is.
    pub fn clear_kept_dispute(&mut self) -> BrokerResult<()> {
        self.change_kept_dispute(KeptDisputeFile::clear)?;
        self.set_dispute_gate(false)
    }

    /// Change the kept dispute's file, as one write: the next open waits for
    /// it, reads what it left, and hears whether the disk has it.
    fn change_kept_dispute(
        &mut self,
        change: impl FnOnce(&mut KeptDisputeFile) -> BrokerResult<()>,
    ) -> BrokerResult<()> {
        let handle = self.handle.clone();
        let _current = Self::hold(handle.as_ref(), &self.path)?;
        let changed = change(&mut self.kept_dispute);
        self.refresh();
        changed
    }

    /// Whether the header is at the dispute-pending version (#635).
    pub fn dispute_gate(&self) -> bool {
        self.dispute_gate
    }

    fn set_dispute_gate(&mut self, raised: bool) -> BrokerResult<()> {
        if self.dispute_gate == raised {
            return Ok(());
        }
        if self.unsettled {
            self.dispute_gate = raised;
            let entries = self.entries.clone();
            return self.replace_entries(&entries).inspect_err(|_| {
                self.dispute_gate = !raised;
            });
        }
        let handle = self.handle.clone();
        let _current = Self::hold(handle.as_ref(), &self.path)?;
        let version = if raised {
            VERSION_DISPUTE_PENDING
        } else {
            VERSION
        };
        let low_byte = version.to_be_bytes()[1];
        let written = self
            .file
            .seek(SeekFrom::Start(GATE_BYTE_OFFSET))
            .and_then(|_| self.file.write_all(&[low_byte]))
            .and_then(|()| self.file.sync_data())
            .and_then(|()| self.file.seek(SeekFrom::End(0)).map(|_| ()));
        if let Err(source) = written {
            // The handle's position is unknown now; an append through it
            // could land anywhere.
            self.unsettle();
            return Err(Self::io(&self.path, source));
        }
        self.dispute_gate = raised;
        Ok(())
    }

    pub fn latest(&self) -> Option<EpochStart> {
        self.entries.last().copied()
    }

    /// Which epoch wrote the record at `offset` on this replica.
    ///
    /// The entries partition the log, so the answer is the last epoch that
    /// began at or below `offset`. `None` means this replica cannot say —
    /// either it has no history or `offset` sits below the first epoch it
    /// recorded — and callers must treat that as unknown rather than assuming
    /// the oldest epoch wrote it.
    pub fn epoch_owning(&self, offset: u64) -> Option<u64> {
        self.entries
            .iter()
            .rev()
            .find(|entry| entry.start_offset <= offset)
            .map(|entry| entry.epoch)
    }

    /// Where `epoch` ends on this replica: the start of the next recorded
    /// epoch, or `None` if `epoch` is the newest (its end is the log's tail).
    pub fn end_of_epoch(&self, epoch: u64) -> Option<u64> {
        let index = self.entries.iter().position(|entry| entry.epoch == epoch)?;
        self.entries.get(index + 1).map(|next| next.start_offset)
    }

    /// Compare this replica's lineage with `other`'s.
    ///
    /// Walks both vectors while they agree. The FIRST epoch at which they
    /// differ bounds divergence, and the answer is the smaller of the two start
    /// offsets for it: below that, both replicas wrote under the same
    /// leadership in the same order, so their records are the same records.
    ///
    /// # Why this returns a verdict and not an offset
    ///
    /// It used to return `Option<u64>`, and that conflated two facts which
    /// happen to be the same type and mean opposite things. A disagreement
    /// yields "everything at or above here is suspect" — a truncation target.
    /// A prefix relationship yields "agreed at least this far" — a FLOOR, and
    /// truncating to it discards records both replicas hold.
    ///
    /// Nothing in the signature distinguished them, and the first caller to use
    /// the value for its intended purpose got it wrong: given a peer whose
    /// vector was merely shorter, it read the start of the last common epoch as
    /// a divergence point and discarded a log the two replicas entirely agreed
    /// on. A verdict makes that mistake impossible to make quietly.
    pub fn compare_lineage(&self, other: &[EpochStart]) -> Lineage {
        compare_lineages(&self.entries, other)
    }

    fn sync_parent(env: &Env, path: &Path) -> BrokerResult<()> {
        // `Path::parent` of a bare filename is `Some("")`, not `None`, and
        // syncing the empty path fails — so a journal opened at a relative name
        // would fail on create for a reason that has nothing to do with the
        // journal. The directory it means is the current one.
        let parent = match path.parent() {
            Some(parent) if parent.as_os_str().is_empty() => Path::new("."),
            Some(parent) => parent,
            None => return Ok(()),
        };
        env.storage
            .sync_dir(parent)
            .map_err(|source| Self::io(parent, source))
    }

    fn io(path: &Path, source: std::io::Error) -> BrokerError {
        BrokerError::Io {
            path: path.to_path_buf(),
            source,
        }
    }

    fn corrupt(message: String) -> BrokerError {
        BrokerError::EpochJournalCorrupt(format!("fencing-epoch journal: {message}"))
    }
}

/// What the file of a journal says.
pub(crate) struct DecodedJournal {
    /// The length of the file.
    len: u64,
    /// The length of the header and the whole entries. What follows is a torn
    /// entry. Zero without a whole header: the file is empty, or its creation
    /// was cut short.
    valid_bytes: u64,
    pub(crate) entries: Vec<EpochStart>,
    /// The version says that a dispute may be recorded beside the journal.
    dispute_gate: bool,
}

/// Read a journal and change nothing. What to do about a torn end is for the
/// caller to say.
pub(crate) fn read_journal(
    file: &mut dyn StorageFile,
    path: &Path,
) -> BrokerResult<DecodedJournal> {
    let io = |source| FencingEpochJournal::io(path, source);
    let corrupt = FencingEpochJournal::corrupt;
    let len = file.len().map_err(io)?;
    if len > 0 && len < HEADER_BYTES {
        // Only the journal's creation writes a file this short, and it
        // fsyncs the header before the first open returns, so no entry
        // was ever written after one cut short by a crash or a full disk.
        // Written again rather than refused (#727): refusing kept a node
        // down over a journal that never held an epoch. A short file
        // that is not the start of a header was not written by this
        // code, and is still refused.
        let mut partial = vec![0_u8; len as usize];
        file.seek(SeekFrom::Start(0))
            .and_then(|_| file.read_exact(&mut partial))
            .map_err(io)?;
        let mut header = MAGIC.to_vec();
        header.extend_from_slice(&VERSION.to_be_bytes());
        if !header.starts_with(&partial) {
            return Err(corrupt(format!(
                "journal is {len} bytes, shorter than its {HEADER_BYTES}-byte header, and \
                 they are not the start of one"
            )));
        }
    }
    if len < HEADER_BYTES {
        return Ok(DecodedJournal {
            len,
            valid_bytes: 0,
            entries: Vec::new(),
            dispute_gate: false,
        });
    }
    // Bounded BEFORE allocating. The length comes off a file this process
    // did not necessarily write, and reserving on it lets a malformed or
    // truncated-then-grown journal exhaust memory during recovery — taking
    // the broker down at exactly the moment it is trying to come back.
    let max_bytes = HEADER_BYTES + (MAX_ENTRIES as u64) * (ENTRY_BYTES as u64);
    if len > max_bytes {
        return Err(corrupt(format!(
            "journal is {len} bytes; the bound for {MAX_ENTRIES} epochs is {max_bytes}"
        )));
    }
    let mut bytes = vec![0_u8; len as usize];
    file.seek(SeekFrom::Start(0))
        .and_then(|_| file.read_exact(&mut bytes))
        .map_err(io)?;
    if &bytes[0..8] != MAGIC {
        return Err(corrupt("bad magic".to_owned()));
    }
    let version = u16::from_be_bytes([bytes[8], bytes[9]]);
    if version > VERSION_DISPUTE_PENDING {
        return Err(corrupt(format!(
            "unsupported version {version}, written by a newer release; this release \
             reads versions {VERSION} and {VERSION_DISPUTE_PENDING}"
        )));
    }
    if version != VERSION && version != VERSION_DISPUTE_PENDING {
        return Err(corrupt(format!(
            "invalid version {version}; no release writes it"
        )));
    }
    let dispute_gate = version == VERSION_DISPUTE_PENDING;
    let body = &bytes[HEADER_BYTES as usize..];
    // A torn tail is a partial entry, not corruption: the process died
    // mid-append. Everything before it was fsynced and is usable, so
    // recover the whole entries and drop the fragment — the same rule the
    // segment recovery path applies.
    let whole = body.len() / ENTRY_BYTES;
    let mut entries = Vec::with_capacity(whole);
    for index in 0..whole {
        let at = index * ENTRY_BYTES;
        let epoch = u64::from_be_bytes(body[at..at + 8].try_into().expect("fixed width"));
        let start_offset =
            u64::from_be_bytes(body[at + 8..at + 16].try_into().expect("fixed width"));
        // Both fields must be non-decreasing. A file that says otherwise
        // was not written by this code, and reading it would produce a
        // truncation target that silently discards acknowledged records.
        if let Some(previous) = entries.last().copied() {
            let previous: EpochStart = previous;
            if epoch <= previous.epoch || start_offset < previous.start_offset {
                return Err(corrupt(format!(
                    "entry {index} (epoch {epoch}, start {start_offset}) does not advance on \
                     (epoch {}, start {})",
                    previous.epoch, previous.start_offset
                )));
            }
        }
        entries.push(EpochStart {
            epoch,
            start_offset,
        });
    }
    Ok(DecodedJournal {
        len,
        valid_bytes: HEADER_BYTES + (whole as u64) * (ENTRY_BYTES as u64),
        entries,
        dispute_gate,
    })
}

/// Where an atomic rewrite of the journal at `path` is staged before it is
/// renamed over the journal (#648 review). One fixed name, so a crash before
/// the rename leaves at most this one file, which the next rewrite truncates
/// and reuses; range discovery ignores names it does not recognise.
fn rewrite_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .map(std::ffi::OsStr::to_os_string)
        .unwrap_or_default();
    name.push(".rewrite");
    path.with_file_name(name)
}

/// Where the lineage sidecar of the journal at `path` lives.
fn lineage_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .map(std::ffi::OsStr::to_os_string)
        .unwrap_or_default();
    name.push(LINEAGE_SUFFIX);
    path.with_file_name(name)
}

fn encode_lineage(lineage: &LeaderLineage) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(
        LINEAGE_HEADER_BYTES + lineage.entries.len() * ENTRY_BYTES + LINEAGE_CHECKSUM_BYTES,
    );
    bytes.extend_from_slice(LINEAGE_MAGIC);
    bytes.extend_from_slice(&LINEAGE_VERSION.to_be_bytes());
    bytes.extend_from_slice(&lineage.epoch.to_be_bytes());
    bytes.extend_from_slice(&lineage.anchor.to_be_bytes());
    bytes.push(if lineage.waiting_on_dispute {
        LINEAGE_WAITING_ON_DISPUTE
    } else {
        LINEAGE_FOLLOWING
    });
    bytes.extend_from_slice(&(lineage.entries.len() as u32).to_be_bytes());
    for entry in &lineage.entries {
        bytes.extend_from_slice(&entry.epoch.to_be_bytes());
        bytes.extend_from_slice(&entry.start_offset.to_be_bytes());
    }
    let checksum = blake3::hash(&bytes);
    bytes.extend_from_slice(checksum.as_bytes());
    bytes
}

/// The lineage the sidecar at `path` holds. Every shape it cannot trust
/// (absent, empty, torn, checksum-mismatched, foreign magic, a version this
/// build does not know, an entry count past the bound, a vector that does
/// not advance) is "no lineage", reported unless it is a clean absence.
/// That is the attribution this replica used before #640: losing the sidecar
/// can cost a later election an Unknown answer, and misreading it is the only
/// direction that could do worse.
///
/// A read that FAILS is an error (#727), as it is for the journal this belongs
/// to. The lineage is still on the disk then, and what is filed without it
/// stays mislabelled until the replica is repaired.
///
/// The second value: a file is there and says something this build cannot read.
fn read_lineage(env: &Env, path: &Path) -> BrokerResult<(Option<LeaderLineage>, bool)> {
    let failed = |source| FencingEpochJournal::io(path, source);
    if !env.storage.exists(path).map_err(failed)? {
        return Ok((None, false));
    }
    // Bounded BEFORE it is read (#648 review), as the journal is: the length
    // comes off a file a crash or a damaged disk may have left any size, and
    // reading it whole first would let it exhaust memory while the replica
    // opens. No lineage this code writes is longer than `MAX_LINEAGE_BYTES`.
    let read = env.storage.open(path, OpenMode::Read).and_then(|mut file| {
        let len = file.len()?;
        if len > MAX_LINEAGE_BYTES {
            return Ok(Err(len));
        }
        let mut bytes = vec![0_u8; len as usize];
        file.read_exact(&mut bytes)?;
        Ok(Ok(bytes))
    });
    let bytes = match read.map_err(failed)? {
        Ok(bytes) => bytes,
        Err(len) => {
            let problem = format!("is {len} bytes, more than the {MAX_LINEAGE_BYTES} it can have");
            vtop_log::stderr_line!("{}", damaged_lineage_line(path, &problem));
            return Ok((None, true));
        }
    };
    if bytes.is_empty() {
        return Ok((None, false));
    }
    let decoded = decode_lineage(&bytes);
    if let Err(reason) = &decoded {
        vtop_log::stderr_line!("{}", damaged_lineage_line(path, reason));
    }
    let refused = decoded.is_err();
    Ok((decoded.ok(), refused))
}

/// The line for a sidecar that cannot be trusted. A replica reads it at its
/// start, so this is the earliest anybody can know, and most often long before
/// it matters.
fn damaged_lineage_line(path: &Path, problem: &str) -> String {
    format!(
        "warning: the file {} with the history of this replica's last leader cannot be read: it \
         {problem}. No record is lost, and the replica goes on without it. Until the file is \
         written anew, the replica cannot say which fencing epochs were used, and does not count \
         when a node asks for that before it takes the lease. The range's leader writes it anew \
         when it connects, so with a leader there is nothing to do. Without one, start the \
         replicas that are down and still have their disk. Only if those are lost for good, use \
         `vtopctl node promote-unproven` (docs/PRODUCTION_HA.md). If this happens again, \
         check the disk",
        path.display()
    )
}

fn decode_lineage(bytes: &[u8]) -> Result<LeaderLineage, String> {
    if bytes.len() < LINEAGE_HEADER_BYTES + LINEAGE_CHECKSUM_BYTES {
        return Err(format!("is {} bytes, shorter than its frame", bytes.len()));
    }
    let count = u32::from_be_bytes(bytes[27..31].try_into().expect("fixed width")) as usize;
    if count > MAX_ENTRIES {
        return Err(format!(
            "names {count} entries, past the bound of {MAX_ENTRIES}"
        ));
    }
    let body = LINEAGE_HEADER_BYTES + count * ENTRY_BYTES;
    let Some(checksum) = bytes.get(body..body + LINEAGE_CHECKSUM_BYTES) else {
        return Err(format!(
            "is {} bytes, shorter than the {count} entries it names",
            bytes.len()
        ));
    };
    // Checked before the magic and version are believed: a torn frame can
    // carry any bytes there.
    if blake3::hash(&bytes[..body]).as_bytes() != checksum {
        return Err("fails its checksum (a torn write)".to_owned());
    }
    if &bytes[0..8] != LINEAGE_MAGIC {
        return Err("has a foreign magic".to_owned());
    }
    let version = u16::from_be_bytes([bytes[8], bytes[9]]);
    if version != LINEAGE_VERSION {
        return Err(format!(
            "is version {version}, which this build does not know (it reads {LINEAGE_VERSION})"
        ));
    }
    let epoch = u64::from_be_bytes(bytes[10..18].try_into().expect("fixed width"));
    let anchor = u64::from_be_bytes(bytes[18..26].try_into().expect("fixed width"));
    let waiting_on_dispute = match bytes[26] {
        LINEAGE_FOLLOWING => false,
        LINEAGE_WAITING_ON_DISPUTE => true,
        state => return Err(format!("names state {state}, which no release writes")),
    };
    let entries: Vec<EpochStart> = bytes[LINEAGE_HEADER_BYTES..body]
        .as_chunks::<ENTRY_BYTES>()
        .0
        .iter()
        .map(|entry| EpochStart {
            epoch: u64::from_be_bytes(entry[0..8].try_into().expect("fixed width")),
            start_offset: u64::from_be_bytes(entry[8..16].try_into().expect("fixed width")),
        })
        .collect();
    if entries.is_empty()
        || !entries.windows(2).all(|pair| {
            pair[1].epoch > pair[0].epoch && pair[1].start_offset >= pair[0].start_offset
        })
    {
        return Err("holds a vector that does not advance".to_owned());
    }
    Ok(LeaderLineage {
        epoch,
        anchor,
        waiting_on_dispute,
        entries,
    })
}

/// Where the log of a replica really ends whose status says `end` and whose newest epoch
/// starts at `newest_start`. A replica leaves the records out of its status that it keeps
/// in dispute with the last candidate. Its history gives them away: that candidate's epoch
/// starts where the log ended.
pub fn end_on_disk(end: u64, newest_start: Option<u64>) -> u64 {
    newest_start.map_or(end, |start| start.max(end))
}

/// [`FencingEpochJournal::compare_lineage`] over two vectors neither of which
/// is this process's journal (#577): a promotion candidate judges each fenced
/// replica's answer by comparing the history it sent with the history the
/// replica returned, and holds no journal for the replica side. One function,
/// so the candidate's verdict and the replica's reconciliation cannot drift
/// apart on what "agreed" means.
pub fn compare_lineages(mine: &[EpochStart], theirs: &[EpochStart]) -> Lineage {
    // CANONICALIZED before comparing (#408 review): an epoch adopted
    // while idle writes nothing, and its successor starting at the same
    // offset is the epoch that actually governs records from there. One
    // replica recording the idle adoption and another not still
    // attribute every record identically — comparing the raw vectors
    // would call that divergence and mandate truncating records both
    // sides agree on.
    let mine_canonical = canonicalize_lineage(mine);
    let theirs_canonical = canonicalize_lineage(theirs);
    let mut compared = 0_usize;
    for (mine, theirs) in mine_canonical.iter().zip(theirs_canonical.iter()) {
        if mine.epoch != theirs.epoch || mine.start_offset != theirs.start_offset {
            // Either different leadership at the same position in history,
            // or the same epoch beginning in two different places — which
            // is a disagreement about what came before it.
            return Lineage::DivergesAt(mine.start_offset.min(theirs.start_offset));
        }
        compared += 1;
    }
    // Neither vector contradicted the other. Note this covers the case
    // where one is a PREFIX of the other, which is not divergence: the
    // shorter replica has simply recorded less, and nothing here proves
    // anything about the records beyond its last entry.
    if compared == 0 {
        // Nothing was actually compared, so nothing is proven. Two replicas
        // that cannot vouch for their own history are not in agreement —
        // they are mutually ignorant, and reconciling on that basis is the
        // opposite of what an empty vector means everywhere else here.
        return Lineage::Unknown;
    }
    Lineage::Agreed
}

/// Collapse every same-offset run to its last entry (#408): an epoch
/// adopted while a replica was idle wrote nothing, and the epoch starting
/// at the same offset after it is the one that actually governs records
/// from there. Zero-record adoptions are bookkeeping, not history — and
/// two replicas that disagree only about bookkeeping agree about every
/// record either of them holds.
pub fn canonicalize_lineage(entries: &[EpochStart]) -> Vec<EpochStart> {
    let mut canonical: Vec<EpochStart> = Vec::with_capacity(entries.len());
    for entry in entries {
        match canonical.last_mut() {
            Some(last) if last.start_offset == entry.start_offset => *last = *entry,
            _ => canonical.push(*entry),
        }
    }
    canonical
}

/// Whether the newest epoch a history names is `epoch`.
pub(crate) fn ends_with(entries: &[EpochStart], epoch: u64) -> bool {
    canonicalize_lineage(entries)
        .last()
        .is_some_and(|last| last.epoch == epoch)
}

/// Whether a fence caller's history proves that NONE of this replica's
/// records in `[divergence, tail)` was ever acknowledged (#611). That proof
/// is the only licence a fence has to discard them before its vote is read.
///
/// The fence runs before the vote, so a record it discards cannot then
/// refuse the candidate. Raft never truncates a voter at vote time. A
/// truncation here is safe only for records no quorum can have
/// acknowledged, and a divergence point alone does not show that. It shows
/// where two histories stop agreeing, not which side holds the acknowledged
/// records.
///
/// The proof: the caller HOLDS a record at `divergence`, written under an
/// epoch newer than every epoch this replica attributes to the disputed
/// stretch. That epoch's leader was established under the vote restriction,
/// so it held every record acknowledged before it, and its record at
/// `divergence` is not this replica's. So no record of this replica's at or
/// above `divergence` was acknowledged before that epoch.
///
/// After it, one could be: a leader of a later epoch still sends the records
/// an older one wrote, and a majority that never heard of the caller's record
/// stores them. This function cannot see that, since the records keep their
/// older epoch. The leader's side rules it out instead (#727): it
/// acknowledges and shows an inherited record only when no other epoch can
/// have written one there, or together with a record of its own epoch, which
/// then makes this replica's stretch the newer one
/// (`LocalBroker::may_commit`, module `inherited`). Leaders before that fix
/// did not, and this fence then discarded an acknowledged record.
///
/// Anything short of that keeps the records:
///
/// * The caller's entry for `fencing_epoch` is the adoption it made at its
///   own tail for this fence. It owns no record yet (a leader appends under
///   an epoch only after the epoch is established). A divergence there is
///   this replica holding records the caller never received. That is the
///   #611 loss: the caller may simply have missed an acknowledged write.
///   The replica keeps the records and answers with its full offset, and
///   the vote restriction then refuses the caller.
/// * The disputed stretch on this replica includes an epoch as new as the
///   caller's, or newer. Those records may belong to a leadership the
///   caller never followed, and may be acknowledged there.
/// * Either side cannot attribute the offsets at all.
pub fn caller_supersedes_suffix(
    mine: &[EpochStart],
    caller: &[EpochStart],
    divergence: u64,
    tail: u64,
    fencing_epoch: u64,
) -> bool {
    let caller = canonicalize_lineage(caller);
    let Some(theirs) = caller
        .iter()
        .rev()
        .find(|entry| entry.start_offset <= divergence)
    else {
        return false;
    };
    if theirs.epoch >= fencing_epoch {
        return false;
    }
    let mine = canonicalize_lineage(mine);
    if !mine.iter().any(|entry| entry.start_offset <= divergence) {
        return false;
    }
    // Epochs ascend with offset, so the newest epoch this replica holds a
    // record of in `[divergence, tail)` is its last entry starting below the
    // tail. Its own adoption of `fencing_epoch` sits AT the tail and owns
    // nothing.
    let Some(newest_disputed) = mine.iter().rev().find(|entry| entry.start_offset < tail) else {
        return false;
    };
    newest_disputed.epoch < theirs.epoch
}

/// Clamp a lineage vector to the history that governs exactly the retained
/// window `[base, tail)` (#408): the entry owning `base`, re-anchored AT
/// `base`, plus every entry starting inside the window.
///
/// Two replicas whose full vectors disagree may still agree about every
/// record either of them RETAINS — retention reclaims a prefix, and a
/// dispute confined to reclaimed records mandates nothing. The clamped
/// views make that distinction checkable: equal clamps mean every retained
/// record is attributed identically, unequal clamps mean retained records
/// are attributed to different leaderships.
///
/// The window is bounded on BOTH sides deliberately (review): an entry at
/// or beyond `tail` governs records this replica does not hold — the
/// fencing epoch's own adoption entry sits exactly at the tail, and a peer
/// that recorded a newer epoch while idle differs there legitimately —
/// so including either side's future would manufacture disagreements about
/// nothing, and tolerating them asymmetrically would excuse real ones.
/// With both bounds in place the comparison is exact equality, no prefix
/// tolerance needed.
///
/// Empty means the vector cannot vouch for `base` at all — unknown, which
/// callers must treat as "prove nothing" exactly as everywhere else here.
/// That answer is returned WHOLE (review): later in-window entries hanging
/// off an unvouched base are not evidence, and returning them would let a
/// caller mistake them for some.
pub fn clamp_lineage(entries: &[EpochStart], base: u64, tail: u64) -> Vec<EpochStart> {
    // An empty (or inverted) window holds no records to attribute; whatever
    // the vector says about it is not retained-lineage evidence (review).
    if tail <= base {
        return Vec::new();
    }
    let Some(owner) = entries
        .iter()
        .rev()
        .find(|entry| entry.start_offset <= base)
    else {
        return Vec::new();
    };
    let mut clamped = vec![EpochStart {
        epoch: owner.epoch,
        start_offset: base,
    }];
    // CANONICALIZED to the last epoch of every same-offset run (review): an
    // epoch adopted while idle writes nothing, and its successor starting at
    // the same offset is the epoch that actually governs records from there.
    // One replica may have recorded the idle adoption and another not, yet
    // both attribute every retained record identically — keeping the
    // zero-record entry would make those histories compare unequal and
    // reject a valid replica. (The base anchor is already canonical: the
    // reverse owner search lands on the last entry at or below `base`.)
    for entry in entries
        .iter()
        .filter(|entry| entry.start_offset > base && entry.start_offset < tail)
    {
        match clamped.last_mut() {
            Some(last) if last.start_offset == entry.start_offset => *last = *entry,
            _ => clamped.push(*entry),
        }
    }
    clamped
}

/// Install a source-provided epoch history into a repaired range directory
/// (#315).
///
/// Sealed-segment transfer carries the records but not their lineage, so a
/// repaired replica could not answer the epoch-qualified reconciliation the
/// next leader transition asks of it — and was truncated to the base by the
/// first fence it received. This writes the source's history alongside the
/// transferred prefix so the replica can answer honestly.
///
/// **Trust:** this extends exactly the trust the transfer already required.
/// A follower's journal is leader-derived in normal replication too — each
/// entry is recorded when the follower adopts an epoch over records the
/// leader replicated to it. Carrying the source's history with the source's
/// records grants the repaired replica the same standing, no more: the next
/// fence still compares this history against the caller's and truncates at
/// any genuine divergence.
///
/// **Normalization:** entries with `start_offset` strictly above `tail` are
/// dropped; an entry AT the tail is kept (#407 — it names where an epoch
/// began, which is true whether or not the records above it were copied).
/// The repaired replica holds only the sealed prefix; an entry beyond it
/// would claim lineage for records the replica does not hold, and —
/// concretely — would poison the journal at the next epoch adoption,
/// because `record` refuses a new entry whose start offset is below the
/// last one's.
///
/// Idempotent for a re-run repair fetching the same history. A conflicting
/// prior install fails loudly instead of merging — and the comparison covers
/// **every** overlapping entry, not only the last: `record`'s own guards
/// treat an incoming epoch below the journal's latest as a stale observation
/// and ignore it, which here would let a repair resumed against a different
/// source silently retain the previous source's divergent entry as if it were
/// this history's. The overlap must be an exact prefix or nothing installs.
pub fn install_transferred_history(
    env: &Env,
    path: impl AsRef<Path>,
    entries: &[EpochStart],
    tail: u64,
) -> BrokerResult<usize> {
    // AT the tail is kept, strictly above is dropped (#407). An entry
    // starting exactly at the sealed-prefix end claims no records this
    // replica lacks — it names where an epoch began, which is true whether
    // or not the records above it were copied — and keeping it means the
    // replica's next adoption of that same epoch is the documented no-op
    // instead of a fresh append. An entry strictly above the tail is
    // lineage for records that were never transferred, and would poison the
    // journal's non-decreasing rule the moment the replica appends.
    let incoming: Vec<EpochStart> = entries
        .iter()
        .take_while(|entry| entry.start_offset <= tail)
        .copied()
        .collect();
    let mut journal = FencingEpochJournal::open_in(env, &path)?;
    let existing = journal.entries().to_vec();
    if existing.len() > incoming.len() {
        return Err(BrokerError::EpochJournalCorrupt(format!(
            "fencing-epoch journal: {} entries already installed but the source offers only {} \
             within the sealed prefix; this directory was repaired from a different history — \
             delete it and repair from scratch",
            existing.len(),
            incoming.len()
        )));
    }
    for (have, want) in existing.iter().zip(&incoming) {
        if have != want {
            return Err(BrokerError::EpochJournalCorrupt(format!(
                "fencing-epoch journal: epoch {} already installed starting at {}, but the \
                 source says epoch {} starts at {}; a resumed repair may not mix two sources' \
                 lineages — delete the directory and repair from scratch",
                have.epoch, have.start_offset, want.epoch, want.start_offset
            )));
        }
    }
    for entry in &incoming[existing.len()..] {
        journal.record(entry.epoch, entry.start_offset)?;
    }
    // A repair installs the source's history, so a break an earlier run of
    // this directory recorded no longer describes it (#881). The mark goes
    // last: a refused source, a failed journal write or a crash on the way
    // leaves the directory refusing, as before the repair (review of #903).
    journal.break_marker().clear()?;
    Ok(incoming.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn journal(dir: &TempDir) -> FencingEpochJournal {
        FencingEpochJournal::open(dir.path().join("fencing-epochs")).expect("open")
    }

    fn starts(pairs: &[(u64, u64)]) -> Vec<EpochStart> {
        pairs
            .iter()
            .map(|&(epoch, start_offset)| EpochStart {
                epoch,
                start_offset,
            })
            .collect()
    }

    /// #636: an attested promotion makes the promoted replica's log the
    /// range's history. A replica holding records with NO history gets one:
    /// its whole log owned by the attested epoch from offset 0, durably, so
    /// it survives a reopen and repair can install it on the others. A
    /// replica that already has a history keeps it untouched: the override
    /// never rewrites a history that exists.
    #[test]
    fn an_attested_promotion_seeds_a_history_only_where_there_is_none() {
        let dir = TempDir::new().unwrap();
        let mut empty = journal(&dir);
        // What adoption does over a log with records and no history: nothing.
        empty.record_adoption(7, 500).unwrap();
        assert!(empty.entries().is_empty());
        assert!(
            empty.seed_attested_history(7).unwrap(),
            "nothing was seeded"
        );
        assert_eq!(empty.entries(), starts(&[(7, 0)]).as_slice());
        // The adoption at the tail that follows is the no-op it should be.
        empty.record_adoption(7, 500).unwrap();
        assert_eq!(empty.entries(), starts(&[(7, 0)]).as_slice());
        drop(empty);
        assert_eq!(
            journal(&dir).entries(),
            starts(&[(7, 0)]).as_slice(),
            "the seeded history did not survive a reopen"
        );

        let other = TempDir::new().unwrap();
        let mut known = journal(&other);
        known.record(3, 0).unwrap();
        known.record(5, 40).unwrap();
        assert!(!known.seed_attested_history(7).unwrap());
        assert_eq!(known.entries(), starts(&[(3, 0), (5, 40)]).as_slice());
    }

    /// #656 review: the guarded seed every replica type calls, branch by
    /// branch - an empty attached journal is seeded, a broken history and a
    /// missing journal are refused and write nothing.
    #[test]
    fn the_guarded_attested_seed_refuses_a_broken_or_missing_journal() {
        use std::sync::Mutex;

        let name = ReplicaName {
            node_id: uuid::Uuid::from_u128(1),
            topic: "events.v1",
            range_id: uuid::Uuid::from_u128(2),
        };
        let log = LogView {
            tail: 5,
            base: 0,
            take_waiting_unless: None,
        };
        let dir = TempDir::new().unwrap();
        let attached = Mutex::new(Some(journal(&dir)));
        let healthy = EpochHistoryHealth::new();
        assert!(
            FencingEpochJournal::seed_attested_history_in(&attached, &healthy, &name, 9, log)
                .unwrap()
        );
        assert_eq!(
            attached.lock().unwrap().as_ref().unwrap().entries(),
            starts(&[(9, 0)]).as_slice()
        );

        let other = TempDir::new().unwrap();
        let broken_journal = Mutex::new(Some(journal(&other)));
        let broken = EpochHistoryHealth::new();
        broken.mark(&name, "a test", None);
        assert!(matches!(
            FencingEpochJournal::seed_attested_history_in(&broken_journal, &broken, &name, 9, log),
            Err(BrokerError::EpochJournalCorrupt(_))
        ));
        assert!(broken_journal
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .entries()
            .is_empty());
        assert!(broken.is_broken());

        let none: Mutex<Option<FencingEpochJournal>> = Mutex::new(None);
        assert!(matches!(
            FencingEpochJournal::seed_attested_history_in(
                &none,
                &EpochHistoryHealth::new(),
                &name,
                9,
                log
            ),
            Err(BrokerError::EpochJournalCorrupt(_))
        ));
    }

    /// #881 follow-up: a directory with no mark attaches exactly as before;
    /// a mark written for a break is read back by the next attach, which
    /// breaks the history with the earlier reason; clearing removes it.
    #[test]
    fn a_break_mark_round_trips_and_a_healthy_directory_has_none() {
        let name = ReplicaName {
            node_id: uuid::Uuid::from_u128(0xA1),
            topic: "events.v1",
            range_id: uuid::Uuid::from_u128(0xC1),
        };
        let dir = TempDir::new().unwrap();
        let journal = journal(&dir);
        let marker = journal.break_marker();
        assert_eq!(marker.path(), dir.path().join("fencing-epochs.broken"));
        assert_eq!(marker.read().unwrap(), None);

        let healthy = EpochHistoryHealth::new();
        healthy.attach(marker.clone(), &name);
        assert!(!healthy.is_broken());
        assert!(!healthy.mark_is_durable());
        assert!(
            !marker.path().exists(),
            "attaching a healthy history writes nothing"
        );

        healthy.mark(&name, "a test", None);
        assert!(healthy.mark_is_durable());
        let written = marker.read().unwrap().expect("the mark is on disk");
        assert_eq!(Some(written.clone()), healthy.reason());

        let restarted = EpochHistoryHealth::new();
        restarted.attach(journal.break_marker(), &name);
        assert!(restarted.is_broken());
        assert_eq!(restarted.reason(), Some(written));

        marker.clear().unwrap();
        assert_eq!(marker.read().unwrap(), None);
        let repaired = EpochHistoryHealth::new();
        repaired.attach(journal.break_marker(), &name);
        assert!(!repaired.is_broken());
    }

    /// The mark is written before the line about it, and whatever becomes of
    /// that line. The process used to panic at the line, before the mark, and a
    /// restart then took the history for whole.
    #[test]
    fn a_break_mark_is_on_disk_when_its_line_cannot_be_written() {
        let name = ReplicaName {
            node_id: uuid::Uuid::from_u128(0xA1),
            topic: "events.v1",
            range_id: uuid::Uuid::from_u128(0xC1),
        };
        let dir = TempDir::new().unwrap();
        let test = "fencing_epochs::tests::a_break_mark_is_on_disk_when_its_line_cannot_be_written";
        if let Some(path) = crate::without_stderr::child(test, dir.path().as_os_str()) {
            let journal = FencingEpochJournal::open(Path::new(&path).join("fencing-epochs"));
            let mark = journal.unwrap().break_marker();
            let health = EpochHistoryHealth::new();
            health.attach(mark.clone(), &name);
            crate::without_stderr::while_its_line_waits(
                || health.mark(&name, "a test", None),
                || mark.read().unwrap().is_some(),
            );
            assert!(health.mark_is_durable());
            return;
        }
        let restarted = EpochHistoryHealth::new();
        restarted.attach(journal(&dir).break_marker(), &name);
        assert!(restarted.is_broken());
        assert!(restarted.reason().unwrap().contains("a test"));
    }

    /// The line about a break says so when its mark could not be written, and
    /// not that a restart keeps refusing the replica.
    #[test]
    fn the_line_about_a_break_says_that_its_mark_is_not_on_disk() {
        use vtop_log::sim::{FaultPlan, SimStorage};
        let name = ReplicaName {
            node_id: uuid::Uuid::from_u128(0xA1),
            topic: "events.v1",
            range_id: uuid::Uuid::from_u128(0xC1),
        };
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/r"));
        let health = EpochHistoryHealth::new();
        health.attach(BreakMarker::beside(&sim.env(1), "/r/fencing-epochs"), &name);
        sim.set_fault(FaultPlan::FailOpsFrom {
            op: sim.op_count(),
            kind: std::io::ErrorKind::StorageFull,
        });
        health.mark(&name, "a test", None);
        assert!(!health.mark_is_durable());
        let refused = health.persist();
        let line = EpochHistoryHealth::broken_line("It is broken", refused.as_ref());
        assert!(
            line.starts_with("It is broken. The mark is not safe on disk yet: ")
                && line.contains("/r/fencing-epochs.broken"),
            "{line}"
        );
        sim.set_fault(FaultPlan::None);
        let saved = health.persist();
        assert!(matches!(saved, Some(Ok(_))), "{saved:?}");
        let line = EpochHistoryHealth::broken_line("It is broken", saved.as_ref());
        assert_eq!(line, "It is broken");
        assert_eq!(health.persist(), None, "said once");
    }

    /// Any operation of an open and an attach fails once: the journal does
    /// not open, or the history is broken exactly if the mark on the disk says
    /// so, and for the reason it gives.
    #[test]
    fn a_break_mark_that_cannot_be_read_is_not_a_reason() {
        use vtop_log::sim::{FaultPlan, SimStorage};
        let name = ReplicaName {
            node_id: uuid::Uuid::from_u128(0xA1),
            topic: "events.v1",
            range_id: uuid::Uuid::from_u128(0xC1),
        };
        for mark in [None, Some("why")] {
            let sim = SimStorage::new();
            sim.create_dir_all(Path::new("/node"));
            let attached = |env: &Env| {
                let journal = FencingEpochJournal::open_in(env, "/node/fencing-epochs")?;
                let health = EpochHistoryHealth::new();
                health.attach(journal.break_marker(), &name);
                BrokerResult::Ok(health.reason())
            };
            attached(&sim.env(1)).unwrap();
            if let Some(reason) = mark {
                let marker = BreakMarker::beside(&sim.env(1), "/node/fencing-epochs");
                marker.write(reason).unwrap();
            }
            let disk = sim.snapshot();
            sim.restore(&disk);
            assert_eq!(attached(&sim.env(1)).unwrap().as_deref(), mark);
            let mut refused = 0;
            for entry in sim.trace() {
                sim.restore(&disk);
                sim.set_fault(FaultPlan::FailOp {
                    op: entry.index,
                    kind: std::io::ErrorKind::Other,
                });
                match attached(&sim.env(1)) {
                    Ok(reason) => assert_eq!(reason.as_deref(), mark, "failed: {entry:?}"),
                    Err(error) => {
                        let named = entry.path.to_string_lossy().into_owned();
                        assert!(error.to_string().contains(&named), "{entry:?}: {error}");
                        refused += usize::from(named.ends_with(".broken"));
                    }
                }
            }
            assert_eq!(refused, 1 + usize::from(mark.is_some()), "{mark:?}");
        }
    }

    /// The write of the mark fails at each of its steps, and the process starts
    /// again without a power loss. The mark may read back. The replica takes a
    /// record only once a power loss cannot remove it.
    #[test]
    fn a_mark_that_was_read_back_is_on_disk_before_a_record_is_taken() {
        use vtop_log::sim::{FaultPlan, SimStorage};
        let name = ReplicaName {
            node_id: uuid::Uuid::from_u128(0xA1),
            topic: "events.v1",
            range_id: uuid::Uuid::from_u128(0xC1),
        };
        let kind = std::io::ErrorKind::StorageFull;
        let mut read_back = 0;
        for op in 0_u64.. {
            let mut reached = false;
            for (fault, next) in [
                (FaultPlan::FailOp { op, kind }, None),
                (FaultPlan::FailOpsFrom { op, kind }, None),
                // The disk is still bad when the replica starts again: past
                // the two reads of the mark, and from the first one on.
                (FaultPlan::FailOp { op, kind }, Some(2)),
                (FaultPlan::FailOp { op, kind }, Some(0)),
            ] {
                let sim = SimStorage::new();
                sim.create_dir_all(Path::new("/r"));
                sim.set_failed_sync_loses_writes(true);
                let env = sim.env(1);
                let mut marker = BreakMarker::beside(&env, "/r/fencing-epochs");
                let health = EpochHistoryHealth::new();
                health.attach(marker.clone(), &name);
                let first_op = sim.op_count();
                sim.set_fault(match fault {
                    FaultPlan::FailOp { .. } => FaultPlan::FailOp {
                        op: first_op + op,
                        kind,
                    },
                    _ => FaultPlan::FailOpsFrom {
                        op: first_op + op,
                        kind,
                    },
                });
                health.mark(&name, "a test", None);
                reached |= !health.may_append();
                sim.set_fault(FaultPlan::None);
                let restarted = EpochHistoryHealth::new();
                // As the open of the journal does.
                marker.at_open = marker.read().unwrap();
                if marker.at_open.is_none() {
                    continue;
                }
                read_back += u32::from(!health.may_append());
                if let Some(later) = next {
                    let op = sim.op_count() + later;
                    sim.set_fault(FaultPlan::FailOpsFrom { op, kind });
                }
                restarted.attach(marker.clone(), &name);
                assert!(restarted.is_broken());
                let takes_records = restarted.may_append();
                assert_eq!(takes_records, next.is_none(), "{fault:?}");
                sim.crash();
                sim.reboot();
                assert!(
                    !takes_records || marker.read().unwrap().is_some(),
                    "LOST: records were taken, and the mark is gone ({fault:?})"
                );
            }
            if !reached {
                break;
            }
        }
        assert!(read_back > 0, "no fault left a mark that reads back");
    }

    /// A replica whose history is whole starts, and its disk fails from any
    /// operation of the attach on. It gets no mark, now or once the disk works
    /// again: that mark would keep it out until a repair.
    #[test]
    fn a_whole_history_gets_no_mark_from_a_disk_that_cannot_be_read() {
        use vtop_log::sim::{FaultPlan, SimStorage};
        let name = ReplicaName {
            node_id: uuid::Uuid::from_u128(0xA1),
            topic: "events.v1",
            range_id: uuid::Uuid::from_u128(0xC1),
        };
        for later in 0..4 {
            let sim = SimStorage::new();
            sim.create_dir_all(Path::new("/r"));
            let env = sim.env(1);
            let marker = BreakMarker::beside(&env, "/r/fencing-epochs");
            let op = sim.op_count() + later;
            let kind = std::io::ErrorKind::StorageFull;
            sim.set_fault(FaultPlan::FailOpsFrom { op, kind });
            let health = EpochHistoryHealth::new();
            health.attach(marker.clone(), &name);
            sim.set_fault(FaultPlan::None);
            std::thread::sleep(Duration::from_millis(1_100));
            assert!(!health.is_broken(), "{later}");
            assert_eq!(marker.read().unwrap(), None, "A MARK: {later}");
        }
    }

    /// #881: only the first break is reported, with what to do, and the
    /// message names the replica.
    #[test]
    fn a_history_break_is_reported_once_with_the_remedy() {
        let name = ReplicaName {
            node_id: uuid::Uuid::from_u128(0xA1),
            topic: "events.v1",
            range_id: uuid::Uuid::from_u128(0xC1),
        };
        let health = EpochHistoryHealth::new();
        assert!(!health.is_broken());
        assert_eq!(health.reason(), None);
        health.mark(
            &name,
            "recording an adopted epoch",
            Some(&"No space left on device"),
        );
        let first = health.reason().unwrap();
        assert!(
            first.contains("00000000-0000-0000-0000-0000000000a1"),
            "{first}"
        );
        assert!(
            first.contains("recording an adopted epoch: No space left on device"),
            "{first}"
        );
        assert!(first.contains("vtopctl node repair"), "{first}");
        health.mark(&name, "a later failure", None);
        assert_eq!(
            health.reason().unwrap(),
            first,
            "only the first break is reported"
        );
    }

    fn header_version(dir: &TempDir) -> u16 {
        let bytes = std::fs::read(dir.path().join("fencing-epochs")).unwrap();
        u16::from_be_bytes([bytes[8], bytes[9]])
    }

    /// #635's compatibility gate. A pending dispute raises the header to
    /// version 2, which every older release refuses; this release reads it,
    /// with its entries and the dispute intact. Cleared, the header is back
    /// at 1 and the sidecar is empty.
    #[test]
    fn a_pending_dispute_raises_the_header_version_and_clearing_lowers_it() {
        let dir = tempfile::tempdir().unwrap();
        let record = crate::kept_dispute::KeptDisputeRecord {
            fence_epoch: 19,
            from: 5,
            suffix_epoch: 18,
            caller_tail: 5,
        };
        {
            let mut journal = journal(&dir);
            journal.record(18, 0).unwrap();
            journal.record_kept_dispute(record).unwrap();
            journal.record(19, 10).unwrap();
        }
        assert_eq!(header_version(&dir), VERSION_DISPUTE_PENDING);

        let mut reopened = journal(&dir);
        assert!(reopened.dispute_gate());
        assert_eq!(reopened.kept_dispute(), Some(record));
        assert_eq!(reopened.entries(), &starts(&[(18, 0), (19, 10)])[..]);
        reopened.clear_kept_dispute().unwrap();
        // Appends after a header rewrite still land at the tail.
        reopened.record(20, 12).unwrap();
        drop(reopened);
        assert_eq!(header_version(&dir), VERSION);

        let reopened = journal(&dir);
        assert!(!reopened.dispute_gate());
        assert_eq!(reopened.kept_dispute(), None);
        assert_eq!(
            reopened.entries(),
            &starts(&[(18, 0), (19, 10), (20, 12)])[..]
        );
    }

    /// A header version past both this release's is refused as NEWER, not
    /// read and not called a torn file.
    #[test]
    fn a_header_version_from_a_newer_release_is_refused_by_name() {
        let dir = tempfile::tempdir().unwrap();
        drop(journal(&dir));
        let path = dir.path().join("fencing-epochs");
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[8..10].copy_from_slice(&3_u16.to_be_bytes());
        std::fs::write(&path, bytes).unwrap();
        let refused = FencingEpochJournal::open(&path)
            .err()
            .expect("version 3 is unknown here");
        assert!(refused.to_string().contains("newer release"), "{refused}");

        // #643 review (cubic P3): a version no release writes is invalid,
        // not newer; upgrading would not help.
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[8..10].copy_from_slice(&0_u16.to_be_bytes());
        std::fs::write(&path, bytes).unwrap();
        let refused = FencingEpochJournal::open(&path)
            .err()
            .expect("version 0 is invalid");
        assert!(
            !refused.to_string().contains("newer release")
                && refused.to_string().contains("invalid version 0"),
            "{refused}"
        );
    }

    /// #643 review (cubic P2). Clearing the record and lowering the gate
    /// are two durable steps; a crash between them leaves the gate up with
    /// no record. Any open of the journal lowers it, so older binaries are
    /// kept out only while a record may actually be pending.
    #[test]
    fn a_raised_gate_with_no_record_is_lowered_at_open() {
        let dir = tempfile::tempdir().unwrap();
        drop(journal(&dir));
        let path = dir.path().join("fencing-epochs");
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[8..10].copy_from_slice(&VERSION_DISPUTE_PENDING.to_be_bytes());
        std::fs::write(&path, bytes).unwrap();

        let reopened = journal(&dir);
        assert!(!reopened.dispute_gate());
        assert_eq!(reopened.kept_dispute(), None);
        drop(reopened);
        assert_eq!(header_version(&dir), VERSION);
    }

    /// #727 review. Clearing a dispute writes its file and fails at the fsync:
    /// it reads as cleared, and the disk may still hold it. The handle keeps
    /// the dispute and the gate until a clear reaches the disk, and so does a
    /// restart: were the gate lowered over a clear that was only read back, a
    /// power loss would bring the dispute back with the gate down.
    #[test]
    fn a_clear_whose_fsync_failed_reaches_the_disk_before_the_gate_comes_down() {
        use vtop_log::sim::{FaultPlan, SimStorage, TraceKind};
        const PATH: &str = "/node/fencing-epochs";
        let sidecar = crate::kept_dispute::sidecar_path(Path::new(PATH));
        let open_sim =
            |env: &Env| FencingEpochJournal::open_in(env, PathBuf::from(PATH)).expect("open");
        let record = crate::kept_dispute::KeptDisputeRecord {
            fence_epoch: 19,
            from: 5,
            suffix_epoch: 18,
            caller_tail: 5,
        };
        let base = {
            let sim = SimStorage::new();
            sim.create_dir_all(Path::new("/node"));
            let mut j = open_sim(&sim.env(1));
            j.record(18, 0).unwrap();
            j.record_kept_dispute(record).unwrap();
            sim.snapshot()
        };
        let clean = SimStorage::new();
        clean.restore(&base);
        open_sim(&clean.env(1)).clear_kept_dispute().unwrap();
        let fsync = clean
            .trace()
            .into_iter()
            .rfind(|entry| entry.kind == TraceKind::HandleSyncData && entry.path == sidecar)
            .expect("a clear fsyncs its file")
            .index;
        let failed = || {
            let sim = SimStorage::new();
            sim.restore(&base);
            let mut j = open_sim(&sim.env(1));
            j.handle = Some(Arc::default());
            sim.set_fault(FaultPlan::FailOp {
                op: fsync,
                kind: std::io::ErrorKind::Other,
            });
            j.clear_kept_dispute().unwrap_err();
            sim.set_fault(FaultPlan::None);
            (sim, j)
        };
        let left_whole = |j: &FencingEpochJournal| {
            let handle = j.handle.as_ref().expect("set above");
            handle.dispute_whole.load(Ordering::SeqCst)
        };

        let (same_handle, mut j) = failed();
        assert_eq!(j.kept_dispute(), Some(record), "it was never cleared");
        assert!(j.dispute_gate());
        assert!(!left_whole(&j), "the next handle must not trust the file");
        j.clear_kept_dispute().unwrap();
        assert!(left_whole(&j));

        let (restarted, j) = failed();
        drop(j);
        let j = open_sim(&restarted.env(1));
        assert_eq!(j.kept_dispute(), None, "it reads back as cleared");
        assert!(!j.dispute_gate(), "and the open lowers the gate");

        for (context, sim) in [("same handle", same_handle), ("restarted", restarted)] {
            sim.crash();
            sim.reboot();
            let j = open_sim(&sim.env(1));
            assert_eq!(
                (j.kept_dispute(), j.dispute_gate()),
                (None, false),
                "{context}: the dispute came back"
            );
        }
    }

    /// Opens of one path that overlap wait for the write under way and for
    /// each other (#727). Before, the third open waited only for the second,
    /// which was itself still waiting, and read the file without the entry
    /// the first was just writing.
    #[test]
    fn overlapping_opens_wait_for_a_write_and_for_each_other() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fencing-epochs");
        let newest = || Arc::clone(&OPEN_JOURNALS.lock().unwrap()[&path]);
        let mut writer = journal(&dir);
        writer.record(1, 0).unwrap();
        let handle = newest();
        // As `record` holds it for the length of its write.
        let writing = handle.superseded.lock().unwrap();
        let (done, opened) = std::sync::mpsc::channel();
        let (waited, mut journals) = std::thread::scope(|scope| {
            for _ in 0..2 {
                let (before, done, dir) = (newest(), done.clone(), &dir);
                scope.spawn(move || drop(done.send(journal(dir))));
                while Arc::ptr_eq(&before, &newest()) {
                    std::thread::yield_now();
                }
            }
            let early = opened.recv_timeout(Duration::from_millis(500)).ok();
            let waited = early.is_none();
            let mut entry = 2_u64.to_be_bytes().to_vec();
            entry.extend_from_slice(&7_u64.to_be_bytes());
            writer.file.write_all(&entry).unwrap();
            writer.file.sync_data().unwrap();
            drop(writing);
            let mut journals = Vec::from_iter(early);
            while journals.len() < 2 {
                journals.push(opened.recv_timeout(Duration::from_secs(30)).unwrap());
            }
            (waited, journals)
        });
        let last = newest();
        journals.sort_by_key(|journal| Arc::ptr_eq(journal.handle.as_ref().unwrap(), &last));
        let [older, newer] = journals.as_mut_slice() else {
            panic!("two opens");
        };
        assert_eq!(
            newer.entries(),
            starts(&[(1, 0), (2, 7)]).as_slice(),
            "a recorded epoch is lost"
        );
        assert!(waited, "an open did not wait for the write under way");
        assert!(matches!(
            older.record(3, 9),
            Err(BrokerError::EpochHistoryBehind(_))
        ));
        newer.record(4, 9).unwrap();
        let whole = starts(&[(1, 0), (2, 7), (4, 9)]);
        assert_eq!(journal(&dir).entries(), whole.as_slice());
    }

    /// An open that failed, and a holder that panicked, leave the next open
    /// neither blocked nor taking the files for whole (#727).
    #[test]
    fn an_open_that_failed_or_a_panic_does_not_block_or_mislead_the_next() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fencing-epochs");
        let newest = || Arc::clone(&OPEN_JOURNALS.lock().unwrap()[&path]);
        journal(&dir).record(1, 0).unwrap();
        let good = std::fs::read(&path).unwrap();
        std::fs::write(&path, vec![0xFF; good.len()]).unwrap();
        assert!(FencingEpochJournal::open(&path).is_err());
        assert!(newest().superseded.try_lock().is_ok());

        std::fs::write(&path, &good).unwrap();
        let mut after = journal(&dir);
        assert!(!after.confirmed, "the open before it failed");
        after.attach(Arc::default());
        after
            .catch_up(LogView {
                tail: 0,
                base: 0,
                take_waiting_unless: None,
            })
            .unwrap();
        let panicked = newest();
        assert!(panicked.journal_whole.load(Ordering::SeqCst));
        std::thread::scope(|scope| {
            let holder = scope.spawn(|| {
                let _writing = panicked.superseded.lock().unwrap();
                panic!("in the middle of a write");
            });
            assert!(holder.join().is_err());
        });
        let next = journal(&dir);
        assert!(!next.confirmed, "a write may have been cut short");
        assert_eq!(next.entries(), starts(&[(1, 0)]).as_slice());
    }

    /// #727 review. Whichever is attached first, the journal opened last is
    /// the one that writes. It hears what the one before left whole, so a role
    /// change writes neither file again without need.
    #[test]
    fn the_journal_opened_last_is_the_one_that_writes() {
        for first_attached_first in [true, false] {
            let dir = TempDir::new().unwrap();
            let mut first = journal(&dir);
            let mut last = journal(&dir);
            if first_attached_first {
                first.attach(Arc::default());
                last.attach(Arc::default());
            } else {
                last.attach(Arc::default());
                first.attach(Arc::default());
            }
            assert!(matches!(
                first.record(18, 0),
                Err(BrokerError::EpochHistoryBehind(_))
            ));
            last.record(18, 0).unwrap();
            let record = crate::kept_dispute::KeptDisputeRecord {
                fence_epoch: 19,
                from: 5,
                suffix_epoch: 18,
                caller_tail: 5,
            };
            last.record_kept_dispute(record).unwrap();

            let next = journal(&dir);
            assert!(next.confirmed && next.kept_dispute.is_whole());
            let handle = next.handle.as_ref().expect("a real file");
            handle.dispute_whole.store(false, Ordering::SeqCst);
            let mut after = journal(&dir);
            assert!(after.confirmed && !after.kept_dispute.is_whole());
            after.record_kept_dispute(record).unwrap();
            assert!(after.kept_dispute.is_whole(), "the same record is written");
        }
    }

    /// #727 review. A role change opens the journal while the previous handle
    /// could still record a dispute. Whatever that one wrote, the new handle
    /// must see, and what it could write later must not meet the new one's: a
    /// clear of the older dispute would land on the newer one's frame.
    #[test]
    fn a_dispute_the_previous_handle_records_is_never_cleared_unseen() {
        let older = crate::kept_dispute::KeptDisputeRecord {
            fence_epoch: 19,
            from: 5,
            suffix_epoch: 18,
            caller_tail: 5,
        };
        let newer = crate::kept_dispute::KeptDisputeRecord {
            fence_epoch: 20,
            from: 7,
            ..older
        };
        // What the new handle finds: an older dispute, or a torn file.
        for torn in [false, true] {
            let dir = TempDir::new().unwrap();
            let mut previous = journal(&dir);
            previous.attach(Arc::default());
            previous.record(18, 0).unwrap();
            if torn {
                let file = crate::kept_dispute::sidecar_path(&previous.path);
                std::fs::write(file, b"torn").unwrap();
            } else {
                previous.record_kept_dispute(older).unwrap();
            }

            let mut next = journal(&dir);
            let late = previous.record_kept_dispute(newer);
            next.attach(Arc::default());
            // The replica judges the dispute it read stale, and clears it.
            next.clear_kept_dispute().unwrap();
            drop(next);
            assert!(
                late.is_err() || journal(&dir).kept_dispute() == Some(newer),
                "torn: {torn}: a dispute that was announced is gone"
            );
            assert!(matches!(late, Err(BrokerError::EpochHistoryBehind(_))));
        }
    }

    /// #611, case by case. The replica holds epoch-18 records to 10 and
    /// adopted 20 at its tail; the fence is at 20.
    #[test]
    fn only_a_caller_holding_a_newer_record_at_the_divergence_supersedes() {
        let mine = starts(&[(18, 0), (20, 10)]);
        // The caller's only entry at 5 is its own adoption of the fence
        // epoch at its tail: it holds nothing there.
        assert!(!caller_supersedes_suffix(
            &mine,
            &starts(&[(18, 0), (20, 5)]),
            5,
            10,
            20
        ));
        // An idle adoption of 19 at the same tail collapses into 20's.
        assert!(!caller_supersedes_suffix(
            &mine,
            &starts(&[(18, 0), (19, 5), (20, 5)]),
            5,
            10,
            20
        ));
        // The caller holds epoch-19 records from 5: newer than every record
        // the replica would lose.
        assert!(caller_supersedes_suffix(
            &mine,
            &starts(&[(18, 0), (19, 5), (20, 8)]),
            5,
            10,
            20
        ));
        // The replica's disputed stretch includes epoch-19 records of its
        // own from 7: not older than the caller's 19, so not superseded.
        assert!(!caller_supersedes_suffix(
            &starts(&[(18, 0), (19, 7), (20, 10)]),
            &starts(&[(18, 0), (19, 5), (20, 8)]),
            5,
            10,
            20
        ));
        // Neither side attributes the offset: nothing is proven.
        assert!(!caller_supersedes_suffix(
            &[],
            &starts(&[(18, 0), (19, 5)]),
            5,
            10,
            20
        ));
        assert!(!caller_supersedes_suffix(
            &mine,
            &starts(&[(19, 6)]),
            5,
            10,
            20
        ));
    }

    /// The transferred history keeps an entry AT the sealed-prefix end and
    /// drops what lies strictly beyond it (#407). An entry at the tail
    /// claims no records the replica lacks — it names where an epoch began,
    /// and keeping it makes the replica's re-observation of that epoch the
    /// documented adoption no-op. An entry beyond the tail is lineage for
    /// records that were never transferred, and would poison the journal
    /// at the next append.
    #[test]
    fn installing_a_transferred_history_keeps_the_tail_entry_and_drops_beyond() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fencing-epochs");
        let entries = starts(&[(1, 0), (3, 400), (5, 900), (7, 950)]);

        let installed =
            install_transferred_history(&Env::real(), &path, &entries, 900).expect("install");

        assert_eq!(
            installed, 3,
            "the entry AT the tail is true history this replica may keep; only the one \
             beyond it claims records that were never transferred"
        );
        let reopened = FencingEpochJournal::open(&path).expect("reopen");
        assert_eq!(
            reopened.entries(),
            &starts(&[(1, 0), (3, 400), (5, 900)])[..]
        );
        // A later adoption at the same offset still works: the journal's
        // non-decreasing rule admits an equal offset under a higher epoch,
        // so keeping the tail entry poisons nothing.
        let mut journal = FencingEpochJournal::open(&path).expect("reopen for adoption");
        journal
            .record(6, 900)
            .expect("adopting at the tail must work with the tail entry present");
        // And re-observing the installed epoch itself is the #315 no-op the
        // kept entry exists to enable.
        journal
            .record_adoption(5, 900)
            .expect("re-observing the installed epoch is a no-op, not a conflict");
    }

    /// A repair that crashes and re-runs fetches the same history again; the
    /// second install must be a no-op, not a corruption.
    #[test]
    fn installing_the_same_history_twice_is_idempotent() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fencing-epochs");
        let entries = starts(&[(1, 0), (2, 250)]);

        install_transferred_history(&Env::real(), &path, &entries, 500).expect("first install");
        let second =
            install_transferred_history(&Env::real(), &path, &entries, 500).expect("re-run");

        assert_eq!(second, 2);
        let reopened = FencingEpochJournal::open(&path).expect("reopen");
        assert_eq!(reopened.entries(), &entries[..]);
    }

    /// #881, review of #903: an install that is refused leaves the broken
    /// mark in place, and one that completes clears it.
    #[test]
    fn a_refused_install_keeps_the_broken_mark_and_a_complete_one_clears_it() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fencing-epochs");
        install_transferred_history(&Env::real(), &path, &starts(&[(1, 0), (2, 250)]), 500)
            .expect("first install");
        let marker = FencingEpochJournal::open_in(&Env::real(), &path)
            .unwrap()
            .break_marker();
        marker.write("a test break").unwrap();

        let refused =
            install_transferred_history(&Env::real(), &path, &starts(&[(1, 0), (2, 300)]), 500);
        assert!(refused.is_err());
        assert_eq!(
            marker.read().unwrap().as_deref(),
            Some("a test break"),
            "a refused source does not repair the directory"
        );

        install_transferred_history(&Env::real(), &path, &starts(&[(1, 0), (2, 250)]), 500)
            .expect("the same history installs");
        assert_eq!(
            marker.read().unwrap(),
            None,
            "a complete install clears the mark"
        );
    }

    /// A conflicting prior install — same epoch, different start — must fail
    /// loudly. Merging two sources' claims would corrupt every later
    /// comparison, which is the journal's own rule for `record`.
    #[test]
    fn installing_a_conflicting_history_is_refused() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fencing-epochs");

        install_transferred_history(&Env::real(), &path, &starts(&[(1, 0), (2, 250)]), 500)
            .expect("first install");
        let conflicting =
            install_transferred_history(&Env::real(), &path, &starts(&[(1, 0), (2, 300)]), 500);

        assert!(
            conflicting.is_err(),
            "same epoch at a different offset is a lineage conflict, not a merge"
        );
    }

    /// The conflict check covers EVERY overlapping entry, not just the last.
    /// `record` treats an incoming epoch below the journal's latest as a
    /// stale observation and ignores it — which, unguarded, would let a
    /// repair resumed against a different source keep the previous source's
    /// divergent entry while reporting success.
    #[test]
    fn a_conflict_in_an_earlier_installed_epoch_is_refused() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fencing-epochs");

        install_transferred_history(&Env::real(), &path, &starts(&[(1, 0), (2, 250)]), 500)
            .expect("first install");
        let different_source =
            install_transferred_history(&Env::real(), &path, &starts(&[(1, 100), (2, 250)]), 500);

        assert!(
            different_source.is_err(),
            "epoch 1's start differs from what was installed; two sources' lineages must not mix"
        );
        // And a journal already holding MORE than the new source offers is a
        // different history too, not a prefix to silently keep.
        let shorter = install_transferred_history(&Env::real(), &path, &starts(&[(1, 0)]), 500);
        assert!(
            shorter.is_err(),
            "a shorter offering cannot vouch for what is already installed"
        );
    }

    /// Adoption honors what the journal already knows: re-observing an epoch
    /// the installed history contains must not re-anchor it at this replica's
    /// tail — that refusal used to latch the journal broken at the repaired
    /// replica's first metadata poll, destroying the transferred lineage.
    #[test]
    fn adopting_an_epoch_the_history_already_contains_is_a_no_op() {
        let dir = TempDir::new().unwrap();
        let mut j = journal(&dir);
        j.record(1, 0).unwrap();

        j.record_adoption(1, 1400)
            .expect("re-observing the current epoch at the tail must not be refused");
        assert_eq!(
            j.entries(),
            &starts(&[(1, 0)])[..],
            "the installed start is the truth; the tail is not"
        );
        // A genuinely new epoch still records normally.
        j.record_adoption(2, 1400).unwrap();
        assert_eq!(j.entries(), &starts(&[(1, 0), (2, 1400)])[..]);
    }

    /// A first entry over a log that already has records is ignorance dressed
    /// as history; adoption leaves the journal empty — durably "unknown" —
    /// instead of writing a lone entry that compares as divergence-at-zero.
    #[test]
    fn adoption_does_not_fabricate_a_first_entry_over_existing_records() {
        let dir = TempDir::new().unwrap();
        let mut j = journal(&dir);

        j.record_adoption(5, 900)
            .expect("staying unknown is a success, not an error");
        assert!(j.entries().is_empty(), "no lineage may be invented");
        // A fresh replica adopting at offset zero is real lineage, not
        // fabrication.
        j.record_adoption(5, 0).unwrap();
        assert_eq!(j.entries(), &starts(&[(5, 0)])[..]);
    }

    #[test]
    fn records_survive_reopen() {
        let dir = TempDir::new().unwrap();
        {
            let mut j = journal(&dir);
            j.record(1, 0).unwrap();
            j.record(2, 100).unwrap();
        }
        let reopened = journal(&dir);
        assert_eq!(
            reopened.entries(),
            &[
                EpochStart {
                    epoch: 1,
                    start_offset: 0
                },
                EpochStart {
                    epoch: 2,
                    start_offset: 100
                },
            ]
        );
    }

    /// A watcher polls constantly and re-observes its own epoch every time.
    /// That must not grow the file.
    #[test]
    fn re_recording_the_same_epoch_is_a_no_op() {
        let dir = TempDir::new().unwrap();
        let mut j = journal(&dir);
        j.record(3, 50).unwrap();
        j.record(3, 50).unwrap();
        j.record(3, 50).unwrap();
        assert_eq!(j.entries().len(), 1);
    }

    /// The same epoch cannot have written from two positions. Merging that
    /// away would corrupt every later comparison, so it is refused.
    #[test]
    fn the_same_epoch_at_a_different_offset_is_refused() {
        let dir = TempDir::new().unwrap();
        let mut j = journal(&dir);
        j.record(3, 50).unwrap();
        let error = j.record(3, 70).expect_err("must refuse");
        assert!(
            error.to_string().contains("already starts at 50"),
            "{error}"
        );
    }

    /// Observations can arrive late; epochs are minted strictly increasing, so
    /// an older one is stale news rather than a rewind.
    #[test]
    fn a_stale_epoch_is_ignored_not_recorded() {
        let dir = TempDir::new().unwrap();
        let mut j = journal(&dir);
        j.record(5, 100).unwrap();
        j.record(2, 40).unwrap();
        assert_eq!(
            j.latest(),
            Some(EpochStart {
                epoch: 5,
                start_offset: 100
            })
        );
        assert_eq!(j.entries().len(), 1);
    }

    /// The property the whole file exists for: where two replicas stop being
    /// provably identical.
    #[test]
    fn divergence_is_bounded_by_the_first_differing_epoch() {
        let dir = TempDir::new().unwrap();
        let mut mine = journal(&dir);
        mine.record(1, 0).unwrap();
        mine.record(2, 100).unwrap();
        mine.record(4, 260).unwrap();

        // Agreed through epoch 2, then this replica followed epoch 4 from 260
        // while the other followed epoch 3 from 200.
        let theirs = [
            EpochStart {
                epoch: 1,
                start_offset: 0,
            },
            EpochStart {
                epoch: 2,
                start_offset: 100,
            },
            EpochStart {
                epoch: 3,
                start_offset: 200,
            },
        ];
        assert_eq!(
            mine.compare_lineage(&theirs),
            Lineage::DivergesAt(200),
            "records below the smaller of the two differing starts were written under \
             identical leadership"
        );
    }

    /// A prefix is not a divergence, and must not be reported as one.
    ///
    /// This assertion used to read `Some(100)` — the start of the last common
    /// epoch — on the reasoning that everything the shorter vector covers is
    /// agreed. True, but it is a FLOOR, and the first caller to use this value
    /// as a truncation target read it as a ceiling and discarded records
    /// 100..200 that both replicas hold. `Agreed` cannot be misread that way.
    #[test]
    fn a_prefix_agrees_through_its_own_tail() {
        let dir = TempDir::new().unwrap();
        let mut mine = journal(&dir);
        mine.record(1, 0).unwrap();
        mine.record(2, 100).unwrap();
        mine.record(3, 200).unwrap();

        let theirs = [
            EpochStart {
                epoch: 1,
                start_offset: 0,
            },
            EpochStart {
                epoch: 2,
                start_offset: 100,
            },
        ];
        assert_eq!(mine.compare_lineage(&theirs), Lineage::Agreed);
    }

    /// Same epoch number, different start: they disagree about what preceded
    /// it, so the epoch's own records are not comparable either.
    #[test]
    fn the_same_epoch_starting_elsewhere_is_a_divergence() {
        let dir = TempDir::new().unwrap();
        let mut mine = journal(&dir);
        mine.record(1, 0).unwrap();
        mine.record(2, 100).unwrap();

        let theirs = [
            EpochStart {
                epoch: 1,
                start_offset: 0,
            },
            EpochStart {
                epoch: 2,
                start_offset: 80,
            },
        ];
        assert_eq!(mine.compare_lineage(&theirs), Lineage::DivergesAt(80));
    }

    /// A crash mid-append leaves a partial entry. Everything fsynced before it
    /// is still good, so recovery keeps the whole entries and drops the
    /// fragment rather than refusing to open.
    #[test]
    fn a_torn_tail_recovers_the_whole_entries() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fencing-epochs");
        {
            let mut j = FencingEpochJournal::open(&path).unwrap();
            j.record(1, 0).unwrap();
            j.record(2, 100).unwrap();
        }
        // Append a half-written entry.
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 3]);
        std::fs::write(&path, bytes).unwrap();

        let recovered = FencingEpochJournal::open(&path).expect("torn tail is recoverable");
        assert_eq!(recovered.entries().len(), 2);
        assert_eq!(recovered.latest().unwrap().epoch, 2);
    }

    /// #727: a crash or a full disk in the journal's creation leaves only
    /// the start of its header. The header is fsynced before the first open
    /// returns, so such a file never held an epoch; it is written again and
    /// the journal starts empty, as a new replica's does. It used to refuse
    /// to open, keeping the node down. A short file that is not the start of
    /// a header is still refused, and left as found.
    #[test]
    fn a_partial_header_is_written_again_and_a_foreign_short_file_is_refused() {
        let mut header = MAGIC.to_vec();
        header.extend_from_slice(&VERSION.to_be_bytes());
        for found in 1..HEADER_BYTES as usize {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("fencing-epochs");
            std::fs::write(&path, &header[..found]).unwrap();
            let mut recovered = FencingEpochJournal::open(&path).unwrap_or_else(|error| {
                panic!("a {found}-byte partial header refused the open: {error}")
            });
            assert!(recovered.entries().is_empty());
            assert_eq!(std::fs::read(&path).unwrap(), header);
            recovered.record(3, 0).unwrap();
            drop(recovered);
            let again = FencingEpochJournal::open(&path).unwrap();
            assert_eq!(
                again.entries(),
                &[EpochStart {
                    epoch: 3,
                    start_offset: 0
                }]
            );
        }
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fencing-epochs");
        std::fs::write(&path, b"VTOPX").unwrap();
        let error = match FencingEpochJournal::open(&path) {
            Ok(_) => panic!("a short file that is not a header was accepted"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("not the start of one"),
            "{error}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"VTOPX");
    }

    /// A file whose entries go backwards was not written by this code, and
    /// trusting it would yield a truncation target that discards acknowledged
    /// records. Refuse rather than guess.
    #[test]
    fn a_non_advancing_file_is_refused() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fencing-epochs");
        {
            let mut j = FencingEpochJournal::open(&path).unwrap();
            j.record(5, 100).unwrap();
        }
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.extend_from_slice(&3_u64.to_be_bytes());
        bytes.extend_from_slice(&200_u64.to_be_bytes());
        std::fs::write(&path, bytes).unwrap();

        let error = match FencingEpochJournal::open(&path) {
            Ok(_) => panic!("a non-advancing file must be refused"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("does not advance"), "{error}");
    }

    /// Two replicas that cannot vouch for their own history have not agreed
    /// on anything. Reporting a proven prefix at 0 would let a caller truncate
    /// on the strength of mutual ignorance.
    #[test]
    fn two_unknown_histories_do_not_agree() {
        let dir = TempDir::new().unwrap();
        let mine = journal(&dir);
        assert_eq!(mine.compare_lineage(&[]), Lineage::Unknown);
    }

    /// The fragment must leave the FILE, not just memory. If it survives, the
    /// next append lands after it and every entry from then on is misaligned —
    /// so the restart AFTER the recovery is the one that breaks.
    #[test]
    fn a_recovered_torn_tail_does_not_misalign_later_entries() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fencing-epochs");
        {
            let mut j = FencingEpochJournal::open(&path).unwrap();
            j.record(1, 0).unwrap();
        }
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 2]); // half an entry
        std::fs::write(&path, bytes).unwrap();

        {
            let mut recovered = FencingEpochJournal::open(&path).expect("recovers");
            recovered.record(2, 100).expect("appends after recovery");
        }
        // The reopen after that is where a surviving fragment would show up.
        let again = FencingEpochJournal::open(&path).expect("still readable");
        assert_eq!(
            again.entries(),
            &[
                EpochStart {
                    epoch: 1,
                    start_offset: 0
                },
                EpochStart {
                    epoch: 2,
                    start_offset: 100
                },
            ]
        );
    }

    /// A file claiming more epochs than the bound must be refused before the
    /// read allocates on its length.
    #[test]
    fn an_oversized_journal_is_refused_before_allocating() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fencing-epochs");
        {
            let mut j = FencingEpochJournal::open(&path).unwrap();
            j.record(1, 0).unwrap();
        }
        let bound = HEADER_BYTES + (MAX_ENTRIES as u64) * (ENTRY_BYTES as u64);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.resize((bound + ENTRY_BYTES as u64) as usize, 0);
        std::fs::write(&path, bytes).unwrap();

        let error = match FencingEpochJournal::open(&path) {
            Ok(_) => panic!("an oversized journal must be refused"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("bound for"), "{error}");
    }

    #[test]
    fn end_of_epoch_is_the_next_epochs_start() {
        let dir = TempDir::new().unwrap();
        let mut j = journal(&dir);
        j.record(1, 0).unwrap();
        j.record(2, 100).unwrap();
        assert_eq!(j.end_of_epoch(1), Some(100));
        assert_eq!(j.end_of_epoch(2), None, "the newest epoch ends at the tail");
        assert_eq!(j.end_of_epoch(9), None, "unknown epoch");
    }

    /// `Path::parent` of a bare filename is `Some("")`, which is not a
    /// directory anything can sync. Opening by relative name must still work.
    #[test]
    fn a_journal_opens_at_a_bare_relative_path() {
        let dir = TempDir::new().unwrap();
        let previous = std::env::current_dir().unwrap();
        // Serialised against other tests only by being the single one that
        // changes the process directory; it restores it before returning.
        std::env::set_current_dir(dir.path()).unwrap();
        let opened = FencingEpochJournal::open("fencing-epochs");
        std::env::set_current_dir(previous).unwrap();
        assert!(
            opened.is_ok(),
            "a bare relative path must open: {:?}",
            opened.err()
        );
    }

    /// The local bound and the wire bound must be the same number, so a journal
    /// this code accepts on open can always be transmitted. If they drift, a
    /// replica can hold a valid vector it is structurally unable to share.
    #[test]
    fn the_local_bound_matches_the_wire_bound() {
        assert_eq!(MAX_ENTRIES, vtop_protocol::MAX_REPLICA_EPOCH_STARTS);
    }

    /// Truncation drops the epochs whose records are gone and keeps the one
    /// that straddles the cut — it still owns everything below it.
    #[test]
    fn truncation_drops_epochs_above_the_cut_and_keeps_the_straddler() {
        let dir = TempDir::new().unwrap();
        {
            let mut j = journal(&dir);
            j.record(1, 0).unwrap();
            j.record(2, 100).unwrap();
            j.record(3, 300).unwrap();
            j.record(4, 500).unwrap();

            assert_eq!(j.truncate_to(200).unwrap(), 2, "epochs 3 and 4 are gone");
            assert_eq!(
                j.entries(),
                &[
                    EpochStart {
                        epoch: 1,
                        start_offset: 0
                    },
                    EpochStart {
                        epoch: 2,
                        start_offset: 100
                    },
                ],
                "epoch 2 began at 100 and still owns 100..200"
            );
        }
        assert_eq!(
            journal(&dir).entries().len(),
            2,
            "the rewrite must be durable, not just in memory"
        );
    }

    /// An epoch starting exactly at the cut owns nothing below it, so it goes.
    #[test]
    fn truncation_drops_an_epoch_starting_exactly_at_the_cut() {
        let dir = TempDir::new().unwrap();
        let mut j = journal(&dir);
        j.record(1, 0).unwrap();
        j.record(2, 100).unwrap();

        assert_eq!(j.truncate_to(100).unwrap(), 1);
        assert_eq!(j.latest().unwrap().epoch, 1);
    }

    #[test]
    fn truncation_above_every_entry_changes_nothing() {
        let dir = TempDir::new().unwrap();
        let mut j = journal(&dir);
        j.record(1, 0).unwrap();
        j.record(2, 100).unwrap();

        assert_eq!(j.truncate_to(900).unwrap(), 0);
        assert_eq!(j.entries().len(), 2);
    }

    /// After truncating, the journal must still be appendable — and the next
    /// entry must land at the right byte, not after the corpses of the dropped
    /// ones. Reopening is what proves the file was really shortened.
    #[test]
    fn a_truncated_journal_still_appends_at_the_right_place() {
        let dir = TempDir::new().unwrap();
        {
            let mut j = journal(&dir);
            j.record(1, 0).unwrap();
            j.record(2, 100).unwrap();
            j.record(3, 300).unwrap();
            j.truncate_to(200).unwrap();
            j.record(7, 150).unwrap();
        }
        assert_eq!(
            journal(&dir).entries(),
            &[
                EpochStart {
                    epoch: 1,
                    start_offset: 0
                },
                EpochStart {
                    epoch: 2,
                    start_offset: 100
                },
                EpochStart {
                    epoch: 7,
                    start_offset: 150
                },
            ]
        );
    }

    /// Truncating everything leaves an empty vector, which reads as "unknown" —
    /// the correct answer for a replica whose entire history was discarded.
    #[test]
    fn truncating_to_zero_empties_the_vector() {
        let dir = TempDir::new().unwrap();
        {
            let mut j = journal(&dir);
            j.record(1, 0).unwrap();
            j.record(2, 100).unwrap();
            assert_eq!(j.truncate_to(0).unwrap(), 2);
            assert!(j.latest().is_none());
        }
        assert!(journal(&dir).latest().is_none());
    }

    /// The entries leave out an epoch whose records are still to come, also
    /// after a restart, and one whose history waits for a dispute.
    #[test]
    fn the_highest_epoch_is_known_where_the_entries_do_not_name_it() {
        let dir = TempDir::new().unwrap();
        let leader = starts(&[(18, 0), (20, 10)]);
        let mut j = journal(&dir);
        assert_eq!(j.known_epochs().highest_epoch, Some(0), "none");
        j.record(18, 0).unwrap();
        assert_eq!(j.known_epochs().highest_epoch, Some(18));
        j.record_adoption(20, 5).unwrap();
        assert!(j.take_leader_lineage(20, &leader, 5, 0).unwrap());
        j.follow_leader_lineage(20, 5).unwrap();
        let known = KnownEpochs {
            epoch_starts: starts(&[(18, 0)]),
            highest_epoch: Some(20),
        };
        assert_eq!(j.known_epochs(), known);
        drop(j);
        let mut j = journal(&dir);
        assert_eq!(j.known_epochs(), known, "after a restart");

        let next = starts(&[(18, 0), (21, 3)]);
        assert!(j.hold_leader_lineage_until_settled(21, &next).unwrap());
        assert_eq!(j.known_epochs().highest_epoch, Some(21));
        // An entry above the lineage is the higher one.
        j.record(22, 6).unwrap();
        assert_eq!(j.known_epochs().highest_epoch, Some(22));
    }

    /// A lineage that is there and cannot be read may name a higher epoch than
    /// the entries do. That is so until another one is on disk in its place.
    #[test]
    fn a_refused_lineage_leaves_the_highest_epoch_unknown() {
        let dir = TempDir::new().unwrap();
        let sidecar = lineage_path(&dir.path().join("fencing-epochs"));
        let mut j = journal(&dir);
        j.record(18, 0).unwrap();
        let leader = starts(&[(18, 0), (20, 10)]);
        assert!(j.take_leader_lineage(20, &leader, 5, 0).unwrap());
        drop(j);
        let good = std::fs::read(&sidecar).unwrap();
        let mut damaged = good.clone();
        damaged[LINEAGE_HEADER_BYTES + 3] ^= 0x40;
        let mut newer = good.clone();
        newer[8..10].copy_from_slice(&(LINEAGE_VERSION + 1).to_be_bytes());
        let body = newer.len() - LINEAGE_CHECKSUM_BYTES;
        let checksum = *blake3::hash(&newer[..body]).as_bytes();
        newer[body..].copy_from_slice(&checksum);
        let too_long = vec![0xA5; MAX_LINEAGE_BYTES as usize + 1];
        let cases = [("damaged", damaged), ("newer", newer), ("long", too_long)];
        for (what, bytes) in cases {
            std::fs::write(&sidecar, bytes).unwrap();
            let mut j = journal(&dir);
            let known = KnownEpochs {
                epoch_starts: starts(&[(18, 0)]),
                highest_epoch: None,
            };
            assert_eq!(j.known_epochs(), known, "{what}");
            // A history that is not taken leaves the file as it is.
            assert!(!j.take_leader_lineage(21, &[], 5, 0).unwrap());
            assert_eq!(j.known_epochs(), known, "{what}: none in its place");
            let next = starts(&[(18, 0), (21, 10)]);
            assert!(j.take_leader_lineage(21, &next, 5, 0).unwrap());
            assert_eq!(j.known_epochs().highest_epoch, Some(21), "{what}");
        }
        // One that was dropped is empty, and says that there is none.
        std::fs::write(&sidecar, []).unwrap();
        assert_eq!(journal(&dir).known_epochs().highest_epoch, Some(18));
    }

    /// The operator learns it at the start: which file, what follows, and the way
    /// out, in the order to try it.
    #[test]
    fn the_line_about_a_damaged_leaders_history_names_the_file_and_the_way_out() {
        let path = Path::new("/data/r/fencing-epochs.leader");
        let line = damaged_lineage_line(path, "fails its checksum");
        let mut from = 0;
        for part in [
            "/data/r/fencing-epochs.leader",
            "fails its checksum",
            "No record is lost",
            "The range's leader writes it anew",
            "start the replicas that are down",
            "Only if those are lost for good, use `vtopctl node promote-unproven`",
        ] {
            let at = line[from..].find(part);
            from += at.unwrap_or_else(|| panic!("{part:?} is missing after {from}: {line}"));
        }
    }

    /// A replica that leads needs no other leader to replace the damaged file,
    /// and the end of it holds after a restart. Only the epoch it leads at, on
    /// its own disk, ends it.
    #[test]
    fn a_leader_empties_a_lineage_that_cannot_be_read() {
        let dir = TempDir::new().unwrap();
        let sidecar = lineage_path(&dir.path().join("fencing-epochs"));
        let mut j = journal(&dir);
        j.record(18, 0).unwrap();
        assert!(!j.drop_refused_lineage(18).unwrap(), "there is none");
        let leader = starts(&[(18, 0), (20, 10)]);
        assert!(j.take_leader_lineage(20, &leader, 5, 0).unwrap());
        assert!(!j.drop_refused_lineage(18).unwrap(), "it can be read");
        drop(j);
        let mut damaged = std::fs::read(&sidecar).unwrap();
        damaged[LINEAGE_HEADER_BYTES + 3] ^= 0x40;
        std::fs::write(&sidecar, &damaged).unwrap();

        let mut j = journal(&dir);
        assert!(!j.drop_refused_lineage(21).unwrap(), "not on disk yet");
        assert_eq!(j.known_epochs().highest_epoch, None);
        assert_eq!(std::fs::read(&sidecar).unwrap(), damaged);
        j.record(21, 5).unwrap();
        assert!(!j.drop_refused_lineage(20).unwrap(), "not its last epoch");
        assert!(j.drop_refused_lineage(21).unwrap());
        assert_eq!(j.known_epochs().highest_epoch, Some(21));
        assert!(!j.drop_refused_lineage(21).unwrap(), "once");
        drop(j);
        assert_eq!(journal(&dir).known_epochs().highest_epoch, Some(21));
    }

    /// What a replica adds to its files: the epoch it holds, and whether its
    /// log holds records that no epoch is filed for.
    #[test]
    fn the_log_is_looked_at_only_where_no_epoch_is_filed() {
        let dir = TempDir::new().unwrap();
        let health = EpochHistoryHealth::default();
        let told = |journal: FencingEpochJournal, held, records: Option<bool>| {
            let journal = Mutex::new(Some(journal));
            let log = || records.expect("the log is not looked at");
            known_epochs_in(&journal, &health, &AtomicU64::new(held), log).highest_epoch
        };
        assert_eq!(told(journal(&dir), 0, Some(false)), Some(0));
        assert_eq!(told(journal(&dir), 3, Some(false)), Some(3));
        assert_eq!(told(journal(&dir), 3, Some(true)), None, "records of whom?");
        // Nor does a lineage beside them say who wrote the last one.
        let mut j = journal(&dir);
        assert!(j
            .take_leader_lineage(20, &starts(&[(20, 0)]), 0, 0)
            .unwrap());
        drop(j);
        assert_eq!(told(journal(&dir), 3, Some(true)), None);
        assert_eq!(told(journal(&dir), 3, Some(false)), Some(20));
        let mut j = journal(&dir);
        j.record(18, 0).unwrap();
        drop(j);
        assert_eq!(told(journal(&dir), 3, None), Some(20));
        assert_eq!(told(journal(&dir), 25, None), Some(25), "it holds 25");
    }

    /// The #640 shape at the journal level: C adopted 19 and 20 at its tail
    /// (5), while the leader R files 5..10 under 18 and begins 19 and 20 at
    /// 10. Following R's lineage, C ends with R's vector exactly.
    #[test]
    fn a_follower_files_caught_up_records_under_the_leaders_entries() {
        let dir = TempDir::new().unwrap();
        let leader = starts(&[(18, 0), (19, 10), (20, 10)]);
        let mut j = journal(&dir);
        j.record(18, 0).unwrap();
        j.record_adoption(19, 5).unwrap();
        j.record_adoption(20, 5).unwrap();
        assert!(j.take_leader_lineage(20, &leader, 5, 0).unwrap());
        assert_eq!(
            j.follow_leader_lineage(20, 5).unwrap(),
            LineageFollow::Following { complete: false }
        );
        assert_eq!(
            j.entries(),
            starts(&[(18, 0)]).as_slice(),
            "the provisional adoptions at the tail are gone: the leader says 18 owns 5"
        );
        for tail in 6..10 {
            j.follow_leader_lineage(20, tail).unwrap();
            assert_eq!(j.entries(), starts(&[(18, 0)]).as_slice());
        }
        assert_eq!(
            j.follow_leader_lineage(20, 11).unwrap(),
            LineageFollow::Following { complete: true }
        );
        assert_eq!(j.entries(), leader.as_slice());
        drop(j);
        assert_eq!(
            journal(&dir).entries(),
            leader.as_slice(),
            "durable, and still the plain v1 journal any reader of it expects"
        );
    }

    /// A lineage names one epoch. Appends or adoptions under any other epoch
    /// attribute the old way.
    #[test]
    fn a_lineage_applies_only_to_the_epoch_it_names() {
        let dir = TempDir::new().unwrap();
        let mut j = journal(&dir);
        j.record(18, 0).unwrap();
        assert!(j
            .take_leader_lineage(20, &starts(&[(18, 0), (20, 10)]), 5, 0)
            .unwrap());
        assert_eq!(
            j.follow_leader_lineage(21, 7).unwrap(),
            LineageFollow::NotHeld
        );
        assert_eq!(j.entries(), starts(&[(18, 0)]).as_slice());
    }

    /// The lineage is evidence about the records the leader sends, never
    /// about the ones this replica already holds: a leader that files those
    /// otherwise is not followed, and a lineage held for that epoch is
    /// dropped durably.
    #[test]
    fn a_leader_that_disagrees_below_the_tail_is_not_followed() {
        let dir = TempDir::new().unwrap();
        {
            let mut j = journal(&dir);
            j.record(18, 0).unwrap();
            assert!(j
                .take_leader_lineage(20, &starts(&[(18, 0), (20, 10)]), 5, 0)
                .unwrap());
            // Epoch 19 wrote at 3 on the leader; this replica holds 18 there.
            assert!(!j
                .take_leader_lineage(20, &starts(&[(18, 0), (19, 3), (20, 10)]), 5, 0)
                .unwrap());
            assert_eq!(j.leader_lineage_epoch(), None);
            // Nor one that cannot vouch for this replica's tail, nor none.
            assert!(!j
                .take_leader_lineage(20, &starts(&[(19, 6)]), 5, 0)
                .unwrap());
            assert!(!j.take_leader_lineage(20, &[], 5, 0).unwrap());
        }
        assert_eq!(journal(&dir).leader_lineage_epoch(), None);
    }

    /// The sidecar survives a reopen, and every shape of it that cannot be
    /// trusted reads as "no lineage", never as an error that keeps the
    /// replica from opening: that is the attribution used before #640.
    #[test]
    fn the_lineage_survives_reopen_and_an_untrusted_sidecar_reads_as_none() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("fencing-epochs");
        let sidecar = lineage_path(&path);
        assert_eq!(sidecar, dir.path().join("fencing-epochs.leader"));
        {
            let mut j = journal(&dir);
            j.record(18, 0).unwrap();
            assert!(j
                .take_leader_lineage(20, &starts(&[(18, 0), (19, 10), (20, 10)]), 5, 0)
                .unwrap());
        }
        let mut j = journal(&dir);
        assert_eq!(j.leader_lineage_epoch(), Some(20));
        j.follow_leader_lineage(20, 10).unwrap();
        assert_eq!(
            j.entries(),
            starts(&[(18, 0), (19, 10), (20, 10)]).as_slice()
        );
        drop(j);

        let good = std::fs::read(&sidecar).unwrap();
        let mut cases: Vec<(&str, Vec<u8>)> = vec![
            ("torn", good[..good.len() - 7].to_vec()),
            ("empty", Vec::new()),
        ];
        let mut flipped = good.clone();
        flipped[LINEAGE_HEADER_BYTES + 3] ^= 0x40;
        cases.push(("checksum mismatch", flipped));
        // A newer version under a valid checksum: not this build's to read.
        let mut newer = good.clone();
        newer[8..10].copy_from_slice(&(LINEAGE_VERSION + 1).to_be_bytes());
        let body = newer.len() - LINEAGE_CHECKSUM_BYTES;
        let checksum = *blake3::hash(&newer[..body]).as_bytes();
        newer[body..].copy_from_slice(&checksum);
        cases.push(("newer version", newer));
        for (what, bytes) in cases {
            std::fs::write(&sidecar, &bytes).unwrap();
            let j = journal(&dir);
            assert_eq!(j.leader_lineage_epoch(), None, "{what}");
            assert_eq!(
                j.entries(),
                starts(&[(18, 0), (19, 10), (20, 10)]).as_slice(),
                "{what}: the journal itself is untouched"
            );
        }
    }

    /// Any operation of an open fails once: the journal does not open, or it
    /// opens with all it had. A lineage taken for absent would leave what is
    /// filed next mislabelled.
    #[test]
    fn an_open_whose_read_fails_does_not_lose_the_lineage() {
        use vtop_log::sim::{FaultPlan, SimStorage};
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/node"));
        let open = |env: &Env| FencingEpochJournal::open_in(env, "/node/fencing-epochs");
        let mut j = open(&sim.env(1)).unwrap();
        j.record(18, 0).unwrap();
        assert!(j
            .take_leader_lineage(20, &starts(&[(18, 0), (20, 10)]), 5, 0)
            .unwrap());
        drop(j);
        let disk = sim.snapshot();
        sim.restore(&disk);
        drop(open(&sim.env(1)).unwrap());
        let mut refused = 0;
        for entry in sim.trace() {
            sim.restore(&disk);
            sim.set_fault(FaultPlan::FailOp {
                op: entry.index,
                kind: std::io::ErrorKind::Other,
            });
            match open(&sim.env(1)) {
                Ok(j) => {
                    assert_eq!(j.leader_lineage_epoch(), Some(20), "failed: {entry:?}");
                    assert_eq!(j.entries(), starts(&[(18, 0)]).as_slice(), "{entry:?}");
                }
                Err(error) => {
                    refused += 1;
                    let named = entry.path.to_string_lossy().into_owned();
                    assert!(error.to_string().contains(&named), "{entry:?}: {error}");
                }
            }
        }
        assert!(refused > 0);
    }

    /// A journal written while following is the same v1 file an older
    /// binary reads: the header it checks, then whole 16-byte entries that
    /// advance. The sidecar is a separate name that binary never opens.
    #[test]
    fn a_journal_written_while_following_is_still_a_v1_journal() {
        let dir = TempDir::new().unwrap();
        let mut j = journal(&dir);
        j.record(18, 0).unwrap();
        j.record_adoption(20, 5).unwrap();
        assert!(j
            .take_leader_lineage(20, &starts(&[(18, 0), (19, 10), (20, 10)]), 5, 0)
            .unwrap());
        j.follow_leader_lineage(20, 12).unwrap();
        drop(j);
        let bytes = std::fs::read(dir.path().join("fencing-epochs")).unwrap();
        assert_eq!(&bytes[0..8], MAGIC);
        assert_eq!(u16::from_be_bytes([bytes[8], bytes[9]]), 1);
        let body = &bytes[HEADER_BYTES as usize..];
        assert_eq!(
            body.len(),
            3 * ENTRY_BYTES,
            "no torn or stale bytes after the rewrite"
        );
        let decoded: Vec<(u64, u64)> = body
            .as_chunks::<ENTRY_BYTES>()
            .0
            .iter()
            .map(|entry| {
                (
                    u64::from_be_bytes(entry[0..8].try_into().unwrap()),
                    u64::from_be_bytes(entry[8..16].try_into().unwrap()),
                )
            })
            .collect();
        assert_eq!(decoded, vec![(18, 0), (19, 10), (20, 10)]);
    }

    /// A truncation below the anchor lowers it: the records written from the
    /// cut on come from the same leader.
    #[test]
    fn a_truncation_below_the_anchor_follows_from_the_cut() {
        let dir = TempDir::new().unwrap();
        let mut j = journal(&dir);
        j.record(18, 0).unwrap();
        // The leader says 20 began at 4, below this replica's tail of 6: the
        // two disagree about 4..6, so it is not taken.
        assert!(!j
            .take_leader_lineage(20, &starts(&[(18, 0), (20, 4)]), 6, 0)
            .unwrap());
        assert!(j
            .take_leader_lineage(20, &starts(&[(18, 0), (20, 8)]), 6, 0)
            .unwrap());
        j.truncate_to(4).unwrap();
        j.follow_leader_lineage(20, 9).unwrap();
        assert_eq!(j.entries(), starts(&[(18, 0), (20, 8)]).as_slice());
    }

    /// The replay at open (#648 review) files the records a crash left
    /// unfiled, and stops at an entry of a later epoch: records from there
    /// on came from another leader, which the lineage says nothing about.
    #[test]
    fn the_replay_at_open_stops_at_a_later_epoch() {
        let leader = starts(&[(18, 0), (19, 10), (20, 10)]);
        // Caught up to 12 under 20, the follow lost to a crash, then 21
        // adopted at 12: the leader's entries at 10 belong below it.
        let dir = TempDir::new().unwrap();
        {
            let mut j = journal(&dir);
            j.record(18, 0).unwrap();
            assert!(j.take_leader_lineage(20, &leader, 5, 0).unwrap());
            j.record_adoption(21, 12).unwrap();
        }
        let mut j = journal(&dir);
        assert!(!j.replay_leader_lineage_at_open(12).unwrap());
        assert_eq!(
            j.entries(),
            starts(&[(18, 0), (19, 10), (20, 10), (21, 12)]).as_slice()
        );
        drop(j);
        assert_eq!(
            journal(&dir).entries(),
            starts(&[(18, 0), (19, 10), (20, 10), (21, 12)]).as_slice(),
            "durable"
        );

        // Moved on to 21 at 8, before the leader of 20 reached its own
        // entries: everything from 8 is 21's, and stays so.
        let dir = TempDir::new().unwrap();
        let mut j = journal(&dir);
        j.record(18, 0).unwrap();
        assert!(j.take_leader_lineage(20, &leader, 5, 0).unwrap());
        j.record_adoption(21, 8).unwrap();
        j.replay_leader_lineage_at_open(12).unwrap();
        assert_eq!(j.entries(), starts(&[(18, 0), (21, 8)]).as_slice());
    }

    /// #648 review (cubic, P2): the sidecar's length is bounded BEFORE it is
    /// read, as the journal's is. No lineage this code writes is longer than
    /// the frame for `MAX_ENTRIES` entries, so a longer file is not one, and
    /// reading it whole first would let a damaged file exhaust memory while
    /// the replica opens. A valid frame with junk after it, within the bound,
    /// is still read: that is a crash between the write and the cut to length.
    #[test]
    fn a_sidecar_longer_than_the_largest_frame_is_refused_before_it_is_read() {
        let dir = TempDir::new().unwrap();
        let sidecar = lineage_path(&dir.path().join("fencing-epochs"));
        {
            let mut j = journal(&dir);
            j.record(18, 0).unwrap();
            assert!(j
                .take_leader_lineage(20, &starts(&[(18, 0), (20, 10)]), 5, 0)
                .unwrap());
        }
        let good = std::fs::read(&sidecar).unwrap();
        let mut within = good.clone();
        within.resize(MAX_LINEAGE_BYTES as usize, 0xA5);
        std::fs::write(&sidecar, &within).unwrap();
        assert_eq!(
            journal(&dir).leader_lineage_epoch(),
            Some(20),
            "a stale tail within the bound is a crash before the cut to length"
        );
        let mut beyond = good;
        beyond.resize(MAX_LINEAGE_BYTES as usize + 1, 0xA5);
        std::fs::write(&sidecar, &beyond).unwrap();
        let j = journal(&dir);
        assert_eq!(j.leader_lineage_epoch(), None);
        assert_eq!(
            j.entries(),
            starts(&[(18, 0)]).as_slice(),
            "the journal itself still opens"
        );
    }

    /// #648 review (Codex 4533824123): re-deriving the journal from a
    /// lineage can have to insert entries BELOW one it keeps. The replica
    /// adopted 21 at 12 while it still held records of the lineage of 20,
    /// whose leader began 20 at 10, so the journal goes from
    /// `[(18,0),(21,12)]` to `[(18,0),(20,10),(21,12)]`. Truncating and then
    /// re-appending made that two durable steps, and a crash between them
    /// left `[(18,0)]`: epoch 21's start was gone, and the next open filed
    /// 12..14 under 20. Every crash point, before any operation of the
    /// rewrite and inside every write at every byte, must read back the old
    /// journal or the new one, and 12 and 13 must stay epoch 21's.
    #[test]
    fn a_crash_anywhere_in_a_lineage_rewrite_reads_back_old_or_new() {
        use vtop_log::sim::{FaultPlan, SimStorage, TraceKind};
        const PATH: &str = "/node/fencing-epochs";
        let old = starts(&[(18, 0), (21, 12)]);
        let new = starts(&[(18, 0), (20, 10), (21, 12)]);
        let open_sim = |env: &Env| FencingEpochJournal::open_in(env, PathBuf::from(PATH));
        let base = {
            let sim = SimStorage::new();
            sim.create_dir_all(Path::new("/node"));
            let mut j = open_sim(&sim.env(1)).unwrap();
            j.record(18, 0).unwrap();
            assert!(j
                .take_leader_lineage(20, &starts(&[(18, 0), (20, 10)]), 5, 0)
                .unwrap());
            j.record_adoption(21, 12).unwrap();
            assert_eq!(j.entries(), old.as_slice());
            sim.snapshot()
        };
        let clean = SimStorage::new();
        clean.restore(&base);
        let mut j = open_sim(&clean.env(1)).unwrap();
        let opened = clean.op_count();
        j.follow_held_leader_lineage(14).unwrap();
        assert_eq!(j.entries(), new.as_slice(), "precondition: the rewrite");
        let total = clean.op_count();
        let mut plans: Vec<FaultPlan> = (opened..total).map(FaultPlan::CrashBefore).collect();
        for entry in clean
            .trace()
            .into_iter()
            .filter(|entry| entry.kind == TraceKind::HandleWrite && entry.index >= opened)
        {
            for cut in 0..=entry.len as usize {
                plans.push(FaultPlan::CrashDuringWrite {
                    op: entry.index,
                    byte_cut: cut,
                });
            }
        }
        assert!(!plans.is_empty());
        for plan in plans {
            let sim = SimStorage::new();
            sim.restore(&base);
            let env = sim.env(1);
            let mut j = open_sim(&env).unwrap();
            sim.set_fault(plan);
            let acked = j.follow_held_leader_lineage(14).is_ok();
            drop(j);
            sim.reboot();
            let reopened = open_sim(&env)
                .unwrap_or_else(|error| panic!("{plan:?}: the journal refused to reopen: {error}"));
            let read = reopened.entries().to_vec();
            assert!(
                read == old || read == new,
                "{plan:?}: read back {read:?}, neither the old {old:?} nor the new {new:?}"
            );
            assert_eq!(reopened.epoch_owning(12), Some(21), "{plan:?}");
            assert_eq!(reopened.epoch_owning(13), Some(21), "{plan:?}");
            if acked {
                assert_eq!(read, new, "{plan:?}: an acked rewrite was lost");
            }
        }
    }

    /// #648 review (Codex 4534018595): an anchor lowered by recovery must be
    /// durable before a record past it can be. The lineage of 20 is
    /// `[(18,0),(19,4),(20,8)]`, anchored at 6. A crash loses records 3..6,
    /// so the open finds tail 3, drops the journal's `(19,4)` with them, and
    /// lowers the anchor to 3. Records 3..5 are then appended durably and the
    /// node crashes before following. Lowered in memory only, the anchor
    /// reloaded as 6, came down only to the new tail 5, and the re-derivation
    /// began 19 at 5: offset 4 stayed epoch 18's. A crash anywhere in the
    /// first recovery must not change that answer either.
    #[test]
    fn a_lowered_anchor_survives_the_next_crash() {
        use vtop_log::sim::{FaultPlan, SimStorage, TraceKind};
        const PATH: &str = "/node/fencing-epochs";
        let leader = starts(&[(18, 0), (19, 4), (20, 8)]);
        let open_sim = |env: &Env| FencingEpochJournal::open_in(env, PathBuf::from(PATH));
        // The journal as a replica that followed the lineage to 6 left it.
        let base = {
            let sim = SimStorage::new();
            sim.create_dir_all(Path::new("/node"));
            let mut j = open_sim(&sim.env(1)).unwrap();
            j.record(18, 0).unwrap();
            j.record(19, 4).unwrap();
            assert!(j.take_leader_lineage(20, &leader, 6, 0).unwrap());
            j.follow_leader_lineage(20, 6).unwrap();
            assert_eq!(j.entries(), starts(&[(18, 0), (19, 4)]).as_slice());
            sim.snapshot()
        };
        // An open over a log whose tail is `tail`, as the follower's attach
        // runs it: drop entries past the tail, then replay the lineage.
        let recover = |env: &Env, tail: u64| -> BrokerResult<FencingEpochJournal> {
            let mut j = open_sim(env)?;
            j.truncate_to(tail + 1)?;
            j.replay_leader_lineage_at_open(tail)?;
            Ok(j)
        };
        let clean = SimStorage::new();
        clean.restore(&base);
        let opened = clean.op_count();
        drop(recover(&clean.env(1), 3).unwrap());
        let total = clean.op_count();
        let mut plans: Vec<FaultPlan> = vec![FaultPlan::None];
        plans.extend((opened..total).map(FaultPlan::CrashBefore));
        for entry in clean
            .trace()
            .into_iter()
            .filter(|entry| entry.kind == TraceKind::HandleWrite && entry.index >= opened)
        {
            for cut in 0..=entry.len as usize {
                plans.push(FaultPlan::CrashDuringWrite {
                    op: entry.index,
                    byte_cut: cut,
                });
            }
        }
        for plan in plans {
            let sim = SimStorage::new();
            sim.restore(&base);
            let env = sim.env(1);
            // First crash: records 3..6 are gone. The recovery may itself be
            // cut short by `plan`; the node then restarts and recovers again.
            sim.set_fault(plan);
            let first = recover(&env, 3);
            if sim.has_crashed() || first.is_err() {
                drop(first);
                sim.reboot();
                drop(recover(&env, 3).expect("the restarted recovery"));
            } else {
                drop(first);
            }
            // Records 3..5 become durable under 20; the node dies before it
            // follows the lineage over them.
            sim.crash();
            sim.reboot();
            let j = recover(&env, 5).unwrap_or_else(|error| panic!("{plan:?}: {error}"));
            assert_eq!(
                j.epoch_owning(4),
                Some(19),
                "{plan:?}: offset 4 must stay epoch 19's, as the leader files it: {:?}",
                j.entries()
            );
            assert_eq!(
                j.entries(),
                starts(&[(18, 0), (19, 4)]).as_slice(),
                "{plan:?}"
            );
        }
    }

    /// A role change opens the journal again while a call may still hold the
    /// previous handle (#727). What that handle wrote before the new one took
    /// over is seen, it writes nothing after, and the new one writes the file
    /// anew only when the old one left a write undone.
    #[test]
    fn a_new_handle_takes_the_file_over_from_the_previous_one() {
        let dir = TempDir::new().unwrap();
        let log = LogView {
            tail: 0,
            base: 0,
            take_waiting_unless: None,
        };
        let attached = || {
            let behind = Arc::new(AtomicBool::new(false));
            let mut j = journal(&dir);
            j.attach(Arc::clone(&behind));
            (j, behind)
        };
        let (mut first, behind) = attached();
        assert!(!behind.load(Ordering::SeqCst), "it created the file whole");
        first.record(1, 0).unwrap();

        // From the next open on, only the new handle writes.
        let mut second = journal(&dir);
        assert!(matches!(
            first.record(2, 0),
            Err(BrokerError::EpochHistoryBehind(_))
        ));
        let behind = Arc::new(AtomicBool::new(false));
        second.attach(Arc::clone(&behind));
        assert!(
            !behind.load(Ordering::SeqCst),
            "the file was left whole, so a role change writes nothing"
        );
        assert_eq!(second.entries(), starts(&[(1, 0)]).as_slice());
        second.record(4, 0).unwrap();

        // Left owing the adoption of epoch 9, as a role change on a full disk
        // leaves it: the next handle writes the file anew, and a late retry
        // through the old one does not touch it.
        second.owe(Owed {
            adopt: Some(9),
            ..Owed::at(log.tail)
        });
        let (mut third, behind) = attached();
        assert!(third.unsettled && behind.load(Ordering::SeqCst));
        third.catch_up(log).unwrap();
        third.record(5, 0).unwrap();
        assert!(matches!(
            second.catch_up(log),
            Err(BrokerError::EpochHistoryBehind(_))
        ));
        let whole = starts(&[(1, 0), (4, 0), (5, 0)]);
        assert_eq!(third.entries(), whole.as_slice());
        assert_eq!(journal(&dir).entries(), whole.as_slice());
    }
}
