//! The producer epoch journal shortens itself (#727).
//!
//! It takes an entry for every producer that starts and every new epoch of
//! one, and used to keep them all until it was full. Every idempotent Kafka
//! client is a new producer at epoch 0 each time it starts, so one a second
//! filled it in 14 days, and then no new producer was taken. Now a replica
//! removes the entries that protect nothing any more, from its own log alone
//! and never because of their age ([`goes`]):
//!
//! * **An epoch above 0 that a producer holds** stays for ever: it is the fence
//!   against the sessions before it.
//! * **Epoch 0** fences nothing. A v2 log stores the producer and its epoch, so
//!   the entry says nothing new. A v1 log stores a hash of the two, and the
//!   entry is what a leader names the producer with when it sends a record
//!   again. It goes once the log holds no record of it at or above its start.
//! * **An epoch the producer has replaced** is there for a v1 follower, which
//!   asks its log about it to find a stale session. It goes once a record of
//!   the newer epoch is below the committed mark: that one is never cut and the
//!   log never forgets it, so it answers for every older epoch.
//!
//! Duplicates are not found with the journal but with the log's own producer
//! state, which this does not touch.
//!
//! # How
//!
//! [`Pass`] reads the file, which only grows, and writes what stays to
//! `<journal>.shorter`. The replica's lock is taken for [`AT_ONCE`] entries at a
//! time, to judge them, and at the end to add the last few new ones and rename
//! the file into place. A producer that comes back meanwhile is taken back
//! ([`ProducerEpochJournal::take_back`]). A crash leaves the old file or the new
//! one, and at most the scratch file, which nothing reads and the next pass
//! removes, as does the next open of the journal.
//!
//! Up to the rename the old file has every producer that is leaving, so one that
//! comes back needs no write, and a pass that is given up puts the others back.
//! From the rename on they are gone, also if a later step fails: one that comes
//! back is new, and is taken once it is on disk.
//!
//! Nothing is judged while the log is not settled after a failed write
//! ([`SegmentSet::is_settled`]): it can then hold a record on disk that it says
//! it never had.
//!
//! A leader whose journal is full refuses every new producer before it writes a
//! record, and retention runs after a write. So near the limit retention is run
//! from here too ([`KeepsJournal::reclaim`]).

use crate::{
    epoch_checksum, epoch_entry, epoch_journal_header, io_error, storage_producer_id, sync_parent,
    BrokerError, BrokerResult, ProducerEpochJournal, SegmentFormat, EPOCH_ENTRY_BYTES,
    EPOCH_HEADER_BYTES,
};
use std::collections::{HashMap, HashSet};
use std::io::{Read, Seek, SeekFrom, Write};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use uuid::Uuid;
use vtop_log::env::{OpenMode, Storage, StorageFile};
use vtop_log::SegmentSet;

/// How many entries are judged, or put back, under one hold of the lock.
const AT_ONCE: u64 = 512;
/// So few new entries are added under the lock at the end.
const LAST_FEW: usize = 64;
/// A shorter journal is not worth a pass.
const WORTH_IT: u64 = 4_096;
/// How much is written before it is fsynced, so that the disk is never asked
/// for all of it at once.
const SYNC_EVERY: u64 = 1 << 20;
/// After a pass that failed, and near the limit after one that removed little.
/// A full journal is then written 288 times a day at most, 19 GB, and not every
/// ten seconds.
const PAUSE: Duration = Duration::from_secs(300);

/// What a replica gives a pass while it holds its lock.
pub(crate) struct Held<'a> {
    pub(crate) journal: &'a mut ProducerEpochJournal,
    pub(crate) log: &'a SegmentSet,
    pub(crate) format: SegmentFormat,
    /// No record below it is ever cut from this log.
    pub(crate) committed: u64,
    /// See `FollowerState::followed`. A producer that is not in it is looked
    /// up in the log again.
    pub(crate) followed: Option<&'a mut HashMap<Uuid, u64>>,
}

/// A replica whose journal can be shortened.
pub(crate) trait KeepsJournal {
    /// `work` under the replica's lock.
    fn held<T>(&self, work: impl FnOnce(Held<'_>) -> T) -> T;

    /// Run retention as after a write: the same bound and the same floor, and
    /// not where a write would be refused as fenced: another role may have the
    /// directory then. Nor while the log is not settled. `false` if it was not
    /// allowed to run.
    fn reclaim(&self) -> bool;
}

/// When a journal is looked through next, and the pass that is under way.
#[derive(Default)]
pub(crate) struct Plan {
    /// Not with fewer entries than this.
    from: u64,
    last: Option<Seen>,
    not_before: Option<Instant>,
    run: Option<Run>,
}

impl Plan {
    fn try_later(&mut self) {
        self.last = None;
        self.not_before = Some(Instant::now() + PAUSE);
    }
}

/// What the last pass saw. While nothing of it has moved, another would find the
/// same.
struct Seen {
    entries: u64,
    log_start: u64,
    /// The committed mark when the pass began. A replaced epoch of a v1 range
    /// can go once the mark has passed a record of the newer one, though the
    /// journal and the log are as they were. Nothing else waits for the mark.
    committed: u64,
    /// The mark moves with every write, so it alone makes no pass due before
    /// this.
    mark_counts_from: Instant,
}

#[derive(Default)]
struct Run {
    /// Producers at epoch 0 whose entry goes. They are out of memory, and still
    /// in the old file.
    leaving: HashSet<Uuid>,
    /// What the new file needs besides what the pass read: entries made since
    /// it began, and producers that were taken back.
    since: Vec<(Uuid, u64)>,
    /// The old file was replaced, or a write to it failed.
    spoiled: bool,
}

/// Whether the entry (`producer`, `epoch`) protects nothing any more, where the
/// producer holds `current`.
fn goes(held: &Held<'_>, producer: Uuid, epoch: u64, current: u64) -> bool {
    if held.format == SegmentFormat::V2 {
        return epoch < current || epoch == 0;
    }
    // Epoch 0 is never newer than another one, so nobody asks for it once it is
    // replaced.
    if epoch == 0 && epoch < current {
        return true;
    }
    if epoch > 0 && epoch == current {
        return false;
    }
    let stored = storage_producer_id(producer, current);
    let offsets = held.log.remembered_offsets(stored, 0);
    if epoch < current {
        return offsets.is_some_and(|(first, _)| first < held.committed);
    }
    match offsets {
        Some((_, last)) => last < held.log.base_offset(),
        None => !held.log.knows_producer(stored, 0),
    }
}

fn given_up(why: &str) -> BrokerError {
    BrokerError::InvalidConfig(why.to_owned())
}

/// What [`ProducerEpochJournal`] does while a pass may be under way.
impl ProducerEpochJournal {
    /// The log this journal belongs to stores its records in `format`.
    pub(crate) fn beside_a_log_in(&mut self, format: SegmentFormat) {
        self.log_names_producers = format == SegmentFormat::V2;
    }

    /// Take a producer back whose entry was about to go. The old file still has
    /// it; the new one gets it at the end.
    pub(crate) fn take_back(&mut self, producer: Uuid) -> bool {
        let Some(run) = self.plan.run.as_mut() else {
            return false;
        };
        if !run.leaving.remove(&producer) {
            return false;
        }
        run.since.push((producer, 0));
        self.current.insert(producer, 0);
        true
    }

    /// An entry was added to the file.
    pub(crate) fn also_for_the_shorter(&mut self, producer: Uuid, epoch: u64) {
        if let Some(run) = self.plan.run.as_mut() {
            run.since.push((producer, epoch));
        }
    }

    /// The file is not what the pass has read.
    pub(crate) fn spoil_the_shorter(&mut self) {
        if let Some(run) = self.plan.run.as_mut() {
            run.spoiled = true;
        }
    }

    /// Producers at epoch 0 that are in the file and not in memory.
    pub(crate) fn leaving(&self) -> impl Iterator<Item = Uuid> + '_ {
        let run = self.plan.run.iter();
        run.flat_map(|run| run.leaving.iter().copied())
    }

    fn holds(&self) -> u64 {
        self.entries.load(Ordering::SeqCst)
    }

    /// The most entries it takes.
    fn room(&self) -> u64 {
        (self.limit - EPOCH_HEADER_BYTES) / EPOCH_ENTRY_BYTES
    }

    /// 70% full. The alert fires at 75%.
    fn nearly_full(&self, entries: u64) -> bool {
        entries >= self.room() / 10 * 7
    }

    /// Write the journal anew where nobody else would. The end of a pass can
    /// fail after its rename, and nothing is refused then. And while a write is
    /// refused no pass is due. A new producer ends that only if there is room for
    /// its entry: a full journal turns it away at the limit, the refusal stays,
    /// and the journal would be full until the next open.
    fn settle_the_file(&mut self) -> BrokerResult<()> {
        let now = self.plan.not_before.is_none_or(|at| Instant::now() >= at);
        let owed = !self.whole || self.refused.is_some();
        if !owed || self.plan.run.is_some() || !now {
            return Ok(());
        }
        let Some(refused) = self.refused.as_mut() else {
            return self.write(None);
        };
        // Not paced with the producers: while they keep asking, the one try a
        // second would always be theirs. This one has [`PAUSE`].
        refused.last_try = None;
        if self.write(None).is_err() {
            // `write` has said so, as often as it should.
            self.plan.try_later();
        }
        Ok(())
    }

    /// Whether a pass could find what the last one did not.
    fn has_moved(&self, log_start: u64, committed: u64) -> bool {
        let Some(last) = &self.plan.last else {
            return true;
        };
        (last.entries, last.log_start) != (self.holds(), log_start)
            || (!self.superseded.is_empty()
                && last.committed < committed
                && Instant::now() >= last.mark_counts_from)
    }

    fn due(&self, log_start: u64, committed: u64) -> bool {
        self.whole
            && self.unconfirmed.is_none()
            && self.refused.is_none()
            && self.plan.run.is_none()
            && self.holds() >= self.plan.from.max(WORTH_IT.min(self.room() / 2))
            && self.has_moved(log_start, committed)
            && self.plan.not_before.is_none_or(|at| Instant::now() >= at)
    }

    /// The next pass, after one that removed `went` entries and kept `kept`: at
    /// twice as many, so that the work for each new producer stays the same,
    /// but before the journal counts as nearly full, and again and again above
    /// that, though not at once if this one was not worth it.
    fn plan_after(&mut self, went: u64, kept: u64) {
        let room = self.room();
        let nearly_full = room / 10 * 7;
        let closer = kept + room.saturating_sub(kept) / 4;
        self.plan.from = (kept * 2).min(closer.max(nearly_full)).min(room);
        let in_vain = self.nearly_full(kept) && went < kept / 16;
        self.plan.not_before = in_vain.then(|| Instant::now() + PAUSE);
    }
}

/// Where a pass over `journal` writes.
pub(crate) fn scratch_beside(journal: &Path) -> PathBuf {
    let mut name = journal.file_name().unwrap_or_default().to_os_string();
    name.push(".shorter");
    journal.with_file_name(name)
}

type File = Box<dyn StorageFile>;

/// The journal at its first entry, and a new file with a header.
fn open_both(
    storage: &dyn Storage,
    journal: &Path,
    scratch: &Path,
) -> std::io::Result<(File, File)> {
    // A crash left it, or a pass that a role change ended and that may still
    // write to it. So a file of our own, not the same one cut to nothing.
    if storage.exists(scratch)? {
        storage.remove_file(scratch)?;
    }
    let mut old = storage.open(journal, OpenMode::Read)?;
    old.seek(SeekFrom::Start(EPOCH_HEADER_BYTES))?;
    let mut new = storage.open(scratch, OpenMode::CreateNew)?;
    new.write_all(&epoch_journal_header())?;
    Ok((old, new))
}

/// One pass over a journal.
pub(crate) struct Pass {
    storage: Arc<dyn Storage>,
    path: PathBuf,
    scratch: PathBuf,
    old: File,
    new: File,
    /// Entries of the old file still to be read.
    unread: u64,
    kept: u64,
    unsynced: u64,
    /// The producers that went, from the rename on, or the empty table for them.
    /// Freed with the pass, without the lock.
    _gone: HashSet<Uuid>,
    /// Retention was not allowed to run before this pass: after a start the
    /// first look comes before the lease is read. What this pass finds says
    /// nothing about the next one then, which comes as soon as something moves.
    refused: bool,
}

impl Pass {
    /// Whether a pass is due, and then how many entries it has to judge.
    pub(crate) fn is_due(held: Held<'_>) -> BrokerResult<Option<u64>> {
        let (journal, log) = (held.journal, held.log);
        if !log.is_settled() {
            return Ok(None);
        }
        journal.settle_the_file()?;
        let due = journal.due(log.base_offset(), held.committed);
        Ok(due.then(|| journal.holds()))
    }

    /// Begin a pass if one is due. `leaving` is empty, with room for the entries
    /// that go: made without the lock, because growing it can take long.
    pub(crate) fn begin(held: Held<'_>, leaving: HashSet<Uuid>) -> BrokerResult<Option<Self>> {
        let (journal, log_start) = (held.journal, held.log.base_offset());
        if !held.log.is_settled() || !journal.due(log_start, held.committed) {
            return Ok(None);
        }
        let handle = journal.handle.clone();
        let Ok(_ours) = ProducerEpochJournal::not_taken_over(handle.as_deref(), &journal.path)
        else {
            return Ok(None);
        };
        journal.plan.last = Some(Seen {
            entries: journal.holds(),
            log_start,
            committed: held.committed,
            mark_counts_from: Instant::now() + PAUSE,
        });
        let scratch = scratch_beside(&journal.path);
        let storage = Arc::clone(&journal.env.storage);
        let (old, new) = open_both(storage.as_ref(), &journal.path, &scratch)
            .map_err(|source| io_error(&scratch, source))?;
        journal.plan.run = Some(Run {
            leaving,
            ..Run::default()
        });
        Ok(Some(Self {
            storage,
            path: journal.path.clone(),
            scratch,
            old,
            new,
            unread: journal.holds(),
            kept: 0,
            unsynced: 0,
            _gone: HashSet::new(),
            refused: false,
        }))
    }

    /// The next entries of the old file; empty at its end. Without the lock.
    pub(crate) fn read(&mut self) -> BrokerResult<Vec<(Uuid, u64)>> {
        let count = self.unread.min(AT_ONCE);
        let mut bytes = vec![0_u8; (count * EPOCH_ENTRY_BYTES) as usize];
        self.old
            .read_exact(&mut bytes)
            .map_err(|source| io_error(&self.path, source))?;
        self.unread -= count;
        bytes
            .as_chunks::<{ EPOCH_ENTRY_BYTES as usize }>()
            .0
            .iter()
            .map(|entry| {
                let producer = Uuid::from_slice(&entry[..16]).expect("sixteen bytes");
                let epoch = u64::from_be_bytes(entry[16..24].try_into().expect("eight bytes"));
                if epoch_checksum(producer, epoch).as_bytes() == &entry[24..] {
                    return Ok((producer, epoch));
                }
                Err(BrokerError::EpochJournalCorrupt(
                    "an entry on disk is damaged, and the node will refuse the file when it \
                     starts: rebuild this replica"
                        .to_owned(),
                ))
            })
            .collect()
    }

    /// Those of `entries` that stay. The others leave the memory.
    pub(crate) fn sift(
        mut held: Held<'_>,
        entries: Vec<(Uuid, u64)>,
    ) -> BrokerResult<Vec<(Uuid, u64)>> {
        held.journal.under_way()?;
        if !held.log.is_settled() {
            return Err(given_up("a write to the range's log has failed"));
        }
        let mut stay = Vec::with_capacity(entries.len());
        for (producer, epoch) in entries {
            // The producer moved on since, or came back: the file has the entry,
            // so it is judged like any other.
            let current = held.journal.current(producer);
            if !current.is_some_and(|current| goes(&held, producer, epoch, current)) {
                stay.push((producer, epoch));
                continue;
            }
            if current == Some(epoch) {
                let run = held.journal.plan.run.as_mut().expect("under way");
                run.leaving.insert(producer);
                held.journal.current.remove(&producer);
                if let Some(followed) = held.followed.as_mut() {
                    followed.remove(&producer);
                }
            } else if let Some(older) = held.journal.superseded.get_mut(&producer) {
                older.retain(|replaced| *replaced != epoch);
                if older.is_empty() {
                    held.journal.superseded.remove(&producer);
                }
            }
        }
        Ok(stay)
    }

    /// Write entries to the new file. Without the lock.
    pub(crate) fn write(&mut self, entries: &[(Uuid, u64)]) -> BrokerResult<()> {
        let bytes: Vec<u8> = entries
            .iter()
            .flat_map(|(producer, epoch)| epoch_entry(*producer, *epoch))
            .collect();
        self.kept += entries.len() as u64;
        self.unsynced += bytes.len() as u64;
        let synced = self.unsynced >= SYNC_EVERY || self.unread == 0;
        self.new
            .write_all(&bytes)
            .and_then(|()| if synced { self.new.sync_data() } else { Ok(()) })
            .map_err(|source| io_error(&self.scratch, source))?;
        if synced {
            self.unsynced = 0;
        }
        Ok(())
    }

    /// Put the new file in the journal's place, or say what it still lacks. The
    /// number of entries that went, when it is done.
    pub(crate) fn finish(&mut self, held: Held<'_>) -> BrokerResult<Finish> {
        let journal = held.journal;
        journal.under_way()?;
        let handle = journal.handle.clone();
        let _ours = ProducerEpochJournal::not_taken_over(handle.as_deref(), &journal.path)?;
        let run = journal.plan.run.as_mut().expect("under way");
        let since = std::mem::take(&mut run.since);
        if since.len() > LAST_FEW {
            return Ok(Finish::Write(since));
        }
        let went = journal.holds().checked_sub(self.kept + since.len() as u64);
        let went = went.ok_or_else(|| given_up("more entries than the journal has"))?;
        if went > 0 {
            self.write(&since)?;
            // The new file lacks them. If a step below fails they must not be
            // taken for producers whose entry is on disk.
            let run = journal.plan.run.as_mut().expect("under way");
            self._gone = std::mem::take(&mut run.leaving);
            // As in `replace_file`: until the new file is open, `file` is one
            // that no name leads to.
            journal.set_whole(false);
            self.storage
                .rename(&self.scratch, &self.path)
                .map_err(|source| io_error(&self.path, source))?;
            sync_parent(self.storage.as_ref(), &self.path)?;
            let opened = self.storage.open(&self.path, OpenMode::CreateAppend);
            let mut file = opened.map_err(|source| io_error(&self.path, source))?;
            file.seek(SeekFrom::End(0))
                .map_err(|source| io_error(&self.path, source))?;
            // Closed after the lock: that frees the old file's blocks.
            self.old = std::mem::replace(&mut journal.file, file);
            journal.entries.store(self.kept, Ordering::SeqCst);
            journal.set_whole(true);
        } else {
            let _ = self.storage.remove_file(&self.scratch);
            // Empty, but with room for every entry: freed without the lock.
            let run = journal.plan.run.as_mut().expect("under way");
            self._gone = std::mem::take(&mut run.leaving);
        }
        journal.plan_after(went, journal.holds());
        if self.refused {
            journal.plan.from = 0;
            journal.plan.not_before = None;
        }
        journal.plan.run = None;
        // The log's start and the mark stay as they were when it began: an entry
        // was judged by them, or by later ones.
        let entries = journal.holds();
        if let Some(last) = journal.plan.last.as_mut() {
            last.entries = entries;
        }
        Ok(Finish::Done(went))
    }

    /// The pass is given up: the scratch file goes. `false` if a role change
    /// opened the journal again, so that neither file is ours.
    fn discard(&self, held: Held<'_>) -> bool {
        let journal = held.journal;
        journal.plan.try_later();
        let handle = journal.handle.clone();
        let ours = ProducerEpochJournal::not_taken_over(handle.as_deref(), &journal.path);
        if ours.is_ok() {
            let _ = self.storage.remove_file(&self.scratch);
        }
        ours.is_ok()
    }
}

impl Pass {
    fn run<K: KeepsJournal>(&mut self, replica: &Weak<K>) -> BrokerResult<u64> {
        let gone = || given_up("the replica has changed its role");
        loop {
            let entries = self.read()?;
            let more = if entries.is_empty() {
                let replica = replica.upgrade().ok_or_else(gone)?;
                match replica.held(|held| self.finish(held))? {
                    Finish::Write(since) => since,
                    Finish::Done(went) => return Ok(went),
                }
            } else {
                let replica = replica.upgrade().ok_or_else(gone)?;
                replica.held(|held| Self::sift(held, entries))?
            };
            self.write(&more)?;
        }
    }
}

/// What [`Pass::finish`] did.
pub(crate) enum Finish {
    /// Too many entries came meanwhile to write them under the lock.
    Write(Vec<(Uuid, u64)>),
    /// So many entries went.
    Done(u64),
}

impl ProducerEpochJournal {
    fn under_way(&self) -> BrokerResult<()> {
        match &self.plan.run {
            Some(run) if !run.spoiled => Ok(()),
            _ => Err(given_up("the journal was written anew meanwhile")),
        }
    }

    /// Put some of the producers back that were leaving: the file still has
    /// them. Whether any is left.
    pub(crate) fn put_back(&mut self) -> bool {
        let Some(run) = self.plan.run.as_mut() else {
            return false;
        };
        let some: Vec<Uuid> = run.leaving.iter().take(AT_ONCE as usize).copied().collect();
        if some.is_empty() {
            self.plan.run = None;
            return false;
        }
        for producer in some {
            run.leaving.remove(&producer);
            self.current.insert(producer, 0);
        }
        true
    }
}

/// Shorten the journal of `replica` if it is time to, and return how many
/// entries went. The replica is held only for the length of a step, so that a
/// demoted leader is not kept alive by this.
pub(crate) fn shorten<K: KeepsJournal>(replica: &Weak<K>) -> u64 {
    let mut pass = match replica.upgrade().map(|replica| begin(replica.as_ref())) {
        Some(Ok(Some(pass))) => pass,
        Some(Err(problem)) => {
            if let Some(replica) = replica.upgrade() {
                let journal = replica.held(|held| {
                    held.journal.plan.try_later();
                    held.journal.path.clone()
                });
                say_it_failed(&journal, &problem);
            }
            return 0;
        }
        Some(Ok(None)) | None => return 0,
    };
    // A panic must not leave the pass under way for ever, with the producers it
    // took out of memory missing there.
    let ran = catch_unwind(AssertUnwindSafe(|| pass.run(replica)))
        .unwrap_or_else(|_| Err(given_up("it panicked, which is a defect of this release")));
    match ran {
        Ok(went) => {
            if went > 0 {
                vtop_log::stderr_line!(
                    "producer epoch journal {} was shortened: {went} entries that protect \
                     nothing any more are gone, {} are left (#727)",
                    pass.path.display(),
                    pass.kept
                );
            }
            went
        }
        Err(problem) => {
            if let Some(replica) = replica.upgrade() {
                let ours = replica.held(|held| pass.discard(held));
                // Before the line, which can wait for whoever reads stderr.
                while replica.held(|held| held.journal.put_back()) {}
                if ours {
                    say_it_failed(&pass.path, &problem);
                }
            }
            0
        }
    }
}

fn begin<K: KeepsJournal>(replica: &K) -> BrokerResult<Option<Pass>> {
    let full = |held: Held<'_>| held.journal.nearly_full(held.journal.holds());
    let refused = replica.held(full) && !replica.reclaim();
    let Some(entries) = replica.held(Pass::is_due)? else {
        return Ok(None);
    };
    // A few may come before the pass begins.
    let leaving = HashSet::with_capacity((entries + AT_ONCE) as usize);
    let pass = replica.held(|held| Pass::begin(held, leaving))?;
    Ok(pass.map(|pass| Pass { refused, ..pass }))
}

fn say_it_failed(path: &Path, problem: &BrokerError) {
    vtop_log::stderr_line!(
        "warning: producer epoch journal {} could not be shortened ({problem}). No entry that is \
         needed is lost, and producers go on. This is tried again in {} minutes, or when the \
         replica starts. It needs room for a second copy of the file, 64 MiB at most (#727)",
        path.display(),
        PAUSE.as_secs() / 60
    );
}

#[cfg(test)]
mod tests;
