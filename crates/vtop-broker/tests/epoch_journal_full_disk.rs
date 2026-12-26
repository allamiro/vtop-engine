//! A temporarily full disk must not take a replica out of its range for good
//! (#727).
//!
//! A failed write to the fencing-epoch journal used to mark the replica's
//! epoch history broken, durably: no leader gave it a session again until an
//! operator ran `vtopctl node repair`, however soon the disk had room. These
//! tests fail each of those writes, give the space back, and require the
//! replica to rejoin by itself with the leader's own history and no hole in
//! it. They also crash the replica at every storage operation of the failed
//! write, the refusal and the retry, and check what the disk then says.
//!
//! The disk is [`SimStorage`]; [`Disk`] adds what a FULL disk does that the
//! simulator's plans do not say: writes that need space are refused, or land
//! in part, while reads, renames and truncations go on working. It also
//! models what Linux does after a failed fsync: the bytes stay readable, are
//! not on disk, and the next fsync reports success without writing them.
//!
//! WHAT "NO HOLE" MEANS HERE: for every record the log holds, the epoch the
//! replica's history names as its writer is the epoch that wrote it. The
//! values carry who wrote each record, so the check does not depend on the
//! history it judges.

use std::collections::BTreeSet;
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use uuid::Uuid;
use vtop_broker::committed_floor::CommittedFloorFile;
use vtop_broker::fencing_epochs::{
    canonicalize_lineage, EpochStart, FencingEpochJournal, KnownEpochs,
};
use vtop_broker::replication::{
    ClusterCommittedOffset, InProcessFollower, LeaderLineage, LeaderSegmentTransferHandler,
    ReplicaPeerHandler,
};
use vtop_broker::{LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::env::{DirEntryInfo, Env, OpenMode, Storage, StorageFile};
use vtop_log::sim::{FaultPlan, SimDiskState, SimStorage, TraceEntry, TraceKind};
use vtop_log::{KeyRange, RangeLineage, SegmentConfig, SegmentDescriptor, SegmentSet};
use vtop_protocol::{
    CommittedHwmUpdate, Durability, ErrorCode, FetchRequest, Message, ProduceRecord,
    ProduceRequest, RangeIdentity, ReplicaAppendRequest, Role, WireFrame,
};

const SEED: u64 = 0x5eed_0727;
const DIR: &str = "/range";
const JOURNAL: &str = "/range/fencing-epochs";
const MARK: &str = "/range/fencing-epochs.broken";
const FOLLOWER: Uuid = Uuid::from_u128(0xA2);
const LEADER: Uuid = Uuid::from_u128(0xA9);
const OLD: u64 = 18;
const NEW: u64 = 20;
/// How long a replica may take to rejoin once the disk has room. Retries are
/// limited to about one a second, so this is several of them.
const REJOIN: Duration = Duration::from_secs(5);

// --- the disk ---------------------------------------------------------------

/// What the disk does at a write it has no room for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Refusal {
    /// Nothing lands.
    Whole,
    /// Half of the bytes land, then the disk is full: a partly written entry.
    Partial,
}

#[derive(Default)]
struct DiskState {
    /// Refuse every write that needs space.
    full: bool,
    /// Refuse every write to a staged file: what a full disk does while the
    /// journal's own block still has room for an entry.
    no_new_files: bool,
    /// Refuse exactly this change to the epoch journal's files, counted from
    /// the start.
    refuse_change: Option<(u64, Refusal)>,
    /// Changes to the epoch journal's files so far.
    changes: u64,
    /// The last change was to one of those files, so a directory sync that
    /// follows is theirs.
    last_was_journal: bool,
    /// Files whose fsync failed: their bytes read back and are not on disk.
    /// Not the kept-dispute record: each change to it rewrites its page.
    lost: BTreeSet<PathBuf>,
    refused: u64,
}

#[derive(Clone)]
struct Disk {
    sim: SimStorage,
    state: Arc<Mutex<DiskState>>,
}

impl Disk {
    fn holding(disk: &SimDiskState) -> Self {
        let sim = SimStorage::new();
        sim.restore(disk);
        Self {
            sim,
            state: Arc::default(),
        }
    }

    fn env(&self) -> Env {
        Env {
            storage: Arc::new(self.clone()),
            ..self.sim.env(SEED)
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, DiskState> {
        self.state.lock().unwrap()
    }

    fn fill(&self) {
        self.state().full = true;
    }

    fn give_space(&self) {
        let mut state = self.state();
        state.full = false;
        state.no_new_files = false;
        state.refuse_change = None;
    }

    fn refuse_change(&self, change: u64, refusal: Refusal) {
        self.state().refuse_change = Some((change, refusal));
    }

    fn changes(&self) -> u64 {
        self.state().changes
    }

    fn refused(&self) -> u64 {
        self.state().refused
    }

    /// Power loss, then the machine is back: nothing unsynced survives.
    fn reboot(&self) {
        self.sim.reboot();
        self.state().lost.clear();
    }

    /// Count a change to `path` and say whether it is refused, and how.
    /// `needs_space` is false for what a full disk still does.
    fn judge(&self, path: &Path, needs_space: bool) -> Option<Refusal> {
        let mut state = self.state();
        let journal = is_journal(path);
        state.last_was_journal = journal;
        if journal {
            let change = state.changes;
            state.changes += 1;
            if let Some((at, refusal)) = state.refuse_change {
                if at == change {
                    state.refused += 1;
                    return Some(refusal);
                }
            }
        }
        let staged = path.to_string_lossy().ends_with(".rewrite");
        if needs_space && (state.full || (state.no_new_files && staged)) {
            state.refused += 1;
            return Some(Refusal::Whole);
        }
        None
    }
}

fn is_journal(path: &Path) -> bool {
    path.file_name()
        .is_some_and(|name| name.to_string_lossy().starts_with("fencing-epochs"))
}

fn no_space() -> io::Error {
    io::Error::new(ErrorKind::StorageFull, "no space left on device")
}

impl Storage for Disk {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
        let creates = matches!(mode, OpenMode::CreateNew | OpenMode::CreateAppend)
            && !self.sim.exists(path)?;
        if creates && self.judge(path, true).is_some() {
            return Err(no_space());
        }
        Ok(Box::new(DiskFile {
            inner: self.sim.open(path, mode)?,
            path: path.to_path_buf(),
            disk: self.clone(),
        }))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.sim.read(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        if self.judge(from, false).is_some() {
            return Err(no_space());
        }
        self.sim.rename(from, to)?;
        let mut state = self.state();
        if state.lost.remove(from) {
            state.lost.insert(to.to_path_buf());
        } else {
            state.lost.remove(to);
        }
        Ok(())
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.sim.remove_file(path)
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.sim.exists(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
        self.sim.read_dir(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        let journal = self.state().last_was_journal;
        if journal && self.judge(Path::new(JOURNAL), false).is_some() {
            return Err(no_space());
        }
        self.sim.sync_dir(path)
    }
}

struct DiskFile {
    inner: Box<dyn StorageFile>,
    path: PathBuf,
    disk: Disk,
}

impl Read for DiskFile {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.inner.read(buffer)
    }
}

impl Seek for DiskFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.inner.seek(position)
    }
}

impl Write for DiskFile {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match self.disk.judge(&self.path, true) {
            None => self.inner.write(buffer),
            Some(Refusal::Whole) => Err(no_space()),
            Some(Refusal::Partial) => {
                self.inner.write_all(&buffer[..buffer.len() / 2])?;
                Err(no_space())
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl StorageFile for DiskFile {
    fn sync_data(&mut self) -> io::Result<()> {
        if self.disk.judge(&self.path, false).is_some() {
            if !self.path.to_string_lossy().contains("kept-dispute") {
                self.disk.state().lost.insert(self.path.clone());
            }
            return Err(no_space());
        }
        if self.disk.state().lost.contains(&self.path) {
            // The kernel reported the error once and forgot the pages: this
            // fsync succeeds and puts nothing on disk.
            return Ok(());
        }
        self.inner.sync_data()
    }

    fn set_len(&mut self, len: u64) -> io::Result<()> {
        let grows = len > self.inner.len()?;
        if self.disk.judge(&self.path, grows).is_some() {
            return Err(no_space());
        }
        self.inner.set_len(len)?;
        if len == 0 {
            // Written again from the start, every page is dirty again.
            self.disk.state().lost.remove(&self.path);
        }
        Ok(())
    }

    fn len(&self) -> io::Result<u64> {
        self.inner.len()
    }
}

// --- the replica and its leader ---------------------------------------------

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn descriptor() -> SegmentDescriptor {
    SegmentDescriptor {
        segment_id: Uuid::from_u128(0xE1),
        topic: range().topic,
        topic_epoch: 1,
        lineage: RangeLineage {
            range_id: range().range_id,
            generation: 0,
            key_range: KeyRange::full(),
            parents: Vec::new(),
        },
        base_offset: 0,
    }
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

fn owner(history: &[EpochStart], offset: u64) -> Option<u64> {
    history
        .iter()
        .rev()
        .find(|entry| entry.start_offset <= offset)
        .map(|entry| entry.epoch)
}

/// The record at `offset`: one the leader holds, or one only this replica
/// ever held (written under [`OLD`], never acknowledged).
fn record(offset: u64, leaders: bool) -> (Uuid, ProduceRecord) {
    let (who, producer) = if leaders {
        ("leader", 0x1000)
    } else {
        ("stale", 0x2000)
    };
    (
        Uuid::from_u128(producer + u128::from(offset)),
        ProduceRecord {
            timestamp_millis: 1_000,
            key: b"k".to_vec(),
            value: format!("{who}-{offset}").into_bytes(),
        },
    )
}

fn append(epoch: u64, offset: u64, leaders: bool) -> ReplicaAppendRequest {
    let (producer_id, record) = record(offset, leaders);
    ReplicaAppendRequest {
        range: range(),
        fencing_epoch: epoch,
        leader_node_id: LEADER,
        expected_base_offset: offset,
        producer_id,
        producer_epoch: 1,
        first_sequence: 0,
        records: vec![record],
    }
}

/// What the replica holds when epoch 20's leader first fences it, and what
/// that leader holds. Each shape reaches journal writes the others do not.
struct Shape {
    name: &'static str,
    /// Offsets this replica holds: the first `shared` are the leader's too,
    /// the rest are its own.
    held: u64,
    shared: u64,
    leader: &'static [(u64, u64)],
    leader_tail: u64,
}

const SHAPES: [Shape; 4] = [
    // Behind: it takes the leader's lineage at the fence, and files what it
    // catches up on under 18, then 19, then 20.
    Shape {
        name: "behind",
        held: 5,
        shared: 5,
        leader: &[(18, 0), (19, 7), (20, 10)],
        leader_tail: 12,
    },
    // In step: the adoption at the tail is the whole change.
    Shape {
        name: "in step",
        held: 5,
        shared: 5,
        leader: &[(18, 0), (20, 5)],
        leader_tail: 7,
    },
    // It holds records an older leadership wrote and 19 replaced: the fence
    // cuts them, and the history with them.
    Shape {
        name: "superseded",
        held: 10,
        shared: 5,
        leader: &[(18, 0), (19, 5), (20, 8)],
        leader_tail: 10,
    },
    // It holds records the leader lacks: the fence keeps them in dispute and
    // holds the lineage, and the leader's first append settles both.
    Shape {
        name: "disputed",
        held: 10,
        shared: 5,
        leader: &[(18, 0), (20, 5)],
        leader_tail: 7,
    },
];

impl Shape {
    /// The replica's disk before the takeover: its records under 18, the
    /// mark at what the leader shares, shut down in order.
    fn fixture(&self) -> SimDiskState {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(DIR));
        let env = sim.env(SEED);
        let set = SegmentSet::create_in(&env, DIR, descriptor(), SegmentConfig::default())
            .expect("create the range");
        let node = follower_over(&env, set, &MetaFencingEpoch::new(OLD)).expect("follower");
        for offset in 0..self.held {
            node.apply_append(&append(OLD, offset, offset < self.shared))
                .expect("fixture append");
        }
        node.observe_hwm(&mark(OLD, self.shared)).expect("mark");
        node.quiesce().expect("shutdown");
        sim.snapshot()
    }

    /// One session of epoch 20's leader, as the network driver runs it: the
    /// fence with the leader's history, then everything the replica's status
    /// says it lacks, then the mark. Any refusal ends the session.
    fn session(&self, node: &InProcessFollower) -> Result<(), String> {
        self.open_session(node)?;
        self.catch_up(node)
    }

    fn open_session(&self, node: &InProcessFollower) -> Result<(), String> {
        // The lease watcher publishes its grant on every poll.
        node.adopt_fencing_epoch(NEW);
        let leader = starts(self.leader);
        let answer = node.fence(NEW, &leader).map_err(refused)?;
        if answer.epoch_starts.is_empty() && answer.next_offset > 0 {
            return Err("no epoch history this leader can compare".to_owned());
        }
        Ok(())
    }

    fn catch_up(&self, node: &InProcessFollower) -> Result<(), String> {
        let (_, next) = node.replication_status();
        // One at a time, and the last two as a group, so both paths run.
        let single = self.leader_tail - 2;
        for offset in next..single.max(next) {
            node.apply_append(&append(NEW, offset, true))
                .map_err(refused)?;
        }
        let group: Vec<_> = (single.max(next)..self.leader_tail)
            .map(|offset| append(NEW, offset, true))
            .collect();
        node.apply_append_batch(&group).map_err(refused)?;
        node.observe_hwm(&mark(NEW, self.leader_tail))
            .map_err(refused)
    }

    /// Sessions until one runs through, as the leader's driver reconnects.
    fn rejoin(&self, node: &InProcessFollower, context: &str) {
        let deadline = Instant::now() + REJOIN;
        loop {
            match self.session(node) {
                Ok(()) => return,
                Err(refusal) => assert!(
                    Instant::now() < deadline,
                    "the disk has room again and the replica still does not rejoin: {refusal} \
                     ({context})"
                ),
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Rejoined: the leader's log, the leader's history, nothing broken, in
    /// memory and on disk.
    fn assert_rejoined(&self, disk: &Disk, node: &InProcessFollower, context: &str) {
        assert!(!node.epoch_history_broken(), "{context}");
        assert_eq!(node.next_offset(), self.leader_tail, "{context}");
        assert_eq!(
            canonicalize_lineage(&node.epoch_starts()),
            canonicalize_lineage(&starts(self.leader)),
            "the rejoined replica's history is not the leader's ({context})"
        );
        self.assert_no_hole(&disk.sim, true, context);
    }

    /// What a power loss now would leave: read from a copy of what is
    /// durable, so the check changes nothing. For every record the log
    /// holds, the history names the epoch that wrote it.
    fn assert_no_hole(&self, sim: &SimStorage, rejoined: bool, context: &str) {
        let copy = SimStorage::new();
        copy.restore(&sim.snapshot());
        let env = copy.env(SEED);
        let node = open_follower(&env, &MetaFencingEpoch::new(NEW))
            .unwrap_or_else(|problem| panic!("the replica must reopen: {problem} ({context})"));
        let history = node.epoch_starts();
        assert!(
            !node.epoch_history_broken() && !history.is_empty(),
            "after a power loss the replica has no history to offer ({context})"
        );
        let tail = node.next_offset();
        if rejoined {
            assert_eq!(tail, self.leader_tail, "{context}");
        }
        let leader = starts(self.leader);
        // The log itself, not a consumer's view of it, which ends at the mark.
        drop(node);
        let mut log = SegmentSet::open_in(&env, DIR)
            .expect("the log reopens")
            .expect("a range");
        for held in log
            .fetch_through(0, usize::MAX, usize::MAX, u64::MAX)
            .unwrap_or_else(|problem| panic!("read back: {problem} ({context})"))
            .records
        {
            let wrote = if held.record.value.starts_with(b"stale") {
                Some(OLD)
            } else {
                owner(&leader, held.offset)
            };
            assert_eq!(
                owner(&history, held.offset),
                wrote,
                "a hole: the history {history:?} names the wrong writer for the record at {} of \
                 {tail} ({context})",
                held.offset
            );
        }
    }
}

fn refused((code, message): (ErrorCode, String)) -> String {
    format!("{code:?}: {message}")
}

/// The journal's file and the lineage beside it as a power loss now would
/// leave them, before any replica attaches them and files what they lack.
fn on_disk(sim: &SimStorage) -> FencingEpochJournal {
    let copy = SimStorage::new();
    copy.restore(&sim.snapshot());
    FencingEpochJournal::open_in(&copy.env(SEED), JOURNAL).expect("the journal reads back")
}

/// Ask again, as a lease watcher or a leader's timer does, until `waits`
/// says that no write is owed.
fn until_written(context: &str, mut waits: impl FnMut() -> bool) {
    let deadline = Instant::now() + REJOIN;
    while waits() {
        assert!(
            Instant::now() < deadline,
            "the disk has room and the history is still not written ({context})"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn mark(epoch: u64, through: u64) -> CommittedHwmUpdate {
    CommittedHwmUpdate {
        range: range(),
        fencing_epoch: epoch,
        committed_high_watermark: through,
    }
}

fn follower_over(
    env: &Env,
    set: SegmentSet,
    meta: &MetaFencingEpoch,
) -> Result<InProcessFollower, String> {
    let floor = CommittedFloorFile::open_in(env, format!("{DIR}/committed-floor"))
        .map_err(|e| e.to_string())?;
    let node = InProcessFollower::new(
        FOLLOWER,
        set,
        ProducerEpochJournal::open_in(env, format!("{DIR}/epochs")).map_err(|e| e.to_string())?,
        range(),
        OLD,
        meta.clone(),
        ClusterCommittedOffset::new(floor.floor()),
    )
    .map_err(|error| error.to_string())?;
    node.set_fencing_epoch_journal(
        FencingEpochJournal::open_in(env, JOURNAL).map_err(|error| error.to_string())?,
    );
    node.set_committed_floor(floor);
    Ok(node)
}

/// Open the replica as `data_node` does after a restart. An error here is a
/// node that does not start.
fn open_follower(env: &Env, meta: &MetaFencingEpoch) -> Result<InProcessFollower, String> {
    let set = SegmentSet::open_in(env, DIR)
        .map_err(|error| error.to_string())?
        .ok_or("no range on this disk")?;
    follower_over(env, set, meta)
}

fn reopen(disk: &Disk, context: &str) -> InProcessFollower {
    open_follower(&disk.env(), &MetaFencingEpoch::new(NEW))
        .unwrap_or_else(|problem| panic!("the node must start: {problem} ({context})"))
}

/// How many changes to the journal's files a run without faults makes, from
/// the open to the end of the session.
fn clean_changes(shape: &Shape, fixture: &SimDiskState) -> u64 {
    let disk = Disk::holding(fixture);
    let node = reopen(&disk, shape.name);
    shape.session(&node).expect("a healthy replica rejoins");
    shape.assert_rejoined(&disk, &node, shape.name);
    let changes = disk.changes();
    assert!(
        changes > 0,
        "{}: the takeover writes no journal",
        shape.name
    );
    changes
}

/// Run a takeover in which one change to the journal is refused and the disk
/// then has room, to the end.
fn run_refused(disk: &Disk, shape: &Shape, context: &str) -> InProcessFollower {
    let node = reopen(disk, context);
    shape.rejoin(&node, context);
    node
}

// --- the follower -----------------------------------------------------------

/// ENOSPC on each write of the epoch journal and its sidecars in turn, whole
/// and with half an entry on disk, from the open to the end of the catch-up;
/// then the disk has room. The replica rejoins by itself and holds the
/// leader's history, also after a power loss.
#[test]
fn a_full_disk_at_any_epoch_journal_write_heals_once_there_is_room() {
    for shape in &SHAPES {
        let fixture = shape.fixture();
        for change in 0..clean_changes(shape, &fixture) {
            for refusal in [Refusal::Whole, Refusal::Partial] {
                let context = format!("{}: change {change} refused, {refusal:?}", shape.name);
                let disk = Disk::holding(&fixture);
                disk.refuse_change(change, refusal);
                let node = run_refused(&disk, shape, &context);
                assert_eq!(disk.refused(), 1, "the fault never fired ({context})");
                shape.assert_rejoined(&disk, &node, &context);
                assert!(
                    !disk.sim.exists(Path::new(MARK)).unwrap(),
                    "a fault that has passed must leave no broken mark ({context})"
                );
            }
        }
    }
}

/// The same faults, and then a crash at every storage operation of the
/// failed write, the refusal and the retry, torn writes included. What is on
/// disk after the crash never has a hole, and the restarted replica rejoins.
#[test]
fn a_crash_anywhere_in_a_refused_write_and_its_retry_leaves_no_hole() {
    let mut crashes = 0_u32;
    for shape in &SHAPES {
        let fixture = shape.fixture();
        for change in 0..clean_changes(shape, &fixture) {
            let refusal = if change % 2 == 0 {
                Refusal::Whole
            } else {
                Refusal::Partial
            };
            let faulted = Disk::holding(&fixture);
            faulted.refuse_change(change, refusal);
            let context = format!("{}: change {change} refused, {refusal:?}", shape.name);
            let node = run_refused(&faulted, shape, &context);
            // The crash points below surround journal writes. A journal that
            // forgot what it owed makes none while the leader's records come
            // in, so a power loss after them is a crash point of its own.
            shape.assert_no_hole(&faulted.sim, true, &format!("{context}, then a power loss"));
            drop(node);
            for plan in crash_plans(&faulted.sim.trace()) {
                let context = format!("{context}, then {plan:?}");
                let disk = Disk::holding(&fixture);
                disk.refuse_change(change, refusal);
                disk.sim.set_fault(plan);
                run_until_crash(&disk, shape);
                if !disk.sim.has_crashed() {
                    continue;
                }
                crashes += 1;
                disk.reboot();
                shape.assert_no_hole(&disk.sim, false, &context);
                disk.give_space();
                let node = reopen(&disk, &context);
                shape.rejoin(&node, &context);
                shape.assert_rejoined(&disk, &node, &context);
            }
        }
    }
    assert!(
        crashes > 500,
        "the sweep hardly crashed anything: {crashes}"
    );
}

/// Before every operation on the journal's files and the one after it (the
/// log write a journal write must come before), and inside each of their
/// writes.
fn crash_plans(trace: &[TraceEntry]) -> Vec<FaultPlan> {
    let mut plans = Vec::new();
    let mut after_journal = false;
    for entry in trace {
        let journal = is_journal(&entry.path);
        let changes = !matches!(
            entry.kind,
            TraceKind::HandleRead
                | TraceKind::HandleSeek
                | TraceKind::HandleLen
                | TraceKind::ReadFile
                | TraceKind::Exists
                | TraceKind::ReadDir
        );
        if changes && (journal || after_journal) {
            plans.push(FaultPlan::CrashBefore(entry.index));
        }
        if journal && entry.kind == TraceKind::HandleWrite && entry.len > 1 {
            for byte_cut in [1, entry.len as usize / 2, entry.len as usize - 1] {
                plans.push(FaultPlan::CrashDuringWrite {
                    op: entry.index,
                    byte_cut,
                });
            }
        }
        if changes {
            after_journal = journal;
        }
    }
    plans
}

/// Sessions until the disk crashes under the replica, or the takeover ends.
fn run_until_crash(disk: &Disk, shape: &Shape) {
    let Ok(node) = open_follower(&disk.env(), &MetaFencingEpoch::new(NEW)) else {
        return;
    };
    for _ in 0..4 {
        if shape.session(&node).is_ok() || disk.sim.has_crashed() {
            return;
        }
    }
}

/// While the disk stays full: every append and every fence is refused with
/// an error the leader retries, the history is not offered, nothing is
/// marked broken, and the disk is not hammered. With room, the replica
/// rejoins.
#[test]
fn a_disk_that_stays_full_refuses_without_a_hot_loop_and_then_heals() {
    for shape in &SHAPES {
        let context = shape.name;
        let disk = Disk::holding(&shape.fixture());
        let node = reopen(&disk, context);
        let tail = node.next_offset();
        disk.fill();
        node.adopt_fencing_epoch(NEW);
        let before = disk.sim.op_count();
        let started = Instant::now();
        let mut asked = 0_u32;
        while started.elapsed() < Duration::from_millis(300) {
            let (code, message) = node
                .apply_append(&append(NEW, shape.shared, true))
                .expect_err("no record may land that the journal does not describe");
            assert_eq!(code, ErrorCode::Storage, "{message} ({context})");
            let refused = node.fence(NEW, &starts(shape.leader));
            assert!(
                matches!(refused, Err((ErrorCode::Storage, _))),
                "a fence must be refused, retryably: {refused:?} ({context})"
            );
            assert!(node.fence_locally(NEW).is_err(), "no vote ({context})");
            assert!(node.epoch_starts().is_empty(), "{context}");
            node.adopt_fencing_epoch(NEW);
            asked += 1;
        }
        let tried = disk.sim.op_count() - before;
        assert!(asked > 20, "too few requests to judge the pace: {asked}");
        assert!(
            tried < 60,
            "{asked} requests made {tried} storage operations on a full disk ({context})"
        );
        assert_eq!(node.next_offset(), tail, "{context}");
        assert!(
            !node.epoch_history_broken(),
            "a full disk is not a broken history ({context})"
        );
        disk.give_space();
        shape.rejoin(&node, context);
        shape.assert_rejoined(&disk, &node, context);
    }
}

/// One leader's takeover and then its loss, with each single write of the
/// journal's files refused in turn: at the open, at the fence, while the
/// replica is caught up, and when it becomes the leader itself. The leader
/// has no reason to fence again once its session is open, so the replica
/// gets one chance to keep what the fence brought. Judged by the files
/// themselves, before an open can file what they lack: an answered fence has
/// left the leader's history on disk, and at the end the journal is the
/// leader's, entry for entry, with this replica's own epoch after it.
#[test]
fn each_refused_write_leaves_the_leaders_history_on_disk_through_a_role_change() {
    for shape in &SHAPES {
        let fixture = shape.fixture();
        let clean = Disk::holding(&fixture);
        take_over_then_lead(&clean, shape, shape.name);
        for change in 0..clean.changes() {
            for refusal in [Refusal::Whole, Refusal::Partial] {
                let context = format!("{}: change {change} refused, {refusal:?}", shape.name);
                let disk = Disk::holding(&fixture);
                disk.refuse_change(change, refusal);
                take_over_then_lead(&disk, shape, &context);
                assert_eq!(disk.refused(), 1, "the fault never fired ({context})");
            }
        }
    }
}

fn take_over_then_lead(disk: &Disk, shape: &Shape, context: &str) {
    let node = reopen(disk, context);
    let deadline = Instant::now() + REJOIN;
    loop {
        let went = shape.open_session(&node).and_then(|()| {
            assert_eq!(
                on_disk(&disk.sim).leader_lineage_epoch(),
                Some(NEW),
                "the fence was answered and the history it brought is not on disk ({context})"
            );
            shape.catch_up(&node)
        });
        let Err(refusal) = went else { break };
        assert!(Instant::now() < deadline, "{refusal} ({context})");
        std::thread::sleep(Duration::from_millis(20));
    }
    until_written(context, || {
        node.adopt_fencing_epoch(NEW);
        node.epoch_history_write_pending()
    });
    let leaders = canonicalize_lineage(&starts(shape.leader));
    assert_eq!(
        canonicalize_lineage(on_disk(&disk.sim).entries()),
        leaders,
        "caught up, and the history on disk is not the leader's ({context})"
    );
    drop(node);

    // The leader is lost, and this node is granted 21.
    let granted = NEW + 1;
    let broker = open_leader(&disk.env(), &MetaFencingEpoch::new(granted))
        .unwrap_or_else(|problem| panic!("the broker must open: {problem} ({context})"));
    let deadline = Instant::now() + REJOIN;
    loop {
        broker.adopt_fencing_epoch(granted);
        match produce(&broker, granted, shape.leader_tail) {
            Ok(offset) => {
                assert_eq!(offset, shape.leader_tail, "{context}");
                break;
            }
            Err((_, message)) => {
                assert!(Instant::now() < deadline, "{message} ({context})");
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
    until_written(context, || broker.retry_epoch_history_write());
    let mut expected = leaders;
    expected.push(EpochStart {
        epoch: granted,
        start_offset: shape.leader_tail,
    });
    assert_eq!(
        canonicalize_lineage(on_disk(&disk.sim).entries()),
        expected,
        "after the role change the history on disk is not the leader's and then this node's \
         ({context})"
    );
}

/// The entry of an adoption fits where the journal already has room, and the
/// new file a leader's history needs does not. Every fence is refused while
/// that lasts, the write stays pending for the gauge and its alert, and the
/// disk is not hammered.
#[test]
fn a_disk_with_room_for_an_entry_and_not_for_a_file_refuses_every_fence() {
    for shape in &SHAPES {
        let context = shape.name;
        let disk = Disk::holding(&shape.fixture());
        let node = reopen(&disk, context);
        assert!(!node.epoch_history_write_pending(), "{context}");
        node.adopt_fencing_epoch(NEW);
        disk.state().no_new_files = true;
        assert!(
            shape.open_session(&node).is_err(),
            "a fence whose history has nowhere to go was answered ({context})"
        );
        let before = disk.sim.op_count();
        let started = Instant::now();
        let mut asked = 0_u32;
        while started.elapsed() < Duration::from_millis(300) {
            assert!(
                node.epoch_history_write_pending(),
                "nothing was written and nothing is pending ({context})"
            );
            let answer = node.fence(NEW, &starts(shape.leader));
            assert!(
                matches!(answer, Err((ErrorCode::Storage, _))),
                "a fence must be refused, retryably: {answer:?} ({context})"
            );
            asked += 1;
        }
        let tried = disk.sim.op_count() - before;
        assert!(asked > 20, "too few requests to judge the pace: {asked}");
        assert!(
            tried < 60,
            "{asked} fences made {tried} storage operations on a full disk ({context})"
        );
        disk.give_space();
        shape.rejoin(&node, context);
        shape.assert_rejoined(&disk, &node, context);
    }
}

/// R8 on a replica whose journal owes a write. A node without the lease is
/// told that it is fenced, not that the disk is full, and causes no work: not
/// the retry of the owed write, and nothing it would let through. The lease
/// holder is told of the disk, as before, and does cause that retry.
#[test]
fn a_replica_that_owes_a_journal_write_does_no_work_for_a_node_without_the_lease() {
    const MEMBER: Uuid = Uuid::from_u128(0xA3);
    for shape in &SHAPES {
        let context = shape.name;
        let disk = Disk::holding(&shape.fixture());
        let meta = MetaFencingEpoch::new(NEW);
        let node = open_follower(&disk.env(), &meta).expect("the node starts");
        node.adopt_fencing_epoch(NEW);
        meta.observe_holder(NEW, LEADER);
        disk.state().no_new_files = true;
        assert!(shape.open_session(&node).is_err(), "{context}");
        assert!(node.epoch_history_write_pending(), "{context}");
        // Past the limit on retries, so the next request allowed that far
        // makes one.
        std::thread::sleep(Duration::from_millis(1_100));

        let next = node.next_offset();
        let one = append(NEW, next, true);
        let group = [one.clone(), append(NEW, next + 1, true)];
        let (refused, operations) = (disk.refused(), disk.sim.op_count());
        let answers = [
            node.apply_append_sent_by(Some(MEMBER), &one).err(),
            node.apply_append_batch_sent_by(Some(MEMBER), &group).err(),
            node.observe_hwm_sent_by(Some(MEMBER), &mark(NEW, next))
                .err(),
            node.fence_sent_by(Some(MEMBER), NEW, &starts(shape.leader))
                .err(),
        ];
        for answer in answers {
            assert!(
                matches!(&answer, Some((ErrorCode::Fenced, _))),
                "{answer:?} ({context})"
            );
        }
        assert_eq!(meta.writes_refused_not_holder(), 4, "{context}");
        assert_eq!(
            (disk.refused(), disk.sim.op_count()),
            (refused, operations),
            "a node without the lease reached the disk ({context})"
        );

        let holders = node.apply_append_sent_by(Some(LEADER), &one);
        assert!(
            matches!(holders, Err((ErrorCode::Storage, _))),
            "{holders:?} ({context})"
        );
        assert!(
            disk.refused() > refused,
            "the retry was due, so the check above could have failed ({context})"
        );
        disk.give_space();
        shape.rejoin(&node, context);
        shape.assert_rejoined(&disk, &node, context);
    }
}

/// The process restarts while the disk is still full, once from an orderly
/// stop and once with half an entry at the end of the journal. The node
/// starts, takes nothing, and rejoins when there is room; it neither exits
/// nor calls its history broken.
#[test]
fn a_restart_on_a_full_disk_starts_and_heals_once_there_is_room() {
    for shape in &SHAPES {
        for torn in [false, true] {
            let context = format!("{}, torn: {torn}", shape.name);
            let mut fixture = shape.fixture();
            if torn {
                fixture
                    .files
                    .get_mut(Path::new(JOURNAL))
                    .expect("the journal")
                    .extend_from_slice(&[0, 0, 0, 0, 0, 0, 0]);
            }
            let disk = Disk::holding(&fixture);
            disk.fill();
            for _restart in 0..3 {
                let node = reopen(&disk, &context);
                assert!(shape.session(&node).is_err(), "{context}");
                assert!(!node.epoch_history_broken(), "{context}");
                assert_eq!(node.next_offset(), shape.held, "{context}");
            }
            let node = reopen(&disk, &context);
            assert!(shape.session(&node).is_err(), "{context}");
            disk.give_space();
            shape.rejoin(&node, &context);
            shape.assert_rejoined(&disk, &node, &context);
        }
    }
}

/// The process dies after a refused write and the machine does not: what the
/// failed fsync left reads back from the page cache and is not on disk. The
/// restarted process must not build on it: after a later power loss the
/// history still names the writer of every record.
#[test]
fn a_restart_does_not_trust_what_a_failed_fsync_left_in_the_page_cache() {
    for shape in &SHAPES {
        let fixture = shape.fixture();
        for change in 0..clean_changes(shape, &fixture) {
            let context = format!("{}: change {change} refused, restart", shape.name);
            let disk = Disk::holding(&fixture);
            disk.refuse_change(change, Refusal::Whole);
            let node = reopen(&disk, &context);
            // One session, not to the end: the restart comes wherever the
            // refusal left the takeover. What it filed is judged now, since
            // a second session of the same leader can put a wrong entry
            // right, and nothing says there will be one.
            let _ = shape.session(&node);
            shape.assert_no_hole(&disk.sim, false, &format!("{context}, before it"));
            drop(node);
            let node = reopen(&disk, &context);
            shape.rejoin(&node, &context);
            drop(node);
            disk.sim.crash();
            disk.reboot();
            shape.assert_no_hole(&disk.sim, true, &context);
        }
    }
}

/// What still breaks a history, and stays broken when there is room: the
/// mark an earlier version left, and a history that cannot take the entry
/// for a reason no space cures. Each refuses as it always did.
#[test]
fn a_true_hole_is_still_refused_whatever_the_disk_does() {
    let shape = &SHAPES[0];
    let fixture = shape.fixture();

    let mut marked = fixture.clone();
    marked
        .files
        .insert(PathBuf::from(MARK), b"recording an adopted epoch".to_vec());
    let disk = Disk::holding(&marked);
    for full in [false, true, false] {
        disk.state().full = full;
        let node = reopen(&disk, "marked by an earlier version");
        assert!(node.epoch_history_broken());
        assert!(node.epoch_starts().is_empty());
        assert!(shape.session(&node).is_err());
        assert!(node.epoch_history_broken());
    }
    assert!(disk.sim.exists(Path::new(MARK)).unwrap());

    // A journal at its bound: no room on the disk helps.
    let most = vtop_protocol::MAX_REPLICA_EPOCH_STARTS as u64;
    let mut at_bound = fixture;
    let mut bytes = b"VTOPFNC1\x00\x01".to_vec();
    for epoch in 0..most {
        bytes.extend_from_slice(&(epoch + 1).to_be_bytes());
        bytes.extend_from_slice(&0_u64.to_be_bytes());
    }
    at_bound.files.insert(PathBuf::from(JOURNAL), bytes);
    let disk = Disk::holding(&at_bound);
    let node = reopen(&disk, "at the bound");
    node.adopt_fencing_epoch(most + 1);
    assert!(node.epoch_history_broken());
    assert!(node.epoch_starts().is_empty());
    assert!(disk.sim.exists(Path::new(MARK)).unwrap());
    let node = reopen(&disk, "at the bound, restarted");
    assert!(node.epoch_history_broken(), "the mark outlives the process");
}

// --- the leader -------------------------------------------------------------

/// The leader's disk: five records under 18, shut down in order.
fn leader_fixture() -> SimDiskState {
    SHAPES[1].fixture()
}

fn open_leader(env: &Env, meta: &MetaFencingEpoch) -> Result<LocalBroker, String> {
    let set = SegmentSet::open_in(env, DIR)
        .map_err(|error| error.to_string())?
        .ok_or("no range on this disk")?;
    let broker = LocalBroker::with_meta_fencing_epoch(
        set,
        ProducerEpochJournal::open_in(env, format!("{DIR}/epochs")).map_err(|e| e.to_string())?,
        range(),
        OLD,
        meta.clone(),
    )
    .map_err(|error| error.to_string())?;
    broker.set_fencing_epoch_journal(
        FencingEpochJournal::open_in(env, JOURNAL).map_err(|error| error.to_string())?,
    );
    Ok(broker)
}

fn produce(broker: &LocalBroker, epoch: u64, offset: u64) -> Result<u64, (ErrorCode, String)> {
    let (producer_id, record) = record(offset, true);
    let frame = WireFrame {
        request_id: offset,
        stream_id: 1,
        message: Message::ProduceRequest(ProduceRequest {
            range: range(),
            fencing_epoch: epoch,
            producer_id,
            producer_epoch: 1,
            first_sequence: 0,
            durability: Durability::LocalFsync,
            records: vec![record],
        }),
    };
    match broker.handle(Role::Producer, frame).message {
        Message::ProduceResponse(response) => Ok(response.outcomes[0].offset),
        Message::Error(error) => Err((error.code, error.message)),
        other => panic!("unexpected answer: {other:?}"),
    }
}

/// A grant arrives and the leader serves under it, retrying as the lease
/// agent's renewals and a producer do.
fn lead(broker: &LocalBroker, meta: &MetaFencingEpoch) -> Result<(), (ErrorCode, String)> {
    broker.adopt_fencing_epoch(NEW);
    meta.set(NEW);
    let (_, next) = broker.local_offsets();
    for offset in next..7 {
        assert_eq!(produce(broker, NEW, offset)?, offset);
    }
    Ok(())
}

fn lead_through(broker: &LocalBroker, meta: &MetaFencingEpoch, context: &str) {
    let deadline = Instant::now() + REJOIN;
    while let Err((code, message)) = lead(broker, meta) {
        assert_eq!(code, ErrorCode::Storage, "{message} ({context})");
        assert!(
            Instant::now() < deadline,
            "the disk has room again and the leader still refuses: {message} ({context})"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Every record a power loss would leave is filed under the epoch it was
/// produced under: 0..5 under 18, the rest under 20.
fn assert_leader_has_no_hole(sim: &SimStorage, context: &str) {
    let copy = SimStorage::new();
    copy.restore(&sim.snapshot());
    let broker = open_leader(&copy.env(SEED), &MetaFencingEpoch::new(NEW))
        .unwrap_or_else(|problem| panic!("the leader must reopen: {problem} ({context})"));
    assert!(!broker.epoch_history_broken(), "{context}");
    let history = broker.epoch_starts();
    let (_, tail) = broker.local_offsets();
    for offset in 0..tail {
        assert_eq!(
            owner(&history, offset),
            Some(if offset < 5 { OLD } else { NEW }),
            "a hole: {history:?} for the record at {offset} ({context})"
        );
    }
}

fn leader_changes(fixture: &SimDiskState) -> u64 {
    let disk = Disk::holding(fixture);
    let meta = MetaFencingEpoch::new(OLD);
    let broker = open_leader(&disk.env(), &meta).expect("open");
    lead(&broker, &meta).expect("a healthy leader serves");
    disk.changes()
}

/// The leader's side: a refused write at its open or at its adoption never
/// lets a record in before the epoch's start is on disk, and the leader
/// serves by itself once there is room. The epoch in memory is not behind:
/// a produce at the old one is fenced throughout.
#[test]
fn a_leader_takes_no_record_until_its_epoch_is_on_disk_and_then_serves() {
    let fixture = leader_fixture();
    for change in 0..leader_changes(&fixture) {
        for refusal in [Refusal::Whole, Refusal::Partial] {
            let context = format!("leader: change {change} refused, {refusal:?}");
            let disk = Disk::holding(&fixture);
            disk.refuse_change(change, refusal);
            let meta = MetaFencingEpoch::new(OLD);
            let broker = open_leader(&disk.env(), &meta)
                .unwrap_or_else(|problem| panic!("the node must start: {problem} ({context})"));
            lead_through(&broker, &meta, &context);
            assert_eq!(disk.refused(), 1, "{context}");
            assert!(!broker.epoch_history_broken(), "{context}");
            assert_eq!(
                canonicalize_lineage(&broker.epoch_starts()),
                starts(&[(OLD, 0), (NEW, 5)]),
                "{context}"
            );
            assert_leader_has_no_hole(&disk.sim, &context);
        }
    }

    // And a disk that stays full for a while.
    let disk = Disk::holding(&fixture);
    let meta = MetaFencingEpoch::new(OLD);
    let broker = open_leader(&disk.env(), &meta).expect("open");
    disk.fill();
    broker.adopt_fencing_epoch(NEW);
    meta.set(NEW);
    let before = disk.sim.op_count();
    let started = Instant::now();
    while started.elapsed() < Duration::from_millis(300) {
        let refused = produce(&broker, NEW, 5);
        assert!(
            matches!(refused, Err((ErrorCode::Storage, _))),
            "a producer must be told to retry: {refused:?}"
        );
        assert!(
            matches!(produce(&broker, OLD, 5), Err((ErrorCode::Fenced, _))),
            "the old epoch stays fenced"
        );
        assert!(broker.epoch_starts().is_empty());
        assert!(
            broker.leader_lineage().is_none(),
            "a leader with no history to send opens no session"
        );
    }
    assert!(disk.sim.op_count() - before < 60, "a hot loop");
    assert_eq!(broker.local_offsets().1, 5);
    // What it already served stays readable.
    let page = broker.handle(
        Role::Consumer,
        WireFrame {
            request_id: 1,
            stream_id: 1,
            message: Message::FetchRequest(FetchRequest {
                range: range(),
                fencing_epoch: NEW,
                start_offset: 0,
                max_bytes: 1 << 20,
                max_records: 64,
            }),
        },
    );
    assert!(
        matches!(&page.message, Message::FetchResponse(page) if page.records.len() == 5),
        "a fetch needs no journal write: {:?}",
        page.message
    );
    disk.give_space();
    lead_through(&broker, &meta, "leader, after a full disk");
    assert_leader_has_no_hole(&disk.sim, "leader, after a full disk");
}

/// The leader's crash sweep: the refused write, the refusal, the retry.
#[test]
fn a_leaders_crash_anywhere_in_a_refused_write_and_its_retry_leaves_no_hole() {
    let fixture = leader_fixture();
    let mut crashes = 0_u32;
    for change in 0..leader_changes(&fixture) {
        for refusal in [Refusal::Whole, Refusal::Partial] {
            let faulted = Disk::holding(&fixture);
            faulted.refuse_change(change, refusal);
            let meta = MetaFencingEpoch::new(OLD);
            let context = format!("leader: change {change} refused, {refusal:?}");
            let broker = open_leader(&faulted.env(), &meta).expect("open");
            lead_through(&broker, &meta, &context);
            for plan in crash_plans(&faulted.sim.trace()) {
                let context = format!("{context}, then {plan:?}");
                let disk = Disk::holding(&fixture);
                disk.refuse_change(change, refusal);
                disk.sim.set_fault(plan);
                let meta = MetaFencingEpoch::new(OLD);
                if let Ok(broker) = open_leader(&disk.env(), &meta) {
                    for _ in 0..4 {
                        if lead(&broker, &meta).is_ok() || disk.sim.has_crashed() {
                            break;
                        }
                    }
                }
                if !disk.sim.has_crashed() {
                    continue;
                }
                crashes += 1;
                disk.reboot();
                assert_leader_has_no_hole(&disk.sim, &context);
                disk.give_space();
                let meta = MetaFencingEpoch::new(OLD);
                let broker = open_leader(&disk.env(), &meta)
                    .unwrap_or_else(|problem| panic!("restart: {problem} ({context})"));
                lead_through(&broker, &meta, &context);
                assert_leader_has_no_hole(&disk.sim, &context);
            }
        }
    }
    assert!(crashes > 20, "the sweep hardly crashed anything: {crashes}");
}

/// A node whose journal write is pending changes role: the follower that
/// took a record and could not file it becomes the leader's broker over the
/// same directory. The lineage it took at the fence is on disk, so the
/// broker files the record as its leader did before it writes its own.
#[test]
fn a_role_change_while_a_write_is_pending_files_the_records_first() {
    let shape = &SHAPES[0];
    let fixture = shape.fixture();
    for change in 0..clean_changes(shape, &fixture) {
        let context = format!("role change after change {change} was refused");
        let disk = Disk::holding(&fixture);
        disk.refuse_change(change, Refusal::Whole);
        let node = reopen(&disk, &context);
        let _ = shape.session(&node);
        let caught_up = node.next_offset();
        drop(node);
        // The leader is gone; this node is granted 21 over what it holds.
        let meta = MetaFencingEpoch::new(NEW + 1);
        let broker = open_leader(&disk.env(), &meta)
            .unwrap_or_else(|problem| panic!("the broker must open: {problem} ({context})"));
        let deadline = Instant::now() + REJOIN;
        loop {
            broker.adopt_fencing_epoch(NEW + 1);
            match produce(&broker, NEW + 1, caught_up) {
                Ok(offset) => break assert_eq!(offset, caught_up, "{context}"),
                Err((_, message)) => {
                    assert!(Instant::now() < deadline, "{message} ({context})");
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
        }
        disk.sim.crash();
        disk.reboot();
        let copy = Disk::holding(&disk.sim.snapshot());
        let broker = open_leader(&copy.env(), &MetaFencingEpoch::new(NEW + 1)).expect("reopen");
        let history = broker.epoch_starts();
        for offset in 0..caught_up {
            assert_eq!(
                owner(&history, offset),
                owner(&starts(shape.leader), offset),
                "a hole: {history:?} for the record at {offset} ({context})"
            );
        }
        assert_eq!(owner(&history, caught_up), Some(NEW + 1), "{context}");
    }
}

/// A leader that starts on a full disk and that nobody writes to: once there
/// is room, the timer its node runs is enough to write the history, with no
/// produce. Until then it lists nothing for a repair, which would install its
/// records without a history.
#[test]
fn an_idle_leader_writes_its_history_once_there_is_room_and_serves_no_repair_before() {
    let disk = Disk::holding(&leader_fixture());
    disk.fill();
    let meta = MetaFencingEpoch::new(OLD);
    let broker = Arc::new(open_leader(&disk.env(), &meta).expect("the node starts"));
    broker.adopt_fencing_epoch(NEW);
    meta.set(NEW);
    let repairs = LeaderSegmentTransferHandler::new(Arc::clone(&broker));
    let listed = repairs.list_sealed_segments(FOLLOWER, &range(), NEW);
    match listed {
        Err((ErrorCode::Storage, message)) => {
            assert!(message.contains("Free space on this leader"), "{message}");
        }
        other => panic!("a repair from a leader that waits must be refused: {other:?}"),
    }
    assert!(broker.retry_epoch_history_write(), "the disk is still full");

    disk.give_space();
    until_written("idle leader", || broker.retry_epoch_history_write());
    assert!(!broker.epoch_history_write_pending());
    assert_eq!(
        on_disk(&disk.sim).entries(),
        starts(&[(OLD, 0), (NEW, 5)]),
        "written with no request at all"
    );
    repairs
        .list_sealed_segments(FOLLOWER, &range(), NEW)
        .expect("a leader whose history is written serves a repair");
}

/// A history that waits for the disk may lack the newest epoch. In both roles
/// a replica says that it cannot tell the highest one, until it is written.
#[test]
fn a_replica_that_owes_a_journal_write_cannot_tell_its_highest_epoch() {
    let written = KnownEpochs {
        epoch_starts: starts(&[(OLD, 0), (NEW, 5)]),
        highest_epoch: Some(NEW),
    };
    let full = || {
        let disk = Disk::holding(&leader_fixture());
        disk.fill();
        disk
    };

    let disk = full();
    let node = reopen(&disk, "follower");
    node.adopt_fencing_epoch(NEW);
    assert!(node.epoch_history_write_pending());
    assert_eq!(node.known_epochs(), KnownEpochs::default(), "follower");
    disk.give_space();
    until_written("follower", || node.known_epochs() != written);

    let disk = full();
    let broker = open_leader(&disk.env(), &MetaFencingEpoch::new(OLD)).expect("the node starts");
    broker.adopt_fencing_epoch(NEW);
    assert!(broker.epoch_history_write_pending());
    assert_eq!(broker.known_epochs(), KnownEpochs::default(), "leader");
    disk.give_space();
    until_written("leader", || broker.known_epochs() != written);
}
