//! When a follower's committed floor reaches the disk, now that a thread writes
//! it beside the syncs of the next append (#596).
//!
//! System model: the process can die, and the machine can lose its power, at any
//! instant. Two safety claims, and the first is the one every release has made:
//!
//! 1. An append that is written is answered only when the mark the follower had
//!    when that append began is on its disk, unless the disk refuses the floor.
//! 2. A floor is never above what the follower's log has on disk.
//!
//! The storage below can hold one file's sync back until a test lets it go, so
//! each order of the two writers is made and not hoped for. The sweep at the
//! end crashes the simulated disk at every operation, with the thread running.

use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;
use uuid::Uuid;
use vtop_broker::committed_floor::CommittedFloorFile;
use vtop_broker::fencing_epochs::FencingEpochJournal;
use vtop_broker::replication::{ClusterCommittedOffset, InProcessFollower};
use vtop_broker::{BrokerError, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::env::{DirEntryInfo, Env, OpenMode, Storage, StorageFile};
use vtop_log::sim::{FaultPlan, SimStorage, TraceKind};
use vtop_log::{KeyRange, RangeLineage, SegmentConfig, SegmentDescriptor, SegmentSet};
use vtop_protocol::{CommittedHwmUpdate, ProduceRecord, RangeIdentity, ReplicaAppendRequest};

const SEED: u64 = 0x5eed_0596;
const DIR: &str = "/range";
const EPOCH: u64 = 18;
const FOLLOWER: Uuid = Uuid::from_u128(0xA2);
const LEADER: Uuid = Uuid::from_u128(0xA1);
const PRODUCER: Uuid = Uuid::from_u128(0xB1);
/// Longer than any thread here needs, also on a busy machine.
const LONG: Duration = Duration::from_secs(20);
/// Long enough to see an answer that came too early.
const SHORT: Duration = Duration::from_millis(300);

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn path(name: &str) -> String {
    format!("{DIR}/{name}")
}

fn append(offset: u64) -> ReplicaAppendRequest {
    ReplicaAppendRequest {
        range: range(),
        fencing_epoch: EPOCH,
        leader_node_id: LEADER,
        expected_base_offset: offset,
        producer_id: PRODUCER,
        producer_epoch: 1,
        first_sequence: offset,
        records: vec![ProduceRecord {
            timestamp_millis: 1_000,
            key: b"k".to_vec(),
            value: format!("value-{offset}").into_bytes(),
        }],
    }
}

/// `count` records from `from` on, in a group if there are several: the two have
/// a path of their own each.
fn write(node: &InProcessFollower, from: u64, count: u64) -> Result<u64, String> {
    let requests: Vec<_> = (from..from + count).map(append).collect();
    let answer = match requests.as_slice() {
        [one] => node.apply_append(one),
        group => node.apply_append_batch(group),
    };
    answer
        .map(|answer| answer.local_committed_offset)
        .map_err(|(code, text)| format!("{code:?}: {text}"))
}

fn mark(node: &InProcessFollower, offset: u64) {
    node.observe_hwm(&CommittedHwmUpdate {
        range: range(),
        fencing_epoch: EPOCH,
        committed_high_watermark: offset,
    })
    .expect("the mark is taken");
}

fn create_range(env: &Env) {
    let descriptor = SegmentDescriptor {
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
    };
    SegmentSet::create_in(env, DIR, descriptor, SegmentConfig::default()).expect("a new range");
}

/// A follower over what `env` holds, wired as a node wires it. `None` if the
/// disk refuses, which only a crash under way may cause.
fn open(env: &Env, early: bool) -> Option<Arc<InProcessFollower>> {
    let mut log = SegmentSet::open_in(env, DIR).ok()??;
    if early {
        log.sync_marker_beside_records();
    }
    let producers = ProducerEpochJournal::open_in(env, path("epochs")).ok()?;
    let floor = CommittedFloorFile::open_in(env, path("committed-floor")).ok()?;
    let node = InProcessFollower::new(
        FOLLOWER,
        log,
        producers,
        range(),
        EPOCH,
        MetaFencingEpoch::new(EPOCH),
        ClusterCommittedOffset::new(floor.floor()),
    )
    .ok()?;
    node.set_fencing_epoch_journal(FencingEpochJournal::open_in(env, path("fencing-epochs")).ok()?);
    node.set_committed_floor(floor);
    if early {
        node.write_floor_early().expect("the thread starts");
    }
    Some(Arc::new(node))
}

fn floor_on_disk(env: &Env) -> u64 {
    CommittedFloorFile::open_in(env, path("committed-floor"))
        .expect("the floor can be read")
        .floor()
}

// ---------------------------------------------------------------------------
// A disk whose syncs a test holds back.
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Syncs {
    /// The sync of the floor waits until this is off again.
    hold_floor: bool,
    /// From now on a sync of the floor and one of the log each wait until the
    /// other has begun: only two writers at once get past.
    meet: bool,
    floor_is_there: bool,
    log_is_there: bool,
    floor_fails: bool,
    log_fails: bool,
    log_panics: bool,
    floor_begun: u64,
    floor_done: u64,
    /// Somebody waited for [`LONG`] and went on without what it waited for.
    gave_up: bool,
}

#[derive(Default)]
struct Gate {
    syncs: Mutex<Syncs>,
    changed: Condvar,
}

impl Gate {
    fn change<T>(&self, with: impl FnOnce(&mut Syncs) -> T) -> T {
        let changed = with(&mut self.syncs.lock().unwrap());
        self.changed.notify_all();
        changed
    }

    /// Wait until `this`, or say that it never came.
    fn until(&self, this: impl Fn(&Syncs) -> bool) -> bool {
        let syncs = self.syncs.lock().unwrap();
        let (mut syncs, waited) = self
            .changed
            .wait_timeout_while(syncs, LONG, |syncs| !this(syncs))
            .unwrap();
        syncs.gave_up |= waited.timed_out();
        !waited.timed_out()
    }

    fn gave_up(&self) -> bool {
        self.syncs.lock().unwrap().gave_up
    }

    fn before_the_floor_syncs(&self) -> io::Result<()> {
        self.change(|syncs| {
            syncs.floor_begun += 1;
            syncs.floor_is_there = syncs.meet;
        });
        self.until(|syncs| !syncs.meet || syncs.log_is_there);
        self.until(|syncs| !syncs.hold_floor);
        match self.change(|syncs| syncs.floor_fails) {
            true => Err(io::Error::other("the disk refuses the floor")),
            false => Ok(()),
        }
    }

    fn before_the_log_syncs(&self) -> io::Result<()> {
        self.change(|syncs| syncs.log_is_there = syncs.meet);
        self.until(|syncs| !syncs.meet || syncs.floor_is_there);
        assert!(
            !self.change(|syncs| std::mem::take(&mut syncs.log_panics)),
            "the sync of the log panics"
        );
        match self.change(|syncs| syncs.log_fails) {
            true => Err(io::Error::other("the disk refuses the log")),
            false => Ok(()),
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum What {
    Floor,
    Log,
    Other,
}

struct GatedStorage {
    disk: SimStorage,
    gate: Arc<Gate>,
}

struct GatedFile {
    file: Box<dyn StorageFile>,
    what: What,
    gate: Arc<Gate>,
}

impl Read for GatedFile {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.file.read(buffer)
    }
}

impl Write for GatedFile {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.file.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl Seek for GatedFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.file.seek(position)
    }
}

impl StorageFile for GatedFile {
    fn sync_data(&mut self) -> io::Result<()> {
        match self.what {
            What::Floor => {
                self.gate.before_the_floor_syncs()?;
                self.file.sync_data()?;
                self.gate.change(|syncs| syncs.floor_done += 1);
                Ok(())
            }
            What::Log => {
                self.gate.before_the_log_syncs()?;
                self.file.sync_data()
            }
            What::Other => self.file.sync_data(),
        }
    }

    fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }

    fn len(&self) -> io::Result<u64> {
        self.file.len()
    }
}

impl Storage for GatedStorage {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
        let what = match path.extension().and_then(|end| end.to_str()) {
            Some("active") => What::Log,
            _ if path.ends_with("committed-floor") => What::Floor,
            _ => What::Other,
        };
        Ok(Box::new(GatedFile {
            file: self.disk.open(path, mode)?,
            what,
            gate: Arc::clone(&self.gate),
        }))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.disk.read(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.disk.rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.disk.remove_file(path)
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.disk.exists(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
        self.disk.read_dir(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.disk.sync_dir(path)
    }
}

struct Bench {
    env: Env,
    gate: Arc<Gate>,
    node: Arc<InProcessFollower>,
}

impl Bench {
    /// One record, and a mark over it, which is on disk: the first one always
    /// is, before the frame that brought it is done.
    fn new() -> Self {
        let disk = SimStorage::new();
        disk.create_dir_all(Path::new(DIR));
        create_range(&disk.env(SEED));
        let gate = Arc::new(Gate::default());
        let env = Env {
            storage: Arc::new(GatedStorage {
                disk: disk.clone(),
                gate: Arc::clone(&gate),
            }),
            ..disk.env(SEED)
        };
        let node = open(&env, true).expect("the range opens");
        write(&node, 0, 1).expect("the first record");
        mark(&node, 1);
        assert_eq!(floor_on_disk(&env), 1, "the first mark is stored at once");
        Self { env, gate, node }
    }

    /// Run `this` beside the test and hand over what it returns.
    fn beside<T: Send + 'static>(
        &self,
        this: impl FnOnce(&InProcessFollower) -> T + Send + 'static,
    ) -> std::sync::mpsc::Receiver<T> {
        let (sends, answer) = channel();
        let node = Arc::clone(&self.node);
        std::thread::spawn(move || {
            let _ = sends.send(this(&node));
        });
        answer
    }

    /// A mark at `offset` whose write has begun and does not end.
    fn mark_whose_write_hangs(&self, offset: u64) {
        let begun = self.gate.change(|syncs| {
            syncs.hold_floor = true;
            syncs.floor_begun
        });
        mark(&self.node, offset);
        assert!(
            self.gate.until(|syncs| syncs.floor_begun > begun),
            "the mark {offset} arrived and nothing began to write it"
        );
    }

    fn let_the_floor_go(&self) {
        self.gate.change(|syncs| syncs.hold_floor = false);
    }
}

// ---------------------------------------------------------------------------

/// The gain: the floor's sync does not come after the log's. Each of the two
/// waits here for the other to begin, which one writer after the other never
/// gets through.
#[test]
fn the_floor_is_synced_beside_the_next_append_and_not_after_it() {
    for records in [1, 3] {
        let bench = Bench::new();
        write(&bench.node, 1, 1).expect("the second record");
        bench.gate.change(|syncs| syncs.meet = true);
        mark(&bench.node, 2);
        write(&bench.node, 2, records).expect("the append after the mark");
        assert!(
            !bench.gate.gave_up(),
            "{records} record(s): the floor and the log were synced one after the other"
        );
        assert_eq!(floor_on_disk(&bench.env), 2);
    }
}

/// The guarantee, unchanged: the log has the record and the answer still waits
/// for the mark that was there before it.
#[test]
fn an_append_is_answered_only_when_the_mark_before_it_is_on_disk() {
    for records in [1, 3] {
        let bench = Bench::new();
        write(&bench.node, 1, 1).expect("the second record");
        bench.mark_whose_write_hangs(2);
        let answer = bench.beside(move |node| write(node, 2, records));
        // The state is free again once the log has the records.
        let end = 2 + records;
        assert!(
            (0..400).any(|_| {
                std::thread::sleep(Duration::from_millis(25));
                bench.node.try_local_offsets() == Some((end, end))
            }),
            "the log never took the append"
        );
        assert_eq!(
            answer.recv_timeout(SHORT),
            Err(RecvTimeoutError::Timeout),
            "{records} record(s) were acknowledged, the follower had the mark 2 before they came, \
             and that mark is not synced yet"
        );
        bench.let_the_floor_go();
        assert_eq!(answer.recv_timeout(LONG), Ok(Ok(end)));
        assert_eq!(floor_on_disk(&bench.env), 2);
        assert!(!bench.gate.gave_up());
    }
}

/// A mark is taken without any I/O, whatever the disk does, and however many
/// come while one is written, they cost one more write. The newest wins.
#[test]
fn marks_that_arrive_during_a_write_do_not_wait_and_share_the_next() {
    let bench = Bench::new();
    write(&bench.node, 1, 9).expect("records to mark");
    let before = bench.gate.change(|syncs| syncs.floor_done);
    bench.mark_whose_write_hangs(2);
    let taken = bench.beside(|node| (3..=10).for_each(|offset| mark(node, offset)));
    assert_eq!(
        taken.recv_timeout(Duration::from_secs(5)),
        Ok(()),
        "a mark waited for the disk, and with it the append frames behind it"
    );
    bench.let_the_floor_go();
    assert!(bench.gate.until(|syncs| syncs.floor_done >= before + 2));
    assert_eq!(
        floor_on_disk(&bench.env),
        10,
        "the last mark of a range that went quiet is stored without another append"
    );
    std::thread::sleep(SHORT);
    let after = bench.gate.change(|syncs| syncs.floor_done);
    assert_eq!(after, before + 2, "one write for 2, and one for 3 to 10");
}

/// The next role opens the file when this one has stopped. Nothing of this one
/// may write it from then on, also if the last commit failed.
#[test]
fn a_follower_that_stopped_writes_its_floor_no_more() {
    for commit_fails in [false, true] {
        let bench = Bench::new();
        write(&bench.node, 1, 3).expect("records to mark");
        bench.mark_whose_write_hangs(2);
        bench.gate.change(|syncs| syncs.log_fails = commit_fails);
        let stopped = bench.beside(|node| node.quiesce().is_err());
        assert_eq!(
            stopped.recv_timeout(SHORT),
            Err(RecvTimeoutError::Timeout),
            "it said that it had stopped while its floor was being written (the commit failed: \
             {commit_fails})"
        );
        bench.let_the_floor_go();
        assert_eq!(stopped.recv_timeout(LONG), Ok(commit_fails));
        assert_eq!(floor_on_disk(&bench.env), 2);

        let done = bench.gate.change(|syncs| syncs.floor_begun);
        mark(&bench.node, 4);
        std::thread::sleep(SHORT);
        assert_eq!(bench.gate.change(|syncs| syncs.floor_begun), done);
    }
}

/// The same, if the last commit panics: a node goes on after that too, with
/// another role on the same directory.
#[test]
fn a_follower_whose_last_commit_panics_writes_its_floor_no_more() {
    let bench = Bench::new();
    write(&bench.node, 1, 3).expect("records to mark");
    bench.mark_whose_write_hangs(2);
    bench.gate.change(|syncs| syncs.log_panics = true);
    let stopped = bench.beside(|node| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| node.quiesce())).is_err()
    });
    let early = stopped.recv_timeout(SHORT);
    bench.let_the_floor_go();
    assert_eq!(
        early,
        Err(RecvTimeoutError::Timeout),
        "it ended while its floor was being written"
    );
    assert_eq!(stopped.recv_timeout(LONG), Ok(true), "the commit panics");
    assert_eq!(floor_on_disk(&bench.env), 2);

    let begun = bench.gate.change(|syncs| syncs.floor_begun);
    mark(&bench.node, 4);
    std::thread::sleep(SHORT);
    assert_eq!(bench.gate.change(|syncs| syncs.floor_begun), begun);
}

/// `quiesce` says that nothing writes the file once it has returned.
#[test]
fn a_first_mark_after_the_stop_writes_no_floor() {
    let disk = SimStorage::new();
    disk.create_dir_all(Path::new(DIR));
    create_range(&disk.env(SEED));
    let env = disk.env(SEED);
    let node = open(&env, true).expect("the range opens");
    write(&node, 0, 1).expect("a record");
    node.quiesce().expect("it stops");
    mark(&node, 1);
    assert_eq!(floor_on_disk(&env), 0, "a stopped follower wrote its floor");
}

/// As before: a floor that cannot be written is given up until the next open,
/// and neither the appends nor the guard in memory depend on it.
#[test]
fn a_floor_the_disk_refuses_holds_up_no_append_and_the_guard_goes_on() {
    let bench = Bench::new();
    write(&bench.node, 1, 3).expect("records to mark");
    let begun = bench.gate.change(|syncs| {
        syncs.floor_fails = true;
        syncs.floor_begun
    });
    mark(&bench.node, 2);
    assert!(bench.gate.until(|syncs| syncs.floor_begun > begun));
    assert_eq!(write(&bench.node, 4, 1), Ok(5));
    bench.gate.change(|syncs| syncs.floor_fails = false);
    mark(&bench.node, 5);
    assert_eq!(write(&bench.node, 5, 1), Ok(6));
    assert_eq!(
        bench.gate.change(|syncs| syncs.floor_begun),
        begun + 1,
        "one try, and then none before the next open"
    );
    assert!(matches!(
        bench.node.truncate_to(4),
        Err(BrokerError::TruncationBelowAcknowledged {
            requested: 4,
            high_watermark: 5
        })
    ));
}

// ---------------------------------------------------------------------------
// Power loss at every operation.
// ---------------------------------------------------------------------------

/// What the outside world was told before the crash.
#[derive(Default)]
struct Told {
    /// Where the last acknowledged append ends.
    acknowledged: u64,
    /// The mark the follower had when that append began.
    mark_before_it: u64,
    /// The last mark it took.
    marked: u64,
}

/// Six appends, of one record and of two in turn, each after a mark over what
/// was acknowledged before it, as a leader sends them. Then a stop in order,
/// which also ends the thread: it must not write to the disk after the reboot.
///
/// The code runs on after the simulated power loss, and a floor that cannot be
/// written does not fail an append. Such an answer never left the machine, so
/// only one given before the crash counts.
fn workload(disk: &SimStorage, early: bool) -> Told {
    let mut told = Told::default();
    let Some(node) = open(&disk.env(SEED), early) else {
        return told;
    };
    for round in 0..6 {
        let mark_before_it = told.marked;
        let Ok(end) = write(&node, told.acknowledged, 1 + round % 2) else {
            break;
        };
        if disk.has_crashed() {
            break;
        }
        told.acknowledged = end;
        told.mark_before_it = mark_before_it;
        mark(&node, end);
        told.marked = node.cluster_committed().get();
    }
    let _ = node.quiesce();
    told
}

/// The disk after the crash `plan` describes, judged. Returns whether the crash
/// came.
fn crash_and_judge(plan: FaultPlan, early: bool) -> bool {
    let context = format!("{plan:?} early={early} seed={SEED:#x}");
    let disk = SimStorage::new();
    disk.create_dir_all(Path::new(DIR));
    create_range(&disk.env(SEED));
    let start = disk.snapshot();
    disk.restore(&start);
    let env = disk.env(SEED);
    disk.set_fault(plan);
    let told = workload(&disk, early);
    let crashed = disk.has_crashed();
    disk.set_fault(FaultPlan::None);
    disk.reboot();

    let floor = floor_on_disk(&env);
    let node = open(&env, false).unwrap_or_else(|| panic!("the range opens again ({context})"));
    let end = node.next_offset();
    assert!(
        end >= told.acknowledged,
        "records up to {} were acknowledged, and the log ends at {end} ({context})",
        told.acknowledged
    );
    assert!(
        floor <= end,
        "the floor {floor} is above the log, which ends at {end}: the node would not start \
         ({context})"
    );
    assert!(
        floor >= told.mark_before_it,
        "the append up to {} was acknowledged, the follower had the mark {} when it began, and \
         the floor is {floor} ({context})",
        told.acknowledged,
        told.mark_before_it
    );
    assert!(
        floor <= told.marked.max(told.acknowledged),
        "nobody ever sent the mark {floor} ({context})"
    );
    if floor > 0 {
        assert!(
            matches!(
                node.truncate_to(floor - 1),
                Err(BrokerError::TruncationBelowAcknowledged { .. })
            ),
            "the guard does not hold at the floor {floor} ({context})"
        );
    }
    crashed
}

/// The order of the two writers' operations differs from run to run, so the
/// same sweep covers other orders each time it is run. Their number differs a
/// little too, so a sweep ends when several crashes in a row came too late, and
/// not where the first run did.
#[test]
fn a_power_loss_at_any_operation_leaves_the_floor_an_acknowledgement_promised() {
    let clean = SimStorage::new();
    clean.create_dir_all(Path::new(DIR));
    create_range(&clean.env(SEED));
    let start = clean.snapshot();
    clean.restore(&start);
    let told = workload(&clean, true);
    assert_eq!((told.acknowledged, told.marked), (9, 9));
    assert_eq!(floor_on_disk(&clean.env(SEED)), 9);
    let total = clean.op_count();
    let longest = clean
        .trace()
        .iter()
        .filter(|entry| entry.kind == TraceKind::HandleWrite)
        .map(|entry| entry.len as usize)
        .max()
        .expect("it writes");

    for early in [true, false] {
        let (mut op, mut crashes, mut too_late) = (0, 0, 0);
        while too_late < 10 {
            if crash_and_judge(FaultPlan::CrashBefore(op), early) {
                crashes += 1;
                too_late = 0;
            } else {
                too_late += 1;
            }
            // Nothing of the write, a part of a floor's frame, and all of it
            // with everything else that was written and not yet synced.
            for byte_cut in [0, 30, longest] {
                crash_and_judge(FaultPlan::CrashDuringWrite { op, byte_cut }, early);
            }
            op += 1;
        }
        // One thread makes the same operations every time.
        assert!(
            early || crashes + too_late == op,
            "only {crashes} of the first {} operations were reached",
            op - too_late
        );
        assert!(
            crashes + 20 >= total,
            "early={early}: only {crashes} of {total} operations were reached"
        );
    }
}
