//! A temporarily full disk must not stop a replica from taking new producer
//! epochs until it is restarted (#727).
//!
//! The producer epoch journal used to switch itself off at the first write the
//! disk refused: every produce and every replicated append was then refused,
//! however soon there was room, until the node reopened the file. These tests
//! refuse that write, give the space back, and require the same open replica,
//! leader and follower, to go on with nothing acknowledged lost and no stale
//! producer let in. They also crash it, and refuse it, at every storage
//! operation of the retry.

use std::path::Path;
use std::time::{Duration, Instant};
use uuid::Uuid;
use vtop_broker::replication::{ClusterCommittedOffset, InProcessFollower};
use vtop_broker::{BrokerError, LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimDiskState, SimStorage, TraceEntry, TraceKind};
use vtop_log::{ActiveSegment, KeyRange, RangeLineage, SegmentConfig, SegmentDescriptor};
use vtop_protocol::{
    Durability, ErrorCode, Message, ProduceRecord, ProduceRequest, RangeIdentity,
    ReplicaAppendRequest, Role, WireFrame,
};

const SEED: u64 = 0x5eed_0727;
const JOURNAL: &str = "/journal/epochs";
const EPOCH: u64 = 18;
const PRODUCER: Uuid = Uuid::from_u128(0xB1);
const OTHER: Uuid = Uuid::from_u128(0xB2);
const NEW: Uuid = Uuid::from_u128(0xB3);
/// Retries are limited to about one a second, so this is several of them.
const HEAL: Duration = Duration::from_secs(5);
/// What one epoch takes in the file.
const ENTRY: u64 = 56;
const REWRITE: &str = "/journal/epochs.rewrite";

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

/// The log has a disk of its own, so only the journal's writes are refused.
fn segment_at(dir: &Path) -> ActiveSegment {
    let range = range();
    ActiveSegment::create(
        dir.join("range.active"),
        SegmentDescriptor {
            segment_id: Uuid::from_u128(0xE1),
            topic: range.topic.clone(),
            topic_epoch: range.topic_epoch,
            lineage: RangeLineage {
                range_id: range.range_id,
                generation: range.range_generation,
                key_range: KeyRange::full(),
                parents: Vec::new(),
            },
            base_offset: 0,
        },
        SegmentConfig::default(),
    )
    .unwrap()
}

fn journal_disk() -> (SimStorage, Env) {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new("/journal"));
    let env = sim.env(SEED);
    (sim, env)
}

fn journal(env: &Env) -> ProducerEpochJournal {
    ProducerEpochJournal::open_in(env, JOURNAL)
        .unwrap_or_else(|error| panic!("the journal must open: {error}"))
}

/// The journal asks for its length and then writes: refuse the write and
/// everything after it.
fn fill(sim: &SimStorage) {
    sim.set_fault(FaultPlan::FailOpsFrom {
        op: sim.op_count() + 1,
        kind: std::io::ErrorKind::StorageFull,
    });
}

fn give_space(sim: &SimStorage) {
    sim.set_fault(FaultPlan::None);
}

fn records(sequence: u64) -> Vec<ProduceRecord> {
    vec![ProduceRecord {
        timestamp_millis: 1_000,
        key: Vec::new(),
        value: sequence.to_be_bytes().to_vec(),
    }]
}

/// A replica in either role.
trait Takes {
    /// Take one record of `producer`'s `epoch`.
    fn take(&self, producer: Uuid, epoch: u64, sequence: u64) -> Result<(), ErrorCode>;
    /// Where its log ends.
    fn tail(&self) -> u64;
}

impl Takes for LocalBroker {
    fn take(&self, producer: Uuid, epoch: u64, sequence: u64) -> Result<(), ErrorCode> {
        let frame = WireFrame {
            request_id: 1,
            stream_id: 1,
            message: Message::ProduceRequest(ProduceRequest {
                range: range(),
                fencing_epoch: EPOCH,
                producer_id: producer,
                producer_epoch: epoch,
                first_sequence: sequence,
                durability: Durability::LocalFsync,
                records: records(sequence),
            }),
        };
        match self.handle(Role::Producer, frame).message {
            Message::ProduceResponse(_) => Ok(()),
            Message::Error(problem) => Err(problem.code),
            other => panic!("unexpected answer: {other:?}"),
        }
    }

    fn tail(&self) -> u64 {
        self.local_offsets().1
    }
}

impl Takes for InProcessFollower {
    fn take(&self, producer: Uuid, epoch: u64, sequence: u64) -> Result<(), ErrorCode> {
        self.apply_append(&ReplicaAppendRequest {
            range: range(),
            fencing_epoch: EPOCH,
            leader_node_id: Uuid::from_u128(0xA1),
            expected_base_offset: self.next_offset(),
            producer_id: producer,
            producer_epoch: epoch,
            first_sequence: sequence,
            records: records(sequence),
        })
        .map(drop)
        .map_err(|(code, _)| code)
    }

    fn tail(&self) -> u64 {
        self.next_offset()
    }
}

/// The disk refuses the entry of a producer's new epoch, then has room.
fn a_full_disk_then_room(replica: &dyn Takes, sim: &SimStorage, env: &Env, role: &str) {
    replica.take(PRODUCER, 1, 0).unwrap();
    replica.take(OTHER, 7, 0).unwrap();

    fill(sim);
    assert_eq!(
        replica.take(PRODUCER, 2, 0),
        Err(ErrorCode::Storage),
        "{role}: an epoch that is not on disk was admitted"
    );
    assert_eq!(replica.tail(), 2, "{role}: a refused record landed");
    // An epoch the journal holds needs no write.
    assert_eq!(
        replica.take(OTHER, 7, 1),
        Ok(()),
        "{role}: a producer whose epoch is on disk was refused"
    );

    give_space(sim);
    let started = Instant::now();
    while let Err(code) = replica.take(PRODUCER, 2, 0) {
        assert_eq!(code, ErrorCode::Storage, "{role}");
        assert!(
            started.elapsed() < HEAL,
            "{role}: still refusing new producer epochs {HEAL:?} after the disk had room"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(replica.tail(), 4, "{role}");
    replica.take(NEW, 3, 0).unwrap();

    // Everything admitted is on disk, and an older session is fenced.
    sim.crash();
    sim.reboot();
    let mut reopened = journal(env);
    assert_eq!(reopened.dropped_torn_bytes(), 0, "{role}");
    assert_eq!(reopened.current(PRODUCER), Some(2), "{role}");
    assert_eq!(reopened.current(OTHER), Some(7), "{role}");
    assert_eq!(reopened.current(NEW), Some(3), "{role}");
    assert!(reopened.accept(PRODUCER, 1).is_err(), "{role}");
}

#[test]
fn a_leader_takes_new_producer_epochs_again_once_the_disk_has_room() {
    let dir = tempfile::tempdir().unwrap();
    let (sim, env) = journal_disk();
    let leader = LocalBroker::new(segment_at(dir.path()), journal(&env), range(), EPOCH).unwrap();
    a_full_disk_then_room(&leader, &sim, &env, "leader");
}

#[test]
fn a_follower_takes_new_producer_epochs_again_once_the_disk_has_room() {
    let dir = tempfile::tempdir().unwrap();
    let (sim, env) = journal_disk();
    let follower = InProcessFollower::new(
        Uuid::from_u128(0xA2),
        segment_at(dir.path()),
        journal(&env),
        range(),
        EPOCH,
        MetaFencingEpoch::new(EPOCH),
        ClusterCommittedOffset::new(0),
    )
    .unwrap();
    a_full_disk_then_room(&follower, &sim, &env, "follower");
}

/// A journal that holds two producers, and a refused write of a third.
fn disk_with_history() -> SimDiskState {
    let (sim, env) = journal_disk();
    let mut journal = journal(&env);
    journal.accept(PRODUCER, 8).unwrap();
    journal.accept(OTHER, 3).unwrap();
    journal.accept(PRODUCER, 9).unwrap();
    sim.snapshot()
}

/// What the disk does with a refused entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Refused {
    /// It is cut out again, so the retry appends in its place.
    CutOut,
    /// The cut fails too, so the retry writes the journal anew.
    NotCutOut,
}

/// Restore `disk`, open it, and refuse the write of `NEW`'s first epoch.
fn refused_on(disk: &SimDiskState, refused: Refused) -> (SimStorage, Env, ProducerEpochJournal) {
    let sim = SimStorage::new();
    sim.restore(disk);
    let env = sim.env(SEED);
    let mut open = journal(&env);
    let kind = std::io::ErrorKind::StorageFull;
    // An accept asks for the length, then writes.
    let op = sim.op_count() + 1;
    sim.set_fault(match refused {
        Refused::CutOut => FaultPlan::FailOp { op, kind },
        Refused::NotCutOut => FaultPlan::FailOpsFrom { op, kind },
    });
    assert!(open.accept(NEW, 4).is_err());
    assert_eq!(sim.trace()[op as usize].kind, TraceKind::HandleWrite);
    give_space(&sim);
    (sim, env, open)
}

/// Every operation of a retry nothing disturbs.
fn retry_of(disk: &SimDiskState, refused: Refused) -> Vec<TraceEntry> {
    let (sim, _env, mut open) = refused_on(disk, refused);
    let first = sim.op_count() as usize;
    open.accept(NEW, 4)
        .expect("the first retry is made at once, and there is room");
    let retry = sim.trace().split_off(first);
    let anew = retry.iter().any(|entry| entry.path == Path::new(REWRITE));
    assert_eq!(anew, refused == Refused::NotCutOut, "{refused:?}");
    retry
}

/// Ask for `epoch` until the journal takes it.
fn accept_soon(open: &mut ProducerEpochJournal, producer: Uuid, epoch: u64, context: &str) {
    let started = Instant::now();
    while let Err(error) = open.accept(producer, epoch) {
        assert!(started.elapsed() < HEAL, "{context}: {error}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// The retry is cut at every storage operation, and every write in it at its
/// first byte, its middle and its end. Whatever is left opens, holds every
/// epoch that was acknowledged, and takes the interrupted one.
#[test]
fn a_crash_anywhere_in_the_retry_loses_no_acknowledged_epoch() {
    let disk = disk_with_history();
    let mut plans = Vec::new();
    for refused in [Refused::CutOut, Refused::NotCutOut] {
        for entry in retry_of(&disk, refused) {
            plans.push((refused, FaultPlan::CrashBefore(entry.index)));
            if entry.kind == TraceKind::HandleWrite {
                for byte_cut in [1, entry.len as usize / 2, entry.len as usize] {
                    let op = entry.index;
                    plans.push((refused, FaultPlan::CrashDuringWrite { op, byte_cut }));
                }
            }
        }
    }
    for (refused, plan) in plans {
        let (sim, env, mut open) = refused_on(&disk, refused);
        sim.set_fault(plan);
        let admitted = open.accept(NEW, 4).is_ok();
        assert!(sim.has_crashed(), "{plan:?} did not fire");
        drop(open);
        sim.reboot();
        sim.set_fault(FaultPlan::None);

        let mut reopened = journal(&env);
        assert_eq!(reopened.current(PRODUCER), Some(9), "{plan:?}");
        assert_eq!(reopened.current(OTHER), Some(3), "{plan:?}");
        let held = reopened.current(NEW);
        assert!(matches!(held, None | Some(4)), "{plan:?}: {held:?}");
        assert!(!admitted || held == Some(4), "{plan:?}: admitted, not held");
        reopened.accept(NEW, 4).unwrap();
        reopened.accept(PRODUCER, 10).unwrap();
        drop(reopened);
        sim.crash();
        sim.reboot();
        let again = journal(&env);
        assert_eq!(again.dropped_torn_bytes(), 0, "{plan:?}");
        assert_eq!(again.current(NEW), Some(4), "{plan:?}");
        assert_eq!(again.current(PRODUCER), Some(10), "{plan:?}");
    }
}

/// The retry is refused, not cut short, at each of its operations: that one
/// alone, or all from there on. The epoch is then admitted or it is not.
/// Either way the same open journal goes on, no producer loses the epoch it
/// holds and no older one is let in, and an epoch admitted after a restart is
/// on the disk, not only in the page cache or behind a rename that no fsync of
/// the directory confirmed.
#[test]
fn a_refusal_anywhere_in_the_retry_admits_nothing_that_is_not_on_disk() {
    let disk = disk_with_history();
    let mut cases = Vec::new();
    for refused in [Refused::CutOut, Refused::NotCutOut] {
        for entry in retry_of(&disk, refused) {
            let (op, kind) = (entry.index, std::io::ErrorKind::StorageFull);
            for plan in [
                FaultPlan::FailOp { op, kind },
                FaultPlan::FailOpsFrom { op, kind },
            ] {
                for restart_at_once in [false, true] {
                    cases.push((refused, plan, restart_at_once));
                }
            }
        }
    }
    let refused_once = |(refused, plan, restart_at_once): (Refused, FaultPlan, bool)| {
        let context = format!("{refused:?}, {plan:?}, restart at once: {restart_at_once}");
        let (sim, env, mut open) = refused_on(&disk, refused);
        sim.set_fault(plan);
        let admitted = open.accept(NEW, 4).is_ok();
        give_space(&sim);
        assert_eq!(open.current(NEW), admitted.then_some(4), "{context}");
        if matches!(plan, FaultPlan::FailOp { .. }) {
            let left = env.storage.exists(Path::new(REWRITE)).unwrap();
            assert!(!left, "{context}: the refused file keeps its space");
        }
        let mut others = 3;
        if !restart_at_once {
            // Another producer's epoch comes next.
            accept_soon(&mut open, OTHER, 5, &context);
            others = 5;
            open.accept(PRODUCER, 9).unwrap();
            assert!(open.accept(PRODUCER, 8).is_err(), "{context}");
        }
        drop(open);

        // The process restarts, and the machine loses power later.
        let mut reopened = journal(&env);
        assert_eq!(reopened.current(PRODUCER), Some(9), "{context}");
        assert_eq!(reopened.current(OTHER), Some(others), "{context}");
        reopened.accept(NEW, 4).unwrap();
        drop(reopened);
        sim.crash();
        sim.reboot();
        let mut after = journal(&env);
        assert_eq!(after.dropped_torn_bytes(), 0, "{context}");
        assert_eq!(after.current(PRODUCER), Some(9), "{context}");
        assert_eq!(after.current(OTHER), Some(others), "{context}");
        assert_eq!(after.current(NEW), Some(4), "{context}: admitted, and lost");
        assert!(after.accept(NEW, 3).is_err(), "{context}");
    };
    // Each waits out the pause between two retries, so they run together.
    std::thread::scope(|scope| {
        for case in cases {
            let refused_once = &refused_once;
            scope.spawn(move || refused_once(case));
        }
    });
}

/// A disk that got a little room back needs it for the log. The retry of an
/// entry that was cut out takes the space of that entry, however long the
/// journal is.
#[test]
fn a_retry_after_a_cut_takes_the_space_of_one_entry() {
    let (sim, env) = journal_disk();
    let mut long = journal(&env);
    for producer in 0..200_u128 {
        long.accept(Uuid::from_u128(0xA000 + producer), 1).unwrap();
    }
    let written: u64 = retry_of(&sim.snapshot(), Refused::CutOut)
        .iter()
        .filter(|entry| entry.kind == TraceKind::HandleWrite)
        .map(|entry| entry.len)
        .sum();
    assert_eq!(written, ENTRY);
}

/// An open journal that holds `PRODUCER`'s epoch 9 and was refused the fsync
/// of `NEW`'s epoch 4, that one alone or everything `from_there_on`.
fn fsync_refused(from_there_on: bool) -> (SimStorage, Env) {
    let (sim, env) = journal_disk();
    let mut open = journal(&env);
    open.accept(PRODUCER, 9).unwrap();
    // An accept asks for the length, writes, and fsyncs.
    let op = sim.op_count() + 2;
    let kind = std::io::ErrorKind::Other;
    sim.set_fault(if from_there_on {
        FaultPlan::FailOpsFrom { op, kind }
    } else {
        FaultPlan::FailOp { op, kind }
    });
    assert!(open.accept(NEW, 4).is_err(), "the fsync failed");
    assert_eq!(
        sim.trace()[op as usize].kind,
        TraceKind::HandleSyncData,
        "the plan failed something else"
    );
    drop(open);
    give_space(&sim);
    (sim, env)
}

/// After a failed fsync the entry reads back although the disk may not have
/// it, and a later fsync can report success without writing it. A restart
/// must not take such an entry for one that was admitted.
#[test]
fn a_restart_does_not_trust_an_entry_whose_fsync_failed() {
    let (_sim, env) = fsync_refused(false);
    let reopened = journal(&env);
    assert_eq!(reopened.current(PRODUCER), Some(9));
    assert_eq!(
        reopened.current(NEW),
        None,
        "an entry whose fsync failed was read back as admitted"
    );
}

/// The same when the entry could not be cut out either: it reads back, and is
/// admitted only once the disk has it.
#[test]
fn a_restart_writes_an_entry_it_found_before_it_admits_the_epoch() {
    let (sim, env) = fsync_refused(true);
    let mut reopened = journal(&env);
    reopened.accept(NEW, 4).unwrap();
    drop(reopened);
    sim.crash();
    sim.reboot();
    let mut after = journal(&env);
    assert_eq!(after.current(PRODUCER), Some(9));
    assert_eq!(after.current(NEW), Some(4), "admitted, and lost");
    assert!(after.accept(NEW, 3).is_err());
}

/// A node that starts on a full disk starts. The one epoch whose write may
/// have failed before, the journal's last, waits for the disk, like a new one;
/// every other goes on, and an older one is fenced.
#[test]
fn a_start_on_a_full_disk_doubts_only_the_last_entry() {
    let disk = disk_with_history();
    let clean = SimStorage::new();
    clean.restore(&disk);
    drop(journal(&clean.env(SEED)));
    let writes_anew = clean
        .trace()
        .into_iter()
        .find(|entry| entry.path == Path::new(REWRITE))
        .expect("a start writes the journal anew")
        .index;

    let sim = SimStorage::new();
    sim.restore(&disk);
    let env = sim.env(SEED);
    sim.set_fault(FaultPlan::FailOpsFrom {
        op: writes_anew,
        kind: std::io::ErrorKind::StorageFull,
    });
    let mut open = journal(&env);
    open.accept(OTHER, 3).unwrap();
    assert!(matches!(
        open.accept(PRODUCER, 9),
        Err(BrokerError::Io { .. })
    ));
    assert!(matches!(
        open.accept(PRODUCER, 8),
        Err(BrokerError::ProducerFenced { .. })
    ));
    assert!(open.accept(NEW, 4).is_err());

    give_space(&sim);
    accept_soon(&mut open, PRODUCER, 9, "there is room again");
    open.accept(NEW, 4).unwrap();
    drop(open);
    sim.crash();
    sim.reboot();
    let after = journal(&env);
    assert_eq!(after.current(PRODUCER), Some(9));
    assert_eq!(after.current(OTHER), Some(3));
    assert_eq!(after.current(NEW), Some(4));
}

/// The first operation of the next start that writes the journal anew.
fn start_writes_at(sim: &SimStorage, env: &Env) -> u64 {
    let from = sim.op_count();
    drop(journal(env));
    sim.trace()
        .into_iter()
        .find(|entry| entry.index >= from && entry.path == Path::new(REWRITE))
        .expect("a start writes the journal anew")
        .index
}

/// The epoch of an entry whose fsync failed stays in doubt until the disk has
/// it, over a start on a full disk, any one refusal of the write that would
/// confirm it, and another start on a full disk. Whoever asks for the write,
/// it must not end up between entries the next start takes for good.
#[test]
fn an_epoch_in_doubt_stays_in_doubt_until_the_disk_has_it() {
    let kind = std::io::ErrorKind::StorageFull;
    let fsync_failed = || {
        let (sim, env) = journal_disk();
        let mut open = journal(&env);
        open.accept(OTHER, 3).unwrap();
        open.accept(PRODUCER, 8).unwrap();
        // An accept asks for the length, writes, and fsyncs.
        let op = sim.op_count() + 2;
        sim.set_fault(FaultPlan::FailOpsFrom { op, kind });
        assert!(open.accept(PRODUCER, 9).is_err());
        drop(open);
        give_space(&sim);
        (sim, env)
    };
    let (twin, twin_env) = fsync_failed();
    let first_start = start_writes_at(&twin, &twin_env);
    let in_doubt = || {
        let (sim, env) = fsync_failed();
        let op = first_start;
        sim.set_fault(FaultPlan::FailOpsFrom { op, kind });
        let open = journal(&env);
        give_space(&sim);
        (sim, env, open)
    };
    for (asks, epoch) in [(PRODUCER, 9), (NEW, 4)] {
        let (clean, _env, mut open) = in_doubt();
        let from = clean.op_count();
        open.accept(asks, epoch).unwrap();
        for op in from..clean.op_count() {
            for plan in [
                FaultPlan::FailOp { op, kind },
                FaultPlan::FailOpsFrom { op, kind },
            ] {
                let context = format!("{asks} asks, {plan:?}");
                let refused = || {
                    let (sim, env, mut open) = in_doubt();
                    sim.set_fault(plan);
                    let taken = open.accept(asks, epoch).is_ok();
                    drop(open);
                    give_space(&sim);
                    (sim, env, taken)
                };
                let (twin, twin_env, _) = refused();
                let second_start = start_writes_at(&twin, &twin_env);

                let (sim, env, taken) = refused();
                let op = second_start;
                sim.set_fault(FaultPlan::FailOpsFrom { op, kind });
                let mut open = journal(&env);
                let held = open.accept(PRODUCER, 9).is_ok();
                let new_held = open.accept(NEW, 4).is_ok() || (taken && asks == NEW);
                drop(open);
                give_space(&sim);
                sim.crash();
                sim.reboot();
                let after = journal(&env);
                assert_eq!(after.current(OTHER), Some(3), "{context}");
                let producer = after.current(PRODUCER);
                assert!(matches!(producer, Some(8 | 9)), "{context}");
                if held || taken {
                    assert_eq!(producer, Some(9), "{context}: admitted, and lost");
                }
                if new_held {
                    assert_eq!(after.current(NEW), Some(4), "{context}: admitted, and lost");
                }
            }
        }
    }
}

/// A disk that stays full is asked about once a second, however many
/// producers come, and the journal heals when there is room at last.
#[test]
fn a_disk_that_stays_full_is_not_hammered() {
    let (sim, env) = journal_disk();
    let mut open = journal(&env);
    open.accept(PRODUCER, 9).unwrap();
    fill(&sim);
    assert!(open.accept(NEW, 4).is_err());
    let before = sim.op_count();
    let started = Instant::now();
    for attempt in 0..1_000_u128 {
        assert!(open.accept(Uuid::from_u128(0xF000 + attempt), 1).is_err());
        assert!(open.accept(PRODUCER, 9).is_ok());
    }
    let tries = 2 + started.elapsed().as_secs();
    let made = sim.op_count() - before;
    assert!(
        made <= tries * 12,
        "{made} storage operations in {:?}",
        started.elapsed()
    );

    give_space(&sim);
    let started = Instant::now();
    while open.accept(NEW, 4).is_err() {
        assert!(started.elapsed() < HEAL, "still refusing after {HEAL:?}");
        std::thread::sleep(Duration::from_millis(100));
    }
    sim.crash();
    sim.reboot();
    assert_eq!(journal(&env).current(NEW), Some(4));
}
