//! A commit syncs its records and its marker at the same time (#596).
//!
//! System model: the machine can lose its power at any instant, and the file
//! system writes back what nobody synced in any order, in part, or not at all.
//! Safety: an acknowledged record is there after every start, and no marker
//! names a record the disk does not have.

mod sync_gate;

use std::collections::HashSet;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::sync::mpsc::{channel, RecvTimeoutError};
use std::sync::Arc;
use sync_gate::{gated, what_to_keep, Gate, Next, Order, LONG, SHORT};
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimDiskState, SimStorage};
use vtop_log::{
    Durability, LogError, LogRecord, RangeLineage, SegmentConfig, SegmentConfigV2,
    SegmentDescriptor, SegmentDescriptorV2, SegmentSet,
};

const SEED: u64 = 0x5eed_0597;
const DIR: &str = "/range";

/// Each record has a producer of its own, so that a cut leaves no sequence
/// behind that the next record would have to follow.
fn records(values: &[u64]) -> Vec<LogRecord> {
    let record = |value: &u64| LogRecord {
        producer_id: Uuid::from_u128(u128::from(*value) + 1),
        producer_epoch: 0,
        sequence: 0,
        timestamp_millis: 1_000,
        attributes: 0,
        key: b"k".to_vec(),
        value: format!("value-{value}").into_bytes(),
    };
    values.iter().map(record).collect()
}

/// A disk that holds an empty range with room for five records in a segment.
fn a_range(v2: bool) -> SimStorage {
    let disk = SimStorage::new();
    disk.create_dir_all(Path::new(DIR));
    let (segment_id, topic) = (Uuid::from_u128(0xE1), "events.v1".to_owned());
    let lineage = RangeLineage::root(Uuid::from_u128(0xC1));
    let env = disk.env(SEED);
    if v2 {
        let descriptor = SegmentDescriptorV2 {
            segment_id,
            topic,
            topic_epoch: 1,
            lineage,
            segment_generation: 0,
            base_offset: 0,
            creation_node_id: Uuid::from_u128(0xA1),
            creation_fencing_epoch: 1,
        };
        let config = SegmentConfigV2 {
            max_segment_records: 5,
            ..SegmentConfigV2::default()
        };
        SegmentSet::create_v2_in(&env, DIR, descriptor, config).expect("a new range");
    } else {
        let descriptor = SegmentDescriptor {
            segment_id,
            topic,
            topic_epoch: 1,
            lineage,
            base_offset: 0,
        };
        let config = SegmentConfig {
            max_segment_records: 5,
            ..SegmentConfig::default()
        };
        SegmentSet::create_in(&env, DIR, descriptor, config).expect("a new range");
    }
    let empty = disk.snapshot();
    disk.restore(&empty);
    disk
}

/// The range on the disk, opened as a node opens it: a roll that was cut off
/// between its two segments is finished.
fn open(env: &Env) -> Result<SegmentSet, LogError> {
    match SegmentSet::open_in(env, DIR) {
        Err(LogError::TailSealedWithoutSuccessor { .. }) => {
            SegmentSet::adopt_in(env, DIR, Uuid::from_u128(0xE2))
        }
        opened => opened.map(|set| set.expect("the range is there")),
    }
}

fn open_beside(env: &Env) -> SegmentSet {
    let mut set = open(env).expect("the range opens");
    set.sync_marker_beside_records();
    set
}

/// The values of all the range holds, in order.
fn held(set: &mut SegmentSet) -> Result<Vec<u64>, LogError> {
    let end = set.next_offset();
    let batch = set.fetch_through(set.base_offset(), usize::MAX, usize::MAX, end)?;
    assert_eq!(batch.records.len() as u64, end, "every offset has a record");
    Ok(batch
        .records
        .iter()
        .map(|record| {
            let value = std::str::from_utf8(&record.record.value).unwrap();
            value.strip_prefix("value-").unwrap().parse().unwrap()
        })
        .collect())
}

// ---------------------------------------------------------------------------
// Each piece of handling, with the order of the two syncs made.
// ---------------------------------------------------------------------------

struct Bench {
    disk: SimStorage,
    gate: Arc<Gate>,
    set: SegmentSet,
}

impl Bench {
    fn new(order: Order) -> Self {
        let disk = a_range(false);
        let (env, gate) = gated(&disk, SEED, order);
        let set = open_beside(&env);
        Self { disk, gate, set }
    }

    fn append(&mut self, values: &[u64]) -> Result<(), LogError> {
        self.set
            .append_group_minting(&records(values), Durability::Fsync)
            .map(drop)
    }

    fn after_a_power_loss(&self) -> Vec<u64> {
        let copy = SimStorage::new();
        copy.restore(&self.disk.snapshot());
        held(&mut open(&copy.env(SEED)).expect("the range opens")).unwrap()
    }
}

/// The gain: neither of the two syncs waits for the other. Here each waits
/// until the other has begun, which one after the other never gets through. The
/// gate orders only a marker that is synced on the thread, so the test asks for
/// the thread as well.
#[test]
fn the_records_and_their_marker_are_synced_at_the_same_time() {
    let mut bench = Bench::new(Order::Together);
    for value in 1..=3 {
        bench.append(&[value]).unwrap();
        assert!(
            bench.gate.change(|seen| seen.beside),
            "the marker of record {value} was synced on the committing thread"
        );
    }
    assert!(
        !bench.gate.change(|seen| seen.gave_up),
        "the records and the marker were synced one after the other"
    );
    assert_eq!(bench.after_a_power_loss(), [1, 2, 3]);
}

/// The order that protects the records, whichever of the two syncs is slow.
#[test]
fn the_marker_gets_its_name_only_when_both_syncs_are_done() {
    for records_are_slow in [true, false] {
        let mut bench = Bench::new(Order::Free);
        bench.append(&[1]).unwrap();
        let gate = Arc::clone(&bench.gate);
        let before = gate.change(|seen| {
            seen.records.hold = records_are_slow;
            seen.marker.hold = !records_are_slow;
            (seen.records.done, seen.marker.done, seen.published)
        });
        let (sends, answer) = channel();
        let appends = std::thread::spawn(move || {
            sends.send(bench.append(&[2]).is_ok()).unwrap();
            bench
        });
        assert!(gate.until(|seen| match records_are_slow {
            true => seen.marker.done > before.1,
            false => seen.records.done > before.0,
        }));
        let early = answer.recv_timeout(SHORT);
        let published = gate.change(|seen| seen.published);
        assert_eq!(
            (early, published),
            (Err(RecvTimeoutError::Timeout), before.2),
            "the commit went on with one sync still under way (the records': {records_are_slow})"
        );
        gate.change(|seen| {
            seen.records.hold = false;
            seen.marker.hold = false;
        });
        assert_eq!(answer.recv_timeout(LONG), Ok(true));
        let bench = appends.join().unwrap();
        assert_eq!(gate.change(|seen| seen.published), before.2 + 1);
        assert_eq!(bench.after_a_power_loss(), [1, 2]);
    }
}

/// An error or a panic of either sync fails the commit, and the segment takes
/// nothing more: what reached the disk is not known. A range that still has
/// records it never committed refuses every write until it gives them up.
#[test]
fn a_commit_with_one_failed_sync_fails_and_closes_the_segment() {
    for next in [Next::Fails, Next::Panics] {
        for in_the_records in [true, false] {
            let context = format!("{next:?}, in the records: {in_the_records}");
            let mut bench = Bench::new(Order::Free);
            bench.append(&[1]).unwrap();
            // As a follower applies a group: buffered, and then one commit.
            bench
                .set
                .append_group_minting(&records(&[2]), Durability::Buffered)
                .unwrap();
            let published = bench.gate.change(|seen| {
                match in_the_records {
                    true => seen.records.next = next,
                    false => seen.marker.next = next,
                }
                seen.published
            });
            let committed = catch_unwind(AssertUnwindSafe(|| bench.set.commit()));
            assert!(
                !matches!(committed, Ok(Ok(_))),
                "the commit succeeded ({context})"
            );
            assert_eq!(
                bench.gate.change(|seen| seen.published),
                published,
                "the marker got its name ({context})"
            );
            assert_eq!(bench.set.committed_offset(), 1, "{context}");
            assert!(
                matches!(bench.append(&[3]), Err(LogError::WriterPoisoned)),
                "the segment took another record ({context})"
            );
            assert!(
                matches!(bench.set.commit(), Err(LogError::WriterPoisoned)),
                "the segment committed again ({context})"
            );
            assert_eq!(bench.after_a_power_loss(), [1], "{context}");

            // The range goes on as it does today, and an answer meant for the
            // failed commit is not taken for one of these.
            bench.set.truncate_to(1).unwrap();
            bench.append(&[4]).unwrap();
            bench.gate.change(|seen| seen.marker.next = Next::Fails);
            assert!(bench.append(&[5]).is_err(), "{context}");
            bench.append(&[6]).unwrap();
            assert_eq!(held(&mut bench.set).unwrap(), [1, 4, 6], "{context}");
            assert_eq!(bench.after_a_power_loss(), [1, 4, 6], "{context}");
            assert!(!bench.gate.change(|seen| seen.gave_up), "{context}");
        }
    }
}

/// One thread for the life of the range, whatever becomes of its tail.
#[test]
fn one_thread_serves_the_range_through_rolls_cuts_and_repairs() {
    let mut bench = Bench::new(Order::Free);
    bench.set.commit().unwrap();
    assert!(
        bench.gate.change(|seen| seen.threads.is_empty()),
        "a thread for a range nobody writes to"
    );
    let mut value = 0;
    let mut beside = |bench: &mut Bench, after: &str| {
        value += 1;
        bench.append(&[value]).unwrap();
        bench.gate.change(|seen| {
            assert!(seen.beside, "one sync after the other again after {after}");
            assert_eq!(seen.threads.len(), 1, "another thread after {after}");
        });
    };
    beside(&mut bench, "the start");
    for _ in 0..6 {
        beside(&mut bench, "a roll");
    }
    assert!(!bench.set.sealed().is_empty());
    bench.set.truncate_to(6).unwrap();
    beside(&mut bench, "a cut inside the tail");
    bench.set.truncate_to(5).unwrap();
    bench.set.truncate_to(0).unwrap();
    beside(&mut bench, "a cut across segments");
    bench.gate.change(|seen| seen.marker.next = Next::Fails);
    bench.append(&[1_000]).unwrap_err();
    beside(&mut bench, "a tail rebuilt from the disk");
}

// ---------------------------------------------------------------------------
// Power loss at every operation.
// ---------------------------------------------------------------------------

/// What the range may hold after a start.
#[derive(Clone, Default)]
struct Told {
    /// All that was written, in order. While a cut is under way, also what it
    /// takes away.
    written: Vec<u64>,
    /// How many of them were acknowledged.
    acknowledged: usize,
}

/// A leader's appends, a follower's group, rolls, a cut and a seal, until the
/// disk is gone. An answer after the power loss never left the machine.
fn workload(disk: &SimStorage, env: &Env, beside: bool) -> Told {
    let mut told = Told::default();
    let _ = write_until_it_fails(disk, env, beside, &mut told);
    told
}

fn write_until_it_fails(
    disk: &SimStorage,
    env: &Env,
    beside: bool,
    told: &mut Told,
) -> Result<(), LogError> {
    let mut set = open(env)?;
    if beside {
        set.sync_marker_beside_records();
    }
    let crashed = || match disk.has_crashed() {
        true => Err(LogError::WriterPoisoned),
        false => Ok(()),
    };
    let append = |set: &mut SegmentSet, told: &mut Told, values: &[u64], durability| {
        told.written.extend(values);
        set.append_group_minting(&records(values), durability)?;
        crashed()?;
        if durability == Durability::Fsync {
            told.acknowledged = told.written.len();
        }
        Ok::<(), LogError>(())
    };
    append(&mut set, told, &[1], Durability::Fsync)?;
    append(&mut set, told, &[2, 3], Durability::Fsync)?;
    append(&mut set, told, &[4], Durability::Buffered)?;
    append(&mut set, told, &[5], Durability::Buffered)?;
    set.commit()?;
    crashed()?;
    told.acknowledged = 5;
    // Rolls: the first segment is full.
    append(&mut set, told, &[6, 7], Durability::Fsync)?;
    append(&mut set, told, &[8], Durability::Fsync)?;
    // A cut somebody asked for, so the records above it may go from here on.
    told.acknowledged = 7;
    set.truncate_to(7)?;
    crashed()?;
    told.written.truncate(7);
    append(&mut set, told, &[9], Durability::Fsync)?;
    // Seals the tail, with nothing new to commit.
    set.roll_minting()?;
    append(&mut set, told, &[10], Durability::Fsync)
}

/// Start on the disk as it is. Everything acknowledged is there, nothing is
/// there that was not written, and the range takes another record.
fn judge(disk: &SimStorage, told: &Told, context: &str) {
    let env = disk.env(SEED + 1);
    let mut set = open(&env).unwrap_or_else(|error| {
        panic!("the range does not open: {error} ({context})");
    });
    let mut expected = held(&mut set).unwrap_or_else(|error| {
        panic!("its records cannot be read: {error} ({context})");
    });
    assert!(
        expected.len() >= told.acknowledged,
        "LOST: {} records were acknowledged, and the range has {expected:?} ({context})",
        told.acknowledged
    );
    assert!(
        told.written.starts_with(&expected),
        "the range has {expected:?}, and {:?} was written ({context})",
        told.written
    );
    set.append_group_minting(&records(&[99]), Durability::Fsync)
        .unwrap_or_else(|error| panic!("the range takes no record: {error} ({context})"));
    expected.push(99);
    drop(set);
    disk.crash();
    disk.reboot();
    let mut set = open(&env).unwrap_or_else(|error| {
        panic!("the range does not open after one more record: {error} ({context})");
    });
    assert_eq!(held(&mut set).unwrap(), expected, "{context}");
}

/// Crash at every operation of the workload, and for each with every choice of
/// what the file system had written back by itself. Then crash the start that
/// follows in the same way.
fn sweep(v2: bool, order: Order, beside: bool) {
    let empty = a_range(v2).snapshot();
    let disk = SimStorage::new();
    let run = |plan: FaultPlan| {
        disk.restore(&empty);
        disk.set_fault(plan);
        let (env, gate) = gated(&disk, SEED, order);
        let told = workload(&disk, &env, beside);
        assert!(!gate.change(|seen| seen.gave_up), "{plan:?} {order:?}");
        told
    };
    let told = run(FaultPlan::None);
    assert_eq!(told.acknowledged, 9, "the workload runs to its end");
    let total = disk.op_count();
    judge(&disk, &told, "no crash");

    let (mut judged, mut starts) = (Judged::new(), HashSet::new());
    for op in 0..total {
        let mut choices = vec![0];
        let mut next = 0;
        while next < choices.len() {
            let plan = FaultPlan::CrashKeeping {
                op,
                kept: choices[next],
            };
            let told = run(plan);
            assert!(disk.has_crashed(), "{plan:?}");
            if next == 0 {
                choices = what_to_keep(disk.unsynced_at_crash(), 243);
            }
            next += 1;
            disk.reboot();
            let left = disk.snapshot();
            let context = format!("{plan:?} v2={v2} {order:?} beside={beside} seed={SEED:#x}");
            if judged.insert(seen(&left, &told)) {
                judge(&disk, &told, &context);
            }
            // With nothing kept and with everything: a start that is cut off
            // over each mixture as well would take minutes.
            if next <= 2 && starts.insert(left.to_bundle()) {
                crash_the_start(&disk, &left, &told, &mut judged, &context);
            }
        }
    }
    println!(
        "v2={v2} {order:?} beside={beside}: {total} operations, {} disks judged",
        judged.len()
    );
}

/// A disk, and what was told of it: one of each is judged once.
type Judged = HashSet<(Vec<u8>, Vec<u64>, usize)>;

fn seen(left: &SimDiskState, told: &Told) -> (Vec<u8>, Vec<u64>, usize) {
    (left.to_bundle(), told.written.clone(), told.acknowledged)
}

fn crash_the_start(
    disk: &SimStorage,
    left: &SimDiskState,
    told: &Told,
    judged: &mut Judged,
    context: &str,
) {
    for op in 0.. {
        // Nothing of what the start had not synced, and all of it.
        for kept in [0, 3_u64.pow(39) - 1] {
            disk.restore(left);
            disk.set_fault(FaultPlan::CrashKeeping { op, kept });
            let _ = open(&disk.env(SEED + 2));
            if !disk.has_crashed() {
                return;
            }
            disk.reboot();
            if judged.insert(seen(&disk.snapshot(), told)) {
                let context = format!("then a start crashed at {op}, {kept:#x} kept, {context}");
                judge(disk, told, &context);
            }
        }
    }
}

#[test]
fn a_power_loss_loses_no_record_when_the_records_are_synced_first_v1() {
    sweep(false, Order::RecordsFirst, true);
}

#[test]
fn a_power_loss_loses_no_record_when_the_records_are_synced_first_v2() {
    sweep(true, Order::RecordsFirst, true);
}

#[test]
fn a_power_loss_loses_no_record_when_the_marker_is_synced_first_v1() {
    sweep(false, Order::MarkerFirst, true);
}

#[test]
fn a_power_loss_loses_no_record_when_the_marker_is_synced_first_v2() {
    sweep(true, Order::MarkerFirst, true);
}

/// The commit a log does by itself, one sync after the other, under the same
/// crashes: a failure above and not here is the thread's.
#[test]
fn a_power_loss_loses_no_record_when_one_sync_follows_the_other() {
    sweep(false, Order::Free, false);
    sweep(true, Order::Free, false);
}
