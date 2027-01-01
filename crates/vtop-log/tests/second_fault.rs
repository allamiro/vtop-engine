//! A disk error, the repair after it, and then a power loss (#596).
//!
//! `marker_beside_records.rs` crashes a run without an error. Here one
//! operation fails first and the range goes on.

mod sync_gate;

use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::Path;
use sync_gate::{gated, what_to_keep, Gate, Order};
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimStorage};
use vtop_log::{
    Durability, LogError, LogRecord, RangeLineage, SegmentConfig, SegmentConfigV2,
    SegmentDescriptor, SegmentDescriptorV2, SegmentSet,
};

const SEED: u64 = 0x5eed_0599;
const DIR: &str = "/range";

fn record(value: u64) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(u128::from(value) + 1),
        producer_epoch: 0,
        sequence: 0,
        timestamp_millis: 1_000,
        attributes: 0,
        key: b"k".to_vec(),
        value: format!("value-{value}").into_bytes(),
    }
}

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
            max_segment_records: 4,
            ..SegmentConfigV2::default()
        };
        SegmentSet::create_v2_in(&env, DIR, descriptor, config).unwrap();
    } else {
        let descriptor = SegmentDescriptor {
            segment_id,
            topic,
            topic_epoch: 1,
            lineage,
            base_offset: 0,
        };
        let config = SegmentConfig {
            max_segment_records: 4,
            ..SegmentConfig::default()
        };
        SegmentSet::create_in(&env, DIR, descriptor, config).unwrap();
    }
    let empty = disk.snapshot();
    disk.restore(&empty);
    disk
}

fn open(env: &Env) -> Result<SegmentSet, LogError> {
    match SegmentSet::open_in(env, DIR) {
        Err(LogError::TailSealedWithoutSuccessor { .. }) => {
            SegmentSet::adopt_in(env, DIR, Uuid::from_u128(0xE2))
        }
        opened => opened.map(|set| set.expect("the range is there")),
    }
}

fn held(set: &mut SegmentSet) -> Result<BTreeMap<u64, String>, LogError> {
    let end = set.next_offset();
    let batch = set.fetch_through(0, usize::MAX, usize::MAX, end)?;
    assert_eq!(batch.records.len() as u64, end, "every offset has a record");
    Ok(batch
        .records
        .iter()
        .map(|held| {
            (
                held.offset,
                String::from_utf8(held.record.value.clone()).unwrap(),
            )
        })
        .collect())
}

/// What was acknowledged and not cut again, by offset.
type Acked = BTreeMap<u64, String>;

fn workload(disk: &SimStorage, env: &Env) -> Acked {
    let mut acked = Acked::new();
    let Ok(mut set) = open(env) else {
        return acked;
    };
    set.sync_marker_beside_records();
    let mut value = 0;
    for step in 0..9 {
        if disk.has_crashed() {
            return acked;
        }
        if step == 6 && set.next_offset() > 0 {
            let to = set.next_offset() - 1;
            acked.split_off(&to);
            let _ = set.truncate_to(to);
            continue;
        }
        let count = 1 + step % 2;
        let group: Vec<_> = (value..value + count).map(record).collect();
        let values: Vec<_> = (value..value + count).collect();
        value += count;
        let Ok(outcomes) = set.append_group_minting(&group, Durability::Fsync) else {
            continue;
        };
        if disk.has_crashed() {
            return acked;
        }
        for (outcome, value) in outcomes.iter().zip(values) {
            acked.insert(outcome.offset(), format!("value-{value}"));
        }
    }
    acked
}

fn judge(disk: &SimStorage, acked: &Acked, context: &str) {
    let env = disk.env(SEED + 1);
    let mut set =
        open(&env).unwrap_or_else(|error| panic!("the range does not open: {error} ({context})"));
    let found = held(&mut set).unwrap_or_else(|error| panic!("unreadable: {error} ({context})"));
    for (offset, value) in acked {
        assert_eq!(
            found.get(offset),
            Some(value),
            "LOST: offset {offset} was acknowledged ({context})"
        );
    }
    set.append_group_minting(&[record(99)], Durability::Fsync)
        .unwrap_or_else(|error| panic!("takes no record: {error} ({context})"));
}

fn sweep(v2: bool, order: Order, loses: bool) {
    let empty = a_range(v2).snapshot();
    let disk = SimStorage::new();
    disk.set_failed_sync_loses_writes(loses);
    let run = |fails: Option<u64>, plan: FaultPlan| {
        disk.restore(&empty);
        disk.set_fault(plan);
        disk.fail_first(fails.unwrap_or(u64::MAX), ErrorKind::StorageFull);
        let (env, gate): (Env, std::sync::Arc<Gate>) = gated(&disk, SEED, order);
        let acked = workload(&disk, &env);
        assert!(
            !gate.change(|seen| seen.gave_up),
            "{fails:?} {plan:?} {order:?}"
        );
        (acked, gate.change(|seen| seen.threads.len()))
    };
    let (acked, threads) = run(None, FaultPlan::None);
    assert_eq!((acked.len(), threads), (11, 1), "the workload runs");
    let total = disk.op_count();
    let (mut disks, mut went_on) = (0_u64, 0_u64);
    for fails in 0..total {
        let (acked, _) = run(Some(fails), FaultPlan::None);
        went_on += u64::from(acked.len() > 6);
        let ends = disk.op_count();
        disk.crash();
        disk.reboot();
        judge(
            &disk,
            &acked,
            &format!("op {fails} failed, then a crash at the end"),
        );
        // The repair and the next append, and then ever fewer.
        let crashes = (fails + 1..ends).filter(|op| op - fails <= 45 || (op - fails) % 17 == 0);
        for op in crashes {
            let mut choices = vec![0];
            let mut next = 0;
            while next < choices.len() {
                let kept = choices[next];
                let plan = FaultPlan::CrashKeeping { op, kept };
                let (acked, _) = run(Some(fails), plan);
                if !disk.has_crashed() {
                    break;
                }
                if next == 0 {
                    choices = what_to_keep(disk.unsynced_at_crash(), 6);
                }
                next += 1;
                disk.reboot();
                disks += 1;
                let context = format!(
                    "op {fails} failed, {plan:?} v2={v2} {order:?} loses={loses} seed={SEED:#x}"
                );
                judge(&disk, &acked, &context);
            }
        }
    }
    assert!(went_on > total / 2, "the range seldom went on: {went_on}");
    println!("v2={v2} {order:?} loses={loses}: {total} failures, {disks} disks judged");
}

macro_rules! sweeps {
    ($($name:ident: $v2:expr, $order:expr, $loses:expr;)*) => {
        $(#[test] fn $name() { sweep($v2, $order, $loses); })*
    };
}

sweeps! {
    v1_records_first_lost: false, Order::RecordsFirst, true;
    v1_records_first_kept: false, Order::RecordsFirst, false;
    v1_marker_first_lost: false, Order::MarkerFirst, true;
    v1_marker_first_kept: false, Order::MarkerFirst, false;
    v2_records_first_lost: true, Order::RecordsFirst, true;
    v2_marker_first_lost: true, Order::MarkerFirst, true;
}

/// What a file system can leave past the old marker, and in the temporary file,
/// that the simulator does not make: zeros, garbage, the second half only.
#[test]
fn whatever_lies_past_the_marker_is_cut() {
    for v2 in [false, true] {
        let disk = a_range(v2);
        let env = disk.env(SEED);
        let mut set = open(&env).unwrap();
        for value in 0..3 {
            set.append_group_minting(&[record(value)], Durability::Fsync)
                .unwrap();
        }
        drop(set);
        let good = disk.snapshot();
        let active = good
            .files
            .keys()
            .find(|path| path.to_string_lossy().ends_with(".active"))
            .unwrap()
            .clone();
        let marker = active.with_extension("commit");
        let whole = good.files[&active].clone();
        let frame = whole[whole.len() - 60..].to_vec();
        let mut second_half = vec![0; 30];
        second_half.extend_from_slice(&frame[30..]);
        let tails: Vec<Vec<u8>> = vec![
            vec![0; 1],
            vec![0; 4096],
            vec![0xff; 777],
            frame.clone(),
            second_half,
            whole.clone(),
            [vec![0; 512], frame].concat(),
        ];
        for (number, tail) in tails.into_iter().enumerate() {
            let mut left = good.clone();
            left.files.get_mut(&active).unwrap().extend(&tail);
            let name = marker.file_name().unwrap().to_str().unwrap();
            let scratch = marker.with_file_name(format!(".{name}.{}.tmp", Uuid::from_u128(7)));
            left.files.insert(scratch.clone(), tail);
            disk.restore(&left);
            let mut set = open(&disk.env(SEED))
                .unwrap_or_else(|error| panic!("v2={v2} tail {number}: {error}"));
            assert_eq!(held(&mut set).unwrap().len(), 3, "v2={v2} tail {number}");
            set.append_group_minting(&[record(9)], Durability::Fsync)
                .unwrap();
            drop(set);
            assert!(!disk.snapshot().files.contains_key(&scratch));
            assert_eq!(
                held(&mut open(&disk.env(SEED)).unwrap()).unwrap().len(),
                4,
                "v2={v2} tail {number}"
            );
        }
    }
}

/// Run alone, with a stack size no thread can have.
#[test]
#[ignore]
fn a_log_whose_thread_cannot_start_syncs_one_file_after_the_other() {
    assert!(
        std::thread::Builder::new().spawn(|| {}).is_err(),
        "a thread can start here, so this shows nothing"
    );
    let disk = a_range(false);
    let (env, gate) = gated(&disk, SEED, Order::Free);
    let acked = workload(&disk, &env);
    assert_eq!(acked.len(), 11);
    assert!(gate.change(|seen| seen.threads.is_empty() && !seen.beside));
    disk.crash();
    disk.reboot();
    judge(&disk, &acked, "no thread");
}
