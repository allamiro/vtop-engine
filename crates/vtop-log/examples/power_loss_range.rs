//! Write a range on a real file system and say what was acknowledged, or read
//! one back. `.github/scratch/power_loss.py` cuts the power between the two.
//!
//!   power_loss_range write <dir> <appends> <device>
//!   power_loss_range read <dir>

use std::process::Command;
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_log::{
    Durability, LogError, LogRecord, RangeLineage, SegmentConfigV2, SegmentDescriptorV2, SegmentSet,
};

const SIZES: [usize; 4] = [100, 3_000, 40_000, 700];

fn value(serial: u64) -> Vec<u8> {
    let mut value = serial.to_be_bytes().to_vec();
    let size = SIZES[serial as usize % SIZES.len()];
    value.extend((0..size).map(|at| (serial as usize * 31 + at) as u8));
    value
}

fn record(serial: u64) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(u128::from(serial) + 1),
        producer_epoch: 0,
        sequence: 0,
        timestamp_millis: 1_000,
        attributes: 0,
        key: b"k".to_vec(),
        value: value(serial),
    }
}

/// Put `name` into the log of all writes, behind those that are done.
fn mark(device: &str, name: &str) {
    let done = Command::new("dmsetup")
        .args(["message", device, "0", "mark", name])
        .status()
        .expect("dmsetup runs");
    assert!(done.success(), "the mark {name} is not in the log");
}

fn write(dir: &str, appends: u64, device: &str) {
    let descriptor = SegmentDescriptorV2 {
        segment_id: Uuid::from_u128(0xE1),
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        lineage: RangeLineage::root(Uuid::from_u128(0xC1)),
        segment_generation: 0,
        base_offset: 0,
        creation_node_id: Uuid::from_u128(0xA1),
        creation_fencing_epoch: 1,
    };
    let config = SegmentConfigV2 {
        max_segment_records: 50,
        ..SegmentConfigV2::default()
    };
    let mut set = SegmentSet::create_v2_in(&Env::real(), dir, descriptor, config).unwrap();
    set.sync_marker_beside_records();
    mark(device, "begin");
    let mut serial = 0;
    for step in 0..appends {
        if step % 20 == 19 {
            let to = set.next_offset() - 1;
            println!("cut {to} cut-{step}");
            mark(device, &format!("cut-{step}"));
            set.truncate_to(to).unwrap();
            continue;
        }
        let count = 1 + step % 3;
        let first = set.next_offset();
        for each in 0..count {
            // One barrier for the group, as a follower applies it.
            let durability = match each + 1 == count {
                true => Durability::Fsync,
                false => Durability::Buffered,
            };
            set.append_group_minting(&[record(serial + each)], durability)
                .unwrap();
        }
        println!("ack {first} {count} {serial} ack-{step}");
        mark(device, &format!("ack-{step}"));
        serial += count;
    }
    mark(device, "end");
}

fn read(dir: &str) -> Result<(), LogError> {
    let env = Env::real();
    let mut set = match SegmentSet::open_in(&env, dir) {
        Err(LogError::TailSealedWithoutSuccessor { .. }) => {
            SegmentSet::adopt_in(&env, dir, Uuid::from_u128(0xE2))?
        }
        opened => opened?.expect("the range is there"),
    };
    let end = set.next_offset();
    let mut from = 0;
    while from < end {
        let batch = set.fetch_through(from, 1 << 20, 1_000, end)?;
        assert!(!batch.records.is_empty());
        for held in batch.records {
            let serial = u64::from_be_bytes(held.record.value[..8].try_into().unwrap());
            assert_eq!(held.record.value, value(serial), "offset {}", held.offset);
            println!("{} {serial}", held.offset);
            from = held.offset + 1;
        }
    }
    set.append_group_minting(&[record(1 << 40)], Durability::Fsync)?;
    Ok(())
}

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["write", dir, appends, device] => write(dir, appends.parse().unwrap(), device),
        ["read", dir] => {
            if let Err(error) = read(dir) {
                eprintln!("the range does not open: {error}");
                std::process::exit(3);
            }
        }
        other => panic!("what is {other:?}"),
    }
}
