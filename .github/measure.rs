//! Scratch: build a range, or time the opening of one.
use std::path::PathBuf;
use std::time::Instant;
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_log::*;

fn number(name: &str) -> u64 { std::env::var(name).unwrap().parse().unwrap() }

#[test]
#[ignore]
fn build() {
    let dir = PathBuf::from(std::env::var("DIR").unwrap());
    std::fs::create_dir_all(&dir).unwrap();
    let (total, value, segment) = (number("BYTES"), number("VALUE") as usize, number("SEGMENT"));
    let descriptor = SegmentDescriptorV2 { segment_id: Uuid::from_u128(2), topic: "events.v1".into(), topic_epoch: 1,
        lineage: RangeLineage::root(Uuid::from_u128(3)), base_offset: 0, segment_generation: 0,
        creation_node_id: Uuid::from_u128(4), creation_fencing_epoch: 1 };
    let config = SegmentConfigV2 { max_segment_bytes: segment, max_segment_records: 10_000_000, ..SegmentConfigV2::default() };
    let mut set = SegmentSet::create_v2_in(&Env::real(), &dir, descriptor, config).unwrap();
    let (mut sequence, mut bytes) = (0_u64, 0_u64);
    while bytes < total {
        let group: Vec<LogRecord> = (0..500).map(|_| { sequence += 1; LogRecord { producer_id: Uuid::from_u128(1), producer_epoch: 0,
            sequence: sequence - 1, timestamp_millis: 0, attributes: 0, key: Vec::new(), value: vec![(sequence % 251) as u8; value] } }).collect();
        bytes += 500 * (value as u64 + RECORD_FRAME_OVERHEAD_BYTES_V2 as u64);
        set.append_group_minting(&group, Durability::Buffered).unwrap();
    }
    set.commit().unwrap();
    println!("BUILT {} records in {} segments", set.next_offset(), set.sealed().len() + 1);
}

#[test]
#[ignore]
fn time_open() {
    let dir = PathBuf::from(std::env::var("DIR").unwrap());
    let from = Instant::now();
    let set = SegmentSet::open_in(&Env::real(), &dir).unwrap().unwrap();
    println!("OPENED {} records in {:.2} s", set.next_offset(), from.elapsed().as_secs_f64());
}
