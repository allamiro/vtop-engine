//! Writes a range as the data node of v0.2.0 does, with a small record limit.
use uuid::Uuid;
use vtop_log::{ActiveSegment, Durability, LogRecord, RangeLineage, SegmentConfig, SegmentDescriptor};

#[test]
fn write() {
    let dir = std::path::PathBuf::from(std::env::var("V020_DIR").unwrap());
    std::fs::create_dir_all(&dir).unwrap();
    let descriptor = SegmentDescriptor {
        segment_id: Uuid::from_u128(1),
        topic: "events.v1".to_owned(),
        topic_epoch: 7,
        lineage: RangeLineage::root(Uuid::from_u128(100)),
        base_offset: 0,
    };
    let config = SegmentConfig { max_segment_records: 3, ..SegmentConfig::default() };
    let mut log = ActiveSegment::create(dir.join("range.active"), descriptor, config).unwrap();
    for sequence in 0..2_u64 {
        let record = LogRecord {
            producer_id: Uuid::from_u128(400),
            producer_epoch: 0,
            sequence,
            timestamp_millis: 1_700_000_000_000 + sequence as i64,
            attributes: 0,
            key: b"key".to_vec(),
            value: format!("value-{sequence:04}").into_bytes(),
        };
        log.append_group(&[record], Durability::Fsync).unwrap();
    }
}
