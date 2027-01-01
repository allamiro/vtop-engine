//! What a producer's history costs a range on disk (#727).
//!
//! Every segment after the first carries a `.producers` sidecar: the producer
//! state it inherited, with the retry window that answers duplicates. Each
//! retained segment has its own copy, so whatever one sidecar holds is paid
//! once per segment. Retention counts it toward its bound, down to half the
//! bound in records.

use std::path::Path;
use uuid::Uuid;
use vtop_log::sim::SimStorage;
use vtop_log::{
    segment_stem, ActiveSegment, AppendOutcome, Durability, LogError, LogRecord, RangeLineage,
    RetentionBlocked, RetentionPolicy, SegmentConfigV2, SegmentDescriptorV2, SegmentSet,
    PRODUCER_SEQUENCE_WINDOW,
};

const ROOT: &str = "/log";
const SEED: u64 = 0x5eed_0727;
const GROUP: u64 = 500;
/// Sequence, offset and content hash of one remembered record.
const REMEMBERED_RECORD_BYTES: u64 = 8 + 8 + 32;

fn record(epoch: u64, sequence: u64) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(1),
        producer_epoch: epoch,
        sequence,
        timestamp_millis: 0,
        attributes: 0,
        key: Vec::new(),
        value: sequence.to_be_bytes().to_vec(),
    }
}

fn descriptor() -> SegmentDescriptorV2 {
    SegmentDescriptorV2 {
        segment_id: Uuid::from_u128(2),
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        lineage: RangeLineage::root(Uuid::from_u128(3)),
        base_offset: 0,
        segment_generation: 0,
        creation_node_id: Uuid::from_u128(4),
        creation_fencing_epoch: 1,
    }
}

fn config(max_segment_records: u64) -> SegmentConfigV2 {
    SegmentConfigV2 {
        max_record_bytes: 1024,
        max_group_bytes: 1024 * 1024,
        max_segment_bytes: 64 * 1024 * 1024,
        max_segment_records,
        index_stride: 1024,
        chunk_size: 64 * 1024,
    }
}

/// One producer session: `count` records from sequence 0 under `epoch`.
fn append_session(set: &mut SegmentSet, epoch: u64, count: u64) {
    for start in (0..count).step_by(GROUP as usize) {
        let group: Vec<_> = (start..(start + GROUP).min(count))
            .map(|sequence| record(epoch, sequence))
            .collect();
        set.append_group_minting(&group, Durability::Buffered)
            .unwrap();
    }
}

/// The directory's size, and that of its largest producer sidecar.
fn measure(sim: &SimStorage) -> (u64, u64) {
    let disk = sim.snapshot();
    let size = |bytes: &Vec<u8>| bytes.len() as u64;
    let sidecars = disk
        .files
        .iter()
        .filter(|(path, _)| path.extension().is_some_and(|kind| kind == "producers"));
    (
        disk.files.values().map(size).sum(),
        sidecars.map(|(_, bytes)| size(bytes)).max().unwrap_or(0),
    )
}

/// A producer that reconnects under a new epoch for each session, the load of
/// the seven-day soak. Once its retry window is full, a range under retention
/// holds the same bytes whatever came before: twice the history, the same
/// directory.
#[test]
fn a_retained_range_does_not_grow_with_the_producer_sessions_behind_it() {
    const SESSION: u64 = 20_000;
    const SEGMENT: u64 = 10_000;
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(ROOT));
    let env = sim.env(SEED);
    let mut set = SegmentSet::create_v2_in(&env, ROOT, descriptor(), config(SEGMENT)).unwrap();
    let frame = vtop_log::RECORD_FRAME_OVERHEAD_BYTES_V2 + 8;
    let policy = RetentionPolicy {
        max_total_bytes: 6 * SEGMENT * frame,
    };
    let mut run = |sessions: std::ops::RangeInclusive<u64>| {
        for epoch in sessions {
            append_session(&mut set, epoch, SESSION);
            set.commit().unwrap();
            let floor = set.next_offset();
            let outcome = set.retain(&policy, floor).unwrap();
            assert!(
                matches!(
                    outcome.blocked,
                    None | Some(RetentionBlocked::ProducerState)
                ),
                "{outcome:?}"
            );
        }
        measure(&sim)
    };
    let (once, _) = run(1..=7);
    let (twice, sidecar) = run(8..=14);

    let window = PRODUCER_SEQUENCE_WINDOW * REMEMBERED_RECORD_BYTES;
    assert!(
        sidecar <= window + 4096 && twice <= once + once / 20,
        "after 14 sessions one sidecar holds {sidecar} bytes for a producer whose retry window \
         is {window}, and the directory went from {once} bytes after 7 sessions to {twice} \
         after 14 under one retention bound"
    );
}

/// The window is the producer's newest `PRODUCER_SEQUENCE_WINDOW` records,
/// whichever of its epochs wrote them. A retry inside it is answered as
/// before, across epochs included; an older one is refused as unverifiable,
/// never guessed at. The answers are the same after a restart, a roll, and a
/// restart past the roll, because they depend on the log alone.
#[test]
fn a_retry_is_answered_from_the_producers_newest_records_across_its_epochs() {
    const OLD: u64 = 1_000;
    const KEPT: u64 = 500;
    const NEW: u64 = PRODUCER_SEQUENCE_WINDOW - KEPT;

    fn check(tail: &mut ActiveSegment, when: &str) {
        for (epoch, sequence, offset) in [
            (2, NEW - 1, OLD + NEW - 1),
            (2, 0, OLD),
            (1, OLD - 1, OLD - 1),
            (1, OLD - KEPT, OLD - KEPT),
        ] {
            assert_eq!(
                tail.append(record(epoch, sequence), Durability::Buffered)
                    .unwrap(),
                AppendOutcome::Duplicate { offset },
                "epoch {epoch} sequence {sequence} {when}"
            );
        }
        for sequence in [0, OLD - KEPT - 1] {
            let answer = tail.append(record(1, sequence), Durability::Buffered);
            assert!(
                matches!(answer, Err(LogError::SequenceBelowWindow { .. })),
                "epoch 1 sequence {sequence} {when}: {answer:?}"
            );
        }
        let fresh = tail.append(record(1, OLD), Durability::Buffered);
        assert!(
            matches!(fresh, Err(LogError::ProducerFenced { .. })),
            "a new record under an old epoch {when}: {fresh:?}"
        );
        assert!(
            tail.below_retry_window(&record(1, OLD - KEPT - 1)),
            "{when}"
        );
        assert!(!tail.below_retry_window(&record(1, OLD - KEPT)), "{when}");
        assert_eq!(
            tail.held_offset(&record(1, OLD - 1)),
            Some(OLD - 1),
            "{when}"
        );
    }

    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(ROOT));
    let env = sim.env(SEED);
    let mut set = SegmentSet::create_v2_in(&env, ROOT, descriptor(), config(1_000_000)).unwrap();
    append_session(&mut set, 1, OLD);
    append_session(&mut set, 2, NEW);
    set.commit().unwrap();
    let mut live = |sequence| set.append_group_tail_only(&[record(1, sequence)], Durability::Fsync);
    assert_eq!(
        live(OLD - KEPT).unwrap(),
        [AppendOutcome::Duplicate { offset: OLD - KEPT }]
    );
    let evicted = live(OLD - KEPT - 1);
    assert!(
        matches!(evicted, Err(LogError::SequenceBelowWindow { .. })),
        "live: {evicted:?}"
    );
    drop(set);

    let first = Path::new(ROOT).join(format!("{}.active", segment_stem(0)));
    let mut tail = ActiveSegment::recover_in(&env, &first).unwrap();
    check(&mut tail, "after a restart");
    let (_, mut successor) = vtop_log::roll_in(&env, tail, Uuid::from_u128(5)).unwrap();
    check(&mut successor, "after a roll");
    drop(successor);
    let second = Path::new(ROOT).join(format!("{}.active", segment_stem(OLD + NEW)));
    let mut tail = ActiveSegment::recover_in(&env, &second).unwrap();
    check(&mut tail, "after a restart past the roll");
}

/// Sharing the window takes nothing from the epoch in use: with an older epoch
/// behind it, it still answers a retry of a record 65,535 behind its newest,
/// before and after a restart, a roll, and a restart past the roll. Only what
/// the old epoch left is given up for it.
#[test]
fn the_epoch_in_use_keeps_a_full_window_after_an_epoch_change() {
    const OLD: u64 = 1_000;

    fn check(tail: &mut ActiveSegment, when: &str) {
        for sequence in [0, 1, PRODUCER_SEQUENCE_WINDOW - 1] {
            assert_eq!(
                tail.append(record(2, sequence), Durability::Buffered)
                    .unwrap(),
                AppendOutcome::Duplicate {
                    offset: OLD + sequence
                },
                "sequence {sequence} {when}"
            );
        }
        let mut other = record(2, 0);
        other.value = b"other content".to_vec();
        let conflict = tail.append(other, Durability::Buffered);
        assert!(
            matches!(conflict, Err(LogError::SequenceConflict { .. })),
            "{when}: {conflict:?}"
        );
        for sequence in [0, OLD - 1] {
            let old = tail.append(record(1, sequence), Durability::Buffered);
            assert!(
                matches!(old, Err(LogError::SequenceBelowWindow { .. })),
                "epoch 1 sequence {sequence} {when}: {old:?}"
            );
        }
        let never_used = tail.append(record(0, 0), Durability::Buffered);
        assert!(
            matches!(never_used, Err(LogError::ProducerFenced { .. })),
            "{when}: {never_used:?}"
        );
    }

    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(ROOT));
    let env = sim.env(SEED);
    let first = Path::new(ROOT).join(format!("{}.active", segment_stem(0)));
    let mut tail =
        ActiveSegment::create_v2_in(&env, &first, descriptor(), config(1_000_000)).unwrap();
    for (epoch, count) in [(1, OLD), (2, PRODUCER_SEQUENCE_WINDOW)] {
        for start in (0..count).step_by(GROUP as usize) {
            let group: Vec<_> = (start..(start + GROUP).min(count))
                .map(|sequence| record(epoch, sequence))
                .collect();
            tail.append_group(&group, Durability::Buffered).unwrap();
        }
    }
    tail.commit().unwrap();
    check(&mut tail, "while it runs");
    drop(tail);
    let mut tail = ActiveSegment::recover_in(&env, &first).unwrap();
    check(&mut tail, "after a restart");
    let (_, mut successor) = vtop_log::roll_in(&env, tail, Uuid::from_u128(5)).unwrap();
    check(&mut successor, "after a roll");
    drop(successor);
    let stem = segment_stem(OLD + PRODUCER_SEQUENCE_WINDOW);
    let second = Path::new(ROOT).join(format!("{stem}.active"));
    let mut tail = ActiveSegment::recover_in(&env, &second).unwrap();
    check(&mut tail, "after a restart past the roll");
}

/// How far a producer's records lie below an offset (#596), asked at every kind
/// of offset there is: below the window, where the log no longer knows, at its
/// oldest record, inside it between the records of two producers, and at the
/// end.
#[test]
fn the_log_knows_which_sequences_lie_below_an_offset() {
    const COUNT: u64 = PRODUCER_SEQUENCE_WINDOW + 100;
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(ROOT));
    let env = sim.env(SEED);
    let mut set = SegmentSet::create_v2_in(&env, ROOT, descriptor(), config(1 << 20)).unwrap();
    let id = Uuid::from_u128(1);
    assert_eq!(set.first_sequence_from(id, 1, 0), 0, "no record");
    append_session(&mut set, 1, COUNT);
    append_session(&mut set, 2, 10);
    // The window counts the newest records of both epochs.
    let oldest = COUNT + 10 - PRODUCER_SEQUENCE_WINDOW;
    for (epoch, offset, first) in [
        (1, 0, 0),
        (1, oldest - 1, 0),
        (1, oldest, oldest),
        (1, oldest + 7, oldest + 7),
        (1, COUNT - 1, COUNT - 1),
        (1, COUNT, COUNT),
        (1, COUNT + 5, COUNT),
        (2, COUNT, 0),
        (2, COUNT + 4, 4),
        (2, COUNT + 10, 10),
        (3, COUNT, 0),
    ] {
        let found = set.first_sequence_from(id, epoch, offset);
        assert_eq!(found, first, "epoch {epoch}, offset {offset}");
    }
}
