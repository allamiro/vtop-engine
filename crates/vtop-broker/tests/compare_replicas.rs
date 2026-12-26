//! `compare_replicas::compare` on the directories of two replicas.
//!
//! Safety: a record that only one side has is reported as such, under every
//! order of failures that leaves one; a record that is on both sides is not;
//! and what could not be read is never taken for "the same".

use std::path::{Path, PathBuf};
use tempfile::TempDir;
use uuid::Uuid;
use vtop_broker::committed_floor::CommittedFloorFile;
use vtop_broker::compare_replicas::{
    compare, Comparison, Difference, Found, Mark, Options, Outcome, Refusal, Uncompared,
};
use vtop_broker::fencing_epochs::{FencingEpochJournal, Lineage};
use vtop_broker::kept_dispute::KeptDisputeRecord;
use vtop_broker::{ProducerEpochJournal, PROMOTION_MARKER_PRODUCER};
use vtop_log::env::Env;
use vtop_log::read_only::BehindTheCommit;
use vtop_log::{
    Durability, KeyRange, LogRecord, RangeLineage, SegmentConfig, SegmentConfigV2,
    SegmentDescriptor, SegmentDescriptorV2, SegmentSet,
};

const PRODUCER: Uuid = Uuid::from_u128(0xB1);
const OTHER_PRODUCER: Uuid = Uuid::from_u128(0xB2);
const RANGE: Uuid = Uuid::from_u128(0xC1);

/// The hash that a v1 log stores, as the broker makes it.
fn stored_by_v1(producer: Uuid, epoch: u64) -> Uuid {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"vtop-segment-v1-producer-epoch-namespace\0");
    hasher.update(producer.as_bytes());
    hasher.update(&epoch.to_be_bytes());
    Uuid::from_slice(&hasher.finalize().as_bytes()[..16]).unwrap()
}

/// A record as its producer sent it, in epoch 1.
fn sent(producer: Uuid, sequence: u64, value: &str) -> LogRecord {
    LogRecord {
        producer_id: producer,
        producer_epoch: 1,
        sequence,
        timestamp_millis: 1_000,
        attributes: 0,
        key: b"k".to_vec(),
        value: value.as_bytes().to_vec(),
    }
}

/// Records of [`PRODUCER`], one for each value.
fn shared(values: std::ops::Range<u64>) -> Vec<LogRecord> {
    values
        .map(|sequence| sent(PRODUCER, sequence, &format!("shared-{sequence}")))
        .collect()
}

fn marker(epoch: u64) -> LogRecord {
    LogRecord {
        producer_epoch: epoch,
        timestamp_millis: 0,
        key: b"promotion-boundary".to_vec(),
        value: Vec::new(),
        ..sent(PROMOTION_MARKER_PRODUCER, 0, "")
    }
}

struct Replica {
    dir: TempDir,
}

impl Replica {
    fn holding(v2: bool, base: u64, records: &[LogRecord]) -> Self {
        Self::of(RANGE, v2, base, records)
    }

    fn of(range_id: Uuid, v2: bool, base: u64, records: &[LogRecord]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let env = Env::real();
        let (segment_id, topic) = (Uuid::new_v4(), "events.v1".to_owned());
        let lineage = RangeLineage {
            range_id,
            generation: 0,
            key_range: KeyRange::full(),
            parents: Vec::new(),
        };
        let mut log = if v2 {
            let descriptor = SegmentDescriptorV2 {
                segment_id,
                topic,
                topic_epoch: 1,
                lineage,
                base_offset: base,
                segment_generation: 0,
                creation_node_id: Uuid::from_u128(0xA1),
                creation_fencing_epoch: 1,
            };
            let config = SegmentConfigV2 {
                max_segment_records: 4,
                ..SegmentConfigV2::default()
            };
            SegmentSet::create_v2_in(&env, dir.path(), descriptor, config)
        } else {
            let descriptor = SegmentDescriptor {
                segment_id,
                topic,
                topic_epoch: 1,
                lineage,
                base_offset: base,
            };
            let config = SegmentConfig {
                max_segment_records: 4,
                ..SegmentConfig::default()
            };
            SegmentSet::create_in(&env, dir.path(), descriptor, config)
        }
        .unwrap();
        for record in records {
            let stored = LogRecord {
                producer_id: stored_by_v1(record.producer_id, record.producer_epoch),
                producer_epoch: 0,
                ..record.clone()
            };
            let record = if v2 { record.clone() } else { stored };
            log.append_group_minting(&[record], Durability::Fsync)
                .unwrap();
        }
        Self { dir }
    }

    fn with_mark(self, mark: u64) -> Self {
        let mut file = CommittedFloorFile::open(self.file("committed-floor")).unwrap();
        file.save(mark).unwrap();
        self
    }

    fn with_epochs(self, epochs: &[(u64, u64)]) -> Self {
        let mut journal = self.journal();
        for (epoch, start) in epochs {
            journal.record(*epoch, *start).unwrap();
        }
        drop(journal);
        self
    }

    fn with_producers(self, producers: &[Uuid]) -> Self {
        let mut journal = ProducerEpochJournal::open_in(&Env::real(), self.file("epochs")).unwrap();
        for producer in producers {
            journal.accept(*producer, 1).unwrap();
        }
        drop(journal);
        self
    }

    fn journal(&self) -> FencingEpochJournal {
        FencingEpochJournal::open_in(&Env::real(), self.file("fencing-epochs")).unwrap()
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn file(&self, name: &str) -> PathBuf {
        self.path().join(name)
    }

    fn contents(&self) -> Vec<(PathBuf, Vec<u8>)> {
        let mut files: Vec<_> = std::fs::read_dir(self.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .map(|path| (path.clone(), std::fs::read(&path).unwrap()))
            .collect();
        files.sort();
        files
    }
}

fn with(mut records: Vec<LogRecord>, more: &[LogRecord]) -> Vec<LogRecord> {
    records.extend_from_slice(more);
    records
}

fn compared(one: &Replica, two: &Replica, options: Options) -> Comparison {
    let before = [one.contents(), two.contents()];
    let comparison = compare(&Env::real(), [one.path(), two.path()], options).unwrap();
    assert_eq!([one.contents(), two.contents()], before, "it wrote");
    comparison
}

/// Side, offset and where the other side has it.
fn found(comparison: &Comparison) -> Vec<(usize, u64, Found)> {
    comparison
        .differences
        .iter()
        .map(|record| (record.side, record.offset, record.found))
        .collect()
}

fn in_all_formats(check: impl Fn(bool, bool)) {
    for v2 in [false, true] {
        for other_v2 in [false, true] {
            check(v2, other_v2);
        }
    }
}

/// A v1 log has a hash of the producer and its epoch where a v2 log has both.
#[test]
fn the_same_records_are_the_same_in_every_format() {
    in_all_formats(|one, two| {
        let one = Replica::holding(one, 0, &shared(0..9)).with_mark(9);
        let two = Replica::holding(two, 0, &shared(0..9)).with_mark(8);
        let comparison = compared(&one, &two, Options::default());
        assert_eq!(comparison.outcome(), Outcome::Same);
        assert_eq!((comparison.same, comparison.first_difference), (9, None));
        assert_eq!(comparison.sides[1].mark, Mark::Stored(8));
        assert!(comparison.differences.is_empty());
    });
}

/// #1234: a leader lost its last records and wrote others over them, at the
/// same epoch. Both logs end at the same offset and both histories agree.
/// Which of the records were acknowledged is not known, only that a client may
/// have been told so of those below a mark.
#[test]
fn a_leader_that_lost_its_tail_and_wrote_on_at_the_same_epoch() {
    in_all_formats(|one, two| {
        let (a, b) = (sent(OTHER_PRODUCER, 0, "A"), sent(OTHER_PRODUCER, 1, "B"));
        let away = Replica::holding(one, 0, &with(shared(0..5), &[a, b]))
            .with_mark(6)
            .with_epochs(&[(18, 0)])
            .with_producers(&[PRODUCER, OTHER_PRODUCER]);
        let leader = Replica::holding(two, 0, &shared(0..7))
            .with_mark(5)
            .with_epochs(&[(18, 0)]);
        let comparison = compared(&away, &leader, Options::default());
        assert_eq!(comparison.outcome(), Outcome::BothHaveMore);
        assert_eq!(comparison.first_difference, Some(5));
        assert_eq!(comparison.histories, Lineage::Agreed);
        let only = Found::OnlyHere;
        assert_eq!(
            found(&comparison),
            [(0, 5, only), (1, 5, only), (0, 6, only), (1, 6, only)]
        );
        let below: Vec<[bool; 2]> = comparison
            .differences
            .iter()
            .map(|d| d.below_mark)
            .collect();
        assert_eq!(
            below,
            [[true, false], [true, false], [false, false], [false, false]]
        );
        for side in &comparison.sides {
            assert_eq!(side.counts.missing_there(), 2);
            assert_eq!(side.counts.missing_below_a_mark, 1);
        }
        let Difference {
            producer,
            sequence,
            timestamp_millis,
            key_bytes,
            value_bytes,
            filed_epoch,
            ..
        } = comparison.differences[2].clone();
        // The journal names the producer that the v1 log only has a hash of.
        assert_eq!(producer, Some((OTHER_PRODUCER, 1)));
        assert_eq!(
            (
                sequence,
                timestamp_millis,
                key_bytes,
                value_bytes,
                filed_epoch
            ),
            (1, 1_000, 1, 1, Some(18))
        );
    });
}

/// #1244: a leader with a record that nobody else had led again after its
/// epoch was raised twice in the configuration, and the epoch in between was
/// never filed. The histories agree, and the records do not.
#[test]
fn an_old_leader_that_leads_again_at_a_raised_epoch() {
    in_all_formats(|one, two| {
        let only_a = sent(OTHER_PRODUCER, 0, "X");
        let old_leader = Replica::holding(one, 0, &with(shared(0..4), &[only_a]))
            .with_mark(4)
            .with_epochs(&[(18, 0), (20, 5)]);
        let follower = Replica::holding(two, 0, &shared(0..5))
            .with_mark(5)
            .with_epochs(&[(18, 0), (20, 5)]);
        let comparison = compared(&old_leader, &follower, Options::default());
        assert_eq!(comparison.histories, Lineage::Agreed);
        assert_eq!(comparison.outcome(), Outcome::BothHaveMore);
        assert_eq!(
            found(&comparison),
            [(0, 4, Found::OnlyHere), (1, 4, Found::OnlyHere)]
        );
    });
}

/// A producer sent its records again after the fault: they are at other
/// offsets, and not missing.
#[test]
fn a_record_that_was_sent_again_is_found_at_its_other_offset() {
    in_all_formats(|one, two| {
        let late = sent(OTHER_PRODUCER, 0, "late");
        let first = Replica::holding(one, 0, &with(shared(0..5), std::slice::from_ref(&late)));
        let again = with(shared(0..6), &[late]);
        let second = Replica::holding(two, 0, &again);
        let comparison = compared(&first, &second, Options::default());
        assert_eq!(comparison.outcome(), Outcome::OneHasMore(1));
        assert_eq!(
            found(&comparison),
            [
                (0, 5, Found::AtAnotherOffset(6)),
                (1, 5, Found::OnlyHere),
                (1, 6, Found::AtAnotherOffset(5)),
            ]
        );

        // The same records in another order.
        let turned = [
            sent(OTHER_PRODUCER, 0, "late"),
            sent(PRODUCER, 5, "shared-5"),
        ];
        let first = Replica::holding(one, 0, &with(shared(0..5), &turned));
        let comparison = compared(&first, &second, Options::default());
        assert_eq!(comparison.outcome(), Outcome::SameRecordsOtherOffsets);
    });
}

/// The same producer and sequence with other content is not the same record.
#[test]
fn a_sequence_used_twice_is_two_records() {
    in_all_formats(|one, two| {
        let first = Replica::holding(one, 0, &with(shared(0..3), &[sent(PRODUCER, 3, "x")]));
        let second = Replica::holding(two, 0, &with(shared(0..3), &[sent(PRODUCER, 3, "y")]));
        let comparison = compared(&first, &second, Options::default());
        assert_eq!(comparison.outcome(), Outcome::BothHaveMore);
        assert_eq!(
            found(&comparison),
            [
                (0, 3, Found::WithOtherContent(3)),
                (1, 3, Found::WithOtherContent(3))
            ]
        );
    });
}

/// A follower that is only behind lacks what the leader has, and has nothing
/// of its own.
#[test]
fn a_follower_that_is_behind_has_nothing_of_its_own() {
    in_all_formats(|one, two| {
        let leader = Replica::holding(one, 0, &shared(0..9)).with_mark(7);
        let follower = Replica::holding(two, 0, &shared(0..6)).with_mark(6);
        let comparison = compared(&leader, &follower, Options::default());
        assert_eq!(comparison.outcome(), Outcome::OneHasMore(0));
        assert_eq!(comparison.first_difference, Some(6));
        let counts = comparison.sides[0].counts;
        assert_eq!((counts.only_here, counts.missing_below_a_mark), (3, 1));
        let other_way = compared(&follower, &leader, Options::default());
        assert_eq!(other_way.outcome(), Outcome::OneHasMore(1));
    });
}

/// Retention took the first records of one side. They are not missing: its log
/// starts later.
#[test]
fn a_log_that_starts_later_lacks_nothing() {
    in_all_formats(|one, two| {
        let long = Replica::holding(one, 0, &shared(0..9));
        let short = Replica::holding(two, 0, &shared(0..9));
        for name in std::fs::read_dir(short.path()).unwrap() {
            let name = name.unwrap().path();
            let stem = name.file_name().unwrap().to_str().unwrap().to_owned();
            if stem.starts_with(&vtop_log::segment_stem(0)) {
                std::fs::remove_file(name).unwrap();
            }
        }
        let comparison = compared(&long, &short, Options::default());
        // Deleting the long one would lose its older records.
        assert_eq!(comparison.outcome(), Outcome::SameWhereCompared);
        assert_eq!(comparison.keep(), [true, false]);
        assert_eq!(comparison.uncompared(0).older, 4);
        assert_eq!(comparison.uncompared(1), Uncompared::default());
        let other_way = compared(&short, &long, Options::default());
        assert_eq!(other_way.outcome(), Outcome::SameWhereCompared);
        assert_eq!(other_way.keep(), [false, true]);
        assert_eq!((comparison.compared_from, comparison.same), (4, 5));
        assert_eq!(comparison.sides[0].not_compared, 4);
        assert_eq!(comparison.sides[1].not_compared, 0);
        assert_eq!(comparison.sides[0].counts.missing_there(), 0);
    });
}

/// A record of its own producer, so that a log can start at any of them.
fn apart(n: u64) -> LogRecord {
    sent(Uuid::from_u128(0xD000 + u128::from(n)), 0, "apart")
}

fn all_apart(offsets: std::ops::Range<u64>) -> Vec<LogRecord> {
    offsets.map(apart).collect()
}

/// Safety: two logs without a common offset say nothing about each other.
/// Neither can stand in for the other, also if one of them is empty.
#[test]
fn logs_without_a_common_offset_are_not_compared() {
    in_all_formats(|one, two| {
        let early = Replica::holding(one, 0, &all_apart(0..6));
        // After a gap, right behind it, and with no record at all.
        for (from, to, between) in [(9, 12, Some((6, 9))), (6, 9, None), (6, 6, None)] {
            let late = Replica::holding(two, from, &all_apart(from..to));
            for (a, b) in [(&early, &late), (&late, &early)] {
                let comparison = compared(a, b, Options::default());
                assert_eq!(comparison.outcome(), Outcome::NoOffsetInCommon);
                assert_eq!(comparison.keep(), [true, true]);
                assert_eq!(comparison.same, 0);
                assert_eq!(comparison.between(), between);
            }
        }
    });
}

/// One side no longer has offsets 0 to 3 and got the record of offset 2 again.
/// The other side has it there still, so it is not missing. But retention
/// deletes it there first, so the short log is not to go either.
#[test]
fn a_record_is_found_among_the_older_ones_of_the_other_log() {
    in_all_formats(|one, two| {
        let short = Replica::holding(one, 4, &with(all_apart(4..8), &[apart(2)]));
        let long = Replica::holding(two, 0, &all_apart(0..8));
        for held_records in [1, 1_000] {
            let options = Options {
                held_records,
                ..Options::default()
            };
            let comparison = compared(&short, &long, options);
            assert_eq!(found(&comparison), [(0, 8, Found::AtAnotherOffset(2))]);
            assert_eq!(comparison.outcome(), Outcome::SameRecordsOtherOffsets);
            assert_eq!(comparison.uncompared(0).only_among_older_there, 1);
            assert_eq!(comparison.keep(), [true, true]);
        }
        // Not if the other log has it in the common part as well.
        let long = Replica::holding(two, 0, &with(all_apart(0..8), &[apart(20), apart(8)]));
        let short = Replica::holding(one, 4, &with(all_apart(4..8), &[apart(8), apart(20)]));
        let comparison = compared(&short, &long, Options::default());
        assert_eq!(comparison.outcome(), Outcome::SameRecordsOtherOffsets);
        assert_eq!(comparison.keep(), [false, true]);
    });
}

/// Safety: "the same" means that either directory can go. Whatever one side
/// has and the comparison did not look at takes that word away.
#[test]
fn the_same_is_said_only_if_there_is_nothing_else() {
    let one = Replica::holding(true, 0, &shared(0..6)).with_mark(6);
    let two = Replica::holding(true, 0, &shared(0..6)).with_mark(5);
    let same = compared(&one, &two, Options::default());
    assert_eq!(same.outcome(), Outcome::Same);
    assert_eq!(same.keep(), [false, false]);
    for side in [0, 1] {
        let only_this = [side == 0, side == 1];
        let mut other = same.clone();
        other.sides[side].behind_the_commit = Some(BehindTheCommit {
            from: 6,
            records: 1,
            torn_bytes: 0,
        });
        assert_eq!(other.outcome(), Outcome::SameWhereCompared);
        assert_eq!(other.keep(), only_this);
        let mut other = same.clone();
        other.sides[side].unfinished_retention = Some(4);
        assert_eq!(other.outcome(), Outcome::SameWhereCompared);
        assert_eq!(other.keep(), only_this);
        let mut other = same.clone();
        other.sides[side].mark = Mark::Stored(8);
        assert_eq!(other.acknowledged_in_neither(), Some((6, 8)));
        assert_eq!(other.outcome(), Outcome::SameWhereCompared);
        assert_eq!(other.keep(), [true, true]);
        let mut other = same.clone();
        other.sides[side].in_use = Some("a test".to_owned());
        assert_eq!(other.outcome(), Outcome::NotAllRead);
        assert_eq!(other.keep(), [true, true]);
    }
}

/// The markers that leaders write are no client's records.
#[test]
fn a_leaders_marker_is_not_a_missing_record() {
    let one = Replica::holding(true, 0, &with(shared(0..3), &[marker(5)]));
    let two = Replica::holding(true, 0, &with(shared(0..3), &[marker(6)]));
    let comparison = compared(&one, &two, Options::default());
    assert_eq!(comparison.outcome(), Outcome::SameRecordsOtherOffsets);
    assert_eq!(comparison.sides[0].counts.epoch_markers, 1);
    assert_eq!(comparison.sides[0].counts.missing_there(), 0);
    assert!(comparison.differences.iter().all(|d| d.epoch_marker));
}

/// Safety: whatever could not be read makes the result "not known", also if
/// all that was read is the same. And a record of the other side at an offset
/// that could not be read is not called missing.
#[test]
fn what_could_not_be_read_is_never_the_same() {
    type Damage = fn(&Replica);
    let damages: [(&str, Damage); 9] = [
        ("a record in a sealed segment", |replica| {
            let path = replica.file(&format!("{}.segment", vtop_log::segment_stem(0)));
            let mut bytes = std::fs::read(&path).unwrap();
            let last = bytes.len() - 1;
            bytes[last] ^= 0xFF;
            std::fs::write(path, bytes).unwrap();
        }),
        ("a missing segment", |replica| {
            let path = replica.file(&format!("{}.segment", vtop_log::segment_stem(4)));
            std::fs::remove_file(path).unwrap();
        }),
        ("a missing commit boundary", |replica| {
            let path = replica.file(&format!("{}.commit", vtop_log::segment_stem(8)));
            std::fs::remove_file(path).unwrap();
        }),
        ("a missing newest file", |replica| {
            let path = replica.file(&format!("{}.active", vtop_log::segment_stem(8)));
            std::fs::remove_file(path).unwrap();
        }),
        ("the mark", |replica| {
            std::fs::write(replica.file("committed-floor"), b"damaged").unwrap();
        }),
        ("the other entry of the mark", |replica| {
            let mut bytes = std::fs::read(replica.file("committed-floor")).unwrap();
            let last = bytes.len() - 1;
            bytes[last] = 7;
            std::fs::write(replica.file("committed-floor"), bytes).unwrap();
        }),
        ("what is behind the last commit", |replica| {
            let path = replica.file(&format!("{}.active", vtop_log::segment_stem(8)));
            let mut bytes = std::fs::read(&path).unwrap();
            bytes.extend([7; 40]);
            std::fs::write(path, bytes).unwrap();
        }),
        ("the epoch history", |replica| {
            std::fs::write(replica.file("fencing-epochs"), b"something else").unwrap();
        }),
        ("the kept dispute", |replica| {
            std::fs::write(replica.file("fencing-epochs.kept-dispute"), [7; 400]).unwrap();
        }),
    ];
    for v2 in [false, true] {
        for (what, damage) in damages {
            let whole = Replica::holding(v2, 0, &shared(0..10)).with_mark(10);
            let damaged = Replica::holding(v2, 0, &shared(0..10)).with_mark(10);
            damage(&damaged);
            for (one, two) in [(&whole, &damaged), (&damaged, &whole)] {
                let comparison = compared(one, two, Options::default());
                assert_eq!(comparison.outcome(), Outcome::NotAllRead, "{what}");
                assert!(comparison.differences.is_empty(), "{what}");
                let problems = comparison.sides.iter().map(|side| side.problems.len());
                assert!(problems.sum::<usize>() > 0, "{what}");
            }
        }
    }
}

/// The files beside the log are shown, and nothing in them is mended.
#[test]
fn the_files_beside_the_log_are_read_as_they_are() {
    let replica = Replica::holding(false, 0, &shared(0..5)).with_epochs(&[(1, 0), (3, 2)]);
    let dispute = KeptDisputeRecord {
        fence_epoch: 4,
        from: 3,
        suffix_epoch: 3,
        caller_tail: 0,
    };
    replica.journal().record_kept_dispute(dispute).unwrap();
    std::fs::write(replica.file("fencing-epochs.broken"), "a write failed").unwrap();
    // A torn entry, which an open cuts.
    let mut journal = std::fs::read(replica.file("fencing-epochs")).unwrap();
    journal.extend([1, 2, 3]);
    std::fs::write(replica.file("fencing-epochs"), journal).unwrap();
    let other = Replica::holding(false, 0, &shared(0..5));

    let comparison = compared(&replica, &other, Options::default());
    let side = &comparison.sides[0];
    assert_eq!(side.kept_dispute, Some(dispute));
    assert_eq!(side.broken_history.as_deref(), Some("a write failed"));
    let history: Vec<_> = side
        .history
        .iter()
        .map(|e| (e.epoch, e.start_offset))
        .collect();
    assert_eq!(history, [(1, 0), (3, 2)]);
    assert_eq!(comparison.sides[1].mark, Mark::None);
    assert_eq!(comparison.histories, Lineage::Unknown);
    assert_eq!(comparison.outcome(), Outcome::Same);
}

/// How many records are held at a time changes nothing in the result.
#[test]
fn the_result_does_not_depend_on_what_is_held_in_memory() {
    let one = with(
        shared(0..5),
        &(0..20)
            .map(|n| sent(OTHER_PRODUCER, n, &format!("a-{n}")))
            .collect::<Vec<_>>(),
    );
    // Some of them sent again, in between others.
    let mut two = shared(0..12);
    for n in 0..8 {
        two.push(sent(OTHER_PRODUCER, n, &format!("a-{n}")));
        two.push(sent(Uuid::from_u128(0xB3), n, "of the second"));
    }
    let (one, two) = (
        Replica::holding(false, 0, &one),
        Replica::holding(true, 0, &two),
    );
    let of = |held_records| {
        let options = Options {
            held_records,
            ..Options::default()
        };
        let comparison = compared(&one, &two, options);
        let counts = comparison.sides.each_ref().map(|side| side.counts);
        (found(&comparison), counts)
    };
    let at_once = of(1_000);
    assert_eq!(at_once.1[0].at_another_offset, 8);
    assert_eq!(at_once.1[0].only_here, 12);
    assert_eq!(at_once.1[1].only_here, 7 + 8);
    for held in [0, 1, 2, 3, 7] {
        assert_eq!(of(held), at_once, "{held} held");
    }
}

/// The list goes on where it stopped, and each record is on it once.
#[test]
fn a_long_list_goes_on_where_it_stopped() {
    let other = |value: &'static str| (0..10).map(move |n| sent(OTHER_PRODUCER, n, value));
    let one = Replica::holding(
        true,
        0,
        &with(shared(0..2), &other("a").collect::<Vec<_>>()),
    );
    let two = Replica::holding(
        true,
        0,
        &with(shared(0..2), &other("b").collect::<Vec<_>>()),
    );
    let all = found(&compared(&one, &two, Options::default()));
    assert_eq!(all.len(), 20);
    for limit in [1, 2, 3, 7, 19, 20] {
        let (mut listed, mut from_offset) = (Vec::new(), 0);
        loop {
            let options = Options {
                limit,
                from_offset,
                ..Options::default()
            };
            let comparison = compared(&one, &two, options);
            assert_eq!(comparison.sides[0].counts.missing_there(), 10);
            listed.extend(found(&comparison));
            match comparison.list_goes_on_from {
                Some(next) => from_offset = next,
                None => break,
            }
        }
        assert_eq!(listed, all, "limit {limit}");
    }
}

#[test]
fn directories_that_are_not_two_replicas_are_refused() {
    let one = Replica::holding(false, 0, &shared(0..3));
    let other_range = Replica::of(Uuid::from_u128(0xC2), false, 0, &shared(0..3));
    let empty = tempfile::tempdir().unwrap();
    let with_one = |two: &Path| compare(&Env::real(), [one.path(), two], Options::default());
    assert!(matches!(
        with_one(other_range.path()),
        Err(Refusal::OtherRange(_))
    ));
    assert!(matches!(with_one(empty.path()), Err(Refusal::NoLog { .. })));
    assert!(matches!(
        with_one(&empty.path().join("nowhere")),
        Err(Refusal::CannotList { .. })
    ));
}
