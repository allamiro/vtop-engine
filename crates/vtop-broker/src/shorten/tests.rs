use super::*;
use crate::replication::network::{resolve_v1_identities, CatchUpRead, LeaderLineage};
use crate::replication::{ClusterCommittedOffset, InProcessFollower, InProcessReplicaSet};
use crate::{LocalBroker, MetaFencingEpoch};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use vtop_log::sim::{FaultPlan, SimStorage, TraceEntry, TraceKind};
use vtop_log::{
    KeyRange, RangeLineage, RetentionPolicy, SegmentConfig, SegmentConfigV2, SegmentDescriptor,
    SegmentDescriptorV2,
};
use vtop_protocol::{
    Durability, ErrorCode, Message, ProduceOutcome, ProduceRecord, ProduceRequest, RangeIdentity,
    ReplicaAppendRequest, Role, WireFrame,
};

const DIR: &str = "/node";
const JOURNAL: &str = "/node/epochs";
const FENCE: u64 = 18;
const LEADER: Uuid = Uuid::from_u128(0xA1);
const FORMATS: [SegmentFormat; 2] = [SegmentFormat::V1, SegmentFormat::V2];
/// The producers of a test that only fill the journal are counted from here.
const FILLERS: u128 = 1_000_000;

fn producer(number: u128) -> Uuid {
    Uuid::from_u128(number)
}

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn disk() -> SimStorage {
    let disk = SimStorage::new();
    disk.create_dir_all(Path::new(DIR));
    disk
}

/// The log on `disk`, in segments of 50 records.
fn log(disk: &SimStorage, format: SegmentFormat) -> SegmentSet {
    let env = disk.env(1);
    if let Some(log) = SegmentSet::open_in(&env, DIR).unwrap() {
        return log;
    }
    let range = range();
    let lineage = RangeLineage {
        range_id: range.range_id,
        generation: range.range_generation,
        key_range: KeyRange::full(),
        parents: Vec::new(),
    };
    let created = match format {
        SegmentFormat::V1 => SegmentSet::create_in(
            &env,
            DIR,
            SegmentDescriptor {
                segment_id: Uuid::from_u128(0xD1),
                topic: range.topic,
                topic_epoch: range.topic_epoch,
                lineage,
                base_offset: 0,
            },
            SegmentConfig {
                max_segment_records: 50,
                ..SegmentConfig::default()
            },
        ),
        SegmentFormat::V2 => SegmentSet::create_v2_in(
            &env,
            DIR,
            SegmentDescriptorV2 {
                segment_id: Uuid::from_u128(0xD1),
                topic: range.topic,
                topic_epoch: range.topic_epoch,
                lineage,
                base_offset: 0,
                segment_generation: 0,
                creation_node_id: LEADER,
                creation_fencing_epoch: FENCE,
            },
            SegmentConfigV2 {
                max_segment_records: 50,
                ..SegmentConfigV2::default()
            },
        ),
    };
    created.unwrap()
}

/// The journal on `disk`, with room for `room` entries.
fn journal(disk: &SimStorage, room: u64) -> ProducerEpochJournal {
    let mut journal = ProducerEpochJournal::open_in(&disk.env(1), JOURNAL).unwrap();
    journal.limit = EPOCH_HEADER_BYTES + room * EPOCH_ENTRY_BYTES;
    journal
}

fn follower(
    disk: &SimStorage,
    format: SegmentFormat,
    room: u64,
    mark: &ClusterCommittedOffset,
) -> Arc<InProcessFollower> {
    follower_seeing(MetaFencingEpoch::new(FENCE), disk, format, room, mark)
}

fn follower_seeing(
    lease: MetaFencingEpoch,
    disk: &SimStorage,
    format: SegmentFormat,
    room: u64,
    mark: &ClusterCommittedOffset,
) -> Arc<InProcessFollower> {
    let follower = InProcessFollower::new(
        Uuid::from_u128(0xF1),
        log(disk, format),
        journal(disk, room),
        range(),
        FENCE,
        lease,
        mark.clone(),
    );
    Arc::new(follower.unwrap())
}

fn leader(
    disk: &SimStorage,
    format: SegmentFormat,
    room: u64,
    mark: &ClusterCommittedOffset,
    followers: &[Arc<InProcessFollower>],
) -> Arc<LocalBroker> {
    let lease = MetaFencingEpoch::new(FENCE);
    leader_seeing(lease, disk, format, room, mark, followers)
}

fn leader_seeing(
    lease: MetaFencingEpoch,
    disk: &SimStorage,
    format: SegmentFormat,
    room: u64,
    mark: &ClusterCommittedOffset,
    followers: &[Arc<InProcessFollower>],
) -> Arc<LocalBroker> {
    let leader = LocalBroker::with_replication(
        log(disk, format),
        journal(disk, room),
        range(),
        FENCE,
        lease,
        LEADER,
        Some(mark.clone()),
        Some(Arc::new(InProcessReplicaSet::new(followers.to_vec()))),
    );
    Arc::new(leader.unwrap())
}

fn record() -> Vec<ProduceRecord> {
    vec![ProduceRecord {
        timestamp_millis: 1_000,
        key: b"k".to_vec(),
        value: b"v".to_vec(),
    }]
}

/// One record, acknowledged at a quorum, or why it is not.
fn produce(
    leader: &LocalBroker,
    producer: Uuid,
    epoch: u64,
    sequence: u64,
) -> Result<ProduceOutcome, (ErrorCode, String)> {
    let request = ProduceRequest {
        range: range(),
        fencing_epoch: FENCE,
        producer_id: producer,
        producer_epoch: epoch,
        first_sequence: sequence,
        durability: Durability::Quorum,
        records: record(),
    };
    let frame = WireFrame {
        request_id: 1,
        stream_id: 1,
        message: Message::ProduceRequest(request),
    };
    match leader.handle(Role::Producer, frame).message {
        Message::ProduceResponse(response) => Ok(response.outcomes[0].clone()),
        Message::Error(error) => Err((error.code, error.message)),
        other => panic!("{other:?}"),
    }
}

/// What a leader sends a follower for one record at `offset`.
fn append(producer: Uuid, epoch: u64, sequence: u64, offset: u64) -> ReplicaAppendRequest {
    ReplicaAppendRequest {
        range: range(),
        fencing_epoch: FENCE,
        leader_node_id: LEADER,
        expected_base_offset: offset,
        producer_id: producer,
        producer_epoch: epoch,
        first_sequence: sequence,
        records: record(),
    }
}

/// Every record the log of a v1 leader has, with its producer and epoch. Panics
/// if it cannot name one: then no follower gets past that record.
fn named_records(leader: &LocalBroker) -> Vec<(u64, Uuid, u64)> {
    let mut state = leader.state.lock().unwrap();
    let (mut offset, tip) = (state.segment.base_offset(), state.segment.next_offset());
    let producers = state.producer_epochs.producers();
    let mut found = Vec::new();
    while offset < tip {
        let read = state.segment.fetch_through(offset, 1 << 20, 1_000, tip);
        let read = read.unwrap();
        let named = resolve_v1_identities(&read.records, &producers)
            .unwrap_or_else(|offset| panic!("nobody can name the producer of record {offset}"));
        found.extend(named.iter().map(|held| {
            let record = &held.record;
            (held.offset, record.producer_id, record.producer_epoch)
        }));
        offset = read.next_offset;
    }
    found
}

/// Keep only the segment that is written to.
const LITTLE: Option<RetentionPolicy> = Some(RetentionPolicy { max_total_bytes: 1 });

/// What the journal has, without what is leaving.
fn held<K: KeepsJournal>(replica: &K) -> Vec<(Uuid, u64)> {
    let mut held = replica.held(|held| held.journal.producers());
    held.sort_unstable();
    held
}

fn named_after<K: KeepsJournal>(replica: &K, producer: Uuid) -> Vec<u64> {
    replica.held(|held| held.journal.newer_than(producer, 0).collect())
}

fn entries<K: KeepsJournal>(replica: &K) -> u64 {
    replica.held(|held| held.journal.holds())
}

/// A pass now, whether it is time or not.
fn shorten_now<K: KeepsJournal>(replica: &Arc<K>) -> u64 {
    replica.held(|held| held.journal.plan = Plan::default());
    shorten(&Arc::downgrade(replica))
}

/// The point of it: more than three times as many producers as the journal has
/// room for, each a Kafka client that starts, writes and is gone. All of them
/// are acknowledged by all three replicas.
#[test]
fn more_producers_than_the_limit_are_taken() {
    const ROOM: u64 = 600;
    for format in FORMATS {
        let mark = ClusterCommittedOffset::new(0);
        let disks: [_; 3] = std::array::from_fn(|_| disk());
        let followers = [&disks[1], &disks[2]].map(|disk| follower(disk, format, ROOM, &mark));
        let leader = leader(&disks[0], format, ROOM, &mark, &followers);
        leader.set_retention(LITTLE);
        for follower in &followers {
            follower.set_retention(LITTLE);
        }
        for number in 0..2_000 {
            let answer = produce(&leader, producer(number), 0, 0);
            assert!(answer.is_ok(), "{format:?} producer {number}: {answer:?}");
            if number % 20 == 0 {
                shorten(&Arc::downgrade(&leader));
                for follower in &followers {
                    shorten(&Arc::downgrade(follower));
                }
            }
        }
        for follower in &followers {
            assert_eq!(follower.next_offset(), 2_000);
            assert!(entries(&**follower) < ROOM);
        }
        if format == SegmentFormat::V2 {
            assert_eq!(entries(&*leader), 0, "nothing to protect, nothing written");
        }
    }
}

/// A v2 journal that an older release filled with epochs of 0: a producer with
/// an epoch above it is refused, until one pass has made room.
#[test]
fn a_full_v2_journal_of_an_older_release_makes_room() {
    const ROOM: u64 = 60;
    let disk = disk();
    let mut old = journal(&disk, ROOM);
    for number in 0..u128::from(ROOM) {
        old.accept(producer(FILLERS + number), 0).unwrap();
    }
    drop(old);
    let mark = ClusterCommittedOffset::new(0);
    let follower = follower(&disk, SegmentFormat::V2, ROOM, &mark);
    let (_, refused) = follower
        .apply_append(&append(producer(1), 1, 0, 0))
        .unwrap_err();
    assert!(refused.contains("size ceiling"), "{refused}");
    assert_eq!(shorten(&Arc::downgrade(&follower)), ROOM);
    follower
        .apply_append(&append(producer(1), 1, 0, 0))
        .unwrap();
    assert_eq!(held(&*follower), [(producer(1), 1)]);
}

/// A producer's older sessions stay refused after a pass: by the replica as it
/// is, after a restart, by the next leader, and by a follower whose leader does
/// not know better. Also when retention has taken all its records.
#[test]
fn a_replaced_session_stays_refused() {
    const ROOM: u64 = 400;
    let session = producer(7);
    for format in FORMATS {
        let mark = ClusterCommittedOffset::new(0);
        let disks: [_; 2] = std::array::from_fn(|_| disk());
        let second = follower(&disks[1], format, ROOM, &mark);
        let first = leader(&disks[0], format, ROOM, &mark, &[Arc::clone(&second)]);
        first.set_retention(LITTLE);
        second.set_retention(LITTLE);
        // Too far apart for a v1 follower to try every epoch in between.
        for epoch in [0, 1_000, 5_000] {
            produce(&first, session, epoch, 0).unwrap();
        }
        for number in 0..210 {
            produce(&first, producer(FILLERS + number), 1, 0).unwrap();
        }
        assert_eq!(named_after(&*first, session), [1_000, 5_000]);
        let replaced = if format == SegmentFormat::V1 { 2 } else { 1 };
        assert_eq!(shorten(&Arc::downgrade(&first)), replaced, "{format:?}");
        assert_eq!(shorten(&Arc::downgrade(&second)), replaced, "{format:?}");
        assert_eq!(named_after(&*first, session), [5_000]);
        assert_eq!(entries(&*first), 211);

        let refused = |leader: &LocalBroker, when: &str| {
            for epoch in [0, 1_000, 4_999] {
                let (code, _) = produce(leader, session, epoch, 1).unwrap_err();
                assert_eq!(code, ErrorCode::Fenced, "{format:?} {epoch} {when}");
            }
        };
        let tip = second.next_offset();
        for epoch in [0, 1_000, 4_999] {
            let stale = append(session, epoch, 1, tip);
            assert!(second.apply_append(&stale).is_err(), "{format:?} {epoch}");
        }
        assert_eq!(second.next_offset(), tip);
        refused(&first, "as it is");
        drop(first);
        drop(second);
        let second = follower(&disks[1], format, ROOM, &mark);
        let first = leader(&disks[0], format, ROOM, &mark, &[second]);
        refused(&first, "after a restart");
        drop(first);
        let second = follower(&disks[0], format, ROOM, &mark);
        let first = leader(&disks[1], format, ROOM, &mark, &[second]);
        refused(&first, "by the next leader");
        produce(&first, session, 5_000, 1).unwrap();
        produce(&first, session, 5_001, 0).unwrap();
    }
}

/// A v1 follower needs a replaced epoch as long as the records of the newer one
/// can still be cut: then the older one is the newest that its log holds, and
/// what tells it that a session is stale.
#[test]
fn a_replaced_epoch_stays_until_the_newer_one_is_committed() {
    let disk = disk();
    let mark = ClusterCommittedOffset::new(0);
    let follower = follower(&disk, SegmentFormat::V1, 40, &mark);
    let session = producer(7);
    let send =
        |epoch, sequence, offset| follower.apply_append(&append(session, epoch, sequence, offset));
    send(1_000, 0, 0).unwrap();
    mark.advance_to(1);
    send(5_000, 0, 1).unwrap();
    // Not enough for a second segment: a cut goes no deeper than the last.
    for number in 0..30 {
        let filler = append(producer(FILLERS + number), 1, 0, 2 + number as u64);
        follower.apply_append(&filler).unwrap();
    }
    assert_eq!(shorten_now(&follower), 0, "the record at 1 can be cut");
    assert_eq!(named_after(&*follower, session), [1_000, 5_000]);

    follower.truncate_to(1).unwrap();
    let (code, _) = send(5, 0, 1).unwrap_err();
    assert_eq!(code, ErrorCode::Fenced, "the log holds epoch 1000");

    send(5_000, 0, 1).unwrap();
    mark.advance_to(2);
    assert_eq!(shorten_now(&follower), 1);
    assert_eq!(named_after(&*follower, session), [5_000]);
    let (code, _) = send(5, 0, 2).unwrap_err();
    assert_eq!(code, ErrorCode::Fenced, "the log holds epoch 5000");
}

/// A producer that comes back after its entry went: a record that it sends
/// again is the one it was, although retention took it, and its next one is
/// new. In a v1 journal it has an entry again.
#[test]
fn a_producer_that_comes_back_is_not_acknowledged_twice() {
    let back = producer(7);
    for format in FORMATS {
        let mark = ClusterCommittedOffset::new(0);
        let disks: [_; 2] = std::array::from_fn(|_| disk());
        let second = follower(&disks[1], format, 400, &mark);
        let first = leader(&disks[0], format, 400, &mark, &[Arc::clone(&second)]);
        first.set_retention(LITTLE);
        second.set_retention(LITTLE);
        let written = produce(&first, back, 0, 0).unwrap();
        for number in 0..210 {
            produce(&first, producer(FILLERS + number), 0, 0).unwrap();
        }
        shorten(&Arc::downgrade(&first));
        shorten(&Arc::downgrade(&second));
        assert!(first.held(|held| held.log.base_offset()) > 0, "it is gone");
        assert!(!held(&*first).contains(&(back, 0)));

        let again = produce(&first, back, 0, 0).unwrap();
        assert!(again.duplicate, "{format:?}");
        assert_eq!(again.offset, written.offset);
        assert_eq!(second.next_offset(), 211);
        let next = produce(&first, back, 0, 1).unwrap();
        assert_eq!((next.offset, next.duplicate), (211, false));
        assert_eq!(second.next_offset(), 212);
        let known = held(&*first).contains(&(back, 0));
        assert_eq!(known, format == SegmentFormat::V1);
    }
}

/// While a pass runs, producers whose entries it takes out come back, one with
/// the same epoch and one with a newer one, and others start. The new file has
/// them all, and the next start reads it.
#[test]
fn what_comes_during_a_pass_is_in_the_new_file() {
    let disk = disk();
    let mark = ClusterCommittedOffset::new(0);
    let mut old = journal(&disk, 1_000);
    for number in 0..500 {
        old.accept(producer(number), 0).unwrap();
    }
    drop(old);
    let leader = leader(&disk, SegmentFormat::V1, 1_000, &mark, &[]);
    let mut pass = begin(&*leader).unwrap().expect("it is time");
    let read = pass.read().unwrap();
    assert_eq!(read.len(), 500);
    let stay = leader.held(|held| Pass::sift(held, read)).unwrap();
    assert!(stay.is_empty(), "the log has a record of none of them");

    produce(&leader, producer(3), 0, 0).unwrap();
    produce(&leader, producer(4), 2, 0).unwrap();
    produce(&leader, producer(5_000), 0, 0).unwrap();
    // More than are written under the lock.
    let many: Vec<_> = (6_000..6_100).map(producer).collect();
    for producer in &many {
        produce(&leader, *producer, 0, 0).unwrap();
    }
    pass.write(&stay).unwrap();
    let Finish::Write(since) = leader.held(|held| pass.finish(held)).unwrap() else {
        panic!("too many for the lock");
    };
    produce(&leader, producer(5_001), 0, 0).unwrap();
    pass.write(&since).unwrap();
    let Finish::Done(went) = leader.held(|held| pass.finish(held)).unwrap() else {
        panic!("one is left");
    };
    assert_eq!(went, 498);
    let mut expected = vec![
        (producer(3), 0),
        (producer(4), 2),
        (producer(5_000), 0),
        (producer(5_001), 0),
    ];
    expected.extend(many.iter().map(|producer| (*producer, 0)));
    assert_eq!(held(&*leader), expected);
    assert_eq!(entries(&*leader), 105, "producer 4 has two");
    produce(&leader, producer(5_002), 0, 0).unwrap();
    expected.insert(4, (producer(5_002), 0));
    drop(leader);
    let mut reopened = journal(&disk, 1_000).producers();
    reopened.sort_unstable();
    assert_eq!(reopened, expected);
}

/// Right after a pass on a follower it becomes the leader. It can name the
/// producer of every record its log still has, so it can send each of them to
/// a follower that lacks it.
#[test]
fn the_next_leader_names_every_record_it_still_has() {
    let mark = ClusterCommittedOffset::new(0);
    let disks: [_; 2] = std::array::from_fn(|_| disk());
    let v1 = SegmentFormat::V1;
    let second = follower(&disks[1], v1, 400, &mark);
    let first = leader(&disks[0], v1, 400, &mark, &[Arc::clone(&second)]);
    second.set_retention(LITTLE);
    for number in 0..220 {
        produce(&first, producer(FILLERS + number), 0, 0).unwrap();
    }
    drop(first);
    let went = shorten(&Arc::downgrade(&second));
    drop(second);
    let next = leader(&disks[1], v1, 400, &mark, &[]);
    let named = named_records(&next);
    assert_eq!(
        went,
        220 - named.len() as u64,
        "one record for each producer"
    );
    assert!(went > 0);
    for (offset, producer, _) in named {
        assert_eq!(producer, self::producer(FILLERS + u128::from(offset)));
    }
}

/// Without retention a v1 log keeps every record, so every entry stays, and
/// nothing is written over and over for that.
#[test]
fn a_v1_log_that_keeps_everything_keeps_every_entry() {
    let disk = disk();
    let mark = ClusterCommittedOffset::new(0);
    let leader = leader(&disk, SegmentFormat::V1, 100, &mark, &[]);
    for number in 0..60 {
        produce(&leader, producer(number), 0, 0).unwrap();
    }
    let weak = Arc::downgrade(&leader);
    assert_eq!(shorten(&weak), 0);
    assert_eq!(entries(&*leader), 60);
    let before = disk.op_count();
    leader.held(|held| held.journal.plan.from = 0);
    assert_eq!(shorten(&weak), 0);
    assert_eq!(disk.op_count(), before, "nothing has changed since");
}

/// How often a journal that only grows is looked through, from empty to full.
#[test]
fn a_journal_that_only_grows_is_looked_through_a_few_times() {
    let disk = disk();
    let mut journal = ProducerEpochJournal::open_in(&disk.env(1), JOURNAL).unwrap();
    let room = journal.room();
    let mut looked = Vec::new();
    let mut entries = WORTH_IT;
    while entries < room {
        looked.push(entries);
        journal.plan_after(0, entries);
        entries = journal.plan.from.max(entries + 1);
    }
    let before = |share: u64| looked.iter().filter(|at| **at < room / 100 * share).count();
    assert!(before(70) <= 9, "{looked:?}");
    assert!(looked
        .iter()
        .any(|at| *at / (room / 100) == 70 || *at / (room / 100) == 69));
    let work: u64 = looked.iter().filter(|at| **at < room / 10 * 9).sum();
    assert!(work < 6 * room, "{looked:?}");
}

/// Near the limit an entry or two make a pass due. After one that removed next
/// to nothing the next waits, so that 64 MiB are not written every ten seconds.
#[test]
fn near_the_limit_a_pass_in_vain_is_not_repeated_at_once() {
    let disk = disk();
    let mut journal = ProducerEpochJournal::open_in(&disk.env(1), JOURNAL).unwrap();
    let room = journal.room();
    for share in [70, 80, 90, 95, 99, 100] {
        let kept = room / 100 * share + 100;
        for went in [0, 1, kept / 17] {
            journal.plan_after(went, kept);
            let again = journal.plan.not_before.expect("it waits");
            assert!(again > Instant::now() + PAUSE / 2, "{share}% {went}");
        }
        journal.plan_after(kept / 16, kept);
        assert!(journal.plan.not_before.is_none(), "{share}%: worth it");
    }
    journal.plan_after(0, room / 2);
    assert!(journal.plan.not_before.is_none(), "the next is far away");

    // In a pass, not only in the plan.
    drop(journal);
    let full = journal_with(&SimStorage::new(), 24, 20);
    let bare = Bare::new(full, log(&self::disk(), SegmentFormat::V1));
    let weak = Arc::downgrade(&bare);
    assert_eq!(shorten(&weak), 0);
    bare.held(|held| held.journal.accept(producer(500), 1).unwrap());
    bare.held(|held| {
        held.journal.plan.from = 0;
        assert!(
            !held.journal.due(0, 0),
            "an entry came, but not five minutes"
        );
        held.journal.plan.not_before = Some(Instant::now());
        assert!(held.journal.due(0, 0));
    });
}

/// A journal with room for `room` entries and `count` that stay for ever.
fn journal_with(disk: &SimStorage, room: u64, count: u128) -> ProducerEpochJournal {
    disk.create_dir_all(Path::new(DIR));
    let mut journal = journal(disk, room);
    for number in 0..count {
        journal.accept(producer(FILLERS + number), 1).unwrap();
    }
    journal
}

/// A journal beside a log, as a replica keeps them.
struct Bare(Mutex<(ProducerEpochJournal, SegmentSet)>);

impl Bare {
    fn new(journal: ProducerEpochJournal, log: SegmentSet) -> Arc<Self> {
        Arc::new(Self(Mutex::new((journal, log))))
    }
}

impl KeepsJournal for Bare {
    fn held<T>(&self, work: impl FnOnce(Held<'_>) -> T) -> T {
        let mut state = self.0.lock().unwrap();
        let (journal, log) = &mut *state;
        work(Held {
            journal,
            log,
            format: SegmentFormat::V1,
            committed: 0,
            followed: None,
        })
    }

    fn reclaim(&self) -> bool {
        true
    }
}

/// Something that happens to a [`Bare`] just before a pass has its lock for the
/// time `at`, counted from 0.
struct Meddled<F> {
    bare: Arc<Bare>,
    happens: F,
    at: u64,
    held: AtomicU64,
}

impl<F: Fn(&Bare)> KeepsJournal for Meddled<F> {
    fn held<T>(&self, work: impl FnOnce(Held<'_>) -> T) -> T {
        if self.held.fetch_add(1, Ordering::SeqCst) == self.at {
            (self.happens)(&self.bare);
        }
        self.bare.held(work)
    }

    fn reclaim(&self) -> bool {
        true
    }
}

fn meddled<F: Fn(&Bare)>(bare: &Arc<Bare>, at: u64, happens: F) -> Arc<Meddled<F>> {
    Arc::new(Meddled {
        bare: Arc::clone(bare),
        happens,
        at,
        held: AtomicU64::new(0),
    })
}

/// The locks a pass over [`planted`] takes, in order: is the journal nearly
/// full, is a pass due, begin, judge, finish.
const JUDGE: u64 = 3;
const FINISH: u64 = 4;

/// Twelve producers that nothing needs, three that hold an epoch, and one of
/// these at its second.
fn planted() -> SimStorage {
    let disk = disk();
    let mut journal = journal(&disk, 24);
    for number in 0..12 {
        journal.accept(producer(number), 0).unwrap();
    }
    for number in 20..23 {
        journal.accept(producer(number), 6).unwrap();
    }
    journal.accept(producer(20), 7).unwrap();
    drop(journal);
    drop(log(&disk, SegmentFormat::V1));
    disk
}

const FENCES: [(Uuid, u64); 3] = [
    (Uuid::from_u128(20), 7),
    (Uuid::from_u128(21), 6),
    (Uuid::from_u128(22), 6),
];

fn sorted(journal: &ProducerEpochJournal) -> Vec<(Uuid, u64)> {
    let mut held = journal.producers();
    held.sort_unstable();
    held
}

/// Every operation and every byte of a pass is where the machine stops, and
/// where the disk refuses. The journal is then the one before or the one after,
/// it fences what it fenced, and it takes the next producer.
#[test]
fn a_crash_or_a_refusal_anywhere_in_a_pass_leaves_the_old_journal_or_the_new_one() {
    let base = planted().snapshot();
    let start = || {
        let disk = SimStorage::new();
        disk.restore(&base);
        let bare = Bare::new(journal(&disk, 24), log(&disk, SegmentFormat::V1));
        (disk, bare)
    };
    let (clean, bare) = start();
    let before = held(&*bare);
    let from = clean.op_count();
    assert_eq!(shorten(&Arc::downgrade(&bare)), 12);
    assert_eq!(held(&*bare), FENCES);
    let to = clean.op_count();

    let mut crashes: Vec<FaultPlan> = (from..to).map(FaultPlan::CrashBefore).collect();
    for write in clean.trace() {
        if write.kind == TraceKind::HandleWrite && write.index >= from {
            crashes.extend(
                (0..=write.len as usize).map(|byte_cut| FaultPlan::CrashDuringWrite {
                    op: write.index,
                    byte_cut,
                }),
            );
        }
    }
    let goes_on = |disk: &SimStorage, mut journal: ProducerEpochJournal, context: &str| {
        let was = sorted(&journal);
        assert!(was == before || was == FENCES, "{context}: {was:?}");
        assert!(journal.accept(producer(20), 6).is_err(), "{context}");
        journal.accept(producer(90), 0).unwrap();
        let mut expected = was;
        expected.push((producer(90), 0));
        assert_eq!(sorted(&journal), expected, "{context}");
        drop(journal);
        let reopened = ProducerEpochJournal::open_in(&disk.env(1), JOURNAL).unwrap();
        assert_eq!(sorted(&reopened), expected, "{context}");
    };
    for plan in crashes {
        let context = format!("{plan:?}");
        let (disk, bare) = start();
        disk.set_fault(plan);
        shorten(&Arc::downgrade(&bare));
        drop(bare);
        assert!(disk.has_crashed(), "{context}");
        disk.reboot();
        disk.set_fault(FaultPlan::None);
        goes_on(&disk, journal(&disk, 24), &context);
    }
    for op in from..to {
        for lasting in [false, true] {
            let kind = std::io::ErrorKind::StorageFull;
            let plan = if lasting {
                FaultPlan::FailOpsFrom { op, kind }
            } else {
                FaultPlan::FailOp { op, kind }
            };
            let context = format!("{plan:?}");
            let (disk, bare) = start();
            disk.set_fault(plan);
            shorten(&Arc::downgrade(&bare));
            disk.set_fault(FaultPlan::None);
            assert!(
                bare.held(|held| held.journal.plan.run.is_none()),
                "{context}: everything is put back"
            );
            let bare = Arc::into_inner(bare).unwrap();
            let (mut journal, log) = bare.0.into_inner().unwrap();
            // It still finds the disk ready when the next producer asks.
            journal.accept(producer(80), 1).unwrap();
            journal.accept(producer(80), 2).unwrap();
            let bare = Bare::new(journal, log);
            shorten_now(&bare);
            let mut expected = FENCES.to_vec();
            expected.push((producer(80), 2));
            assert_eq!(held(&*bare), expected, "{context}: the next pass");
            let reopened = ProducerEpochJournal::open_in(&disk.env(1), JOURNAL).unwrap();
            assert_eq!(sorted(&reopened), expected, "{context}");
        }
    }
}

/// After a refusal the pass is tried again, but not at once.
#[test]
fn a_pass_the_disk_refused_is_tried_again_later() {
    let disk = planted();
    let bare = Bare::new(journal(&disk, 24), log(&disk, SegmentFormat::V1));
    disk.set_fault(FaultPlan::FailOp {
        op: disk.op_count() + 6,
        kind: std::io::ErrorKind::StorageFull,
    });
    let weak = Arc::downgrade(&bare);
    assert_eq!(shorten(&weak), 0);
    assert_eq!(shorten(&weak), 0, "not at once");
    bare.held(|held| {
        let again = held.journal.plan.not_before.expect("later");
        assert!(again > Instant::now() + PAUSE / 2);
        held.journal.plan.not_before = Some(Instant::now());
    });
    assert_eq!(shorten(&weak), 12);
}

/// The journal is written anew in the middle of a pass, because the disk
/// refused a new producer: what the pass had judged is still in it, and the
/// pass does not put its file over it.
#[test]
fn a_journal_written_anew_meanwhile_ends_the_pass() {
    let disk = planted();
    let bare = Bare::new(journal(&disk, 24), log(&disk, SegmentFormat::V1));
    let mut pass = begin(&*bare).unwrap().unwrap();
    let read = pass.read().unwrap();
    let stay = bare.held(|held| Pass::sift(held, read)).unwrap();
    pass.write(&stay).unwrap();
    bare.held(|held| {
        held.journal.set_whole(false);
        held.journal.accept(producer(80), 1).unwrap();
    });
    assert!(bare.held(|held| pass.finish(held)).is_err());
    assert!(bare.held(|held| pass.discard(held)));
    while bare.held(|held| held.journal.put_back()) {}
    let now = held(&*bare);
    assert_eq!(now.len(), 12 + 3 + 1);
    let reopened = ProducerEpochJournal::open_in(&disk.env(1), JOURNAL).unwrap();
    assert_eq!(sorted(&reopened), now);
}

/// A role change opens the journal again in the middle of a pass. The pass of
/// the replica before touches neither file any more, and the new one has its
/// own.
#[test]
fn a_role_change_ends_the_pass_of_the_replica_before() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("epochs");
    let open = || {
        let mut journal = ProducerEpochJournal::open(&path).unwrap();
        journal.limit = EPOCH_HEADER_BYTES + 24 * EPOCH_ENTRY_BYTES;
        Bare::new(journal, log(&disk(), SegmentFormat::V1))
    };
    let before = open();
    before.held(|held| {
        for number in 0..12 {
            held.journal.accept(producer(number), 0).unwrap();
        }
        held.journal.accept(producer(20), 7).unwrap();
    });
    let mut old_pass = begin(&*before).unwrap().unwrap();
    let read = old_pass.read().unwrap();
    let stay = before.held(|held| Pass::sift(held, read)).unwrap();

    let after = open();
    let mut pass = begin(&*after).unwrap().unwrap();
    old_pass.write(&stay).unwrap();
    after.held(|held| held.journal.accept(producer(21), 6).unwrap());
    assert!(before.held(|held| old_pass.finish(held)).is_err());
    assert!(!before.held(|held| old_pass.discard(held)), "not its file");
    let read = pass.read().unwrap();
    let stay = after.held(|held| Pass::sift(held, read)).unwrap();
    pass.write(&stay).unwrap();
    let done = after.held(|held| pass.finish(held)).unwrap();
    assert!(matches!(done, Finish::Done(12)));
    let reopened = ProducerEpochJournal::open(&path).unwrap();
    assert_eq!(sorted(&reopened), [(producer(20), 7), (producer(21), 6)]);
}

/// An entry that the disk gives back damaged ends the pass: the file with it is
/// left for the operator to see, and is not replaced by one that hides it.
#[test]
fn a_damaged_entry_is_not_copied() {
    let disk = planted();
    let bare = Bare::new(journal(&disk, 24), log(&disk, SegmentFormat::V1));
    disk.corrupt(
        Path::new(JOURNAL),
        (EPOCH_HEADER_BYTES + 3 * EPOCH_ENTRY_BYTES + 20) as usize,
        1,
    );
    assert_eq!(shorten(&Arc::downgrade(&bare)), 0);
    assert_eq!(held(&*bare).len(), 15);
    assert!(ProducerEpochJournal::open_in(&disk.env(1), JOURNAL).is_err());
}

/// Everything the pass took out is back, and the next one does its work.
fn goes_on(bare: &Arc<Bare>, before: &[(Uuid, u64)]) {
    assert!(bare.held(|held| held.journal.plan.run.is_none()));
    assert_eq!(held(&**bare), before);
    assert_eq!(shorten_now(bare), 12);
    assert_eq!(held(&**bare), FENCES);
}

/// A panic in the middle of a pass: the journal is not under way for ever, and
/// no producer is missing.
#[test]
fn a_panic_ends_the_pass_and_not_the_shortening() {
    let disk = planted();
    let bare = Bare::new(journal(&disk, 24), log(&disk, SegmentFormat::V1));
    let before = held(&*bare);
    for at in [JUDGE, FINISH] {
        let replica = meddled(&bare, at, |_: &Bare| panic!("a defect"));
        assert_eq!(shorten(&Arc::downgrade(&replica)), 0);
        assert!(bare.held(|held| held.journal.plan.run.is_none()), "{at}");
        assert_eq!(held(&*bare), before, "{at}");
        bare.held(|held| held.journal.plan = Plan::default());
    }
    goes_on(&bare, &before);
}

/// A pass can fail because the disk is full, and stderr can be a file on the same
/// disk, or a pipe that nobody reads. The producers are back in memory before the
/// line about it, and passes can go on whatever becomes of that line.
#[test]
fn the_producers_are_back_before_the_line_about_a_failed_pass() {
    use std::sync::atomic::AtomicBool;
    let test = "shorten::tests::the_producers_are_back_before_the_line_about_a_failed_pass";
    if crate::without_stderr::child(test, "".as_ref()).is_none() {
        return;
    }
    let disk = planted();
    let bare = Bare::new(journal(&disk, 24), log(&disk, SegmentFormat::V1));
    let before = held(&*bare);
    let fails = AtomicBool::new(false);
    let replica = meddled(&bare, FINISH, |bare: &Bare| {
        let journal = &mut bare.0.lock().unwrap().0;
        assert!(journal.leaving().count() > 0);
        journal.spoil_the_shorter();
        fails.store(true, Ordering::SeqCst);
    });
    let went = crate::without_stderr::while_its_line_waits(
        || shorten(&Arc::downgrade(&replica)),
        || {
            fails.load(Ordering::SeqCst)
                && bare.held(|held| held.journal.plan.run.is_none())
                && held(&*bare) == before
        },
    );
    assert_eq!(went, 0);
    goes_on(&bare, &before);
}

/// Make a cut of the log to one record fail so that the range is left without a
/// tail. `cut` tries it, and says whether it failed and whether the log is
/// closed now.
fn close(disk: &SimStorage, mut cut: impl FnMut() -> (bool, bool)) {
    for step in 0..40 {
        disk.set_fault(FaultPlan::FailOpsFrom {
            op: disk.op_count() + step,
            kind: std::io::ErrorKind::StorageFull,
        });
        let (failed, closed) = cut();
        disk.set_fault(FaultPlan::None);
        assert!(failed, "the cut got through before the log closed");
        if closed {
            return;
        }
    }
    panic!("the log does not close");
}

/// A log on a disk of its own with a record of producers 0, 1 and 2, and what
/// it takes to close it.
fn log_with_records(disk: &SimStorage) -> SegmentSet {
    let mut log = log(disk, SegmentFormat::V1);
    for number in 0..3 {
        let record = vtop_log::LogRecord {
            producer_id: storage_producer_id(producer(number), 0),
            producer_epoch: 0,
            sequence: 0,
            timestamp_millis: 1,
            attributes: 0,
            key: Vec::new(),
            value: b"v".to_vec(),
        };
        log.append_group(&[record], vtop_log::Durability::Fsync, Uuid::from_u128(9))
            .unwrap();
    }
    log
}

/// A log without a tail answers no question about its producers. No pass begins
/// then, one under way ends, and the next one comes when the log is back.
#[test]
fn no_pass_while_the_log_is_closed() {
    for at in [0, JUDGE] {
        let (disk, log_disk) = (planted(), self::disk());
        let bare = Bare::new(journal(&disk, 24), log_with_records(&log_disk));
        let before = held(&*bare);
        let replica = meddled(&bare, at, |bare| {
            let log = &mut bare.0.lock().unwrap().1;
            close(&log_disk, || (log.truncate_to(1).is_err(), log.is_closed()));
        });
        assert_eq!(shorten(&Arc::downgrade(&replica)), 0);
        assert!(bare.held(|held| held.log.is_closed()));
        assert!(bare.held(|held| held.journal.plan.run.is_none()), "{at}");
        assert_eq!(held(&*bare), before, "{at}");
        assert_eq!(shorten_now(&bare), 0, "still closed");

        let mut state = bare.0.lock().unwrap();
        state.1.truncate_to(1).unwrap();
        assert!(state.1.is_settled());
        drop(state);
        assert_eq!(shorten_now(&bare), 11, "one record is left, of producer 0");
        assert_eq!(held(&*bare)[0], (producer(0), 0));
    }
}

/// An append fails at every one of its disk operations. The log can then have
/// the record on disk and say that it never had one of this producer. A pass
/// must not believe it: after a restart the record is there, and has to be
/// named. On a leader and on a follower.
#[test]
fn a_record_the_log_does_not_know_of_keeps_its_producer() {
    const ROOM: u64 = 24;
    let base = planted().snapshot();
    for leads in [true, false] {
        let mut came_back = 0;
        for step in 0.. {
            let disk = SimStorage::new();
            disk.restore(&base);
            let mark = ClusterCommittedOffset::new(0);
            // The producer is known, so that the first write is the log's.
            let mut known = journal(&disk, ROOM);
            known.accept(producer(50), 0).unwrap();
            drop(known);
            let (refused, went, fired);
            let fail = || {
                let op = disk.op_count() + step;
                let kind = std::io::ErrorKind::Other;
                disk.set_fault(FaultPlan::FailOp { op, kind });
                op
            };
            if leads {
                let replica = leader(&disk, SegmentFormat::V1, ROOM, &mark, &[]);
                let op = fail();
                refused = produce(&replica, producer(50), 0, 0).is_err();
                fired = disk.op_count() > op;
                disk.set_fault(FaultPlan::None);
                went = shorten_now(&replica);
            } else {
                let replica = follower(&disk, SegmentFormat::V1, ROOM, &mark);
                let op = fail();
                let request = append(producer(50), 0, 0, 0);
                refused = replica.apply_append(&request).is_err();
                fired = disk.op_count() > op;
                disk.set_fault(FaultPlan::None);
                went = shorten_now(&replica);
            }
            let next = leader(&disk, SegmentFormat::V1, ROOM, &mark, &[]);
            let named = named_records(&next);
            for (_, producer, epoch) in &named {
                assert_eq!((*producer, *epoch), (self::producer(50), 0));
            }
            if !fired {
                assert_eq!((refused, went, named.len()), (false, 12, 1));
                break;
            }
            if refused {
                came_back += named.len();
            }
        }
        assert!(came_back > 0, "a refused record is there after a restart");
    }
}

/// Producers come back between the judgement and the end of a pass, one of them
/// with a new epoch, and the machine stops anywhere after that. What was
/// accepted is in the journal that the next start finds.
#[test]
fn a_crash_at_the_end_loses_no_producer_that_came_back() {
    let base = planted().snapshot();
    let run = |plan: Option<FaultPlan>| {
        let disk = SimStorage::new();
        disk.restore(&base);
        let bare = Bare::new(journal(&disk, 24), log(&disk, SegmentFormat::V1));
        let returned = [(producer(3), 0), (producer(4), 9), (producer(80), 0)];
        let accepted = Mutex::new(Vec::new());
        let from = AtomicU64::new(0);
        let replica = meddled(&bare, FINISH, |bare| {
            from.store(disk.op_count(), Ordering::SeqCst);
            disk.set_fault(plan.unwrap_or(FaultPlan::None));
            for (producer, epoch) in returned {
                let journal = &mut bare.0.lock().unwrap().0;
                if journal.accept(producer, epoch).is_ok() {
                    accepted.lock().unwrap().push((producer, epoch));
                }
            }
        });
        shorten(&Arc::downgrade(&replica));
        drop(replica);
        drop(bare);
        let accepted = accepted.into_inner().unwrap();
        (disk, accepted, from.into_inner())
    };
    let (clean, accepted, from) = run(None);
    assert_eq!(accepted.len(), 3);
    let mut plans: Vec<FaultPlan> = (from..clean.op_count())
        .map(FaultPlan::CrashBefore)
        .collect();
    for write in clean.trace() {
        if write.kind == TraceKind::HandleWrite && write.index >= from {
            plans.extend(
                (0..=write.len as usize).map(|byte_cut| FaultPlan::CrashDuringWrite {
                    op: write.index,
                    byte_cut,
                }),
            );
        }
    }
    let mut all_three = 0;
    for plan in plans {
        let (disk, accepted, _) = run(Some(plan));
        assert!(disk.has_crashed(), "{plan:?}");
        disk.reboot();
        disk.set_fault(FaultPlan::None);
        let found = sorted(&journal(&disk, 24));
        for entry in accepted.iter().chain(&FENCES) {
            assert!(found.contains(entry), "{plan:?}: {entry:?} in {found:?}");
        }
        all_three += usize::from(accepted.len() == 3);
    }
    assert!(all_three > 100, "most stop in the end of the pass itself");
}

/// A follower that was away gets every record it lacks from a leader that has
/// just shortened its journal.
#[test]
fn a_leader_that_shortened_its_journal_catches_a_follower_up() {
    let mark = ClusterCommittedOffset::new(0);
    let disks: [_; 2] = std::array::from_fn(|_| disk());
    let mut old = journal(&disks[0], 400);
    for number in 0..200 {
        old.accept(producer(number), 0).unwrap();
    }
    drop(old);
    let leader = leader(&disks[0], SegmentFormat::V1, 400, &mark, &[]);
    for number in 0..120 {
        let epoch = if number % 3 == 0 { 2 } else { 0 };
        produce(&leader, producer(FILLERS + number), epoch, 0).unwrap();
    }
    assert_eq!(shorten(&Arc::downgrade(&leader)), 200);
    let its_mark = ClusterCommittedOffset::new(0);
    let away = follower(&disks[1], SegmentFormat::V1, 400, &its_mark);
    while away.next_offset() < 120 {
        let CatchUpRead::Appends(appends) = leader.read_catch_up(away.next_offset(), 1 << 20)
        else {
            panic!("the leader cannot send record {}", away.next_offset());
        };
        for append in appends {
            away.apply_append(&append).unwrap();
        }
    }
    assert_eq!(held(&*away), held(&*leader));
}

/// The journal of a v1 range is full, and nobody else writes: every new producer
/// is refused before it writes a record, and after a write is when retention
/// used to run. The replica runs it itself, so that new producers get in. On a
/// leader, with and without followers, and on a follower.
#[test]
fn a_full_journal_makes_room_once_retention_is_set() {
    const ROOM: u64 = 120;
    let v1 = SegmentFormat::V1;
    let mark = ClusterCommittedOffset::new(0);
    let disks: [_; 2] = std::array::from_fn(|_| disk());
    let second = follower(&disks[1], v1, ROOM, &mark);
    let first = leader(&disks[0], v1, ROOM, &mark, &[Arc::clone(&second)]);
    for number in 0..u128::from(ROOM) {
        produce(&first, producer(number), 0, 0).unwrap();
    }
    let (_, refused) = produce(&first, producer(FILLERS), 0, 0).unwrap_err();
    assert!(refused.contains("size ceiling"), "{refused}");
    assert_eq!(shorten_now(&first), 0, "every record is still there");

    first.set_retention(LITTLE);
    second.set_retention(LITTLE);
    assert_eq!(shorten_now(&first), 100, "the two sealed segments went");
    assert_eq!(shorten_now(&second), 100);
    let next = produce(&first, producer(FILLERS), 0, 0).unwrap();
    assert_eq!(next.offset, ROOM);
    assert_eq!(second.next_offset(), ROOM + 1);
}

/// A replica that may not write any more deletes no records either: another role
/// can have its directory.
#[test]
fn a_fenced_replica_removes_no_records() {
    fn check<K: KeepsJournal>(replica: &K, meta: &MetaFencingEpoch) {
        let start = || replica.held(|held| held.log.base_offset());
        meta.suspend(FENCE);
        assert!(!replica.reclaim());
        assert_eq!(start(), 0);
        meta.set(FENCE);
        assert!(replica.reclaim());
        assert_eq!(start(), 100);
        meta.set(FENCE + 1);
        assert!(!replica.reclaim());
        assert_eq!(start(), 100);
    }
    let mark = ClusterCommittedOffset::new(0);
    let disks: [_; 2] = std::array::from_fn(|_| disk());
    let second = follower(&disks[1], SegmentFormat::V1, 1_000, &mark);
    let followers = [Arc::clone(&second)];
    let first = leader(&disks[0], SegmentFormat::V1, 1_000, &mark, &followers);
    for number in 0..120 {
        produce(&first, producer(number), 0, 0).unwrap();
    }
    first.set_retention(LITTLE);
    second.set_retention(LITTLE);
    check(&*first, first.meta_fencing_epoch());
    check(&*second, second.meta_fencing_epoch());
}

/// Retention cannot ask a log without a tail how large it is. A replica with a
/// full journal looks at it every ten seconds, so it must not try.
#[test]
fn retention_waits_for_a_log_that_is_closed() {
    fn check<K: KeepsJournal>(disk: &SimStorage, replica: &K, cut: impl Fn() -> bool) {
        let closed = || replica.held(|held| held.log.is_closed());
        close(disk, || (cut(), closed()));
        assert!(!replica.reclaim());
        assert!(closed(), "it is for the next write to open it again");
    }
    let mark = ClusterCommittedOffset::new(0);
    let disks: [_; 2] = std::array::from_fn(|_| disk());
    for disk in &disks {
        drop(log_with_records(disk));
    }
    let first = leader(&disks[0], SegmentFormat::V1, 1_000, &mark, &[]);
    let second = follower(&disks[1], SegmentFormat::V1, 1_000, &mark);
    first.set_retention(LITTLE);
    second.set_retention(LITTLE);
    check(&disks[0], &*first, || first.truncate_to(1).is_err());
    check(&disks[1], &*second, || second.truncate_to(1).is_err());
}

/// A restart sets retention on a range whose journal is full. The first look
/// comes before the lease is read: retention may not run yet, and the pass finds
/// nothing. The next pass comes with the lease, and neither five minutes later
/// nor, with a journal that is not quite full, after some more producers.
#[test]
fn a_look_before_the_lease_is_read_holds_nothing_up() {
    fn check<K: KeepsJournal>(replica: &Arc<K>, lease: &MetaFencingEpoch) {
        let weak = Arc::downgrade(replica);
        assert_eq!(shorten(&weak), 0);
        assert_eq!(replica.held(|held| held.log.base_offset()), 0);
        lease.set(FENCE);
        assert_eq!(shorten(&weak), 100, "the two sealed segments went");
    }
    let v1 = SegmentFormat::V1;
    for room in [120, 160] {
        let mark = ClusterCommittedOffset::new(0);
        let disks: [_; 2] = std::array::from_fn(|_| disk());
        let second = follower(&disks[1], v1, room, &mark);
        let first = leader(&disks[0], v1, room, &mark, &[Arc::clone(&second)]);
        for number in 0..120 {
            produce(&first, producer(number), 0, 0).unwrap();
        }
        drop((first, second));
        let unread = || MetaFencingEpoch::new_inactive(FENCE);
        let first = leader_seeing(unread(), &disks[0], v1, room, &mark, &[]);
        let second = follower_seeing(unread(), &disks[1], v1, room, &mark);
        first.set_retention(LITTLE);
        second.set_retention(LITTLE);
        check(&first, first.meta_fencing_epoch());
        check(&second, second.meta_fencing_epoch());
    }
}

/// Which of the operations of a pass over what `disk` has is the rename.
fn the_rename(disk: &SimStorage) -> u64 {
    let clean = SimStorage::new();
    clean.restore(&disk.snapshot());
    let probe = Bare::new(journal(&clean, 24), log(&clean, SegmentFormat::V1));
    let from = clean.op_count();
    assert_eq!(shorten(&Arc::downgrade(&probe)), 12);
    let trace = clean.trace();
    let rename = |entry: &&TraceEntry| entry.kind == TraceKind::Rename && entry.index >= from;
    trace.iter().find(rename).unwrap().index - from
}

/// The rename of a pass fails, or one of the three operations after it. The
/// file then lacks the producers that went, or may lack them. One that comes
/// back is taken only once it is on disk, whether it comes while the pass is
/// given up or later, and the leader of the next start names its record.
#[test]
fn a_producer_that_comes_back_after_a_failed_end_is_written_again() {
    let planted = planted();
    let rename = the_rename(&planted);
    let base = planted.snapshot();
    let fail = |disk: &SimStorage, step| {
        disk.set_fault(FaultPlan::FailOp {
            op: disk.op_count() + rename + step,
            kind: std::io::ErrorKind::Other,
        });
    };
    for step in 0..4 {
        for at in [FINISH + 1, FINISH + 2] {
            let disk = SimStorage::new();
            disk.restore(&base);
            let bare = Bare::new(journal(&disk, 24), log(&disk, SegmentFormat::V1));
            let replica = meddled(&bare, at, |bare| {
                let journal = &mut bare.0.lock().unwrap().0;
                assert!(!journal.whole, "the pass has failed");
                journal.accept(producer(3), 0).unwrap();
            });
            fail(&disk, step);
            assert_eq!(shorten(&Arc::downgrade(&replica)), 0);
            disk.crash();
            disk.reboot();
            let found = sorted(&journal(&disk, 24));
            assert!(found.contains(&(producer(3), 0)), "{step} {at}: {found:?}");
        }

        let disk = SimStorage::new();
        disk.restore(&base);
        let mark = ClusterCommittedOffset::new(0);
        let lead = || leader(&disk, SegmentFormat::V1, 24, &mark, &[]);
        let first = lead();
        fail(&disk, step);
        assert_eq!(shorten(&Arc::downgrade(&first)), 0);
        assert!(first.held(|held| !held.journal.whole), "{step}");
        produce(&first, producer(3), 0, 0).unwrap();
        drop(first);
        disk.crash();
        disk.reboot();
        assert_eq!(named_records(&lead()), [(0, producer(3), 0)], "{step}");
    }
}

/// The last step of a pass fails after the rename. The file is written anew
/// without waiting for a new producer, without the producers that went, and
/// passes go on.
#[test]
fn a_pass_that_failed_after_its_rename_is_tried_again() {
    let disk = planted();
    let bare = Bare::new(journal(&disk, 24), log(&disk, SegmentFormat::V1));
    let rename = the_rename(&disk);
    disk.set_fault(FaultPlan::FailOp {
        op: disk.op_count() + rename + 1,
        kind: std::io::ErrorKind::Other,
    });
    let weak = Arc::downgrade(&bare);
    assert_eq!(shorten(&weak), 0);
    assert!(bare.held(|held| !held.journal.whole));
    assert_eq!(shorten(&weak), 0, "not at once");
    assert!(bare.held(|held| !held.journal.whole));
    bare.held(|held| held.journal.plan.not_before = Some(Instant::now()));
    assert_eq!(shorten(&weak), 0, "they went with the pass that failed");
    assert!(
        bare.held(|held| held.journal.whole),
        "no producer had to come"
    );
    assert_eq!((held(&*bare), entries(&*bare)), (FENCES.to_vec(), 4));
    let copy = SimStorage::new();
    copy.restore(&disk.snapshot());
    assert_eq!(sorted(&journal(&copy, 24)), FENCES);
    bare.held(|held| {
        for number in 0..12 {
            held.journal.accept(producer(number), 0).unwrap();
        }
    });
    assert_eq!(shorten(&weak), 12, "the next pass");
}

/// The journal on `disk`, opened while the disk has no room for the copy that a
/// start writes.
fn opened_without_room(disk: &SimStorage, room: u64) -> ProducerEpochJournal {
    let clean = SimStorage::new();
    clean.restore(&disk.snapshot());
    let from = clean.op_count();
    drop(journal(&clean, room));
    let trace = clean.trace();
    let copy = |entry: &&TraceEntry| entry.index >= from && entry.path.ends_with("epochs.rewrite");
    let step = trace.iter().find(copy).unwrap().index - from;
    disk.set_fault(FaultPlan::FailOpsFrom {
        op: disk.op_count() + step,
        kind: std::io::ErrorKind::StorageFull,
    });
    let journal = journal(disk, room);
    disk.set_fault(FaultPlan::None);
    assert!(journal.refused.is_some() && !journal.whole);
    journal
}

/// `count` producers at epoch 0, in a journal beside an empty log.
fn filled(format: SegmentFormat, count: u64) -> SimStorage {
    let disk = disk();
    let mut old = journal(&disk, count);
    for number in 0..u128::from(count) {
        old.accept(producer(FILLERS + number), 0).unwrap();
    }
    drop((old, log(&disk, format)));
    disk
}

/// A follower starts with a full journal while its disk is full. Once there is
/// room again a new producer asks: the disk takes the copy, and the limit still
/// refuses the producer. The next pass makes room all the same, also if nobody
/// has asked.
#[test]
fn a_full_journal_makes_room_after_a_start_on_a_full_disk() {
    const ROOM: u64 = 24;
    for format in FORMATS {
        for asked in [true, false] {
            let disk = filled(format, ROOM);
            let range_log = log(&disk, format);
            let follower = InProcessFollower::new(
                Uuid::from_u128(0xF1),
                range_log,
                opened_without_room(&disk, ROOM),
                range(),
                FENCE,
                MetaFencingEpoch::new(FENCE),
                ClusterCommittedOffset::new(0),
            );
            let follower = Arc::new(follower.unwrap());
            let sent = append(producer(1), 1, 0, 0);
            if asked {
                let (_, refused) = follower.apply_append(&sent).unwrap_err();
                assert!(refused.contains("size ceiling"), "{refused}");
                assert!(follower.held(|held| held.journal.whole));
            }
            let went = shorten(&Arc::downgrade(&follower));
            assert_eq!(went, ROOM, "{format:?}, asked: {asked}");
            follower.apply_append(&sent).unwrap();
            assert_eq!(held(&*follower), [(producer(1), 1)]);
        }
    }
}

/// While the disk stays full, the write is tried again after a pause and not at
/// every look. It needs no new producer, also where the journal has room.
#[test]
fn a_refused_write_is_tried_again_without_a_producer_and_not_at_once() {
    for (count, went) in [(24, 24), (5, 0)] {
        let disk = filled(SegmentFormat::V1, count);
        let range_log = log(&disk, SegmentFormat::V1);
        let bare = Bare::new(opened_without_room(&disk, 24), range_log);
        let weak = Arc::downgrade(&bare);
        let refused = || bare.held(|held| held.journal.refused.is_some());
        disk.set_fault(FaultPlan::FailOpsFrom {
            op: disk.op_count(),
            kind: std::io::ErrorKind::StorageFull,
        });
        assert_eq!(shorten(&weak), 0);
        disk.set_fault(FaultPlan::None);
        let before = disk.op_count();
        assert_eq!(shorten(&weak), 0);
        assert_eq!(disk.op_count(), before, "not at once");
        assert!(refused());
        bare.held(|held| held.journal.plan.not_before = Some(Instant::now()));
        assert_eq!(shorten(&weak), went);
        assert!(!refused());
    }
}

/// Five producers in a journal with room, and an append that the disk refused.
/// The entry was cut out again, so the open file is still good.
fn after_a_refused_append() -> (SimStorage, Arc<Bare>) {
    let disk = filled(SegmentFormat::V1, 5);
    let range_log = log(&disk, SegmentFormat::V1);
    let mut journal = journal(&disk, 24);
    // It asks for its length, then writes.
    disk.set_fault(FaultPlan::FailOp {
        op: disk.op_count() + 1,
        kind: std::io::ErrorKind::StorageFull,
    });
    journal.accept(producer(1), 1).unwrap_err();
    disk.set_fault(FaultPlan::None);
    assert!(journal.whole && journal.refused.is_some());
    (disk, Bare::new(journal, range_log))
}

/// Take producer 1 as if a second had passed since the last try.
fn takes_the_producer(bare: &Bare) {
    bare.held(|held| {
        let refused = held.journal.refused.as_mut();
        refused.expect("the look has failed").last_try = None;
        held.journal.accept(producer(1), 1).unwrap();
    });
}

/// A look that writes the journal again fails at one of its steps, also behind
/// the rename. The next producer is taken only once its epoch is in the file that
/// the next open reads.
#[test]
fn a_look_that_fails_at_any_step_loses_no_epoch_taken_after_it() {
    let (disk, bare) = after_a_refused_append();
    let first = disk.op_count();
    assert_eq!(shorten(&Arc::downgrade(&bare)), 0);
    assert!(bare.held(|held| held.journal.refused.is_none()));
    let steps = disk.op_count() - first;
    assert!(steps >= 6, "the look took {steps} steps");

    for step in 0..steps {
        for crash in [false, true] {
            let (disk, bare) = after_a_refused_append();
            disk.set_fault(FaultPlan::FailOp {
                op: disk.op_count() + step,
                kind: std::io::ErrorKind::Other,
            });
            assert_eq!(shorten(&Arc::downgrade(&bare)), 0);
            disk.set_fault(FaultPlan::None);
            takes_the_producer(&bare);
            drop(bare);
            // A crash also undoes a rename whose directory was never synced.
            if crash {
                disk.crash();
                disk.reboot();
            }
            let found = sorted(&journal(&disk, 24));
            let context = format!("step {step}, crash {crash}: {found:?}");
            assert!(found.contains(&(producer(1), 1)), "{context}");
            assert_eq!(found.len(), 6, "{context}");
        }
    }
}

/// The dangerous step by itself: the rename succeeds and the one after it fails.
/// The file that the journal has open is then one that no name leads to. An epoch
/// is acknowledged, and it is there after the next open.
#[test]
fn an_epoch_acknowledged_after_a_failure_behind_the_rename_is_kept() {
    let (disk, bare) = after_a_refused_append();
    let first = disk.op_count();
    shorten(&Arc::downgrade(&bare));
    let trace = disk.trace();
    let rename = |entry: &&TraceEntry| entry.kind == TraceKind::Rename && entry.index >= first;
    let behind = trace.iter().find(rename).unwrap().index - first + 1;

    let (disk, bare) = after_a_refused_append();
    disk.set_fault(FaultPlan::FailOp {
        op: disk.op_count() + behind,
        kind: std::io::ErrorKind::Other,
    });
    assert_eq!(shorten(&Arc::downgrade(&bare)), 0);
    disk.set_fault(FaultPlan::None);
    assert!(bare.held(|held| !held.journal.whole));
    takes_the_producer(&bare);
    drop(bare);
    assert!(sorted(&journal(&disk, 24)).contains(&(producer(1), 1)));
}

/// As if the pause after the last pass were over.
fn after_the_pause<K: KeepsJournal>(replica: &K) {
    replica.held(|held| {
        let plan = &mut held.journal.plan;
        plan.not_before = None;
        plan.last.as_mut().unwrap().mark_counts_from = Instant::now();
    });
}

/// A full v1 journal. Half of it are replaced epochs, and the records of the
/// newer ones commit after a pass has looked, or while it does. Nothing else
/// moves, as every new producer is refused. The next pass comes for the mark
/// alone, though not with every write.
#[test]
fn a_full_journal_makes_room_once_the_newer_epochs_are_committed() {
    let replaced = || {
        let disk = disk();
        let mark = ClusterCommittedOffset::new(0);
        let follower = follower(&disk, SegmentFormat::V1, 24, &mark);
        for number in 0..12 {
            for epoch in [1, 2] {
                let offset = u64::try_from(number).unwrap() * 2 + epoch - 1;
                let sent = append(producer(number), epoch, 0, offset);
                follower.apply_append(&sent).unwrap();
            }
        }
        (disk, mark, follower)
    };
    let newcomer = append(producer(90), 1, 0, 24);

    let (disk, mark, full) = replaced();
    let weak = Arc::downgrade(&full);
    assert_eq!(shorten(&weak), 0, "the newer records can be cut");
    full.apply_append(&newcomer).unwrap_err();
    mark.advance_to(24);
    let before = disk.op_count();
    assert_eq!(shorten(&weak), 0);
    // Also where nothing else holds the next pass up, as after a look that came
    // before the lease was read.
    full.held(|held| held.journal.plan.not_before = None);
    assert_eq!(shorten(&weak), 0);
    assert_eq!(disk.op_count(), before, "not with every write");
    after_the_pause(&*full);
    assert_eq!(shorten(&weak), 12);
    full.apply_append(&newcomer).unwrap();

    let (_disk, mark, full) = replaced();
    let mut pass = begin(&*full).unwrap().unwrap();
    let read = pass.read().unwrap();
    let stay = full.held(|held| Pass::sift(held, read)).unwrap();
    mark.advance_to(24);
    pass.write(&stay).unwrap();
    let done = full.held(|held| pass.finish(held)).unwrap();
    assert!(matches!(done, Finish::Done(0)));
    after_the_pause(&*full);
    assert_eq!(
        shorten(&Arc::downgrade(&full)),
        12,
        "it judged by the old mark"
    );
}

/// Retention removes records while a pass is under way. The entries that this
/// pass has kept for them go with the next one.
#[test]
fn retention_during_a_pass_makes_another_one_due() {
    let disk = disk();
    let mark = ClusterCommittedOffset::new(0);
    let full = leader(&disk, SegmentFormat::V1, 120, &mark, &[]);
    for number in 0..120 {
        produce(&full, producer(number), 0, 0).unwrap();
    }
    let mut pass = begin(&*full).unwrap().unwrap();
    let read = pass.read().unwrap();
    let stay = full.held(|held| Pass::sift(held, read)).unwrap();
    full.set_retention(LITTLE);
    assert!(full.reclaim());
    pass.write(&stay).unwrap();
    let done = full.held(|held| pass.finish(held)).unwrap();
    assert!(matches!(done, Finish::Done(0)));
    after_the_pause(&*full);
    assert_eq!(shorten(&Arc::downgrade(&full)), 100);
}

/// Without a replaced epoch nothing waits for the mark. A full journal is then
/// not written again for it, in neither format.
#[test]
fn the_mark_alone_makes_no_pass_due_without_a_replaced_epoch() {
    for format in FORMATS {
        let disk = disk();
        let mark = ClusterCommittedOffset::new(0);
        let full = follower(&disk, format, 24, &mark);
        for number in 0..24 {
            let offset = u64::try_from(number).unwrap();
            let sent = append(producer(number), 1, 0, offset);
            full.apply_append(&sent).unwrap();
        }
        let weak = Arc::downgrade(&full);
        assert_eq!(shorten(&weak), 0);
        mark.advance_to(24);
        after_the_pause(&*full);
        let before = disk.op_count();
        assert_eq!(shorten(&weak), 0);
        assert_eq!(disk.op_count(), before, "{format:?}");
    }
}

/// What a pass left behind goes when the journal is opened, also if no pass is
/// ever due again.
#[test]
fn an_open_removes_the_scratch_file() {
    let disk = planted();
    let bare = Bare::new(journal(&disk, 24), log(&disk, SegmentFormat::V1));
    let pass = begin(&*bare).unwrap().unwrap();
    let scratch = scratch_beside(Path::new(JOURNAL));
    let there = || disk.env(1).storage.exists(&scratch).unwrap();
    assert!(there());
    drop((pass, bare));
    drop(journal(&disk, 24));
    assert!(!there());
}
