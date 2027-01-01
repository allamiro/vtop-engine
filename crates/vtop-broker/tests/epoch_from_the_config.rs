//! A replica of a range without a lease has its fencing epoch from the
//! configuration. An operator raises it there and starts the nodes again.
//!
//! Safety: a record is acknowledged only while the epoch history says which
//! epoch wrote it, on disk. The epoch a replica starts at is never adopted,
//! since the replica holds it from the first moment, and nothing else filed it:
//! what it wrote was filed under the older epoch, and an older leader's records
//! at the same offsets then had the same history. Now a leader files it at its
//! log's tail when it starts, and a follower when the leader's fence names it,
//! or before its first record where no fence comes.
//!
//! A leader of an older release files nothing and names nothing. Then a follower
//! files nothing either: replicas that disagree elect nobody.
//!
//! Each value names the epoch that wrote it, so a history can be checked
//! against the log it describes. The storage is simulated, and the epoch
//! history is on the disk of the log, as in a node's `data_dir`.

use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};
use uuid::Uuid;
use vtop_broker::fencing_epochs::{EpochStart, FencingEpochJournal};
use vtop_broker::lease_term::{LeaseStanding, LeaseTerm};
use vtop_broker::replication::{ClusterCommittedOffset, InProcessFollower};
use vtop_broker::{LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::env::{Env, OpenMode};
use vtop_log::sim::{FaultPlan, SimStorage};
use vtop_log::{
    KeyRange, RangeLineage, SegmentConfig, SegmentConfigV2, SegmentDescriptor, SegmentDescriptorV2,
    SegmentSet,
};
use vtop_protocol::{
    Durability, Message, ProduceRecord, ProduceRequest, RangeIdentity, ReplicaAppendRequest, Role,
    WireFrame,
};

const SEED: u64 = 0xE90C;
const DIR: &str = "/node";
const NODE: Uuid = Uuid::from_u128(0xA2);
const LEADER: Uuid = Uuid::from_u128(0xA1);
const PRODUCER: Uuid = Uuid::from_u128(0xB1);
const EPOCH: u64 = 18;
/// Records of the first epoch.
const HELD: u64 = 4;

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn path(file: &str) -> PathBuf {
    Path::new(DIR).join(file)
}

fn a_disk() -> SimStorage {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(DIR));
    sim
}

fn log(env: &Env, v2: bool) -> SegmentSet {
    if let Some(log) = SegmentSet::open_in(env, DIR).unwrap() {
        return log;
    }
    let (range, segment_id) = (range(), Uuid::from_u128(0xE1));
    let lineage = RangeLineage {
        range_id: range.range_id,
        generation: range.range_generation,
        key_range: KeyRange::full(),
        parents: Vec::new(),
    };
    if v2 {
        let descriptor = SegmentDescriptorV2 {
            segment_id,
            topic: range.topic,
            topic_epoch: range.topic_epoch,
            lineage,
            base_offset: 0,
            segment_generation: 0,
            creation_node_id: LEADER,
            creation_fencing_epoch: EPOCH,
        };
        SegmentSet::create_v2_in(env, DIR, descriptor, SegmentConfigV2::default()).unwrap()
    } else {
        let descriptor = SegmentDescriptor {
            segment_id,
            topic: range.topic,
            topic_epoch: range.topic_epoch,
            lineage,
            base_offset: 0,
        };
        SegmentSet::create_in(env, DIR, descriptor, SegmentConfig::default()).unwrap()
    }
}

fn history(env: &Env) -> FencingEpochJournal {
    FencingEpochJournal::open_in(env, path("fencing-epochs")).unwrap()
}

fn starts<const N: usize>(entries: [(u64, u64); N]) -> Vec<EpochStart> {
    entries
        .map(|(epoch, start_offset)| EpochStart {
            epoch,
            start_offset,
        })
        .to_vec()
}

fn one_record(epoch: u64, offset: u64) -> Vec<ProduceRecord> {
    vec![ProduceRecord {
        timestamp_millis: 1_000,
        key: b"k".to_vec(),
        value: format!("{epoch}@{offset}").into_bytes(),
    }]
}

fn append(epoch: u64, offset: u64) -> ReplicaAppendRequest {
    ReplicaAppendRequest {
        range: range(),
        fencing_epoch: epoch,
        leader_node_id: LEADER,
        expected_base_offset: offset,
        producer_id: PRODUCER,
        producer_epoch: 1,
        first_sequence: offset,
        records: one_record(epoch, offset),
    }
}

/// A replica in either role. Both keep a history, and both have to say which
/// epoch wrote what.
enum Node {
    Follower(Box<InProcessFollower>),
    /// Without followers, so that a write is acknowledged on its own word.
    Leader(Box<LocalBroker>),
}

impl Node {
    /// Start on what the disk holds, wired as `data_node` wires it, with
    /// `epoch` in the configuration and the lease view `meta`.
    fn start_with(env: &Env, v2: bool, leads: bool, epoch: u64, meta: MetaFencingEpoch) -> Self {
        let epochs = ProducerEpochJournal::open_in(env, path("epochs")).unwrap();
        let log = log(env, v2);
        if leads {
            let node =
                LocalBroker::with_meta_fencing_epoch(log, epochs, range(), epoch, meta).unwrap();
            node.set_fencing_epoch_journal(history(env));
            Self::Leader(Box::new(node))
        } else {
            let mark = ClusterCommittedOffset::new(0);
            let node = InProcessFollower::new(NODE, log, epochs, range(), epoch, meta, mark);
            let node = node.unwrap();
            node.set_fencing_epoch_journal(history(env));
            Self::Follower(Box::new(node))
        }
    }

    /// Without a lease: the configured epoch is in force from the start.
    fn start(env: &Env, v2: bool, leads: bool, epoch: u64) -> Self {
        Self::start_with(env, v2, leads, epoch, MetaFencingEpoch::new(epoch))
    }

    fn end(&self) -> u64 {
        match self {
            Self::Follower(node) => node.next_offset(),
            Self::Leader(node) => node.local_offsets().1,
        }
    }

    fn epoch_starts(&self) -> Vec<EpochStart> {
        match self {
            Self::Follower(node) => node.epoch_starts(),
            Self::Leader(node) => node.epoch_starts(),
        }
    }

    fn adopt(&self, epoch: u64) {
        match self {
            Self::Follower(node) => node.adopt_fencing_epoch(epoch),
            Self::Leader(node) => node.adopt_fencing_epoch(epoch),
        };
    }

    /// Take one record of `epoch` at the tail.
    fn write(&self, epoch: u64) -> Result<(), String> {
        let offset = self.end();
        match self {
            Self::Follower(node) => node
                .apply_append(&append(epoch, offset))
                .map(drop)
                .map_err(|refused| format!("{refused:?}")),
            Self::Leader(node) => {
                let frame = WireFrame {
                    request_id: 1,
                    stream_id: 1,
                    message: Message::ProduceRequest(ProduceRequest {
                        range: range(),
                        fencing_epoch: epoch,
                        producer_id: PRODUCER,
                        producer_epoch: 1,
                        first_sequence: offset,
                        durability: Durability::LocalFsync,
                        records: one_record(epoch, offset),
                    }),
                };
                match node.handle(Role::Producer, frame).message {
                    Message::ProduceResponse(_) => Ok(()),
                    other => Err(format!("{other:?}")),
                }
            }
        }
    }
}

/// A power loss now finds at least `held` records, and a history that names the
/// epoch of each.
fn is_filed_right(sim: &SimStorage, env: &Env, held: u64, context: &str) {
    sim.crash();
    sim.reboot();
    let mut log = SegmentSet::open_in(env, DIR).unwrap().unwrap();
    let end = log.next_offset();
    assert!(end >= held, "LOST: ends at {end}, not {held} ({context})");
    let entries = history(env).entries().to_vec();
    let records = log.fetch_through(0, usize::MAX, usize::MAX, end).unwrap();
    assert_eq!(records.records.len() as u64, end, "{context}");
    for held in records.records {
        let owner = entries
            .iter()
            .rev()
            .find(|entry| entry.start_offset <= held.offset)
            .map_or(0, |entry| entry.epoch);
        let wrote = String::from_utf8(held.record.value).unwrap();
        assert_eq!(
            wrote,
            format!("{owner}@{}", held.offset),
            "MISFILED: {entries:?} ({context})"
        );
    }
}

/// The disk of a replica that ran at [`EPOCH`], then stopped.
fn ran_at_the_first_epoch(v2: bool, leads: bool) -> SimStorage {
    let sim = a_disk();
    let node = Node::start(&sim.env(SEED), v2, leads, EPOCH);
    for _ in 0..HELD {
        node.write(EPOCH).unwrap();
    }
    drop(node);
    sim
}

fn in_every_shape(check: impl Fn(bool, bool, &str)) {
    for v2 in [false, true] {
        for leads in [false, true] {
            check(v2, leads, &format!("v2: {v2}, leads: {leads}"));
        }
    }
}

/// Filed at the tail, on disk before a record is taken, once, and each time the
/// epoch is raised. A leader files it at the start, since its fences name it.
#[test]
fn a_raised_epoch_is_filed_before_a_record_is_taken() {
    in_every_shape(|v2, leads, context| {
        let sim = ran_at_the_first_epoch(v2, leads);
        let env = sim.env(SEED);
        let filed = starts([(EPOCH, 0), (EPOCH + 1, HELD)]);

        let node = Node::start(&env, v2, leads, EPOCH + 1);
        let at_start = if leads { &filed } else { &starts([(EPOCH, 0)]) };
        assert_eq!(&node.epoch_starts(), at_start, "at the start ({context})");
        drop(node);
        sim.crash();
        sim.reboot();
        assert_eq!(history(&env).entries(), at_start, "on disk ({context})");

        for _ in 0..2 {
            let node = Node::start(&env, v2, leads, EPOCH + 1);
            node.write(EPOCH + 1).unwrap();
            assert_eq!(node.epoch_starts(), filed, "not twice ({context})");
            drop(node);
        }
        let node = Node::start(&env, v2, leads, EPOCH + 5);
        node.write(EPOCH + 5).unwrap();
        let filed = starts([(EPOCH, 0), (EPOCH + 1, HELD), (EPOCH + 5, HELD + 2)]);
        assert_eq!(node.epoch_starts(), filed, "{context}");
        drop(node);
        is_filed_right(&sim, &env, HELD + 3, context);
    });
}

/// The power goes off, or the disk refuses one operation or all that follow, at
/// each operation of the start at the raised epoch and of the first write.
#[test]
fn a_start_at_a_raised_epoch_that_is_interrupted_files_it() {
    in_every_shape(|v2, leads, shape| {
        let at_rest = ran_at_the_first_epoch(v2, leads).snapshot();
        let restored = || {
            let sim = SimStorage::new();
            sim.restore(&at_rest);
            sim
        };
        // The open of the log and of the journals is not what is tried here,
        // and a disk that fails there keeps the node from starting.
        let clean = restored();
        let env = clean.env(SEED);
        let epochs = ProducerEpochJournal::open_in(&env, path("epochs")).unwrap();
        drop((epochs, log(&env, v2), history(&env)));
        let first = clean.op_count();
        drop(clean);
        let clean = restored();
        let node = Node::start(&clean.env(SEED), v2, leads, EPOCH + 1);
        node.write(EPOCH + 1).unwrap();
        let last = clean.op_count();
        assert!(first < last, "{shape}");
        for op in first..last {
            let kind = ErrorKind::StorageFull;
            for fault in [
                FaultPlan::CrashBefore(op),
                FaultPlan::FailOp { op, kind },
                FaultPlan::FailOpsFrom { op, kind },
            ] {
                let context = format!("{shape}, {fault:?} of {first}..{last}");
                let sim = restored();
                let env = sim.env(SEED);
                sim.set_fault(fault);
                let node = Node::start(&env, v2, leads, EPOCH + 1);
                let taken = node.write(EPOCH + 1).is_ok();
                if sim.has_crashed() {
                    assert!(!taken, "{context}");
                    drop(node);
                    sim.reboot();
                    let node = Node::start(&env, v2, leads, EPOCH + 1);
                    node.write(EPOCH + 1)
                        .unwrap_or_else(|error| panic!("STUCK ({context}): {error}"));
                    let held = node.end();
                    drop(node);
                    is_filed_right(&sim, &env, held, &context);
                    continue;
                }
                sim.set_fault(FaultPlan::None);
                drop(node);
                is_filed_right(&sim, &env, HELD + u64::from(taken), &context);
            }
        }
    });
}

/// The journal's write is refused at the start. The node starts, takes nothing,
/// and goes on by itself once the disk is back.
#[test]
fn a_raised_epoch_the_disk_refuses_is_filed_later() {
    in_every_shape(|v2, leads, context| {
        let sim = ran_at_the_first_epoch(v2, leads);
        let env = sim.env(SEED);
        let epochs = ProducerEpochJournal::open_in(&env, path("epochs")).unwrap();
        let journal = history(&env);
        let (kind, meta) = (ErrorKind::StorageFull, MetaFencingEpoch::new(EPOCH + 1));
        let node = if leads {
            let node =
                LocalBroker::with_meta_fencing_epoch(log(&env, v2), epochs, range(), 19, meta);
            let node = node.unwrap();
            let op = sim.op_count();
            sim.set_fault(FaultPlan::FailOpsFrom { op, kind });
            node.set_fencing_epoch_journal(journal);
            Node::Leader(Box::new(node))
        } else {
            let (log, mark) = (log(&env, v2), ClusterCommittedOffset::new(0));
            let node = InProcessFollower::new(NODE, log, epochs, range(), 19, meta, mark).unwrap();
            let op = sim.op_count();
            sim.set_fault(FaultPlan::FailOpsFrom { op, kind });
            node.set_fencing_epoch_journal(journal);
            Node::Follower(Box::new(node))
        };
        node.write(EPOCH + 1).unwrap_err();
        assert_eq!(node.end(), HELD, "nothing is taken ({context})");
        sim.set_fault(FaultPlan::None);
        let until = Instant::now() + Duration::from_secs(10);
        while let Err(error) = node.write(EPOCH + 1) {
            assert!(Instant::now() < until, "STUCK ({context}): {error}");
            thread::sleep(Duration::from_millis(100));
        }
        drop(node);
        is_filed_right(&sim, &env, HELD + 1, context);
    });
}

/// A node that starts without records files its epoch once, from offset 0. One
/// that starts at a higher epoch before the first write files that one too, and
/// it owns the records.
#[test]
fn an_empty_log_names_the_epoch_that_writes_first() {
    in_every_shape(|v2, leads, context| {
        let sim = a_disk();
        let env = sim.env(SEED);
        for (epoch, filed) in [
            (EPOCH, starts([(EPOCH, 0)])),
            (EPOCH + 1, starts([(EPOCH, 0), (EPOCH + 1, 0)])),
        ] {
            let node = Node::start(&env, v2, leads, epoch);
            let named = node.epoch_starts();
            assert!(
                named == filed || (!leads && named == [filed[0]]),
                "{named:?} ({context})"
            );
        }
        Node::start(&env, v2, leads, EPOCH + 1)
            .write(EPOCH + 1)
            .unwrap();
        is_filed_right(&sim, &env, 1, context);
    });
}

/// With a lease, the configured epoch is only a floor. It is filed when a read
/// of the lease says that it is in force, although the node does not advance to
/// it then. One that metadata has not reached is not filed: the epochs below it
/// would have no place in the history any more.
#[test]
fn with_a_lease_the_configured_epoch_waits_for_its_grant() {
    in_every_shape(|v2, leads, context| {
        let sim = ran_at_the_first_epoch(v2, leads);
        let env = sim.env(SEED);
        let old = starts([(EPOCH, 0)]);

        let meta = MetaFencingEpoch::new_inactive(EPOCH + 9);
        let node = Node::start_with(&env, v2, leads, EPOCH + 9, meta);
        node.adopt(EPOCH + 1);
        assert_eq!(node.epoch_starts(), old, "far ahead ({context})");
        drop(node);

        let meta = MetaFencingEpoch::new_inactive(EPOCH + 1);
        let node = Node::start_with(&env, v2, leads, EPOCH + 1, meta.clone());
        assert_eq!(node.epoch_starts(), old, "no grant yet ({context})");
        node.adopt(EPOCH + 1);
        meta.observe_holder(EPOCH + 1, LEADER);
        meta.observe_term(EPOCH + 1, LeaseTerm::NeverLapses);
        meta.set(EPOCH + 1);
        if leads {
            let filed = starts([(EPOCH, 0), (EPOCH + 1, HELD)]);
            assert_eq!(node.epoch_starts(), filed, "granted ({context})");
        }
        node.write(EPOCH + 1).unwrap();
        drop(node);
        is_filed_right(&sim, &env, HELD + 1, context);
    });
}

/// A leader that is built again at an epoch that runs files it at the start.
/// How long it runs is not asked for here: a renewal that is late, or has not
/// come yet, changes nothing about who owns the records that follow.
#[test]
fn a_granted_epoch_is_filed_at_the_start_without_a_renewal() {
    for v2 in [false, true] {
        let sim = ran_at_the_first_epoch(v2, true);
        let env = sim.env(SEED);
        let meta = MetaFencingEpoch::new_inactive(EPOCH + 1);
        meta.observe_holder(EPOCH + 1, LEADER);
        meta.set(EPOCH + 1);
        assert_eq!(meta.standing(EPOCH + 1), LeaseStanding::NotKnownYet);
        let node = Node::start_with(&env, v2, true, EPOCH + 1, meta);
        let filed = starts([(EPOCH, 0), (EPOCH + 1, HELD)]);
        assert_eq!(node.epoch_starts(), filed, "v2: {v2}");
    }
}

/// A history that is marked broken stays as it is. It has a hole, and an entry
/// after the hole would not close it.
#[test]
fn a_broken_history_gets_no_entry() {
    in_every_shape(|v2, leads, context| {
        let sim = ran_at_the_first_epoch(v2, leads);
        let env = sim.env(SEED);
        let mark = path("fencing-epochs.broken");
        let mut mark = env.storage.open(&mark, OpenMode::CreateAppend).unwrap();
        mark.write_all(b"a hole").unwrap();
        mark.sync_data().unwrap();
        env.storage.sync_dir(Path::new(DIR)).unwrap();
        drop(mark);
        let node = Node::start(&env, v2, leads, EPOCH + 1);
        node.adopt(EPOCH + 1);
        assert_eq!(node.epoch_starts(), [], "{context}");
        drop(node);
        assert_eq!(history(&env).entries(), starts([(EPOCH, 0)]), "{context}");
    });
}

/// The follower holds two records that a leader at the first epoch wrote, that
/// reached nobody else. The next leader wrote others there, at a raised epoch.
/// Its fence finds the difference: the follower counts for nothing past it, and
/// the leader's records replace its own.
#[test]
fn an_older_leaders_records_are_not_the_new_leaders() {
    for v2 in [false, true] {
        let old = ran_at_the_first_epoch(v2, true);
        let new = ran_at_the_first_epoch(v2, false);
        let (old_env, new_env) = (old.env(SEED), new.env(SEED));
        let was_leader = Node::start(&old_env, v2, true, EPOCH);
        was_leader.write(EPOCH).unwrap();
        was_leader.write(EPOCH).unwrap();
        drop(was_leader);

        let leader = Node::start(&new_env, v2, true, EPOCH + 1);
        leader.write(EPOCH + 1).unwrap();
        leader.write(EPOCH + 1).unwrap();

        let Node::Follower(follower) = Node::start(&old_env, v2, false, EPOCH + 1) else {
            unreachable!()
        };
        follower.fence(EPOCH + 1, &leader.epoch_starts()).unwrap();
        assert_eq!(
            follower.replication_status().1,
            HELD,
            "WRONG RECORDS PASS FOR THE LEADER'S (v2: {v2})"
        );
        for offset in [HELD, HELD + 1] {
            follower.apply_append(&append(EPOCH + 1, offset)).unwrap();
        }
        assert_eq!(follower.epoch_starts(), leader.epoch_starts(), "{v2}");
        drop(follower);
        is_filed_right(&old, &old_env, HELD + 2, "after the fence");
    }
}

/// A follower that is behind files the raised epoch at its own tail, and that
/// entry gives way to the leader's: the records it lacks are of the older epoch.
#[test]
fn a_follower_behind_files_what_it_is_sent_as_the_leader_did() {
    for v2 in [false, true] {
        let sim = ran_at_the_first_epoch(v2, false);
        let env = sim.env(SEED);
        let Node::Follower(node) = Node::start(&env, v2, false, EPOCH + 1) else {
            unreachable!()
        };
        let leader = starts([(EPOCH, 0), (EPOCH + 1, HELD + 1)]);
        node.fence(EPOCH + 1, &leader).unwrap();
        // The leader sends the record of the older epoch under its own.
        node.apply_append(&ReplicaAppendRequest {
            records: one_record(EPOCH, HELD),
            ..append(EPOCH + 1, HELD)
        })
        .unwrap();
        node.apply_append(&append(EPOCH + 1, HELD + 1)).unwrap();
        assert_eq!(node.epoch_starts(), leader, "v2: {v2}");
        drop(node);
        is_filed_right(&sim, &env, HELD + 2, "caught up");
    }
}

/// The leader is of an older release: it started at the raised epoch and does
/// not name it. The follower does as every release did, also at a restart, a
/// lease poll and a cut. When the leader is upgraded it names the epoch from its
/// tail on, and then the follower does, behind it or not.
#[test]
fn a_follower_names_no_epoch_that_its_leader_does_not() {
    for (v2, behind) in [(false, 0), (false, 1), (true, 0), (true, 1)] {
        let context = format!("v2: {v2}, behind by {behind}");
        let sim = ran_at_the_first_epoch(v2, false);
        let env = sim.env(SEED);
        let old = starts([(EPOCH, 0)]);
        for run in 0..2 {
            let Node::Follower(node) = Node::start(&env, v2, false, EPOCH + 1) else {
                unreachable!()
            };
            node.fence(EPOCH + 1, &old).unwrap();
            node.adopt_fencing_epoch(EPOCH + 1);
            let end = node.next_offset();
            for offset in end..end + 3 {
                node.apply_append(&append(EPOCH + 1, offset)).unwrap();
            }
            node.truncate_to(end + 2).unwrap();
            node.fence(EPOCH + 1, &old).unwrap();
            node.apply_append(&append(EPOCH + 1, end + 2)).unwrap();
            assert_eq!(node.epoch_starts(), old, "run {run} ({context})");
        }
        let Node::Follower(node) = Node::start(&env, v2, false, EPOCH + 1) else {
            unreachable!()
        };
        let end = node.next_offset();
        let leader = starts([(EPOCH, 0), (EPOCH + 1, end + behind)]);
        node.fence(EPOCH + 1, &leader).unwrap();
        for offset in end..end + behind + 2 {
            node.apply_append(&append(EPOCH + 1, offset)).unwrap();
        }
        assert_eq!(node.epoch_starts(), leader, "{context}");
    }
}

/// A dispute that a fence kept outlives a start at a raised epoch, and the next
/// leader's fence settles it.
#[test]
fn a_kept_dispute_survives_a_start_at_a_raised_epoch() {
    for v2 in [false, true] {
        let sim = ran_at_the_first_epoch(v2, false);
        let env = sim.env(SEED);
        let from = HELD - 2;
        let Node::Follower(node) = Node::start(&env, v2, false, EPOCH + 1) else {
            unreachable!()
        };
        let lacks_two = starts([(EPOCH, 0), (EPOCH + 1, from)]);
        let answer = node.fence(EPOCH + 1, &lacks_two).unwrap();
        assert_eq!(answer.truncated_records, 0, "precondition: they are kept");
        assert_eq!(node.replication_status().1, from, "precondition: disputed");
        drop(node);

        let Node::Follower(node) = Node::start(&env, v2, false, EPOCH + 2) else {
            unreachable!()
        };
        assert_eq!(node.replication_status().1, from, "still disputed ({v2})");
        assert_eq!(node.next_offset(), HELD, "{v2}");
        let leader = starts([(EPOCH, 0), (EPOCH + 1, from), (EPOCH + 2, from + 1)]);
        node.fence(EPOCH + 2, &leader).unwrap();
        node.apply_append(&ReplicaAppendRequest {
            records: one_record(EPOCH + 1, from),
            ..append(EPOCH + 2, from)
        })
        .unwrap();
        node.apply_append(&append(EPOCH + 2, from + 1)).unwrap();
        assert_eq!(node.epoch_starts(), leader, "{v2}");
        drop(node);
        is_filed_right(&sim, &env, from + 2, "settled");
    }
}
