//! A follower and the older epochs of a producer, now that a producer's epochs
//! share one retry window (#727).
//!
//! An older epoch can fall out of the window altogether, so nothing may depend
//! on it being remembered. Three things are pinned here. A stale producer is
//! refused where it speaks to the range: at the leader. A follower takes the
//! leader's log as it is, older epochs included, when it refills one it already
//! held. And a follower never acknowledges a record it does not hold because
//! its window is too short to tell: it reads its log.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use uuid::Uuid;
use vtop_broker::replication::{ClusterCommittedOffset, InProcessFollower};
use vtop_broker::{LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimDiskState, SimStorage, TraceKind};
use vtop_log::{
    ActiveSegment, KeyRange, RangeLineage, SegmentConfig, SegmentConfigV2, SegmentDescriptor,
    SegmentDescriptorV2, SegmentSet, PRODUCER_SEQUENCE_WINDOW,
};
use vtop_protocol::{
    Durability as WireDurability, ErrorCode, Message, ProduceRecord, ProduceRequest, RangeIdentity,
    ReplicaAppendRequest, Role, WireFrame,
};

const SEED: u64 = 0x5eed_0727;
const FOLLOWER: Uuid = Uuid::from_u128(0xA2);
const LEADER: Uuid = Uuid::from_u128(0xA1);
const PRODUCER: Uuid = Uuid::from_u128(0xB1);
const OTHER: Uuid = Uuid::from_u128(0xB2);
const LEADER_EPOCH: u64 = 18;

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn active_path() -> PathBuf {
    Path::new("/range").join("range.active")
}

fn new_disk() -> SimStorage {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new("/range"));
    sim
}

/// The same header on every disk, so that two logs with the same records are
/// the same bytes.
fn create_segment(env: &Env, v2: bool) -> ActiveSegment {
    create_segment_of(env, v2, SegmentConfigV2::default().max_segment_records)
}

fn create_segment_of(env: &Env, v2: bool, max_segment_records: u64) -> ActiveSegment {
    let range = range();
    let segment_id = Uuid::from_u128(0xE1);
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
            creation_fencing_epoch: LEADER_EPOCH,
        };
        let config = SegmentConfigV2 {
            max_segment_records,
            ..SegmentConfigV2::default()
        };
        ActiveSegment::create_v2_in(env, active_path(), descriptor, config)
    } else {
        let descriptor = SegmentDescriptor {
            segment_id,
            topic: range.topic,
            topic_epoch: range.topic_epoch,
            lineage,
            base_offset: 0,
        };
        let config = SegmentConfig {
            max_segment_records,
            ..SegmentConfig::default()
        };
        ActiveSegment::create_in(env, active_path(), descriptor, config)
    }
    .unwrap()
}

fn journal(env: &Env) -> ProducerEpochJournal {
    ProducerEpochJournal::open_in(env, Path::new("/range").join("epochs")).unwrap()
}

/// A follower over `segment` that has observed the quorum's mark `mark`.
fn follower(env: &Env, segment: impl Into<SegmentSet>, mark: u64) -> InProcessFollower {
    InProcessFollower::new(
        FOLLOWER,
        segment,
        journal(env),
        range(),
        LEADER_EPOCH,
        MetaFencingEpoch::new(LEADER_EPOCH),
        ClusterCommittedOffset::new(mark),
    )
    .unwrap()
}

/// What a restart of the follower on `env` opens.
fn restarted(env: &Env, mark: u64) -> InProcessFollower {
    let segment = ActiveSegment::recover_in(env, active_path()).unwrap();
    follower(env, segment, mark)
}

fn wire_records(first_sequence: u64, count: u64) -> Vec<ProduceRecord> {
    (first_sequence..first_sequence + count)
        .map(|sequence| ProduceRecord {
            timestamp_millis: 1_000,
            key: Vec::new(),
            value: sequence.to_be_bytes().to_vec(),
        })
        .collect()
}

/// `count` records of `producer`'s `epoch`, which the leader holds from `base`.
fn append(
    base: u64,
    (producer, epoch): (Uuid, u64),
    first_sequence: u64,
    count: u64,
) -> ReplicaAppendRequest {
    ReplicaAppendRequest {
        range: range(),
        fencing_epoch: LEADER_EPOCH,
        leader_node_id: LEADER,
        expected_base_offset: base,
        producer_id: producer,
        producer_epoch: epoch,
        first_sequence,
        records: wire_records(first_sequence, count),
    }
}

/// What a producer gets from the leader for one record.
fn produce(
    leader: &LocalBroker,
    (producer, epoch): (Uuid, u64),
    sequence: u64,
) -> Result<u64, ErrorCode> {
    let request = ProduceRequest {
        range: range(),
        fencing_epoch: LEADER_EPOCH,
        producer_id: producer,
        producer_epoch: epoch,
        first_sequence: sequence,
        durability: WireDurability::LocalFsync,
        records: wire_records(sequence, 1),
    };
    let frame = WireFrame {
        request_id: 1,
        stream_id: 1,
        message: Message::ProduceRequest(request),
    };
    match leader.handle(Role::Producer, frame).message {
        Message::ProduceResponse(response) => Ok(response.outcomes[0].offset),
        Message::Error(error) => Err(error.code),
        other => panic!("unexpected answer: {other:?}"),
    }
}

/// The replica on `env`, promoted: the same log and epoch journal, opened as
/// the range's leader.
fn promoted(env: &Env) -> LocalBroker {
    let segment = ActiveSegment::recover_in(env, active_path()).unwrap();
    LocalBroker::new(segment, journal(env), range(), LEADER_EPOCH).unwrap()
}

fn log_bytes(sim: &SimStorage) -> Vec<u8> {
    sim.snapshot().files[&active_path()].clone()
}

/// Three epochs of one producer with another producer between them, as
/// `(base, (producer, epoch), records)`.
const HISTORY: [(u64, (Uuid, u64), u64); 5] = [
    (0, (PRODUCER, 1), 6),
    (6, (OTHER, 1), 2),
    (8, (PRODUCER, 2), 4),
    (12, (PRODUCER, 5), 3),
    (15, (OTHER, 2), 1),
];
const HISTORY_END: u64 = 16;

/// The history from `from` on, as the appends a leader reads out of its log.
fn history_from(from: u64) -> Vec<ReplicaAppendRequest> {
    HISTORY
        .iter()
        .filter(|(base, _, count)| base + count > from)
        .map(|(base, identity, count)| {
            let skipped = from.saturating_sub(*base);
            append(base + skipped, *identity, skipped, count - skipped)
        })
        .collect()
}

/// The log of a leader that took the history from its producers.
fn leaders_log(v2: bool) -> Vec<u8> {
    let sim = new_disk();
    let env = sim.env(SEED);
    let segment = create_segment(&env, v2);
    let leader = LocalBroker::new(segment, journal(&env), range(), LEADER_EPOCH).unwrap();
    for (base, identity, count) in HISTORY {
        for sequence in 0..count {
            let offset = produce(&leader, identity, sequence);
            assert_eq!(offset, Ok(base + sequence));
        }
    }
    log_bytes(&sim)
}

/// A follower that held several epochs of a producer, and lost the end of its
/// log to a cut, is filled again from the leader's log in order. Its epoch
/// journal already names the newest epoch, which must not stop the older ones:
/// it ends with the leader's bytes, and as a leader itself it still refuses
/// every stale session.
#[test]
fn a_follower_refilling_older_epochs_ends_with_the_leaders_bytes() {
    for v2 in [false, true] {
        let leader_log = leaders_log(v2);
        for cut in [0, 3, 6, 10, 13] {
            for batched in [false, true] {
                let when = format!("v2 {v2}, cut at {cut}, batched {batched}");
                let disk = new_disk();
                let env = disk.env(SEED);
                let node = follower(&env, create_segment(&env, v2), 0);
                node.apply_append_batch(&history_from(0)).unwrap();
                node.truncate_to(cut).unwrap();
                drop(node);

                let node = restarted(&env, 0);
                assert_eq!(node.next_offset(), cut, "{when}");
                if batched {
                    node.apply_append_batch(&history_from(cut))
                        .unwrap_or_else(|error| panic!("{when}: {error:?}"));
                } else {
                    for request in history_from(cut) {
                        node.apply_append(&request)
                            .unwrap_or_else(|error| panic!("{when}: {error:?}"));
                    }
                }
                drop(node);
                assert!(log_bytes(&disk) == leader_log, "another log: {when}");

                let leader = promoted(&env);
                for (epoch, sequence) in [(0, 0), (1, 6), (2, 0), (2, 4)] {
                    let stale = produce(&leader, (PRODUCER, epoch), sequence);
                    assert_eq!(stale, Err(ErrorCode::Fenced), "epoch {epoch}: {when}");
                }
                assert_eq!(
                    produce(&leader, (PRODUCER, 5), 3),
                    Ok(HISTORY_END),
                    "{when}"
                );
            }
        }
    }
}

/// A leader rebuilt by `vtopctl node repair` has the log and no epoch journal.
/// In a v1 range its log does not tell a producer's epochs apart, so it admits
/// a stale session. A follower whose log holds the newer epoch must refuse the
/// record, or a quorum would acknowledge it.
#[test]
fn a_follower_refuses_a_stale_producer_that_a_repaired_leader_admitted() {
    for v2 in [false, true] {
        for (epoch, sequence) in [(1, 6), (2, 4)] {
            let when = format!("v2 {v2}, epoch {epoch}");
            let disk = new_disk();
            let env = disk.env(SEED);
            let node = follower(&env, create_segment(&env, v2), 0);
            node.apply_append_batch(&history_from(0)).unwrap();
            drop(node);

            let repaired = new_disk();
            repaired.restore(&disk.snapshot());
            let repaired = repaired.env(SEED);
            let segment = ActiveSegment::recover_in(&repaired, active_path()).unwrap();
            let lost = ProducerEpochJournal::open_in(&repaired, "/range/lost-epochs").unwrap();
            let leader = LocalBroker::new(segment, lost, range(), LEADER_EPOCH).unwrap();
            let admitted = produce(&leader, (PRODUCER, epoch), sequence);
            if v2 {
                assert_eq!(admitted, Err(ErrorCode::Fenced), "{when}");
            } else {
                assert_eq!(admitted, Ok(HISTORY_END), "{when}");
            }

            let stale = append(HISTORY_END, (PRODUCER, epoch), sequence, 1);
            let node = restarted(&env, 0);
            for answer in [
                node.apply_append(&stale).map(|_| ()),
                node.apply_append_batch(&[stale]).map(|_| ()),
            ] {
                assert!(
                    matches!(answer, Err((ErrorCode::Fenced, _))),
                    "{when}: {answer:?}"
                );
            }
            assert_eq!(node.next_offset(), HISTORY_END, "{when}");
        }
    }
}

/// The same, when the newest epoch in the follower's journal is not the newest
/// in its log: the journal is ahead after a failed batch or a cut, and a
/// replica rebuilt by `vtopctl node repair` has none. Any newer epoch in the
/// log refuses the stale one. A cut that takes that epoch away allows it again.
#[test]
fn a_follower_judges_a_stale_producer_by_its_log_and_not_by_its_journal() {
    let ahead: [(&[u64], u64); 4] = [
        // Every epoch is in the journal, near or far from the stale one.
        (&[1, 2, 5], 2),
        (&[1, 1000, 5000], 1000),
        // The journal was ahead before the log took its first epoch.
        (&[5], 2),
        (&[], 2),
    ];
    for (journaled, newer) in ahead {
        for v2 in [false, true] {
            let when = format!("v2 {v2}, journal {journaled:?}, log 1 and {newer}");
            let disk = new_disk();
            let env = disk.env(SEED);
            let mut epochs = journal(&env);
            for epoch in journaled {
                epochs.accept(PRODUCER, *epoch).unwrap();
            }
            drop(epochs);
            let node = follower(&env, create_segment(&env, v2), 0);
            node.apply_append_batch(&[
                append(0, (PRODUCER, 1), 0, 6),
                append(6, (OTHER, 1), 0, 2),
                append(8, (PRODUCER, newer), 0, 4),
            ])
            .unwrap();

            let stale = |base| append(base, (PRODUCER, 1), 6, 1);
            let refuses = |node: &InProcessFollower, when: &str| {
                for answer in [
                    node.apply_append(&stale(12)).map(|_| ()),
                    node.apply_append_batch(&[stale(12), append(13, (OTHER, 1), 2, 1)])
                        .map(|_| ()),
                ] {
                    assert!(
                        matches!(answer, Err((ErrorCode::Fenced, _))),
                        "{when}: {answer:?}"
                    );
                }
                assert_eq!(node.next_offset(), 12, "{when}");
            };
            refuses(&node, &when);
            drop(node);
            if journaled.is_empty() {
                env.storage.remove_file(Path::new("/range/epochs")).unwrap();
            }
            let node = restarted(&env, 0);
            refuses(&node, &format!("{when}, restarted"));

            node.apply_append(&append(12, (PRODUCER, newer), 4, 1))
                .unwrap_or_else(|error| panic!("the live session, {when}: {error:?}"));
            node.truncate_to(8).unwrap();
            node.apply_append(&stale(8))
                .unwrap_or_else(|error| panic!("after the cut, {when}: {error:?}"));
            node.apply_append(&append(9, (PRODUCER, newer), 0, 1))
                .unwrap_or_else(|error| panic!("the refill, {when}: {error:?}"));
            assert_eq!(node.next_offset(), 10, "{when}");
        }
    }
}

/// A follower that is behind takes several epochs of a producer in one batch.
/// Each epoch is durable in its journal before the batch's records are, so a
/// crash in between leaves the journal ahead of the log. Wherever the crash
/// lands, the follower takes the rest of the leader's log after it.
#[test]
fn a_crash_inside_a_batch_of_several_epochs_does_not_stop_a_follower() {
    const HELD: usize = 1;
    let held = HISTORY[HELD].0;
    for v2 in [false, true] {
        let leader_log = leaders_log(v2);
        let behind = || {
            let sim = new_disk();
            let env = sim.env(SEED);
            let node = follower(&env, create_segment(&env, v2), 0);
            node.apply_append_batch(&history_from(0)[..HELD]).unwrap();
            assert_eq!(node.next_offset(), held);
            (sim, env, node)
        };
        let (sim, _env, node) = behind();
        let first = sim.op_count();
        node.apply_append_batch(&history_from(held)).unwrap();
        let last = sim.op_count();
        drop(node);

        let mut lost_the_batch = 0;
        for op in first..last {
            let when = format!("v2 {v2}, crash before {op} of {first}..{last}, seed {SEED:#x}");
            let (sim, env, node) = behind();
            sim.set_fault(FaultPlan::CrashBefore(op));
            let acknowledged = node.apply_append_batch(&history_from(held)).is_ok();
            assert!(sim.has_crashed(), "the fault did not trigger: {when}");
            drop(node);
            sim.reboot();
            sim.set_fault(FaultPlan::None);

            let node = restarted(&env, 0);
            let from = node.next_offset();
            let kept = if acknowledged { HISTORY_END } else { held };
            assert!(from >= kept, "lost a record: {when}");
            lost_the_batch += usize::from(from == held);
            for request in history_from(from) {
                node.apply_append(&request)
                    .unwrap_or_else(|error| panic!("{when}: {error:?}"));
            }
            drop(node);
            assert!(log_bytes(&sim) == leader_log, "another log: {when}");
        }
        assert!(lost_the_batch > 0, "no crash fell inside the batch");
    }
}

/// Offsets below this hold the producer's first epoch, and the other producer.
const OLD: u64 = 100;
/// The first `2 * INTERLEAVED` offsets alternate between the two producers.
const INTERLEAVED: u64 = 5;
/// The last sequence of the producer's first epoch, at offset `OLD - 1`.
const LAST: u64 = OLD - INTERLEAVED - 1;

/// A follower's disk: the producer's first epoch, then a second one with a
/// whole window of records, which is all its log then remembers.
fn forgotten_epoch() -> &'static SimDiskState {
    static DISK: OnceLock<SimDiskState> = OnceLock::new();
    DISK.get_or_init(|| {
        let sim = new_disk();
        let env = sim.env(SEED);
        let node = follower(&env, create_segment(&env, true), 0);
        for sequence in 0..INTERLEAVED {
            for (at, producer) in [(0, PRODUCER), (1, OTHER)] {
                let request = append(2 * sequence + at, (producer, 1), sequence, 1);
                node.apply_append(&request).unwrap();
            }
        }
        let rest = append(
            2 * INTERLEAVED,
            (PRODUCER, 1),
            INTERLEAVED,
            OLD - 2 * INTERLEAVED,
        );
        node.apply_append(&rest).unwrap();
        let mut sent = 0;
        while sent < PRODUCER_SEQUENCE_WINDOW {
            let count = 512.min(PRODUCER_SEQUENCE_WINDOW - sent);
            let request = append(OLD + sent, (PRODUCER, 2), sent, count);
            node.apply_append(&request).unwrap();
            sent += count;
        }
        assert_eq!(node.next_offset(), OLD + sent);
        sim.snapshot()
    })
}

const FORGOTTEN_TIP: u64 = OLD + PRODUCER_SEQUENCE_WINDOW;

fn disk_with_a_forgotten_epoch() -> SimStorage {
    let sim = new_disk();
    sim.restore(forgotten_epoch());
    sim
}

/// The producer's stale sessions are refused by the leader, whether or not the
/// record is one its log once took and has since forgotten.
#[test]
fn the_leader_refuses_a_stale_producer_it_no_longer_remembers() {
    let sim = disk_with_a_forgotten_epoch();
    let env = sim.env(SEED);
    for when in ["after a restart", "after another"] {
        let leader = promoted(&env);
        for (epoch, sequence) in [(0, 0), (1, 0), (1, LAST), (1, LAST + 1)] {
            let stale = produce(&leader, (PRODUCER, epoch), sequence);
            assert_eq!(stale, Err(ErrorCode::Fenced), "epoch {epoch} {when}");
        }
        assert_eq!(
            produce(&leader, (PRODUCER, 2), 0),
            Ok(OLD),
            "a retry {when}"
        );
    }
    // Without the journal the log still refuses a new record of an old epoch:
    // which epoch is the newest was never part of the window.
    let journal = ProducerEpochJournal::open_in(&env, "/range/lost-epochs").unwrap();
    let segment = ActiveSegment::recover_in(&env, active_path()).unwrap();
    let leader = LocalBroker::new(segment, journal, range(), LEADER_EPOCH).unwrap();
    assert_eq!(
        produce(&leader, (PRODUCER, 1), LAST + 1),
        Err(ErrorCode::Fenced)
    );
}

/// Records too old for the window, held where the leader holds them, are
/// acknowledged and nothing is cut: a run of them, and retries with another
/// producer's records between them.
#[test]
fn a_follower_acknowledges_forgotten_records_its_log_holds() {
    let sim = disk_with_a_forgotten_epoch();
    let env = sim.env(SEED);
    for mark in [0, FORGOTTEN_TIP] {
        let node = restarted(&env, mark);
        for request in [
            append(OLD - 1, (PRODUCER, 1), LAST, 1),
            append(2 * INTERLEAVED, (PRODUCER, 1), INTERLEAVED, 20),
            append(2, (PRODUCER, 1), 1, 3),
        ] {
            let sequence = request.first_sequence;
            let answer = node.apply_append(&request);
            assert!(answer.is_ok(), "from sequence {sequence}: {answer:?}");
            assert_eq!(node.next_offset(), FORGOTTEN_TIP, "sequence {sequence}");
        }
    }
}

/// The two requests a follower must not take for held: one with a forgotten
/// record next to one it never had (from a stale session of the producer that
/// reached the new leader), and one whose forgotten record has other content.
fn disputed_requests() -> [ReplicaAppendRequest; 2] {
    let mut other_content = append(OLD - 4, (PRODUCER, 1), LAST - 3, 4);
    other_content.records[1].value = b"other".to_vec();
    [append(OLD, (PRODUCER, 1), LAST, 2), other_content]
}

/// Over records no quorum acknowledged, such a request replaces them, and what
/// the follower then holds is the leader's log.
#[test]
fn a_follower_replaces_unacknowledged_records_a_request_contradicts() {
    let [absent, other_content] = disputed_requests();
    for (request, tip) in [(absent, OLD + 1), (other_content, OLD)] {
        let base = request.expected_base_offset;
        let sim = disk_with_a_forgotten_epoch();
        let node = restarted(&sim.env(SEED), base);
        let answer = node.apply_append(&request).unwrap();
        assert_eq!(answer.local_committed_offset, tip, "from {base}");
        assert_eq!(node.next_offset(), tip, "from {base}");
    }
}

/// Over acknowledged records it is refused, and cuts none of them.
#[test]
fn a_contradicting_request_never_cuts_below_the_acknowledged_mark() {
    for (request, mark) in disputed_requests().into_iter().zip([OLD + 1, OLD - 2]) {
        let sim = disk_with_a_forgotten_epoch();
        let node = restarted(&sim.env(SEED), mark);
        let answer = node.apply_append(&request);
        assert!(answer.is_err(), "acknowledged: {answer:?}");
        assert_eq!(node.next_offset(), FORGOTTEN_TIP, "mark {mark}");
    }
}

/// A log is only cut inside its active segment or between two segments. When
/// the place to cut is inside a sealed one, the request is refused each time
/// and nothing changes: the follower stays behind until it is rebuilt.
#[test]
fn a_contradicting_request_never_cuts_inside_a_sealed_segment() {
    let sim = new_disk();
    let env = sim.env(SEED);
    let per_segment = PRODUCER_SEQUENCE_WINDOW / 2;
    let node = follower(&env, create_segment_of(&env, true, per_segment), 0);
    node.apply_append(&append(0, (PRODUCER, 1), 0, OLD))
        .unwrap();
    let mut sent = 0;
    while sent < PRODUCER_SEQUENCE_WINDOW {
        let request = append(OLD + sent, (PRODUCER, 2), sent, 512);
        node.apply_append(&request).unwrap();
        sent += 512;
    }
    drop(node);
    let open = || SegmentSet::open_in(&env, "/range").unwrap().unwrap();
    let set = open();
    assert!(
        set.sealed()[0].next_offset() > OLD,
        "the cut must be sealed"
    );
    let node = follower(&env, set, 0);

    // The epoch's last sequence and one the follower never had.
    let contradicting = append(OLD, (PRODUCER, 1), OLD - 1, 2);
    for attempt in 0..2 {
        let answer = node.apply_append(&contradicting);
        assert!(
            matches!(answer, Err((ErrorCode::Storage, _))),
            "attempt {attempt}: {answer:?}"
        );
        assert_eq!(node.next_offset(), FORGOTTEN_TIP, "attempt {attempt}");
    }
    drop(node);
    assert_eq!(open().committed_offset(), FORGOTTEN_TIP);
}

/// The follower is cut and takes the leader's record. The leader repeats
/// itself, and goes on: nothing is cut again, and the log is the leader's.
fn converge(node: &InProcessFollower, when: &str) {
    let [absent, _] = disputed_requests();
    // Refused once its new record is in: it then ends, counted from its base,
    // past the tail. What matters is that it changes nothing.
    let _ = node.apply_append(&absent);
    let _ = node.apply_append(&absent);
    assert_eq!(node.next_offset(), OLD + 1, "{when}");
    let next = append(OLD + 1, (PRODUCER, 1), LAST + 2, 1);
    let answer = node.apply_append(&next);
    assert!(answer.is_ok(), "{when}: {answer:?}");
    let answer = node.apply_append(&absent);
    assert!(answer.is_ok(), "{when}: {answer:?}");
    assert_eq!(node.next_offset(), OLD + 2, "{when}");
}

/// A leader that resends a disputed request reaches agreement with the
/// follower, also when the follower crashed at any storage operation between
/// the cut and the append that follows it. No acknowledged record is lost.
#[test]
fn a_crash_between_the_cut_and_the_append_still_converges() {
    let [absent, _] = disputed_requests();
    let sim = disk_with_a_forgotten_epoch();
    let env = sim.env(SEED);
    let node = restarted(&env, OLD);
    let first = sim.op_count();
    node.apply_append(&absent).unwrap();
    let last = sim.op_count();
    let trace = sim.trace();
    converge(&node, "without a crash");
    drop(node);
    let expected = log_bytes(&sim);

    // Finding the cut reads the log record by record. A read leaves the disk
    // as it was, so a crash before one is the crash before the next operation
    // that is no read, or before the last operation of all.
    let changes_nothing = |kind: TraceKind| {
        matches!(
            kind,
            TraceKind::HandleRead
                | TraceKind::HandleSeek
                | TraceKind::HandleLen
                | TraceKind::ReadFile
                | TraceKind::Exists
                | TraceKind::ReadDir
        )
    };
    let mut faults = Vec::new();
    for entry in trace.iter().filter(|e| (first..last).contains(&e.index)) {
        if !changes_nothing(entry.kind) || entry.index + 1 == last {
            faults.push(FaultPlan::CrashBefore(entry.index));
        }
        if entry.kind == TraceKind::HandleWrite {
            faults.push(FaultPlan::CrashDuringWrite {
                op: entry.index,
                byte_cut: entry.len as usize / 2,
            });
        }
    }
    for kind in [TraceKind::HandleSetLen, TraceKind::HandleWrite] {
        let covered = trace.iter().any(|entry| {
            entry.kind == kind && faults.contains(&FaultPlan::CrashBefore(entry.index))
        });
        assert!(covered, "no crash before a {kind:?}");
    }
    for fault in faults {
        let when = format!("{fault:?} of {first}..{last}, seed {SEED:#x}");
        let sim = disk_with_a_forgotten_epoch();
        let env = sim.env(SEED);
        let node = restarted(&env, OLD);
        sim.set_fault(fault);
        let acknowledged = node.apply_append(&absent).is_ok();
        assert!(sim.has_crashed(), "the fault did not trigger: {when}");
        drop(node);
        sim.reboot();
        sim.set_fault(FaultPlan::None);

        let node = restarted(&env, OLD);
        let kept = if acknowledged { OLD + 1 } else { OLD };
        assert!(node.next_offset() >= kept, "lost a record: {when}");
        converge(&node, &when);
        drop(node);
        assert!(log_bytes(&sim) == expected, "another log: {when}");
    }
}
