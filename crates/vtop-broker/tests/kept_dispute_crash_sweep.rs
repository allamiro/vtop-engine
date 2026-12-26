//! Deterministic crash sweep over a kept dispute's lifetime (#635).
//!
//! A replica fenced by a candidate that merely lacks its suffix keeps the
//! suffix (#611) and announces it in the fence reply. If that candidate is
//! established anyway, its first append or committed mark past the
//! dispute's start discards the suffix before anything is acked over it.
//! Before #635 the replica remembered the dispute in memory only. Killed
//! between the fence reply and that settlement, it came back holding the old
//! records with no record that they were disputed, and the catch-up path
//! acked the new leader's record at the disputed offset as a duplicate of a
//! DIFFERENT record (#261).
//!
//! The sweep runs the same harness shape as `epoch_journal_crash_sweep.rs`:
//! a workload over [`SimStorage`], a crash before every storage operation
//! and inside every write at every byte cut, then a reboot through the same
//! open path the data node uses. The workload starts from a durable fixture
//! (ten epoch-18 records, cluster mark 5) and covers the fence that keeps
//! 5..10 and the epoch-19 leader's append at 5 that settles it.
//!
//! What must hold after every crash whose fence reply was delivered:
//! * the replica reports its log as ending at the dispute's start for as
//!   long as it still holds the old suffix, so the leader re-sends from there;
//! * the leader's record at 5 replaces the old one; it is never acked as a
//!   duplicate of it;
//! * the five acknowledged records below the mark are untouched;
//! * once settled, the fencing-epoch journal is back at version 1, so an
//!   older binary is refused only while a dispute is pending.
//!
//! A crash BEFORE the reply leaves a replica the candidate never counted. It
//! is in the position of any replica absent from the fence, which is #261's
//! documented catch-up gap and not this test's subject; those runs are
//! recovered and counted but not judged.

use std::path::Path;
use std::sync::Arc;
use uuid::Uuid;
use vtop_broker::committed_floor::CommittedFloorFile;
use vtop_broker::fencing_epochs::{EpochStart, FencingEpochJournal};
use vtop_broker::replication::{ClusterCommittedOffset, InProcessFollower};
use vtop_broker::{MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimDiskState, SimStorage, TraceKind};
use vtop_log::{KeyRange, RangeLineage, SegmentConfig, SegmentDescriptor, SegmentSet};
use vtop_protocol::{CommittedHwmUpdate, ProduceRecord, RangeIdentity, ReplicaAppendRequest};

const SEED: u64 = 0x5eed_0635;
const DIR: &str = "/range";
const FOLLOWER: Uuid = Uuid::from_u128(0xA2);
const OLD_LEADER: Uuid = Uuid::from_u128(0xA1);
const NEW_LEADER: Uuid = Uuid::from_u128(0xA9);
const PRODUCER: Uuid = Uuid::from_u128(0xB1);
const OLD_EPOCH: u64 = 18;
const NEW_EPOCH: u64 = 19;
/// The cluster mark the replica learned before the fence, and the first
/// offset the fence keeps in dispute.
const DISPUTED_FROM: u64 = 5;
const HELD: u64 = 10;

fn range_identity() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn descriptor(range: &RangeIdentity) -> SegmentDescriptor {
    SegmentDescriptor {
        segment_id: Uuid::from_u128(0xE1),
        topic: range.topic.clone(),
        topic_epoch: range.topic_epoch,
        lineage: RangeLineage {
            range_id: range.range_id,
            generation: range.range_generation,
            key_range: KeyRange::full(),
            parents: Vec::new(),
        },
        base_offset: 0,
    }
}

fn path(name: &str) -> String {
    format!("{DIR}/{name}")
}

/// Values tell the two leaderships' records apart: an ack over the wrong
/// one is invisible to offsets alone.
fn value(leader: Uuid, offset: u64) -> Vec<u8> {
    let who = if leader == NEW_LEADER { "new" } else { "old" };
    format!("{who}-{offset}").into_bytes()
}

fn append_request(epoch: u64, leader: Uuid, offset: u64) -> ReplicaAppendRequest {
    ReplicaAppendRequest {
        range: range_identity(),
        fencing_epoch: epoch,
        leader_node_id: leader,
        expected_base_offset: offset,
        producer_id: PRODUCER,
        producer_epoch: 1,
        first_sequence: offset,
        records: vec![ProduceRecord {
            timestamp_millis: 1_000,
            key: b"k".to_vec(),
            value: value(leader, offset),
        }],
    }
}

/// The epoch-19 candidate never received 5..10 and adopted 19 at its own
/// tail, 5: the #611 shape, which proves nothing against them.
fn candidate_history() -> [EpochStart; 2] {
    [
        EpochStart {
            epoch: OLD_EPOCH,
            start_offset: 0,
        },
        EpochStart {
            epoch: NEW_EPOCH,
            start_offset: DISPUTED_FROM,
        },
    ]
}

/// Open a replica over `env` exactly as `data_node` does after a restart:
/// segments, both journals and the committed floor reopened from disk,
/// nothing carried over in memory. `None` when the disk refuses (only
/// expected while a crash is in progress).
fn open_replica(env: &Env, meta: &MetaFencingEpoch) -> Option<Arc<InProcessFollower>> {
    let segment = SegmentSet::open_in(env, DIR).ok()??;
    let producer_epochs = ProducerEpochJournal::open_in(env, path("epochs")).ok()?;
    let floor = CommittedFloorFile::open_in(env, path("committed-floor")).ok()?;
    let node = Arc::new(
        InProcessFollower::new(
            FOLLOWER,
            segment,
            producer_epochs,
            range_identity(),
            OLD_EPOCH,
            meta.clone(),
            ClusterCommittedOffset::new(floor.floor()),
        )
        .ok()?,
    );
    node.set_fencing_epoch_journal(FencingEpochJournal::open_in(env, path("fencing-epochs")).ok()?);
    node.set_committed_floor(floor);
    Some(node)
}

/// The durable starting point: ten epoch-18 records, the cluster mark at 5
/// (persisted by the floor), shut down in order.
fn fixture() -> SimDiskState {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(DIR));
    let env = sim.env(SEED);
    let meta = MetaFencingEpoch::new(OLD_EPOCH);
    let segment = SegmentSet::create_in(
        &env,
        DIR,
        descriptor(&range_identity()),
        SegmentConfig::default(),
    )
    .expect("create the range");
    let node = InProcessFollower::new(
        FOLLOWER,
        segment,
        ProducerEpochJournal::open_in(&env, path("epochs")).expect("producer journal"),
        range_identity(),
        OLD_EPOCH,
        meta,
        ClusterCommittedOffset::new(0),
    )
    .expect("follower");
    node.set_fencing_epoch_journal(
        FencingEpochJournal::open_in(&env, path("fencing-epochs")).expect("epoch journal"),
    );
    node.set_committed_floor(CommittedFloorFile::open_in(&env, path("committed-floor")).unwrap());
    for offset in 0..HELD {
        node.apply_append(&append_request(OLD_EPOCH, OLD_LEADER, offset))
            .expect("fixture append");
    }
    node.observe_hwm(&CommittedHwmUpdate {
        range: range_identity(),
        fencing_epoch: OLD_EPOCH,
        committed_high_watermark: DISPUTED_FROM,
    })
    .expect("fixture mark");
    node.quiesce().expect("fixture shutdown");
    sim.snapshot()
}

/// How far the workload got before the crash, as the outside world saw it.
#[derive(Clone, Copy, Debug, Default)]
struct Progress {
    /// The fence returned a reply the candidate counts, announcing 5..10.
    announced: bool,
    /// The leader's append at 5 was acked.
    settled: bool,
}

/// Fence (keeps 5..10), then the established leader appends at 5 (settles).
fn run_workload(env: &Env) -> Progress {
    let mut progress = Progress::default();
    let meta = MetaFencingEpoch::new(NEW_EPOCH);
    let Some(node) = open_replica(env, &meta) else {
        return progress;
    };
    match node.fence(NEW_EPOCH, &candidate_history()) {
        Ok(outcome) => {
            assert_eq!(
                (outcome.truncated_records, outcome.next_offset),
                (0, HELD),
                "precondition: the fence keeps the suffix the candidate lacks"
            );
            // A reply with no history is an Unknown answer: the candidate
            // records it but never counts it (#577), so it announced
            // nothing. That is the shape of a crash that broke the journal
            // while the fence adopted its epoch.
            progress.announced = !outcome.epoch_starts.is_empty();
        }
        Err(_) => return progress,
    }
    if node
        .apply_append(&append_request(NEW_EPOCH, NEW_LEADER, DISPUTED_FROM))
        .is_ok()
    {
        progress.settled = true;
    }
    progress
}

fn journal_version(sim: &SimStorage) -> u16 {
    let disk = sim.snapshot();
    let bytes = &disk.files[&Path::new(&path("fencing-epochs")).to_path_buf()];
    u16::from_be_bytes([bytes[8], bytes[9]])
}

/// What recovery found, for the coverage assertions.
#[derive(Clone, Copy, Debug, Default)]
struct Recovered {
    /// The reopened replica still held the old suffix.
    held_old_suffix: bool,
}

/// Reboot, reopen, let the lease watcher adopt 19, and let the epoch-19
/// leader do what it does on reconnect: read the status, re-send what the
/// status says is missing from 5, and publish its mark. Judges announced runs.
fn recover_and_check(sim: &SimStorage, env: &Env, progress: Progress, context: &str) -> Recovered {
    sim.reboot();
    let meta = MetaFencingEpoch::new(NEW_EPOCH);
    let node = open_replica(env, &meta)
        .unwrap_or_else(|| panic!("the replica must reopen after any crash ({context})"));
    node.adopt_fencing_epoch(NEW_EPOCH);

    let held_old_suffix = node.next_offset() > DISPUTED_FROM + 1;
    let (_, reported_next) = node.replication_status();
    if progress.announced && held_old_suffix {
        assert!(
            reported_next <= DISPUTED_FROM,
            "the reopened replica holds the suffix its fence reply kept in dispute from \
             {DISPUTED_FROM} but reports its log as ending at {reported_next}: the leader would \
             drop the records it must send there ({context})"
        );
    }

    let ack = node.apply_append(&append_request(NEW_EPOCH, NEW_LEADER, DISPUTED_FROM));
    if progress.announced {
        ack.as_ref().unwrap_or_else(|error| {
            panic!("the established leader's append at {DISPUTED_FROM} was refused: {error:?} ({context})")
        });
    }
    if ack.is_err() {
        return Recovered { held_old_suffix };
    }
    node.observe_hwm(&CommittedHwmUpdate {
        range: range_identity(),
        fencing_epoch: NEW_EPOCH,
        committed_high_watermark: DISPUTED_FROM + 1,
    })
    .unwrap_or_else(|error| panic!("the leader's mark: {error:?} ({context})"));

    let fetched = node
        .fetch(0, usize::MAX, 64)
        .unwrap_or_else(|error| panic!("fetch after recovery: {error} ({context})"));
    for record in fetched.records.iter().filter(|r| r.offset < DISPUTED_FROM) {
        assert_eq!(
            record.record.value,
            value(OLD_LEADER, record.offset),
            "an acknowledged record below the mark changed ({context})"
        );
    }
    if progress.announced {
        assert_eq!(
            node.next_offset(),
            DISPUTED_FROM + 1,
            "the leader's append at {DISPUTED_FROM} was acked over the old suffix instead of \
             replacing it: this replica was counted for a record it does not hold (#261, \
             #635) ({context})"
        );
        let at = fetched
            .records
            .iter()
            .find(|r| r.offset == DISPUTED_FROM)
            .unwrap_or_else(|| panic!("no record at {DISPUTED_FROM} after recovery ({context})"));
        assert_eq!(
            at.record.value,
            value(NEW_LEADER, DISPUTED_FROM),
            "the record at {DISPUTED_FROM} is not the established leader's ({context})"
        );
        assert_eq!(
            journal_version(sim),
            1,
            "a settled dispute left the epoch journal gated against older binaries ({context})"
        );
    }
    Recovered { held_old_suffix }
}

/// #635, the named case: the replica dies right after its fence reply,
/// before the new leader's first append. Before the fix it came back with
/// the old suffix and no dispute, reported its full log, and acked the
/// leader's record at 5 as a duplicate of a different one.
#[test]
fn a_replica_killed_between_its_fence_reply_and_settlement_still_replaces_the_kept_suffix() {
    let fixture = fixture();
    let sim = SimStorage::new();
    sim.restore(&fixture);
    let env = sim.env(SEED);
    let meta = MetaFencingEpoch::new(NEW_EPOCH);
    let node = open_replica(&env, &meta).expect("open the fixture");
    let outcome = node
        .fence(NEW_EPOCH, &candidate_history())
        .expect("the fence keeps the suffix");
    assert_eq!((outcome.truncated_records, outcome.next_offset), (0, HELD));
    drop(node);
    // kill -9: everything not yet synced is gone.
    sim.crash();

    let recovered = recover_and_check(
        &sim,
        &env,
        Progress {
            announced: true,
            settled: false,
        },
        "killed after the fence reply",
    );
    assert!(
        recovered.held_old_suffix,
        "precondition: the suffix survived"
    );
}

#[test]
fn a_crash_before_every_operation_never_acks_over_an_announced_kept_suffix() {
    let fixture = fixture();
    let clean = SimStorage::new();
    clean.restore(&fixture);
    let clean_progress = run_workload(&clean.env(SEED));
    assert!(
        clean_progress.announced && clean_progress.settled,
        "the clean run must fence and settle: {clean_progress:?}"
    );
    let total = clean.op_count();

    let mut kept_across_a_restart = 0;
    for op in 0..total {
        let context = format!("crash-before op={op} seed={SEED:#x}");
        let sim = SimStorage::new();
        sim.restore(&fixture);
        let env = sim.env(SEED);
        sim.set_fault(FaultPlan::CrashBefore(op));
        let progress = run_workload(&env);
        assert!(sim.has_crashed(), "{context}");
        let recovered = recover_and_check(&sim, &env, progress, &context);
        if progress.announced && recovered.held_old_suffix {
            kept_across_a_restart += 1;
        }
    }
    assert!(
        kept_across_a_restart > 0,
        "no crash point fell between the fence reply and settlement; the sweep never reached \
         #635's window"
    );
}

#[test]
fn a_torn_write_anywhere_in_the_fence_or_settlement_never_acks_over_an_announced_kept_suffix() {
    let fixture = fixture();
    let clean = SimStorage::new();
    clean.restore(&fixture);
    run_workload(&clean.env(SEED));
    let trace = clean.trace();

    let mut runs = 0;
    for entry in trace
        .iter()
        .filter(|entry| entry.kind == TraceKind::HandleWrite)
    {
        for cut in 0..=entry.len as usize {
            let context = format!(
                "torn-write op={} cut={cut} len={} seed={SEED:#x}",
                entry.index, entry.len
            );
            let sim = SimStorage::new();
            sim.restore(&fixture);
            let env = sim.env(SEED);
            sim.set_fault(FaultPlan::CrashDuringWrite {
                op: entry.index,
                byte_cut: cut,
            });
            let progress = run_workload(&env);
            assert!(sim.has_crashed(), "{context}");
            recover_and_check(&sim, &env, progress, &context);
            runs += 1;
        }
    }
    assert!(runs > 0, "the workload made no writes to tear");
}

/// #643 review (cubic P1). A stale record found at open whose clear FAILS is
/// still on disk, and the process must not serve past it as if it were gone.
/// Here the record (kept from 5) starts below the mark the replica later
/// learned (7), so it is stale; its clear is failed once. The replica must
/// keep something held that stops it acking past its current tail until a
/// retry clears the record. Dropping it from memory let the next append be
/// acked through 11 while the record sat on disk.
#[test]
fn a_stale_record_whose_clear_fails_at_open_keeps_the_replica_from_acking_past_it() {
    let fixture = fixture();
    let base = {
        let sim = SimStorage::new();
        sim.restore(&fixture);
        let env = sim.env(SEED);
        let meta = MetaFencingEpoch::new(NEW_EPOCH);
        let node = open_replica(&env, &meta).expect("open the fixture");
        let outcome = node
            .fence(NEW_EPOCH, &candidate_history())
            .expect("the fence keeps 5..10");
        assert_eq!((outcome.truncated_records, outcome.next_offset), (0, HELD));
        drop(node);
        CommittedFloorFile::open_in(&env, path("committed-floor"))
            .unwrap()
            .save(7)
            .expect("the mark moves past the record's start");
        sim.snapshot()
    };

    // Find the open's first write to the record: the stale clear.
    let clear_op = {
        let sim = SimStorage::new();
        sim.restore(&base);
        let meta = MetaFencingEpoch::new(NEW_EPOCH);
        drop(open_replica(&sim.env(SEED), &meta).expect("reopen"));
        sim.trace()
            .into_iter()
            .find(|entry| {
                entry.path.to_string_lossy().ends_with("kept-dispute")
                    && matches!(entry.kind, TraceKind::HandleWrite | TraceKind::HandleSetLen)
            })
            .expect("the open clears the stale record")
            .index
    };

    let sim = SimStorage::new();
    sim.restore(&base);
    let env = sim.env(SEED);
    sim.set_fault(FaultPlan::FailOp {
        op: clear_op,
        kind: std::io::ErrorKind::Other,
    });
    let meta = MetaFencingEpoch::new(NEW_EPOCH);
    let node = open_replica(&env, &meta).expect("the open survives a failed clear");
    assert_eq!(node.cluster_committed().get(), 7, "precondition: the mark");

    // A newer epoch's leader appends past the tail. Nothing settles under
    // it, so only what the open held decides how far this replica acks.
    meta.set(NEW_EPOCH + 1);
    node.adopt_fencing_epoch(NEW_EPOCH + 1);
    let ack = node
        .apply_append(&append_request(NEW_EPOCH + 1, NEW_LEADER, HELD))
        .expect("the append itself lands");
    assert_eq!(
        ack.local_committed_offset, HELD,
        "the replica acked past a stale record it could not clear, which is still on disk"
    );
}

// --- a cut below the dispute ------------------------------------------------

/// The leader of the fence below, and its epoch.
const NEWEST_EPOCH: u64 = 20;
/// The first offset at which that leader holds another record. It lies below
/// the dispute, and the histories do not show it.
const CUT_AT: u64 = 3;
/// How far the leader sends its records.
const SENT_THROUGH: u64 = 8;

/// Who wrote the leader's records. The replica holds 4..10 of epoch 19 too, so
/// the fence keeps 5..10 in dispute, and this history waits for that.
fn leaders_history() -> [EpochStart; 3] {
    [(OLD_EPOCH, 0), (NEW_EPOCH, 4), (NEWEST_EPOCH, 5)].map(|(epoch, start_offset)| EpochStart {
        epoch,
        start_offset,
    })
}

/// Ten records, four of epoch 18 and six of epoch 19, and the mark at 2.
fn fixture_with_two_epochs() -> SimDiskState {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(DIR));
    let env = sim.env(SEED);
    let meta = MetaFencingEpoch::new(OLD_EPOCH);
    let range = descriptor(&range_identity());
    drop(SegmentSet::create_in(&env, DIR, range, SegmentConfig::default()).expect("the range"));
    let node = open_replica(&env, &meta).expect("open an empty range");
    for offset in 0..HELD {
        let epoch = if offset < 4 { OLD_EPOCH } else { NEW_EPOCH };
        meta.set(epoch);
        node.adopt_fencing_epoch(epoch);
        node.apply_append(&append_request(epoch, OLD_LEADER, offset))
            .expect("fixture append");
    }
    node.observe_hwm(&CommittedHwmUpdate {
        range: range_identity(),
        fencing_epoch: NEW_EPOCH,
        committed_high_watermark: 2,
    })
    .expect("fixture mark");
    node.quiesce().expect("fixture shutdown");
    sim.snapshot()
}

/// [`fixture_with_two_epochs`], after the fence that keeps 5..10.
fn fenced_with_two_epochs() -> SimDiskState {
    let sim = SimStorage::new();
    sim.restore(&fixture_with_two_epochs());
    let meta = MetaFencingEpoch::new(NEWEST_EPOCH);
    let node = open_replica(&sim.env(SEED), &meta).expect("open the fixture");
    assert!(fence_keeps_the_suffix(&node), "precondition");
    drop(node);
    sim.snapshot()
}

/// Whether the replica answered the fence with its history, as a leader needs.
fn fence_keeps_the_suffix(node: &InProcessFollower) -> bool {
    match node.fence(NEWEST_EPOCH, &leaders_history()) {
        Ok(outcome) => {
            assert_eq!((outcome.truncated_records, outcome.next_offset), (0, HELD));
            !outcome.epoch_starts.is_empty()
        }
        Err(_) => false,
    }
}

/// The leader sends its record at `offset`, once.
fn send(node: &InProcessFollower, offset: u64) -> Result<(), String> {
    node.apply_append(&append_request(NEWEST_EPOCH, NEW_LEADER, offset))
        .map(|_| ())
        .map_err(|(code, why)| format!("{code:?}: {why}"))
}

/// The disk works again, and the leader sends all it has from [`CUT_AT`] on. The
/// replica takes it, files each record under the epoch that wrote it, and has no
/// dispute left. A journal write that is owed is tried about once a second, and
/// the lease watcher comes again meanwhile.
fn assert_it_goes_on(sim: &SimStorage, node: &InProcessFollower, context: &str) {
    for offset in CUT_AT..SENT_THROUGH {
        let end = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while let Err(why) = send(node, offset) {
            assert!(
                std::time::Instant::now() < end,
                "STUCK at {offset}: {why} ({context})"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
            node.adopt_fencing_epoch(NEWEST_EPOCH);
        }
    }
    assert_eq!(node.next_offset(), SENT_THROUGH, "{context}");
    assert_eq!(
        node.epoch_starts(),
        leaders_history(),
        "WRONG EPOCH: the replica does not say who wrote its records ({context})"
    );
    assert_eq!(node.replication_status(), (SENT_THROUGH, SENT_THROUGH));
    assert_eq!(journal_version(sim), 1, "a dispute is left ({context})");
}

/// Fence, then the leader's first record cuts below the dispute, and the next
/// one is filed under the history that waited. Returns whether the fence was
/// answered.
fn cut_below_the_dispute(env: &Env) -> bool {
    let meta = MetaFencingEpoch::new(NEWEST_EPOCH);
    let Some(node) = open_replica(env, &meta) else {
        return false;
    };
    let announced = fence_keeps_the_suffix(&node);
    if announced {
        let _ = (CUT_AT..CUT_AT + 2).try_for_each(|offset| send(&node, offset));
    }
    announced
}

/// What a cut below the dispute changes on disk, in this order.
const STEPS: [&str; 4] = [
    "the log",
    "the dispute's record",
    "the journal",
    "the history that waited",
];

/// The changes to the disk that the leader's first record makes in
/// [`cut_below_the_dispute`]: the operation, and which of [`STEPS`] it is of.
fn steps_of_the_cut() -> Vec<(u64, usize)> {
    let sim = SimStorage::new();
    sim.restore(&fixture_with_two_epochs());
    let meta = MetaFencingEpoch::new(NEWEST_EPOCH);
    let node = open_replica(&sim.env(SEED), &meta).expect("open the fixture");
    assert!(fence_keeps_the_suffix(&node), "precondition");
    let first = sim.op_count();
    send(&node, CUT_AT).expect("the clean cut");
    let mut steps = Vec::new();
    for entry in sim.trace().into_iter().filter(|entry| {
        entry.index >= first
            && matches!(
                entry.kind,
                TraceKind::HandleWrite | TraceKind::HandleSetLen | TraceKind::HandleSyncData
            )
    }) {
        let name = entry.path.file_name().unwrap().to_string_lossy();
        let seen = steps.last().map_or(0, |(_, step)| *step);
        let step = match name.trim_end_matches(".rewrite") {
            // The leader's record, which is appended last, is no part of the cut.
            log if log.ends_with(".active") && seen == 0 => 0,
            "fencing-epochs.kept-dispute" => 1,
            // Not the one byte that says whether a dispute is pending.
            "fencing-epochs" if entry.kind == TraceKind::HandleSetLen || seen == 2 => 2,
            "fencing-epochs.leader" if seen >= 2 => 3,
            _ => continue,
        };
        steps.push((entry.index, step));
    }
    steps
}

/// A crash before every storage operation of the cut and inside every write of
/// it: between the cut of the log, the dispute's record, the cut of the journal
/// and the history that waited.
#[test]
fn a_crash_anywhere_in_a_cut_below_the_dispute_files_what_follows_under_its_epochs() {
    let fixture = fixture_with_two_epochs();
    let clean = SimStorage::new();
    clean.restore(&fixture);
    assert!(cut_below_the_dispute(&clean.env(SEED)), "the clean run");
    let mut plans: Vec<_> = (0..clean.op_count()).map(FaultPlan::CrashBefore).collect();
    for entry in clean.trace() {
        if entry.kind == TraceKind::HandleWrite {
            plans.extend(
                (0..=entry.len as usize).map(|byte_cut| FaultPlan::CrashDuringWrite {
                    op: entry.index,
                    byte_cut,
                }),
            );
        }
    }
    let steps = steps_of_the_cut();
    let mut judged = [0; 4];
    for plan in plans {
        let context = format!("{plan:?} seed={SEED:#x}");
        let (FaultPlan::CrashBefore(at) | FaultPlan::CrashDuringWrite { op: at, .. }) = plan else {
            unreachable!("the plans above are crashes");
        };
        let sim = SimStorage::new();
        sim.restore(&fixture);
        let env = sim.env(SEED);
        sim.set_fault(plan);
        let announced = cut_below_the_dispute(&env);
        assert!(sim.has_crashed(), "{context}");
        sim.reboot();
        let meta = MetaFencingEpoch::new(NEWEST_EPOCH);
        let node = open_replica(&env, &meta)
            .unwrap_or_else(|| panic!("the replica must reopen ({context})"));
        node.adopt_fencing_epoch(NEWEST_EPOCH);
        if announced {
            assert_it_goes_on(&sim, &node, &context);
            if let Some((_, step)) = steps.iter().find(|(op, _)| *op == at) {
                judged[*step] += 1;
            }
        }
    }
    assert!(
        judged.iter().all(|crashes| *crashes > 0),
        "a step of the cut saw no crash: {STEPS:?} saw {judged:?}"
    );
}

/// Every storage operation of the same cut is refused once, or until the disk
/// works again. The replica then goes on by itself, and never files a record
/// under the wrong epoch.
#[test]
fn a_refused_write_in_a_cut_below_the_dispute_leaves_no_record_under_the_wrong_epoch() {
    let fixture = fenced_with_two_epochs();
    let open = |sim: &SimStorage| {
        sim.restore(&fixture);
        let meta = MetaFencingEpoch::new(NEWEST_EPOCH);
        let node = open_replica(&sim.env(SEED), &meta).expect("reopen");
        assert!(fence_keeps_the_suffix(&node), "precondition");
        node
    };
    let clean = SimStorage::new();
    let node = open(&clean);
    let first = clean.op_count();
    send(&node, CUT_AT).expect("the clean cut");
    let last = clean.op_count();
    let kind = std::io::ErrorKind::StorageFull;
    let mut refused_the_clear = false;
    for op in first..last {
        for plan in [
            FaultPlan::FailOp { op, kind },
            FaultPlan::FailOpsFrom { op, kind },
        ] {
            let at = &clean.trace()[op as usize];
            let context = format!("{plan:?}: {:?} {}", at.kind, at.path.display());
            refused_the_clear |= at.path.to_string_lossy().ends_with("kept-dispute");
            let sim = SimStorage::new();
            let node = open(&sim);
            sim.set_fault(plan);
            let answer = send(&node, CUT_AT);
            sim.set_fault(FaultPlan::None);
            // The leader logs this answer, so it has to name the cause.
            let changes = matches!(
                at.kind,
                TraceKind::HandleWrite | TraceKind::HandleSetLen | TraceKind::HandleSyncData
            );
            if changes && at.path.to_string_lossy().ends_with("kept-dispute") {
                let why = answer.expect_err("the dispute is still recorded");
                assert!(why.contains("injected storage failure"), "{why}");
            }
            assert_it_goes_on(&sim, &node, &context);
        }
    }
    assert!(refused_the_clear, "the cut never cleared the dispute");
}

/// The replica was killed between the cut and the clear, and the clear at its
/// next start is refused. The dispute is still held then, and starts above the
/// log's end.
#[test]
fn a_refused_clear_at_the_start_after_such_a_cut_leaves_no_record_under_the_wrong_epoch() {
    let clears = |sim: &SimStorage| {
        let trace = sim.trace();
        let mut writes = trace.into_iter().filter(|entry| {
            entry.path.to_string_lossy().ends_with("kept-dispute")
                && matches!(entry.kind, TraceKind::HandleWrite)
        });
        writes.next().expect("it clears the dispute").index
    };
    let meta = MetaFencingEpoch::new(NEWEST_EPOCH);
    let fenced = fenced_with_two_epochs();
    let killed = {
        let clean = SimStorage::new();
        clean.restore(&fenced);
        let node = open_replica(&clean.env(SEED), &meta).expect("open");
        assert!(fence_keeps_the_suffix(&node), "precondition");
        // Past what the open and the fence wrote.
        let before = clean.op_count();
        send(&node, CUT_AT).expect("the clean cut");
        let trace = clean.trace();
        let clear = trace
            .iter()
            .skip(before as usize)
            .find(|entry| {
                entry.path.to_string_lossy().ends_with("kept-dispute")
                    && entry.kind == TraceKind::HandleWrite
            })
            .expect("the cut clears the dispute")
            .index;
        let sim = SimStorage::new();
        sim.restore(&fenced);
        let node = open_replica(&sim.env(SEED), &meta).expect("open");
        assert!(fence_keeps_the_suffix(&node), "precondition");
        sim.set_fault(FaultPlan::CrashBefore(clear));
        send(&node, CUT_AT).expect_err("it was killed");
        drop(node);
        sim.reboot();
        sim.snapshot()
    };
    let op = {
        let clean = SimStorage::new();
        clean.restore(&killed);
        let node = open_replica(&clean.env(SEED), &meta).expect("reopen");
        assert_eq!(node.next_offset(), CUT_AT, "precondition: the log is cut");
        clears(&clean)
    };
    let sim = SimStorage::new();
    sim.restore(&killed);
    sim.set_fault(FaultPlan::FailOp {
        op,
        kind: std::io::ErrorKind::StorageFull,
    });
    let node = open_replica(&sim.env(SEED), &meta).expect("a refused clear is not fatal");
    node.adopt_fencing_epoch(NEWEST_EPOCH);
    assert_it_goes_on(&sim, &node, "the clear at the start was refused");
}
