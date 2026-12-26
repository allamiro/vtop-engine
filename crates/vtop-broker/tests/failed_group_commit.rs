//! A follower whose disk refuses the one commit of a whole group.
//!
//! A leader sends the records of several producers as one group. The follower
//! writes all of them and then commits once. When that commit failed, the
//! records stayed in its log, written and not committed. The log cannot commit
//! after a failed write, and the leader's next request found the follower
//! "ahead but not durable". So one short storage failure, a full disk for a
//! second, kept the replica out until its process was restarted. With another
//! replica down, the range took no writes.
//!
//! Now the follower gives these records up. Nobody counts on them: the group
//! was answered with an error, and no fetch goes past the committed offset. The
//! leader sends them again.
//!
//! System model: one follower on the storage simulator, one error or a disk
//! that fails for a while and comes back, then a power loss. A failed fsync
//! either keeps its pages for the next one or loses them, and the next one
//! succeeds all the same. Safety: what is acknowledged is there after the power
//! loss, once and in order. Liveness: the first request after the disk is back is
//! taken.

use std::io::ErrorKind;
use std::path::Path;
use std::sync::{Arc, Barrier, Weak};
use std::thread;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use uuid::Uuid;
use vtop_broker::fencing_epochs::{EpochStart, FencingEpochJournal};
use vtop_broker::group_commit::GroupCommitConfig;
use vtop_broker::replication::{
    ClusterCommittedOffset, FlowControlConfig, InProcessFollower, LeaderLineage,
    NetworkFollowerConfig, NetworkedReplicaSet, ReplicaPeerHandler, ReplicaPeerServer, ReplicaSet,
};
use vtop_broker::{LocalBroker, MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimStorage, TraceKind};
use vtop_log::{
    KeyRange, LogError, RangeLineage, SegmentConfig, SegmentConfigV2, SegmentDescriptor,
    SegmentDescriptorV2, SegmentSet,
};
use vtop_protocol::{
    CommittedHwmUpdate, Durability, ErrorCode, Message, ProduceRecord, ProduceRequest,
    RangeIdentity, ReplicaAppendRequest, ReplicaAppendResponse, Role, WireFrame,
};

const SEED: u64 = 0x5eed_0727;
const LOG: &str = "/range";
const JOURNALS: &str = "/journals";
const LEADER: Uuid = Uuid::from_u128(0xA1);
const FOLLOWER: Uuid = Uuid::from_u128(0xA2);
const PRODUCER: Uuid = Uuid::from_u128(0xB1);
const OLD_EPOCH: u64 = 18;
const EPOCH: u64 = 19;
/// Records the follower holds before the group.
const BASE: u64 = 4;
const MEMBERS: u64 = 3;
const PER_MEMBER: u64 = 2;
const END: u64 = BASE + MEMBERS * PER_MEMBER;

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn create_log(env: &Env, v2: bool, max_segment_records: Option<u64>) -> SegmentSet {
    let (range, segment_id) = (range(), Uuid::from_u128(0xE1));
    let lineage = RangeLineage {
        range_id: range.range_id,
        generation: range.range_generation,
        key_range: KeyRange::full(),
        parents: Vec::new(),
    };
    if v2 {
        let mut config = SegmentConfigV2::default();
        config.max_segment_records = max_segment_records.unwrap_or(config.max_segment_records);
        let descriptor = SegmentDescriptorV2 {
            segment_id,
            topic: range.topic,
            topic_epoch: range.topic_epoch,
            lineage,
            base_offset: 0,
            segment_generation: 0,
            creation_node_id: LEADER,
            creation_fencing_epoch: OLD_EPOCH,
        };
        SegmentSet::create_v2_in(env, LOG, descriptor, config).unwrap()
    } else {
        let mut config = SegmentConfig::default();
        config.max_segment_records = max_segment_records.unwrap_or(config.max_segment_records);
        let descriptor = SegmentDescriptor {
            segment_id,
            topic: range.topic,
            topic_epoch: range.topic_epoch,
            lineage,
            base_offset: 0,
        };
        SegmentSet::create_in(env, LOG, descriptor, config).unwrap()
    }
}

fn value_of(sequence: u64) -> Vec<u8> {
    format!("v{sequence}").into_bytes()
}

fn records(first: u64, count: u64) -> Vec<ProduceRecord> {
    (first..first + count)
        .map(|sequence| ProduceRecord {
            timestamp_millis: 1_000,
            key: b"k".to_vec(),
            value: value_of(sequence),
        })
        .collect()
}

fn append(epoch: u64, base: u64, count: u64) -> ReplicaAppendRequest {
    ReplicaAppendRequest {
        range: range(),
        fencing_epoch: epoch,
        leader_node_id: LEADER,
        expected_base_offset: base,
        producer_id: PRODUCER,
        producer_epoch: 1,
        first_sequence: base,
        records: records(base, count),
    }
}

fn group() -> Vec<ReplicaAppendRequest> {
    (0..MEMBERS)
        .map(|member| append(EPOCH, BASE + member * PER_MEMBER, PER_MEMBER))
        .collect()
}

#[derive(Clone, Copy, Debug)]
struct Shape {
    v2: bool,
    max_segment_records: Option<u64>,
    /// The follower refuses the last member for its sequence. The members
    /// before it are committed all the same.
    last_refused: bool,
    /// The epoch journals are on the disk that fails, too.
    one_disk: bool,
    /// A failed fsync loses its pages, and the next one does not say so.
    sync_loses_writes: bool,
}

struct Case {
    sim: SimStorage,
    env: Env,
    journal_env: Env,
    node: InProcessFollower,
    first_op: u64,
    answer: Result<ReplicaAppendResponse, (ErrorCode, String)>,
}

/// A follower with BASE records of an older epoch, that then gets the group.
fn started(shape: Shape, fault: FaultPlan) -> Case {
    started_failing_first(shape, None, fault)
}

/// [`started`], where the operation `first` of the group fails as well.
fn started_failing_first(shape: Shape, first: Option<u64>, fault: FaultPlan) -> Case {
    let sim = SimStorage::new();
    let journals = if shape.one_disk {
        sim.clone()
    } else {
        SimStorage::new()
    };
    sim.set_failed_sync_loses_writes(shape.sync_loses_writes);
    sim.create_dir_all(Path::new(LOG));
    journals.create_dir_all(Path::new(JOURNALS));
    let (env, journal_env) = (sim.env(SEED), journals.env(SEED));
    let meta = MetaFencingEpoch::new(OLD_EPOCH);
    let node = InProcessFollower::new(
        FOLLOWER,
        create_log(&env, shape.v2, shape.max_segment_records),
        ProducerEpochJournal::open_in(&journal_env, Path::new(JOURNALS).join("epochs")).unwrap(),
        range(),
        OLD_EPOCH,
        meta.clone(),
        ClusterCommittedOffset::new(0),
    )
    .unwrap();
    node.set_fencing_epoch_journal(
        FencingEpochJournal::open_in(&journal_env, Path::new(JOURNALS).join("fencing-epochs"))
            .unwrap(),
    );
    for base in 0..BASE {
        node.apply_append(&append(OLD_EPOCH, base, 1)).unwrap();
    }
    node.observe_hwm(&CommittedHwmUpdate {
        range: range(),
        fencing_epoch: OLD_EPOCH,
        committed_high_watermark: BASE,
    })
    .unwrap();
    meta.set(EPOCH);
    node.adopt_fencing_epoch(EPOCH);
    let first_op = sim.op_count();
    sim.set_fault(fault);
    if let Some(op) = first {
        sim.fail_first(op, ErrorKind::StorageFull);
    }
    let mut sent = group();
    if shape.last_refused {
        sent.last_mut().unwrap().first_sequence += 1;
    }
    let answer = node.apply_append_batch(&sent);
    Case {
        sim,
        env,
        journal_env,
        node,
        first_op,
        answer,
    }
}

fn starts() -> Vec<EpochStart> {
    [(OLD_EPOCH, 0), (EPOCH, BASE)]
        .map(|(epoch, start_offset)| EpochStart {
            epoch,
            start_offset,
        })
        .to_vec()
}

/// What the leader does first once the disk is back.
#[derive(Clone, Copy, Debug)]
enum Next {
    Group,
    /// The members one by one, as a leader sends them when no other producer
    /// is waiting.
    Appends,
    Status,
    /// The node's own, when it stands for election.
    Fence,
    /// The one that opens a leader's session, as the replica plane hands it on.
    LeadersFence,
    /// A majority without this follower holds the group.
    Mark,
    /// A consumer that reads from this follower.
    Fetch,
}

/// What a consumer is shown is right, and `None` while the log is closed: the
/// next write opens it.
fn shown(node: &InProcessFollower, context: &str) -> Option<u64> {
    let batch = match node.fetch(0, usize::MAX, usize::MAX) {
        Ok(batch) => batch,
        Err(error) => {
            let closed = LogError::WriterPoisoned.to_string();
            assert!(error.to_string().contains(&closed), "{error} ({context})");
            return None;
        }
    };
    let end = batch.next_offset;
    let values: Vec<_> = batch.records.into_iter().map(|r| r.record.value).collect();
    let expected: Vec<_> = (0..end).map(value_of).collect();
    assert_eq!(values, expected, "WRONG RECORDS SHOWN ({context})");
    Some(end)
}

fn send(node: &InProcessFollower, next: Next) -> Result<(), (ErrorCode, String)> {
    if matches!(next, Next::Appends) {
        for member in group() {
            node.apply_append(&member)?;
        }
        return Ok(());
    }
    node.apply_append_batch(&group()).map(|_| ())
}

/// What the follower answers, once it does.
fn answered<T>(
    mut ask: impl FnMut() -> Result<T, (ErrorCode, String)>,
    until: Instant,
    context: &str,
) -> T {
    loop {
        match ask() {
            Ok(answer) => return answer,
            Err(error) => assert!(
                Instant::now() < until,
                "STUCK: the disk is back, and the follower refuses ({context}): {error:?}"
            ),
        }
        thread::sleep(Duration::from_millis(100));
    }
}

/// The disk is back. The follower goes on without a restart, and a power loss
/// finds what it acknowledged. `wait` is for a journal write that was refused:
/// it is tried again once a second.
fn goes_on(case: Case, next: Next, wait: Duration, context: &str) {
    let Case {
        sim,
        env,
        journal_env,
        node,
        ..
    } = case;
    sim.set_fault(FaultPlan::None);
    let until = Instant::now() + wait;
    match next {
        Next::Status => {
            let ask = || ReplicaPeerHandler::status(&node, &range());
            let status = answered(ask, until, context);
            assert_eq!(
                status.next_offset, status.local_committed_offset,
                "{context}"
            );
        }
        Next::Fence => {
            let voted = answered(|| node.fence_locally(EPOCH), until, context);
            assert_eq!(voted, node.next_offset(), "{context}");
            assert_eq!(node.epoch_starts(), starts(), "{context}");
        }
        Next::LeadersFence => {
            let ask = || node.fence_sent_by(Some(LEADER), EPOCH, &starts());
            let voted = answered(ask, until, context);
            assert_eq!(
                voted.local_committed_offset,
                node.next_offset(),
                "{context}"
            );
            assert_eq!(voted.next_offset, node.next_offset(), "{context}");
            assert_eq!(voted.epoch_starts, starts(), "{context}");
        }
        Next::Mark => {
            let mark = CommittedHwmUpdate {
                range: range(),
                fencing_epoch: EPOCH,
                committed_high_watermark: END,
            };
            let ask = || node.observe_hwm_sent_by(Some(LEADER), &mark);
            answered(ask, until, context);
            // Only what it holds for good.
            let (committed, _) = node.replication_status();
            assert_eq!(shown(&node, context), Some(committed), "{context}");
        }
        Next::Fetch => {
            let end = shown(&node, context);
            assert!(end.is_none_or(|end| end == BASE), "{end:?} ({context})");
        }
        Next::Group | Next::Appends => {}
    }
    answered(|| send(&node, next), until, context);
    assert!(shown(&node, context) >= Some(BASE), "{context}");
    survives_a_power_loss(&sim, &env, &journal_env, node, context);
}

/// The node holds everything, and a power loss finds it.
fn survives_a_power_loss(
    sim: &SimStorage,
    env: &Env,
    journal_env: &Env,
    node: InProcessFollower,
    context: &str,
) {
    assert_eq!(node.replication_status(), (END, END), "{context}");
    assert_eq!(node.epoch_starts(), starts(), "{context}");
    drop(node);
    sim.crash();
    sim.reboot();
    let reopened = SegmentSet::open_in(env, LOG);
    let mut log = match reopened {
        Ok(Some(log)) => log,
        other => panic!("LOST: {:?} ({context})", other.err()),
    };
    assert_eq!(log.next_offset(), END, "LOST: {context}");
    let held = log.fetch_through(0, usize::MAX, usize::MAX, END).unwrap();
    let values: Vec<_> = held.records.into_iter().map(|r| r.record.value).collect();
    let expected: Vec<_> = (0..END).map(value_of).collect();
    assert_eq!(values, expected, "LOST: {context}");
    let journals = Path::new(JOURNALS);
    let history = FencingEpochJournal::open_in(journal_env, journals.join("fencing-epochs"));
    assert_eq!(history.unwrap().entries(), starts(), "{context}");
    let producers = ProducerEpochJournal::open_in(journal_env, journals.join("epochs"));
    assert_eq!(producers.unwrap().current(PRODUCER), Some(1), "{context}");
}

/// Fail at every storage operation of the group: once, or until the disk is
/// back, which is before or after the leader has sent the group twice more.
fn sweep(shape: Shape, nexts: &[Next], wait: Duration) {
    let kind = ErrorKind::StorageFull;
    let clean = started(shape, FaultPlan::None);
    assert_eq!(clean.answer.is_err(), shape.last_refused, "{shape:?}");
    let taken = if shape.last_refused {
        END - PER_MEMBER
    } else {
        END
    };
    assert_eq!(clean.node.replication_status(), (taken, taken), "{shape:?}");
    let last_op = clean.sim.op_count();
    let mut refused = 0;
    for op in clean.first_op..last_op {
        for (fault, more) in [
            (FaultPlan::FailOp { op, kind }, 0),
            (FaultPlan::FailOpsFrom { op, kind }, 0),
            (FaultPlan::FailOpsFrom { op, kind }, 2),
        ] {
            for next in nexts {
                let context = format!("{shape:?} {fault:?} sent {more} more times, then {next:?}");
                let case = started(shape, fault);
                refused += u32::from(case.answer.is_err());
                for _ in 0..more {
                    let _ = case.node.apply_append_batch(&group());
                    let (committed, _) = case.node.replication_status();
                    assert!((BASE..=END).contains(&committed), "{context}");
                }
                goes_on(case, *next, wait, &context);
            }
        }
    }
    assert!(refused > 0, "{shape:?}");
}

const ALL: [Next; 7] = [
    Next::Group,
    Next::Appends,
    Next::Status,
    Next::Fence,
    Next::LeadersFence,
    Next::Mark,
    Next::Fetch,
];

/// `last_refused`, in both formats, within one segment and with a roll after
/// the first and after the second member.
fn sweep_formats(last_refused: bool, sync_loses_writes: bool) {
    for v2 in [false, true] {
        for max_segment_records in [None, Some(BASE + PER_MEMBER), Some(2 * PER_MEMBER + 1)] {
            let shape = Shape {
                v2,
                max_segment_records,
                last_refused,
                one_disk: false,
                sync_loses_writes,
            };
            sweep(shape, &ALL, Duration::ZERO);
        }
    }
}

#[test]
fn a_follower_goes_on_after_a_group_its_disk_refused() {
    sweep_formats(false, false);
}

/// A second fsync proves nothing about what the first one was to write. The
/// follower acknowledges only what it wrote again and an fsync then covered.
#[test]
fn a_follower_does_not_count_on_the_fsync_after_a_failed_one() {
    for last_refused in [false, true] {
        sweep_formats(last_refused, true);
    }
}

/// The follower commits the members before the one it refuses, and that commit
/// can fail too.
#[test]
fn a_follower_goes_on_when_its_disk_refuses_the_members_before_a_refused_one() {
    sweep_formats(true, false);
}

/// The cut also takes the new epoch's entry, which starts where the group did,
/// and files it again. A full disk refuses that as well.
#[test]
fn a_follower_goes_on_when_its_epoch_history_is_on_the_disk_that_failed() {
    for sync_loses_writes in [false, true] {
        let shape = Shape {
            v2: false,
            max_segment_records: None,
            last_refused: false,
            one_disk: true,
            sync_loses_writes,
        };
        sweep(shape, &[Next::Group], Duration::from_secs(10));
    }
}

/// Where a node that starts again has the epoch from.
#[derive(Clone, Copy, Debug)]
enum Restart {
    /// It starts below the granted epoch, and adopts that one when it has read
    /// the lease.
    WithALease,
    /// It starts at the epoch in its configuration, and the leader's fence
    /// names it.
    Configured,
    /// The same on a plaintext replica plane: no fence comes.
    ConfiguredUnfenced,
}

/// The power went off in the middle of the cut. The node starts again, holds
/// what it had acknowledged and nothing that the leader did not send, takes the
/// rest, and goes on.
fn starts_again(case: Case, as_a: Restart, context: &str) {
    let Case {
        sim,
        env,
        journal_env,
        node,
        ..
    } = case;
    drop(node);
    sim.reboot();
    let log = match SegmentSet::open_in(&env, LOG) {
        // As the data node does at its start.
        Err(LogError::TailSealedWithoutSuccessor { .. }) => {
            SegmentSet::finish_interrupted_roll_in(&env, LOG)
                .unwrap()
                .unwrap_or_else(|unproven| panic!("{unproven:?} ({context})"))
        }
        opened => opened
            .unwrap_or_else(|error| panic!("LOST: the log does not open ({context}): {error}"))
            .unwrap_or_else(|| panic!("LOST: the log is gone ({context})")),
    };
    let (epoch, meta) = match as_a {
        Restart::WithALease => (OLD_EPOCH, MetaFencingEpoch::new_inactive(OLD_EPOCH)),
        Restart::Configured | Restart::ConfiguredUnfenced => (EPOCH, MetaFencingEpoch::new(EPOCH)),
    };
    let node = InProcessFollower::new(
        FOLLOWER,
        log,
        ProducerEpochJournal::open_in(&journal_env, Path::new(JOURNALS).join("epochs")).unwrap(),
        range(),
        epoch,
        meta.clone(),
        ClusterCommittedOffset::new(0),
    )
    .unwrap();
    node.set_fencing_epoch_journal(
        FencingEpochJournal::open_in(&journal_env, Path::new(JOURNALS).join("fencing-epochs"))
            .unwrap(),
    );
    match as_a {
        Restart::WithALease => {
            meta.observe_holder(EPOCH, LEADER);
            node.adopt_fencing_epoch(EPOCH);
            meta.set(EPOCH);
        }
        Restart::Configured => {
            node.fence(EPOCH, &starts()).unwrap();
        }
        Restart::ConfiguredUnfenced => {}
    }
    let (tail, committed) = node.replication_status();
    assert_eq!(tail, committed, "{context}");
    assert!((BASE..=END).contains(&tail), "LOST: at {tail} ({context})");
    if tail < END {
        let answer = node.apply_append(&append(EPOCH, tail, END - tail));
        answer.unwrap_or_else(|error| panic!("STUCK after a restart ({context}): {error:?}"));
    }
    survives_a_power_loss(&sim, &env, &journal_env, node, context);
}

/// The group's commit fails, and then the cut that gives the group up fails or
/// loses its power, at each of its storage operations.
fn sweep_the_cut(shape: Shape, nexts: &[Next], wait: Duration) {
    let kind = ErrorKind::StorageFull;
    let clean = started(shape, FaultPlan::None);
    let of_group: Vec<_> = clean
        .sim
        .trace()
        .split_off(clean.first_op as usize)
        .into_iter()
        .filter(|entry| entry.path.starts_with(LOG))
        .collect();
    // The commit syncs the records and, last, the name of the new boundary.
    for step in [TraceKind::HandleSyncData, TraceKind::SyncDir] {
        let is_tail = |path: &Path| path.extension().is_some_and(|name| name == "active");
        let commit = of_group
            .iter()
            .rfind(|entry| {
                entry.kind == step && (step == TraceKind::SyncDir || is_tail(&entry.path))
            })
            .unwrap()
            .index;
        let first = Some(commit);
        let once = started_failing_first(shape, first, FaultPlan::None);
        assert!(once.answer.is_err(), "{shape:?} {step:?}");
        let (tail, committed) = once.node.replication_status();
        assert_eq!(tail, committed, "the cut is done ({shape:?} {step:?})");
        let cut_ends = once.sim.op_count();
        let mut crashed = 0;
        for op in commit + 1..cut_ends {
            for next in nexts {
                for fault in [
                    FaultPlan::FailOp { op, kind },
                    FaultPlan::FailOpsFrom { op, kind },
                ] {
                    let context =
                        format!("{shape:?} {step:?} fails, then {fault:?}, then {next:?}");
                    let case = started_failing_first(shape, first, fault);
                    assert!(case.answer.is_err(), "{context}");
                    assert!(case.sim.op_count() > op, "{context}");
                    goes_on(case, *next, wait, &context);
                }
            }
            for as_a in [
                Restart::WithALease,
                Restart::Configured,
                Restart::ConfiguredUnfenced,
            ] {
                let context =
                    format!("{shape:?} {step:?} fails, then the power, before {op}, {as_a:?}");
                let case = started_failing_first(shape, first, FaultPlan::CrashBefore(op));
                assert!(case.sim.has_crashed(), "{context}");
                crashed += 1;
                starts_again(case, as_a, &context);
            }
        }
        assert!(crashed > 0, "the cut has no operation ({shape:?} {step:?})");
    }
}

/// In both formats, within one segment and with a roll in the group, and with
/// the pages of a failed fsync kept and lost.
#[test]
fn a_follower_goes_on_when_the_cut_after_a_failed_commit_is_interrupted() {
    for sync_loses_writes in [false, true] {
        for v2 in [false, true] {
            for max_segment_records in [None, Some(BASE + PER_MEMBER), Some(2 * PER_MEMBER + 1)] {
                let shape = Shape {
                    v2,
                    max_segment_records,
                    last_refused: false,
                    one_disk: false,
                    sync_loses_writes,
                };
                sweep_the_cut(shape, &ALL, Duration::ZERO);
            }
        }
    }
}

/// The epoch history is on the same disk, so the cut of the history is
/// interrupted as well. That takes the new epoch's entry out before it files it
/// again, so the node can start with a history that does not name that epoch.
#[test]
fn a_follower_goes_on_when_the_cut_of_its_epoch_history_is_interrupted() {
    for sync_loses_writes in [false, true] {
        for v2 in [false, true] {
            for max_segment_records in [None, Some(BASE + PER_MEMBER), Some(2 * PER_MEMBER + 1)] {
                let shape = Shape {
                    v2,
                    max_segment_records,
                    last_refused: false,
                    one_disk: true,
                    sync_loses_writes,
                };
                sweep_the_cut(shape, &ALL, Duration::from_secs(10));
            }
        }
    }
}

/// Over the network, with two replicas, so the majority needs the follower. Its
/// disk refuses one fsync, the one of a group of three producers.
fn a_range_takes_writes_again(v2: bool) {
    let range = range();
    let meta = MetaFencingEpoch::new(EPOCH);
    let (sim, leader_sim) = (SimStorage::new(), SimStorage::new());
    for disk in [&sim, &leader_sim] {
        disk.create_dir_all(Path::new(LOG));
        disk.create_dir_all(Path::new(JOURNALS));
    }
    let journal =
        |env: &Env| ProducerEpochJournal::open_in(env, Path::new(JOURNALS).join("epochs")).unwrap();
    let env = sim.env(SEED);
    // Its producer epochs are on another disk, so the only fsyncs below are
    // those of the log.
    let follower = Arc::new(
        InProcessFollower::new(
            FOLLOWER,
            create_log(&env, v2, None),
            journal(&a_disk_for_journals()),
            range.clone(),
            EPOCH,
            meta.clone(),
            ClusterCommittedOffset::new(0),
        )
        .unwrap(),
    );
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let handler = Arc::clone(&follower) as Arc<dyn ReplicaPeerHandler>;
    let (addr, _shutdown) = runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let server = ReplicaPeerServer::plaintext(FOLLOWER, handler);
            let _ = server.serve(listener, shutdown_rx).await;
        });
        (addr, shutdown)
    });
    let replicas = Arc::new(
        NetworkedReplicaSet::start_plaintext_on_handle(
            runtime.handle().clone(),
            vec![NetworkFollowerConfig {
                node_id: FOLLOWER,
                addr,
                host: None,
                server_name: "localhost".to_owned(),
            }],
            FlowControlConfig {
                reconnect_backoff: Duration::from_millis(50),
                ack_timeout: Duration::from_millis(500),
                ..FlowControlConfig::default()
            },
            None,
        )
        .unwrap(),
    );
    let leader_env = leader_sim.env(SEED + 1);
    let leader = Arc::new(
        LocalBroker::with_replication(
            create_log(&leader_env, v2, None),
            journal(&leader_env),
            range.clone(),
            EPOCH,
            meta,
            LEADER,
            Some(ClusterCommittedOffset::new(0)),
            Some(replicas.clone() as Arc<dyn ReplicaSet>),
        )
        .unwrap()
        // Three producers fill a group, whatever the timing.
        .with_group_commit(GroupCommitConfig {
            max_delay: Duration::from_secs(10),
            max_records: MEMBERS as usize,
            max_bytes: 1024 * 1024,
            max_pending_requests: 32,
        })
        .unwrap(),
    );
    assert!(
        replicas.reconcile_followers_against(Arc::downgrade(&leader) as Weak<dyn LeaderLineage>)
    );

    // Each of the three writes its record until it is acknowledged, as a
    // client does. All three try again together.
    let write_all = |sequence: u64| {
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            let barrier = Barrier::new(MEMBERS as usize);
            let answers: Vec<_> = thread::scope(|scope| {
                let writers: Vec<_> = (0..MEMBERS)
                    .map(|member| {
                        let (leader, barrier, range) = (&leader, &barrier, range.clone());
                        scope.spawn(move || {
                            let frame = WireFrame {
                                request_id: member + 1,
                                stream_id: 1,
                                message: Message::ProduceRequest(ProduceRequest {
                                    range,
                                    fencing_epoch: EPOCH,
                                    producer_id: Uuid::from_u128(0xB0 + u128::from(member)),
                                    producer_epoch: 1,
                                    first_sequence: sequence,
                                    durability: Durability::Quorum,
                                    records: records(sequence, 1),
                                }),
                            };
                            barrier.wait();
                            leader.handle(Role::Producer, frame).message
                        })
                    })
                    .collect();
                writers
                    .into_iter()
                    .map(|writer| writer.join().unwrap())
                    .collect()
            });
            if answers
                .iter()
                .all(|answer| matches!(answer, Message::ProduceResponse(_)))
            {
                return;
            }
            assert!(
                Instant::now() < until,
                "STUCK: the majority does not come back: {answers:?}, the follower is at {:?}",
                follower.replication_status()
            );
            thread::sleep(Duration::from_millis(50));
        }
    };
    write_all(0);
    // The leader sends a group as one request once the session is open.
    let before = sim.op_count();
    write_all(1);
    let trace = sim.trace();
    let of_group: Vec<_> = trace.iter().filter(|entry| entry.index >= before).collect();
    let sync = of_group
        .iter()
        .position(|entry| entry.kind == TraceKind::HandleSyncData)
        .unwrap();
    let written = of_group[..sync]
        .iter()
        .filter(|entry| entry.kind == TraceKind::HandleWrite)
        .count();
    assert_eq!(written as u64, MEMBERS, "three records and then one fsync");

    let op = sim.op_count() + sync as u64;
    let kind = ErrorKind::StorageFull;
    sim.set_fault(FaultPlan::FailOp { op, kind });
    write_all(2);
    assert_eq!(sim.trace()[op as usize].kind, TraceKind::HandleSyncData);
    write_all(3);

    let end = 4 * MEMBERS;
    assert_eq!(follower.replication_status(), (end, end));
    let read = |env: &Env| {
        let mut log = SegmentSet::open_in(env, LOG).unwrap().unwrap();
        let held = log.fetch_through(0, usize::MAX, usize::MAX, end).unwrap();
        assert_eq!(log.next_offset(), end);
        held.records
            .into_iter()
            .map(|r| (r.offset, r.record))
            .collect::<Vec<_>>()
    };
    let held = read(&env);
    assert_eq!(held.len() as u64, end);
    assert_eq!(held, read(&leader_env));
}

/// A disk of its own for the follower's producer epochs.
fn a_disk_for_journals() -> Env {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(JOURNALS));
    sim.env(SEED)
}

#[test]
fn a_range_takes_writes_again_after_a_failed_group_commit_v1() {
    a_range_takes_writes_again(false);
}

#[test]
fn a_range_takes_writes_again_after_a_failed_group_commit_v2() {
    a_range_takes_writes_again(true);
}
