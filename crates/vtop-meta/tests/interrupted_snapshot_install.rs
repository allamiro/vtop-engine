//! A follower that stops in the middle of a snapshot install.
//!
//! While a snapshot from the leader is being installed, openraft also has the
//! log purged up to it, and neither waits for the other. The sweep stops the
//! follower before every storage operation of the two, tears its writes, and
//! lets each operation fail once, in both orders and from four states: a new
//! node, one that is behind, one that is behind with a snapshot of its own and
//! a purged log, and one whose log already reaches past the snapshot. After
//! each it asks: does the node give only entries it holds as the end of its
//! log, does it vote by that, and do the next entries or the next snapshot of
//! the leader bring it to the leader's state? Then the node starts once more, now
//! with a log that begins in a later term than the one the snapshot ends in. One
//! more test holds an install and
//! asks the node for votes and entries meanwhile.
//!
//! What another node sends goes in at the door that a running node has for it
//! ([`RaftPeerHandler`]). There the vote is judged before openraft gets it.

#![allow(clippy::result_large_err)] // openraft RPCError is large by value

use openraft::error::{InstallSnapshotError, RPCError, RaftError, Unreachable};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::storage::{RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine, Snapshot};
use openraft::{
    CommittedLeaderId, Config, EmptyNode, Entry, EntryPayload, LogId, Membership, OptionalSend,
    Raft, RaftMetrics, RaftTypeConfig, SnapshotMeta, SnapshotPolicy, StorageError,
    StoredMembership, Vote,
};
use std::collections::BTreeSet;
use std::io::{self, Cursor};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimDiskState, SimStorage, TraceKind};
use vtop_meta::audit::{AuditRecord, Auditor};
use vtop_meta::raft::{
    MetaRaftLogStore, MetaRaftStateMachine, MetaRaftStore, MetaRaftTypeConfig, NodeId,
    RaftPeerHandler,
};
use vtop_meta::storage::hardstate::HardState;
use vtop_meta::transport::{
    PeerAppendRequest, PeerAppendResponse, PeerInstallRequest, PeerRpcHandler, PeerVoteRequest,
    WireLogId,
};
use vtop_meta::{
    CommandEnvelope, MetaLogConfig, MetaLogEntry, MetaLogPayload, MetaMembership, MetaNodeId,
    MetaSnapshots, MetaStorage, MetaStorageConfig, MetadataCommand,
};

const CLUSTER: Uuid = Uuid::from_u128(0x5a4b);
const SEED: u64 = 0x5a4b;
/// After a restart. A temporary file that the crash left behind has a random
/// name, and with the same seed the next one would get that name again.
const SEED_AFTER: u64 = SEED + 1;
const LEADER: &str = "/leader";
const FOLLOWER: &str = "/follower";
/// The follower's node id.
const NODE: NodeId = 1;
/// The term of every entry that the first snapshot covers.
const TERM: u64 = 3;
/// The term of every entry after it. A leader was elected in between.
const LATER_TERM: u64 = TERM + 1;
/// What the snapshot covers that is being installed.
const COVERED: u64 = 10;
/// What the next snapshot of the leader covers.
const COVERED_NEXT: u64 = 12;
/// The end of the leader's log.
const END: u64 = 14;

/// Tiny chunks, so that a purge removes files.
fn config() -> MetaStorageConfig {
    MetaStorageConfig {
        log: MetaLogConfig {
            max_chunk_bytes: 256,
        },
    }
}

fn term_of(index: u64) -> u64 {
    if index > COVERED {
        LATER_TERM
    } else {
        TERM
    }
}

fn command(index: u64) -> MetadataCommand {
    MetadataCommand::PutKeyRecord {
        env: CommandEnvelope {
            request_id: Uuid::from_u128(u128::from(index)),
            issued_at_ms: 1_750_000_000_000,
        },
        key_uuid: Uuid::from_u128(u128::from(index)),
        scheme: 1,
        public_material_digest: [index as u8; 32],
    }
}

/// Entry `index` of the leader's log, as it is on disk (from 1).
fn stored(index: u64) -> MetaLogEntry {
    let payload = if index == 1 {
        MetaLogPayload::Membership(MetaMembership {
            voters: vec![MetaNodeId(1), MetaNodeId(2), MetaNodeId(3)],
            learners: vec![],
            joint_outgoing: None,
        })
    } else {
        MetaLogPayload::Normal(command(index))
    };
    MetaLogEntry {
        term: term_of(index),
        index,
        payload,
    }
}

fn membership() -> Membership<NodeId, EmptyNode> {
    Membership::new(vec![BTreeSet::from([1, 2, 3])], None::<BTreeSet<NodeId>>)
}

/// openraft counts from 0, the files from 1. Entry 0 of the files is "none".
fn log_id(index: u64) -> Option<LogId<NodeId>> {
    let raft_index = index.checked_sub(1)?;
    let leader = CommittedLeaderId::new(term_of(index), 0);
    Some(LogId::new(leader, raft_index))
}

fn file_index(id: Option<LogId<NodeId>>) -> u64 {
    id.map_or(0, |id| id.index + 1)
}

/// The same entry as the leader sends it.
fn sent(index: u64) -> Entry<MetaRaftTypeConfig> {
    Entry {
        log_id: log_id(index).unwrap(),
        payload: if index == 1 {
            EntryPayload::Membership(membership())
        } else {
            EntryPayload::Normal(command(index))
        },
    }
}

/// The log id as another node sends it.
fn wire_id(index: u64) -> Option<WireLogId> {
    (index > 0).then_some(WireLogId {
        term: term_of(index),
        index,
    })
}

fn vote_of(term: u64, node: u64, committed: bool) -> HardState {
    HardState {
        term,
        voted_for: Some(MetaNodeId(node)),
        vote_committed: committed,
    }
}

/// The whole snapshot in one part, from the leader with `vote`.
fn whole(
    vote: HardState,
    (meta, bytes): &(SnapshotMeta<NodeId, EmptyNode>, Vec<u8>),
) -> PeerInstallRequest {
    let MetaLogPayload::Membership(last_membership) = stored(1).payload else {
        unreachable!("the first entry is the membership");
    };
    PeerInstallRequest {
        vote,
        last_log_id: wire_id(file_index(meta.last_log_id)),
        membership_log_id: wire_id(1),
        last_membership,
        snapshot_id: meta.snapshot_id.clone(),
        offset: 0,
        data: bytes.clone(),
        done: true,
    }
}

/// What the leader has: two snapshots, and its state at the end.
struct Leader {
    snapshot: (SnapshotMeta<NodeId, EmptyNode>, Vec<u8>),
    next_snapshot: (SnapshotMeta<NodeId, EmptyNode>, Vec<u8>),
    state: Vec<u8>,
}

impl Leader {
    fn new() -> Self {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(LEADER));
        let env = sim.env(SEED);
        let mut storage = MetaStorage::open_with(&env, LEADER, CLUSTER, config()).unwrap();
        let entries: Vec<_> = (1..=END).map(stored).collect();
        storage.append(&entries).unwrap();
        let mut snapshot_at = |index| {
            storage.apply_through(index).unwrap();
            let written = storage.write_snapshot().unwrap();
            let meta = SnapshotMeta {
                last_log_id: log_id(index),
                last_membership: StoredMembership::new(log_id(1), membership()),
                snapshot_id: written.snapshot_id.clone(),
            };
            (meta, env.storage.read(&written.path).unwrap())
        };
        let snapshot = snapshot_at(COVERED);
        let next_snapshot = snapshot_at(COVERED_NEXT);
        storage.apply_through(END).unwrap();
        Self {
            snapshot,
            next_snapshot,
            state: storage.state().encode_snapshot().unwrap(),
        }
    }
}

/// What the follower has before the snapshot comes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Before {
    New,
    Behind,
    /// With a snapshot of its own, and the log below it purged.
    Compacted,
    /// Its log holds every entry the snapshot covers, not all applied.
    Ahead,
}

impl Before {
    const ALL: [Self; 4] = [Self::New, Self::Behind, Self::Compacted, Self::Ahead];

    fn applied(self) -> u64 {
        match self {
            Self::New => 0,
            Self::Behind | Self::Ahead => 3,
            Self::Compacted => 6,
        }
    }

    fn last(self) -> u64 {
        match self {
            Self::Ahead => 12,
            _ => self.applied(),
        }
    }

    /// The purged frontier that is right for it.
    fn purged(self) -> Option<u64> {
        (self == Self::Compacted).then_some(5)
    }

    fn disk(self) -> SimDiskState {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(FOLLOWER));
        let env = sim.env(SEED);
        let mut storage = MetaStorage::open_with(&env, FOLLOWER, CLUSTER, config()).unwrap();
        // The adapter pins the applied frontier before the first entry.
        storage.ensure_raft_applied_frontier().unwrap();
        if self != Self::New {
            let entries: Vec<_> = (1..=self.last()).map(stored).collect();
            storage.append(&entries).unwrap();
            storage.apply_through(self.applied()).unwrap();
        }
        if let Some(purged) = self.purged() {
            storage.write_snapshot().unwrap();
            storage.save_purged(TERM, purged).unwrap();
            storage.purge_upto(purged).unwrap();
            assert!(storage.log().first_index() > Some(1), "nothing was purged");
        }
        drop(storage);
        // The frontiers a first open writes are there, so the sweep sees only
        // what the install does.
        drop(open(&env, "prepare"));
        sim.snapshot()
    }
}

/// Thousands of installs would each write their records to stderr.
struct Quiet;

impl Auditor for Quiet {
    fn record(&self, _: &AuditRecord) -> Result<(), String> {
        Ok(())
    }
}

fn open(env: &Env, context: &str) -> MetaRaftStore {
    let store = MetaRaftStore::open(env, FOLLOWER, CLUSTER, config())
        .unwrap_or_else(|error| panic!("{context}: the store does not open: {error}"));
    store.set_audit_sink(Arc::new(Quiet));
    store
}

/// The two things openraft asks for, one after the other. A failure of the
/// first does not keep the second from being asked for. Returns whether the
/// install was done.
async fn receive(store: &MetaRaftStore, leader: &Leader, purge_first: bool) -> bool {
    let mut log = MetaRaftLogStore::new(store.clone());
    let mut machine = MetaRaftStateMachine::new(store.clone());
    let upto = log_id(COVERED).unwrap();
    if purge_first {
        let _ = log.purge(upto).await;
    }
    let (meta, bytes) = &leader.snapshot;
    let installed = machine
        .install_snapshot(meta, Box::new(Cursor::new(bytes.clone())))
        .await
        .is_ok();
    if !purge_first {
        let _ = log.purge(upto).await;
    }
    installed
}

/// What this node saves when it is elected.
fn elected() -> HardState {
    vote_of(LATER_TERM + 1, NODE, true)
}

/// Nobody answers this node. It counts the votes the node asks for.
#[derive(Clone, Default)]
struct Nobody {
    asked: Arc<AtomicUsize>,
}

fn nobody<E: std::error::Error>() -> RPCError<NodeId, EmptyNode, E> {
    let error = io::Error::from(io::ErrorKind::ConnectionRefused);
    RPCError::Unreachable(Unreachable::new(&error))
}

impl RaftNetworkFactory<MetaRaftTypeConfig> for Nobody {
    type Network = Self;

    async fn new_client(&mut self, _target: NodeId, _node: &EmptyNode) -> Self {
        self.clone()
    }
}

impl RaftNetwork<MetaRaftTypeConfig> for Nobody {
    async fn append_entries(
        &mut self,
        _rpc: AppendEntriesRequest<MetaRaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, EmptyNode, RaftError<NodeId>>> {
        Err(nobody())
    }

    async fn install_snapshot(
        &mut self,
        _rpc: InstallSnapshotRequest<MetaRaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, EmptyNode, RaftError<NodeId, InstallSnapshotError>>,
    > {
        Err(nobody())
    }

    async fn vote(
        &mut self,
        _rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, EmptyNode, RaftError<NodeId>>> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        Err(nobody())
    }
}

async fn start(store: &MetaRaftStore, context: &str) -> Raft<MetaRaftTypeConfig> {
    let machine = MetaRaftStateMachine::new(store.clone());
    start_with(store, machine, Nobody::default(), context).await
}

async fn start_with(
    store: &MetaRaftStore,
    machine: impl RaftStateMachine<MetaRaftTypeConfig>,
    network: Nobody,
    context: &str,
) -> Raft<MetaRaftTypeConfig> {
    let config = Config {
        enable_tick: false,
        enable_heartbeat: false,
        enable_elect: false,
        snapshot_policy: SnapshotPolicy::Never,
        ..Config::default()
    };
    Raft::new(
        NODE,
        Arc::new(config.validate().unwrap()),
        network,
        MetaRaftLogStore::new(store.clone()),
        machine,
    )
    .await
    .unwrap_or_else(|error| panic!("{context}: Raft does not start: {error}"))
}

async fn wait_for(
    raft: &Raft<MetaRaftTypeConfig>,
    context: &str,
    what: &str,
    met: impl Fn(&RaftMetrics<NodeId, EmptyNode>) -> bool,
) {
    let mut metrics = raft.metrics();
    while !met(&metrics.borrow()) {
        let changed = tokio::time::timeout(Duration::from_secs(60), metrics.changed()).await;
        assert!(
            matches!(changed, Ok(Ok(()))),
            "{context}: {what}: {changed:?}, {:?}",
            metrics.borrow()
        );
    }
}

/// What the node gives openraft as the last entry it purged is an entry of the
/// leader, with its term. As a leader the node sends it before its first entry,
/// and a follower that has another term there deletes what it holds.
async fn gives_the_entry_it_purged(store: &MetaRaftStore, context: &str) -> u64 {
    let purged = MetaRaftLogStore::new(store.clone())
        .get_log_state()
        .await
        .unwrap_or_else(|error| panic!("{context}: {error}"))
        .last_purged_log_id;
    assert_eq!(purged, log_id(file_index(purged)), "{context}: purged");
    file_index(purged)
}

#[derive(Clone, Copy, Debug)]
enum Next {
    Entries,
    Snapshot,
}

/// The node after its restart: what it holds, how it votes, and that what the
/// leader sends next brings it to the leader's state.
async fn restarts_and_catches_up(
    env: &Env,
    before: Before,
    installed: Option<bool>,
    leader: &Leader,
    next: Next,
    context: &str,
) {
    let store = open(env, context);
    let applied = store.with_storage(|storage| storage.last_applied());
    let through_snapshot = applied == COVERED;
    match installed {
        Some(true) => assert!(
            through_snapshot,
            "{context}: the installed snapshot is gone"
        ),
        Some(false) => assert!(!through_snapshot, "{context}: applied {applied}"),
        None => {}
    }
    if !through_snapshot {
        assert_eq!(applied, before.applied(), "{context}: applied");
    }

    // The purged frontier names nothing this node does not have.
    let purged = store.with_storage(|storage| storage.last_purged());
    if let Some(purged) = purged {
        assert!(
            purged.index <= applied && purged.term == term_of(purged.index),
            "{context}: purged {purged:?}, applied {applied}"
        );
    }
    gives_the_entry_it_purged(&store, context).await;
    let claimed = MetaRaftLogStore::new(store.clone())
        .get_log_state()
        .await
        .unwrap_or_else(|error| panic!("{context}: {error}"))
        .last_log_id;
    let held = store.with_storage(|storage| {
        let in_snapshot = storage.snapshots().newest().map(|newest| newest.last_index);
        storage.log().last_index().max(in_snapshot).unwrap_or(0)
    });
    assert!(
        file_index(claimed) <= held,
        "{context}: it holds entries through {held} and gives {claimed:?} as its last"
    );

    let raft = start(&store, context).await;
    let state = raft.with_raft_state(|state| state.server_state).await;
    assert!(
        state.is_ok_and(|state| !state.is_leader()),
        "{context}: it leads without an election"
    );
    let last = if through_snapshot {
        before.last().max(COVERED)
    } else {
        before.last()
    };
    // What a candidate or a leader is told is the end of this log.
    wait_for(&raft, context, "the end of the log", |metrics| {
        metrics.last_log_index == last.checked_sub(1)
    })
    .await;

    // A candidate gets this vote if its log ends where this one does, and not
    // if it ends sooner.
    let door = RaftPeerHandler::new(NODE, raft.clone(), &store);
    if last > 1 {
        let shorter = PeerVoteRequest {
            vote: vote_of(LATER_TERM + 1, 3, false),
            last_log_id: wire_id(last - 1),
        };
        let answer = door.handle_vote(shorter).await.unwrap();
        assert!(!answer.vote_granted, "{context}: {answer:?}");
    }
    let equal = PeerVoteRequest {
        vote: vote_of(LATER_TERM + 2, 2, false),
        last_log_id: wire_id(last),
    };
    let answer = door.handle_vote(equal).await.unwrap();
    assert!(answer.vote_granted, "{context}: {answer:?}");

    let vote = vote_of(LATER_TERM + 2, 2, true);
    let mut have = last;
    if let Next::Snapshot = next {
        door.handle_install(whole(vote, &leader.next_snapshot))
            .await
            .unwrap_or_else(|error| panic!("{context}: the next snapshot: {error}"));
        have = have.max(COVERED_NEXT);
    }
    let answer = door
        .handle_append(PeerAppendRequest {
            vote,
            prev_log_id: wire_id(have),
            entries: (have + 1..=END).map(stored).collect(),
            leader_commit: wire_id(END),
        })
        .await
        .unwrap_or_else(|error| panic!("{context}: the next entries: {error}"));
    assert_eq!(answer, PeerAppendResponse::Success, "{context}");
    wait_for(&raft, context, "the entries are applied", |metrics| {
        file_index(metrics.last_applied) == END
    })
    .await;
    raft.shutdown().await.unwrap();
    drop(door);
    drop(raft);
    drop(store);

    let store = open(env, context);
    store.with_storage(|storage| {
        assert_eq!(storage.last_applied(), END, "{context}");
        assert_eq!(
            storage.state().encode_snapshot().unwrap(),
            leader.state,
            "{context}: not the leader's state"
        );
    });
    gives_the_entry_it_purged(&store, context).await;
    let raft = start(&store, context).await;
    wait_for(
        &raft,
        context,
        "it runs after the second start",
        |metrics| {
            file_index(metrics.last_applied) == END && metrics.last_log_index == Some(END - 1)
        },
    )
    .await;
    raft.shutdown().await.unwrap();
}

/// One install on a copy of `disk`, with `fault` counted from its first
/// storage operation. Returns the disk, whether the install was done, and the
/// operations it took.
async fn install_on(
    disk: &SimDiskState,
    leader: &Leader,
    purge_first: bool,
    fault: impl FnOnce(u64) -> FaultPlan,
) -> (SimStorage, bool, std::ops::Range<u64>) {
    let sim = SimStorage::new();
    // A failed fsync loses the writes, as it can on Linux.
    sim.set_failed_sync_loses_writes(true);
    sim.restore(disk);
    let store = open(&sim.env(SEED), "before the install");
    let first = sim.op_count();
    sim.set_fault(fault(first));
    let installed = receive(&store, leader, purge_first).await;
    let end = sim.op_count();
    drop(store);
    sim.set_fault(FaultPlan::None);
    (sim, installed, first..end)
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_follower_that_stops_in_the_middle_of_an_install_holds_what_it_says_and_catches_up() {
    let leader = Leader::new();
    let mut runs = 0;
    for before in Before::ALL {
        let disk = before.disk();
        for purge_first in [true, false] {
            let what = format!("{before:?}, purge first: {purge_first}");
            let (sim, installed, steps) =
                install_on(&disk, &leader, purge_first, |_| FaultPlan::None).await;
            assert!(installed, "{what}: a run without a fault");
            let first = steps.start;
            let steps: Vec<_> = sim
                .trace()
                .into_iter()
                .filter(|step| steps.contains(&step.index))
                .collect();
            assert!(steps.len() > 10, "{what}: only {} steps", steps.len());
            let store = open(&sim.env(SEED), &what);
            let purged = store.with_storage(|storage| storage.last_purged());
            assert_eq!(
                purged.map(|purged| (purged.term, purged.index)),
                Some((TERM, COVERED)),
                "{what}: a finished install"
            );
            drop(store);

            for step in &steps {
                let op = step.index;
                let mut faults = vec![
                    FaultPlan::CrashBefore(op),
                    FaultPlan::FailOp {
                        op,
                        kind: io::ErrorKind::StorageFull,
                    },
                ];
                if step.kind == TraceKind::HandleWrite {
                    faults.push(FaultPlan::CrashDuringWrite {
                        op,
                        byte_cut: step.len as usize / 2,
                    });
                }
                for fault in faults {
                    for next in [Next::Entries, Next::Snapshot] {
                        let context = format!(
                            "{what}, {fault:?} ({:?} {}, step {} of {}), then {next:?}",
                            step.kind,
                            step.path.display(),
                            op - first,
                            steps.len()
                        );
                        let (sim, installed, _) =
                            install_on(&disk, &leader, purge_first, |start| {
                                assert_eq!(start, first, "{context}: another run");
                                fault
                            })
                            .await;
                        // An install that failed can have come as far as the
                        // file: then the snapshot is there at the restart.
                        let done = installed.then_some(true);
                        sim.reboot();
                        restarts_and_catches_up(
                            &sim.env(SEED_AFTER),
                            before,
                            done,
                            &leader,
                            next,
                            &context,
                        )
                        .await;
                        runs += 1;
                    }
                }
            }
        }
    }
    assert!(runs > 500, "only {runs} interrupted installs");
}

/// The snapshot has its name, and the install came no further. A copy of `disk`.
fn stopped_at_the_snapshot(disk: &SimDiskState, leader: &Leader) -> SimDiskState {
    let sim = SimStorage::new();
    sim.restore(disk);
    MetaSnapshots::open_in(&sim.env(SEED), FOLLOWER, CLUSTER)
        .unwrap()
        .install(&leader.snapshot.1)
        .unwrap();
    sim.snapshot()
}

/// The open after such a stop saves what the install did not. It can stop there
/// too, before any operation, in the middle of a write, or because the disk is
/// full.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_open_that_saves_the_purged_entry_can_stop_anywhere() {
    let leader = Leader::new();
    for before in [Before::New, Before::Behind] {
        let disk = stopped_at_the_snapshot(&before.disk(), &leader);
        let sim = SimStorage::new();
        sim.restore(&disk);
        // A tool opens the directory like this, and leaves it as it is.
        drop(MetaStorage::open_with(&sim.env(SEED), FOLLOWER, CLUSTER, config()).unwrap());
        let purged = Path::new(FOLLOWER).join("meta.purged");
        assert!(!sim.env(SEED).storage.exists(&purged).unwrap());

        sim.restore(&disk);
        let first = sim.op_count();
        drop(open(&sim.env(SEED), "count"));
        let end = sim.op_count();
        let steps: Vec<_> = sim
            .trace()
            .into_iter()
            .filter(|step| (first..end).contains(&step.index))
            .collect();
        assert!(sim.env(SEED).storage.exists(&purged).unwrap());
        for step in steps {
            let op = step.index - first;
            let mut faults = vec![
                FaultPlan::CrashBefore(op),
                FaultPlan::FailOp {
                    op,
                    kind: io::ErrorKind::StorageFull,
                },
            ];
            if step.kind == TraceKind::HandleWrite {
                faults.push(FaultPlan::CrashDuringWrite {
                    op,
                    byte_cut: step.len as usize / 2,
                });
            }
            for fault in faults {
                let context = format!(
                    "{before:?}, {fault:?} ({:?} {})",
                    step.kind,
                    step.path.display()
                );
                let sim = SimStorage::new();
                sim.set_failed_sync_loses_writes(true);
                sim.restore(&disk);
                sim.set_fault(fault);
                let _ = MetaRaftStore::open(&sim.env(SEED), FOLLOWER, CLUSTER, config());
                sim.set_fault(FaultPlan::None);
                sim.reboot();
                restarts_and_catches_up(
                    &sim.env(SEED_AFTER),
                    before,
                    Some(true),
                    &leader,
                    Next::Entries,
                    &context,
                )
                .await;
            }
        }
    }
}

/// A directory as releases before this fix leave it: the entry after the
/// snapshot is there, and no file says what was purged. The snapshot can be the
/// newest one or not, and it can be gone.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_log_that_begins_after_a_snapshot_has_the_term_from_a_snapshot() {
    let leader = Leader::new();
    for (own_snapshot, first_is_gone) in [(false, false), (true, false), (true, true)] {
        let context = format!("own snapshot: {own_snapshot}, the first is gone: {first_is_gone}");
        let sim = SimStorage::new();
        sim.restore(&stopped_at_the_snapshot(&Before::New.disk(), &leader));
        let env = sim.env(SEED);
        let mut storage = MetaStorage::open_with(&env, FOLLOWER, CLUSTER, config()).unwrap();
        let installed = storage.snapshots().newest().unwrap();
        let entries: Vec<_> = (COVERED + 1..=COVERED_NEXT).map(stored).collect();
        storage.append(&entries).unwrap();
        storage.apply_through(COVERED_NEXT).unwrap();
        if own_snapshot {
            storage.write_snapshot().unwrap();
        }
        assert_eq!(storage.log().first_index(), Some(COVERED + 1), "{context}");
        assert_eq!(storage.last_purged(), None, "{context}");
        drop(storage);
        if first_is_gone {
            env.storage.remove_file(&installed.path).unwrap();
        }

        let right = if first_is_gone { COVERED_NEXT } else { COVERED };
        for _ in 0..2 {
            let store = open(&env, &context);
            assert_eq!(
                gives_the_entry_it_purged(&store, &context).await,
                right,
                "{context}"
            );
            let saved = store.with_storage(|storage| storage.last_purged());
            assert_eq!(
                saved.map(|purged| (purged.term, purged.index)),
                Some((term_of(right), right)),
                "{context}"
            );
            let raft = start(&store, &context).await;
            wait_for(&raft, &context, "the end of the log", |metrics| {
                metrics.last_log_index == Some(COVERED_NEXT - 1)
            })
            .await;
            raft.shutdown().await.unwrap();
        }
    }
}

/// What releases before v0.12.17 leave when an install does not finish: the
/// purged frontier names the end of a snapshot that is not there. The node was
/// started again with it, and elected. At that start openraft has a snapshot
/// built if there is none, also of a node that has applied nothing.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_purged_frontier_above_the_applied_one_is_corrected_at_the_open() {
    let leader = Leader::new();
    for before in Before::ALL {
        let old = {
            let sim = SimStorage::new();
            sim.restore(&before.disk());
            let mut storage =
                MetaStorage::open_with(&sim.env(SEED), FOLLOWER, CLUSTER, config()).unwrap();
            storage.save_purged(TERM, COVERED).unwrap();
            if storage.snapshots().newest().is_none() {
                storage.write_snapshot().unwrap();
            }
            storage.save_hard_state(elected()).unwrap();
            drop(storage);
            sim.snapshot()
        };
        // What is purged for certain: what the node's own snapshot covers.
        let right = (before == Before::Compacted).then_some((TERM, before.applied()));

        for next in [Next::Entries, Next::Snapshot] {
            let context = format!("{before:?}, then {next:?}");
            let sim = SimStorage::new();
            sim.restore(&old);
            let env = sim.env(SEED);
            for _ in 0..2 {
                let store = open(&env, &context);
                let purged = store.with_storage(|storage| storage.last_purged());
                assert_eq!(
                    purged.map(|purged| (purged.term, purged.index)),
                    right,
                    "{context}"
                );
            }
            restarts_and_catches_up(&env, before, Some(false), &leader, next, &context).await;
        }

        // The correction can stop half-way like any other write.
        let sim = SimStorage::new();
        sim.restore(&old);
        drop(open(&sim.env(SEED), "count"));
        for op in 0..sim.op_count() {
            let context = format!("{before:?}, crash before step {op} of the open");
            sim.restore(&old);
            sim.set_fault(FaultPlan::CrashBefore(op));
            let _ = MetaRaftStore::open(&sim.env(SEED), FOLLOWER, CLUSTER, config());
            assert!(sim.has_crashed(), "{context}: no such step");
            sim.reboot();
            let env = sim.env(SEED_AFTER);
            // As an earlier release would read it: a node that leads at once
            // still has the frontier that stops it.
            let storage = MetaStorage::open_with(&env, FOLLOWER, CLUSTER, config()).unwrap();
            let too_high = storage
                .last_purged()
                .is_some_and(|purged| purged.index > storage.last_applied());
            assert!(
                too_high || !storage.hard_state().vote_committed,
                "{context}: the frontier was corrected before the vote"
            );
            drop(storage);
            restarts_and_catches_up(&env, before, Some(false), &leader, Next::Entries, &context)
                .await;
        }
    }
}

/// A state machine that waits before it installs a snapshot.
struct Held {
    machine: MetaRaftStateMachine,
    go: Arc<Notify>,
}

impl RaftStateMachine<MetaRaftTypeConfig> for Held {
    type SnapshotBuilder =
        <MetaRaftStateMachine as RaftStateMachine<MetaRaftTypeConfig>>::SnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, EmptyNode>), StorageError<NodeId>>
    {
        self.machine.applied_state().await
    }

    async fn apply<I>(
        &mut self,
        entries: I,
    ) -> Result<Vec<<MetaRaftTypeConfig as RaftTypeConfig>::R>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<MetaRaftTypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        self.machine.apply(entries).await
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.machine.get_snapshot_builder().await
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<NodeId>> {
        self.machine.begin_receiving_snapshot().await
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, EmptyNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<NodeId>> {
        self.go.notified().await;
        self.machine.install_snapshot(meta, snapshot).await
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<MetaRaftTypeConfig>>, StorageError<NodeId>> {
        self.machine.get_current_snapshot().await
    }
}

/// Let everything happen that waits for nothing but its turn.
async fn settle() {
    for _ in 0..2_000 {
        tokio::task::yield_now().await;
    }
}

/// `MetaStorage::correct_purged_frontier` relies on this. openraft counts the
/// end of a snapshot as the end of the log while the install still runs. But
/// until the install is done it saves no vote, asks for none, and gives no
/// answer that says what the log holds. If a new version of openraft does, a
/// node can be elected with, or answer for, entries that it loses when it is
/// stopped then. (The refusal of a snapshot chunk from an older term is sent
/// meanwhile. It names a vote and no entry.)
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn until_an_install_is_done_the_node_saves_no_vote_and_answers_nobody() {
    let leader = Leader::new();
    let context = "a held install";
    let sim = SimStorage::new();
    sim.restore(&Before::Behind.disk());
    let store = open(&sim.env(SEED), context);
    let go = Arc::new(Notify::new());
    let machine = Held {
        machine: MetaRaftStateMachine::new(store.clone()),
        go: go.clone(),
    };
    let network = Nobody::default();
    let raft = start_with(&store, machine, network.clone(), context).await;
    let door = Arc::new(RaftPeerHandler::new(NODE, raft.clone(), &store));
    let install = tokio::spawn({
        let door = door.clone();
        let request = whole(vote_of(TERM, 2, true), &leader.snapshot);
        async move { door.handle_install(request).await }
    });
    wait_for(&raft, context, "the install has begun", |metrics| {
        metrics.last_log_index == Some(COVERED - 1)
    })
    .await;

    // The leader is gone, and this node wants to be elected.
    tokio::time::advance(Duration::from_secs(5)).await;
    raft.trigger().elect().await.unwrap();
    settle().await;
    let in_memory = || raft.with_raft_state(|state| *state.vote_ref());
    assert_eq!(in_memory().await.unwrap(), Vote::new(TERM + 1, NODE));
    // Another node asks for its vote, is elected and sends an entry.
    let candidate = tokio::spawn({
        let door = door.clone();
        let request = PeerVoteRequest {
            vote: vote_of(TERM + 2, 3, false),
            last_log_id: wire_id(COVERED),
        };
        async move { door.handle_vote(request).await }
    });
    settle().await;
    assert_eq!(in_memory().await.unwrap(), Vote::new(TERM + 2, 3));
    let entry = tokio::spawn({
        let door = door.clone();
        let request = PeerAppendRequest {
            vote: vote_of(TERM + 2, 3, true),
            prev_log_id: wire_id(COVERED),
            entries: vec![stored(COVERED + 1)],
            leader_commit: wire_id(COVERED),
        };
        async move { door.handle_append(request).await }
    });
    settle().await;
    // It came to all three of them.
    let new_leader = Vote::new_committed(TERM + 2, 3);
    assert_eq!(in_memory().await.unwrap(), new_leader);

    let saved = || store.with_storage(|storage| *storage.hard_state());
    assert_eq!(saved(), vote_of(TERM, 2, true), "a vote was saved");
    assert_eq!(
        network.asked.load(Ordering::SeqCst),
        0,
        "it asked for votes"
    );
    assert!(!install.is_finished(), "it answered the leader");
    assert!(!candidate.is_finished(), "it answered the candidate");
    assert!(!entry.is_finished(), "it answered for the entry");
    let held = store.with_storage(|storage| (storage.last_applied(), storage.log().last_index()));
    assert_eq!(held, (3, Some(3)));

    // When the install is done, all of that happens.
    go.notify_one();
    install.await.unwrap().unwrap();
    assert!(candidate.await.unwrap().unwrap().vote_granted);
    let answer = entry.await.unwrap().unwrap();
    assert_eq!(answer, PeerAppendResponse::Success);
    assert_eq!(saved(), vote_of(TERM + 2, 3, true));
    let held = store.with_storage(|storage| (storage.last_applied(), storage.log().last_index()));
    assert_eq!(held, (COVERED, Some(COVERED + 1)));
    raft.shutdown().await.unwrap();
}

/// After the correction the node purges its own log as any other node does, to
/// a lower entry than the wrong frontier named.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_node_with_a_corrected_frontier_purges_below_the_old_one() {
    let sim = SimStorage::new();
    sim.restore(&Before::Ahead.disk());
    let env = sim.env(SEED);
    let mut storage = MetaStorage::open_with(&env, FOLLOWER, CLUSTER, config()).unwrap();
    storage.save_purged(TERM, COVERED).unwrap();
    drop(storage);

    let store = open(&env, "corrected");
    let mut log = MetaRaftLogStore::new(store.clone());
    let mut machine = MetaRaftStateMachine::new(store.clone());
    machine.apply((4..=8).map(sent)).await.unwrap();
    machine.build_snapshot().await.unwrap();
    log.purge(log_id(7).unwrap()).await.unwrap();
    drop((log, machine, store));

    let store = open(&env, "after the purge");
    let purged = store.with_storage(|storage| storage.last_purged());
    assert_eq!(purged.map(|purged| purged.index), Some(7));
    let state = MetaRaftLogStore::new(store).get_log_state().await.unwrap();
    assert_eq!(state.last_log_id, log_id(Before::Ahead.last()));
}
