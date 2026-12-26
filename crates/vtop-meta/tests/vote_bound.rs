//! What a metadata voter takes over from another node, and what it refuses.
//!
//! Three real voters (`start_meta_node`) on real directories, over the real
//! peer transport on loopback: the terms and the names in the votes, the log
//! ids, the snapshots and the entries of a message. The rest shows what goes on
//! as before: a voter that was away for years, a new learner, a snapshot, a
//! restart.
//!
//! The clocks and the elections are real, so no test counts on one leader or
//! one term: each waits until every voter has applied a write.

use async_trait::async_trait;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_meta::raft::compare_voters::{compare, Usable};
use vtop_meta::raft::raise_term::{
    raise_saved_term, read_stopped_node, RaiseTermError, Raised, SavedState, StoppedNode, TermRaise,
};
use vtop_meta::storage::hardstate::{HardState, HardStateFile, LAST_TERM};
use vtop_meta::transport::{
    PeerAppendRequest, PeerAppendResponse, PeerClient, PeerInstallRequest, PeerInstallResponse,
    PeerRpcHandler, PeerServer, PeerVoteRequest, PeerVoteResponse, TransportResult, WireLogId,
};
use vtop_meta::{
    start_meta_node, AdminHandler, CommandEnvelope, MetaLogEntry, MetaLogPayload, MetaMembership,
    MetaNode, MetaNodeId, MetaNodeTimers, MetaStorage, MetadataCommand, PeerDirectory,
    PeerEndpoint, SUPPORTED_FEATURE_LEVEL,
};

const CLUSTER: Uuid = Uuid::from_u128(0x7e12);
/// How long a group may take to elect a leader and apply a write everywhere.
/// Far more than it needs, for a loaded host.
const PATIENCE: Duration = Duration::from_secs(60);
/// A term no group in these tests reaches by itself.
const ORDINARY: u64 = 10_000;
/// More terms than a voter that is cut off reaches in 40 years, at one election
/// every 300 ms.
const YEARS: u64 = 1 << 32;
/// A usable term above the limit, for as long as the tests can run.
const HIGH: u64 = 1 << 50;
/// One minute of terms at the limit, for a host whose clock is set meanwhile.
const MINUTE: u64 = 60_000;

/// The limit of a voter that runs now, give or take a few milliseconds.
fn limit_now() -> u64 {
    u64::try_from(Env::real().clock.now_millis()).unwrap()
}

/// Terms that no voter takes over.
fn refused_terms() -> [u64; 4] {
    [limit_now() + 60 * MINUTE, HIGH, LAST_TERM, u64::MAX]
}

fn vote(term: u64, node: u64, vote_committed: bool) -> HardState {
    HardState {
        term,
        voted_for: Some(MetaNodeId(node)),
        vote_committed,
    }
}

/// A committed vote that names no node.
fn unnamed(term: u64) -> HardState {
    HardState {
        term,
        voted_for: None,
        vote_committed: true,
    }
}

/// A loopback address nothing listens on. A voter keeps it for the whole test,
/// so nobody else gets a message that is for it.
///
/// Not a port the system picks: it can give the same one to another listener or
/// to an outgoing connection while the voter is stopped. Those ports begin at
/// 32768 on Linux.
fn free_address() -> SocketAddr {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    // Test processes that run at the same time begin at different places.
    let begin = u64::from(std::process::id()) * 97;
    loop {
        let port = 10_000 + (begin + NEXT.fetch_add(1, Ordering::Relaxed)) % 22_000;
        let address = SocketAddr::from(([127, 0, 0, 1], port as u16));
        if std::net::TcpListener::bind(address).is_ok() {
            return address;
        }
    }
}

struct Running {
    node: MetaNode,
    serving: JoinHandle<()>,
}

struct Voter {
    dir: TempDir,
    directory: PeerDirectory,
    addr: SocketAddr,
    running: Option<Running>,
}

impl Voter {
    fn path(&self) -> std::path::PathBuf {
        self.dir.path().join("meta.hardstate")
    }

    /// The vote on disk now.
    fn saved(&self) -> HardState {
        *HardStateFile::open_in(&Env::real(), self.path())
            .unwrap()
            .state()
    }

    /// Raise the saved term of a stopped voter.
    fn raise_saved_term(&self, term: u64) {
        self.save(HardState::unvoted(term));
    }

    fn save(&self, vote: HardState) {
        assert!(self.running.is_none(), "stop the voter first");
        let mut file = HardStateFile::open_in(&Env::real(), self.path()).unwrap();
        file.save(vote).unwrap();
    }

    fn node(&self) -> &MetaNode {
        &self.running.as_ref().expect("the voter runs").node
    }

    fn stopped(&self, node_id: u64) -> StoppedNode<'_> {
        StoppedNode {
            data_dir: self.dir.path(),
            cluster_id: CLUSTER,
            node_id,
        }
    }
}

#[derive(Default)]
struct Group {
    members: BTreeMap<u64, Voter>,
    /// Members that are not real nodes, by address.
    others: BTreeMap<u64, SocketAddr>,
    writes: AtomicU64,
}

impl Group {
    /// Nodes `ids`, started and known to each other, with no membership yet.
    async fn started(ids: &[u64]) -> Self {
        let mut group = Self::default();
        for id in ids {
            group.add(*id).await;
        }
        group
    }

    /// Voters 1, 2 and 3 with a leader.
    async fn of_three() -> Self {
        let group = Self::started(&[1, 2, 3]).await;
        group.init(vec![1, 2, 3]).await;
        group.write_everywhere().await;
        group
    }

    async fn init(&self, members: Vec<u64>) {
        AdminHandler::init(self.members[&1].node().consensus.as_ref(), members)
            .await
            .unwrap();
    }

    async fn add(&mut self, id: u64) {
        self.members.insert(
            id,
            Voter {
                dir: tempfile::tempdir().unwrap(),
                directory: PeerDirectory::new(),
                addr: free_address(),
                running: None,
            },
        );
        self.start(id).await.unwrap();
    }

    /// Tell every member where the others are.
    fn connect(&self) {
        let known: Vec<(u64, SocketAddr)> = self
            .members
            .iter()
            .map(|(id, voter)| (*id, voter.addr))
            .chain(self.others.iter().map(|(id, addr)| (*id, *addr)))
            .collect();
        for (own, voter) in &self.members {
            for (id, addr) in known.iter().filter(|(id, _)| id != own) {
                voter.directory.insert(
                    *id,
                    PeerEndpoint {
                        addr: *addr,
                        server_name: "localhost".to_owned(),
                    },
                );
            }
        }
    }

    async fn start(&mut self, id: u64) -> Result<(), String> {
        let voter = self.members.get_mut(&id).unwrap();
        let node = start_meta_node(
            &Env::real(),
            voter.dir.path(),
            CLUSTER,
            id,
            voter.directory.clone(),
            None,
            MetaNodeTimers::default(),
        )
        .await?;
        let listener = TcpListener::bind(voter.addr).await.unwrap();
        let handler = Arc::clone(&node.peer_handler) as Arc<dyn PeerRpcHandler>;
        let server = PeerServer::plaintext(MetaNodeId(id), handler);
        voter.running = Some(Running {
            node,
            serving: tokio::spawn(async move {
                let _ = server.serve(listener).await;
            }),
        });
        self.connect();
        Ok(())
    }

    async fn stop(&mut self, id: u64) {
        let running = self.members.get_mut(&id).unwrap().running.take().unwrap();
        // Awaited, so the address is free again.
        running.serving.abort();
        let _ = running.serving.await;
        let _ = running.node.consensus.raft().shutdown().await;
    }

    /// What `vtopctl meta raise-term` shows of a stopped voter.
    async fn shown(&self, id: u64) -> SavedState {
        read_stopped_node(&Env::real(), self.members[&id].stopped(id))
            .await
            .unwrap()
    }

    /// `vtopctl meta compare-voters` with the files of all voters. They are
    /// stopped. A test does not wait after a start, so its files say that it did.
    async fn compared(&self) -> Result<Usable, String> {
        let mut saved = Vec::new();
        for id in self.members.keys() {
            let mut state = self.shown(*id).await;
            state.read_at_ms += 60_000;
            saved.push(state);
        }
        compare(&saved).map_err(|why| why.to_string())
    }

    /// `vtopctl meta raise-term --confirm` on each of the stopped voters that the
    /// comparison names, and on no other.
    async fn raise_all(&self) -> Usable {
        let usable = self.compared().await.unwrap();
        for id in &usable.voters {
            let state_id = self.shown(*id).await.id();
            let raise = TermRaise {
                term: usable.term,
                state_id: &state_id,
                confirmed: true,
                above_the_clock: true,
            };
            let raised = raise_saved_term(&Env::real(), self.members[id].stopped(*id), raise).await;
            assert_eq!(raised.unwrap().1, Raised::Done, "voter {id}");
        }
        usable
    }

    /// Stop every voter when their logs end alike.
    async fn stop_with_equal_logs(&mut self) {
        let ids: Vec<u64> = self.members.keys().copied().collect();
        let deadline = Instant::now() + PATIENCE;
        loop {
            for id in &ids {
                self.stop(*id).await;
            }
            let mut ends = Vec::new();
            for id in &ids {
                ends.push(self.shown(*id).await.last_entry());
            }
            if ends.iter().all(|end| *end == ends[0]) {
                return;
            }
            assert!(Instant::now() < deadline, "the logs end at {ends:?}");
            for id in &ids {
                self.start(*id).await.unwrap();
            }
            self.write_everywhere().await;
        }
    }

    /// Five seconds are more than eight of the longest election timeouts. Voters
    /// that follow each other have a leader long before.
    async fn elects_nobody(&self) {
        let end = Instant::now() + Duration::from_secs(5);
        while Instant::now() < end {
            for (id, node) in self.running() {
                let seen = node.consensus.observe();
                assert_eq!(seen.current_leader, None, "voter {id}: {seen:?}");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Give every running voter a write of its own. None is committed.
    async fn commits_nothing(&self) {
        for (id, node) in self.running() {
            let command = MetadataCommand::RegisterNode {
                env: CommandEnvelope {
                    request_id: Uuid::new_v4(),
                    issued_at_ms: 1_750_000_000_000,
                },
                node_uuid: Uuid::from_u128(u128::from(1_000 + id)),
                addr: format!("192.0.2.{id}:1"),
                expected_generation: None,
            };
            let write = node.consensus.raft().client_write(command);
            let written = tokio::time::timeout(Duration::from_secs(2), write).await;
            assert!(!matches!(written, Ok(Ok(_))), "voter {id}: {written:?}");
        }
    }

    async fn restart_all(&mut self) {
        let ids: Vec<u64> = self.members.keys().copied().collect();
        for id in &ids {
            self.stop(*id).await;
        }
        for id in &ids {
            self.start(*id).await.unwrap();
        }
    }

    fn running(&self) -> Vec<(u64, &MetaNode)> {
        self.members
            .iter()
            .filter(|(_, voter)| voter.running.is_some())
            .map(|(id, voter)| (*id, voter.node()))
            .collect()
    }

    /// Commit one command through whoever leads, and wait until every running
    /// member has applied it: they are all alive and all in one group.
    async fn write_everywhere(&self) {
        let seed = self.writes.fetch_add(1, Ordering::SeqCst) + 1;
        let deadline = Instant::now() + PATIENCE;
        let mut last = "no node leads".to_owned();
        let index = 'written: loop {
            for (id, node) in self.running() {
                let command = MetadataCommand::RegisterNode {
                    env: CommandEnvelope {
                        request_id: Uuid::new_v4(),
                        issued_at_ms: 1_750_000_000_000,
                    },
                    node_uuid: Uuid::from_u128(u128::from(seed)),
                    addr: format!("192.0.2.1:{seed}"),
                    expected_generation: None,
                };
                // Bounded: a leader without a majority answers nothing.
                let written = tokio::time::timeout(
                    Duration::from_secs(5),
                    AdminHandler::propose(node.consensus.as_ref(), command),
                )
                .await;
                match written {
                    Ok(Ok(receipt)) => break 'written receipt.log_id.index,
                    Ok(Err(error)) => last = format!("node {id}: {error}"),
                    Err(_) => last = format!("node {id} did not answer"),
                }
            }
            assert!(Instant::now() < deadline, "no write was committed: {last}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        for (id, node) in self.running() {
            loop {
                let seen = node.consensus.observe();
                if seen.last_applied_index >= Some(index) {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "node {id} has not applied entry {index}: {seen:?}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }

    fn assert_ordinary_terms(&self) {
        for (id, voter) in &self.members {
            let saved = voter.saved();
            assert!(saved.term < ORDINARY, "voter {id} has saved {saved:?}");
        }
    }

    fn client(&self, id: u64) -> (PeerClient, SocketAddr) {
        (
            PeerClient::plaintext("localhost", MetaNodeId(id)),
            self.members[&id].addr,
        )
    }
}

fn append(vote: HardState) -> PeerAppendRequest {
    PeerAppendRequest {
        vote,
        prev_log_id: None,
        entries: Vec::new(),
        leader_commit: None,
    }
}

/// A whole snapshot of this cluster that ends at entry 10 of term 6: its id and
/// its bytes.
fn snapshot_of_ten() -> (String, Vec<u8>) {
    let source = tempfile::tempdir().unwrap();
    let mut leader = MetaStorage::open_in(&Env::real(), source.path(), CLUSTER).unwrap();
    let mut entries = vec![MetaLogEntry {
        term: 6,
        index: 1,
        payload: MetaLogPayload::Membership(voters(&[1, 2])),
    }];
    entries.extend((2..=10).map(|index| MetaLogEntry {
        term: 6,
        index,
        payload: MetaLogPayload::Blank,
    }));
    leader.append(&entries).unwrap();
    leader.apply_through(10).unwrap();
    let snapshot = leader.write_snapshot().unwrap();
    let data = std::fs::read(&snapshot.path).unwrap();
    (snapshot.snapshot_id, data)
}

fn voters(ids: &[u64]) -> MetaMembership {
    MetaMembership {
        voters: ids.iter().copied().map(MetaNodeId).collect(),
        learners: Vec::new(),
        joint_outgoing: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terms_above_the_limit_are_refused_in_requests() {
    let mut group = Group::of_three().await;
    for id in [1, 2, 3] {
        let (client, addr) = group.client(id);
        for term in refused_terms() {
            let what = format!("voter {id}, term {term}");
            let request = PeerVoteRequest {
                vote: vote(term, 9, false),
                last_log_id: Some(WireLogId { term, index: 1_000 }),
            };
            let asked = client.vote(addr, &request).await;
            assert!(asked.is_err(), "vote request, {what}: {asked:?}");

            let sent = client.append(addr, &append(vote(term, 9, true))).await;
            assert!(sent.is_err(), "append, {what}: {sent:?}");

            let request = PeerInstallRequest {
                vote: vote(term, 9, true),
                last_log_id: Some(WireLogId { term, index: 1_000 }),
                membership_log_id: Some(WireLogId { term, index: 1 }),
                last_membership: voters(&[1, 2, 3]),
                snapshot_id: "far".to_owned(),
                offset: 0,
                data: Vec::new(),
                done: false,
            };
            let installed = client.install(addr, &request).await;
            assert!(installed.is_err(), "install, {what}: {installed:?}");
        }
    }
    group.write_everywhere().await;
    group.assert_ordinary_terms();
    group.restart_all().await;
    group.write_everywhere().await;
    group.assert_ordinary_terms();
}

/// The vote a member answers with, given the vote it was asked with.
type Answer = Box<dyn Fn(HardState) -> HardState + Send + Sync>;

/// A member that answers every message with a vote of the test.
struct AnswersWith {
    vote: Answer,
    votes_asked: AtomicUsize,
    appends: AtomicUsize,
}

#[async_trait]
impl PeerRpcHandler for AnswersWith {
    async fn handle_vote(&self, asked: PeerVoteRequest) -> TransportResult<PeerVoteResponse> {
        self.votes_asked.fetch_add(1, Ordering::SeqCst);
        Ok(PeerVoteResponse {
            vote: (self.vote)(asked.vote),
            vote_granted: false,
            last_log_id: None,
        })
    }

    async fn handle_append(&self, asked: PeerAppendRequest) -> TransportResult<PeerAppendResponse> {
        self.appends.fetch_add(1, Ordering::SeqCst);
        Ok(PeerAppendResponse::HigherVote((self.vote)(asked.vote)))
    }

    async fn handle_install(
        &self,
        asked: PeerInstallRequest,
    ) -> TransportResult<PeerInstallResponse> {
        Ok(PeerInstallResponse {
            vote: (self.vote)(asked.vote),
        })
    }
}

/// One voter of three answers the candidate and the leader with a term above
/// the limit, with a leader it does not name, or with the asker in the next term,
/// as a leader that was not elected or as a candidate that did not ask.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn votes_in_answers_are_checked() {
    let mut answers: Vec<Answer> = Vec::new();
    for term in refused_terms() {
        answers.push(Box::new(move |_| vote(term, 3, false)));
    }
    answers.push(Box::new(|asked| unnamed(asked.term + 1)));
    for vote_committed in [true, false] {
        answers.push(Box::new(move |asked| HardState {
            term: asked.term + 1,
            vote_committed,
            ..asked
        }));
    }
    for answer in answers {
        let mut group = Group::started(&[1, 2]).await;
        let third = Arc::new(AnswersWith {
            vote: answer,
            votes_asked: AtomicUsize::new(0),
            appends: AtomicUsize::new(0),
        });
        let addr = free_address();
        let listener = TcpListener::bind(addr).await.unwrap();
        group.others.insert(3, addr);
        let handler = Arc::clone(&third) as Arc<dyn PeerRpcHandler>;
        let server = PeerServer::plaintext(MetaNodeId(3), handler);
        let serving = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        group.connect();

        group.init(vec![1, 2, 3]).await;
        for _ in 0..3 {
            group.write_everywhere().await;
        }
        let deadline = Instant::now() + PATIENCE;
        while third.votes_asked.load(Ordering::SeqCst) == 0
            || third.appends.load(Ordering::SeqCst) < 3
        {
            assert!(
                Instant::now() < deadline,
                "the third voter must have been asked and written to"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        group.write_everywhere().await;
        group.assert_ordinary_terms();
        group.restart_all().await;
        group.write_everywhere().await;
        group.assert_ordinary_terms();
        serving.abort();
    }
}

/// The leader of the term is known to every voter, the leader included. A
/// message of the same term from another node that calls itself its leader is
/// refused by all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_term_keeps_one_leader() {
    let group = Group::of_three().await;
    let mut refused = BTreeSet::new();
    let deadline = Instant::now() + PATIENCE;
    while refused.len() < 3 {
        assert!(Instant::now() < deadline, "refused so far: {refused:?}");
        for id in [1, 2, 3] {
            let saved = group.members[&id].saved();
            if refused.contains(&id) || !saved.vote_committed {
                continue;
            }
            let (client, addr) = group.client(id);
            match client
                .append(addr, &append(vote(saved.term, 9, true)))
                .await
            {
                Err(_) => {
                    refused.insert(id);
                }
                // An election came between the read and the message.
                Ok(PeerAppendResponse::HigherVote(newer)) if newer.term > saved.term => {}
                Ok(other) => panic!("voter {id} with {saved:?} answered {other:?}"),
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    group.write_everywhere().await;
    for (id, voter) in &group.members {
        assert_ne!(voter.saved().voted_for, Some(MetaNodeId(9)), "voter {id}");
    }
}

/// A message names its sender, and that is not the node that gets it. Only a
/// leader sends entries and snapshots, and only a candidate asks for a vote.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_names_its_sender() {
    let mut group = Group::of_three().await;
    let term = ORDINARY / 2;
    for id in [1, 2, 3] {
        let (client, addr) = group.client(id);
        for sender in [unnamed(term), vote(term, id, true), vote(term, 9, false)] {
            let sent = client.append(addr, &append(sender)).await;
            assert!(sent.is_err(), "append to {id}, {sender:?}: {sent:?}");
            let request = PeerInstallRequest {
                vote: sender,
                last_log_id: Some(WireLogId { term, index: 1_000 }),
                membership_log_id: Some(WireLogId { term, index: 1 }),
                last_membership: voters(&[1, 2, 3]),
                snapshot_id: "names".to_owned(),
                offset: 0,
                data: Vec::new(),
                done: false,
            };
            let sent = client.install(addr, &request).await;
            assert!(sent.is_err(), "install to {id}, {sender:?}: {sent:?}");
        }
        for candidate in [vote(term, id, false), vote(term, 9, true)] {
            let request = PeerVoteRequest {
                vote: candidate,
                last_log_id: Some(WireLogId { term, index: 1_000 }),
            };
            let asked = client.vote(addr, &request).await;
            assert!(asked.is_err(), "vote of {id}, {candidate:?}: {asked:?}");
        }
    }
    group.write_everywhere().await;
    group.restart_all().await;
    group.write_everywhere().await;
    for (id, voter) in &group.members {
        let saved = voter.saved();
        assert!(saved.term < term, "voter {id} has saved {saved:?}");
    }
}

/// A snapshot that is not the one its message names is not installed, and
/// `meta.purged` stays as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_is_the_one_its_message_names() {
    let mut group = Group::of_three().await;
    let term = ORDINARY / 2;
    let (snapshot_id, whole) = snapshot_of_ten();
    for id in [1, 2, 3] {
        let (client, addr) = group.client(id);
        let purged = group.members[&id].dir.path().join("meta.purged");
        let before = std::fs::read(&purged).ok();
        let install = |index, offset, data: &[u8]| PeerInstallRequest {
            vote: vote(term, 9, true),
            last_log_id: Some(WireLogId { term, index }),
            membership_log_id: Some(WireLogId { term, index: 1 }),
            last_membership: voters(&[1, 2, 3]),
            snapshot_id: snapshot_id.clone(),
            offset,
            data: data.to_vec(),
            done: true,
        };
        for request in [
            install(1 << 62, 0, b"not a snapshot"),
            install(1 << 62, 0, &whole),
            install(11, 0, &whole),
            install(11, 0, &whole[..whole.len() - 1]),
            install(11, 1 << 40, &whole),
        ] {
            let sent = client.install(addr, &request).await;
            let last = request.last_log_id;
            assert!(
                sent.is_err(),
                "voter {id}, {last:?}, offset {}: {sent:?}",
                request.offset
            );
        }
        assert_eq!(std::fs::read(&purged).ok(), before, "voter {id}");
    }
    group.write_everywhere().await;
    group.restart_all().await;
    group.write_everywhere().await;
}

/// An entry that this build cannot apply stops the voter before it is in its
/// log. So the voter starts again and goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_raise_above_this_build_is_not_stored() {
    let mut group = Group::of_three().await;
    for id in [1, 2, 3] {
        let (client, addr) = group.client(id);
        let node = group.members[&id].node();
        let deadline = Instant::now() + PATIENCE;
        while node.consensus.observe().running {
            assert!(Instant::now() < deadline, "voter {id} still runs");
            let metrics = node.consensus.raft().metrics().borrow().clone();
            let applied = metrics.last_applied.expect("a write was applied");
            let term = metrics.current_term + 1;
            // An index in the files is one higher than the raft library's.
            let last = applied.index + 1;
            let request = PeerAppendRequest {
                prev_log_id: Some(WireLogId {
                    term: applied.leader_id.term,
                    index: last,
                }),
                entries: vec![MetaLogEntry {
                    term,
                    index: last + 1,
                    payload: MetaLogPayload::Normal(MetadataCommand::SetFeatureLevel {
                        env: CommandEnvelope {
                            request_id: Uuid::new_v4(),
                            issued_at_ms: 1_750_000_000_000,
                        },
                        feature_level: SUPPORTED_FEATURE_LEVEL + 1,
                    }),
                }],
                ..append(vote(term, 9, true))
            };
            let _ = client.append(addr, &request).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    group.restart_all().await;
    group.write_everywhere().await;
    group.assert_ordinary_terms();
}

/// A voter that was cut off for years has raised its term once per election
/// timeout. It comes back, and the others take its term over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_voter_that_was_away_for_years_comes_back() {
    let mut group = Group::of_three().await;
    group.stop(3).await;
    group.members[&3].raise_saved_term(YEARS);
    let raised = group.members[&3].saved().term;
    group.write_everywhere().await;
    group.start(3).await.unwrap();
    group.write_everywhere().await;
    for (id, voter) in &group.members {
        let saved = voter.saved();
        assert!(
            saved.term >= raised,
            "voter {id} must have followed to term {raised}: {saved:?}"
        );
    }
}

/// Every voter is brought to another term, first far apart and then close to
/// the limit, each in several steps. They follow each other: a leader is
/// elected and a write is applied everywhere, also after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn voters_with_different_terms_elect_a_leader() {
    let mut group = Group::of_three().await;
    for (id, steps) in [(1, 2), (2, 4), (3, 6)] {
        let (client, addr) = group.client(id);
        for step in 1..=steps {
            // The answer can be a higher vote: the voters elect meanwhile.
            let sent = client
                .append(addr, &append(vote(step * YEARS, 9, true)))
                .await;
            assert!(sent.is_ok(), "voter {id}, step {step}: {sent:?}");
        }
    }
    group.write_everywhere().await;
    group.restart_all().await;
    group.write_everywhere().await;

    let near = limit_now() - 10 * MINUTE;
    for (id, below) in [(1, 9 * MINUTE), (2, 5 * MINUTE), (3, MINUTE)] {
        let (client, addr) = group.client(id);
        for term in [near, limit_now() - below] {
            let sent = client.append(addr, &append(vote(term, 9, true))).await;
            assert!(sent.is_ok(), "voter {id}, term {term}: {sent:?}");
        }
        for term in refused_terms() {
            let sent = client.append(addr, &append(vote(term, 9, true))).await;
            assert!(sent.is_err(), "voter {id}, term {term}: {sent:?}");
        }
    }
    group.write_everywhere().await;
    for (id, voter) in &group.members {
        let saved = voter.saved();
        assert!(
            saved.term > near && saved.term <= limit_now(),
            "voter {id} has saved {saved:?}"
        );
    }
    group.restart_all().await;
    group.write_everywhere().await;
}

/// A leader has no log id from a later term than its own. A message that has
/// one is refused, wherever it stands, and nothing of it is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn log_ids_fit_the_term_of_their_sender() {
    let mut group = Group::of_three().await;
    for id in [1, 2, 3] {
        let (client, addr) = group.client(id);
        let term = ORDINARY;
        let leader = vote(term, 9, true);
        let applied = group.members[&id].node().consensus.observe();
        let index = applied.last_applied_index.unwrap() + 1;
        for later in [term + 1, u64::MAX] {
            let log_id = |index| Some(WireLogId { term: later, index });
            let entry = MetaLogEntry {
                term: later,
                index,
                payload: MetaLogPayload::Blank,
            };
            for request in [
                PeerAppendRequest {
                    prev_log_id: Some(WireLogId {
                        term: group.members[&id].saved().term,
                        index: index - 1,
                    }),
                    entries: vec![entry],
                    ..append(leader)
                },
                PeerAppendRequest {
                    prev_log_id: log_id(index),
                    ..append(leader)
                },
                PeerAppendRequest {
                    leader_commit: log_id(index),
                    ..append(leader)
                },
            ] {
                let sent = client.append(addr, &request).await;
                assert!(sent.is_err(), "voter {id}, {request:?}: {sent:?}");
            }
            for (last_log_id, membership_log_id) in [
                (log_id(1_000), Some(WireLogId { term: 1, index: 1 })),
                (Some(WireLogId { term, index: 1_000 }), log_id(1)),
            ] {
                let request = PeerInstallRequest {
                    vote: leader,
                    last_log_id,
                    membership_log_id,
                    last_membership: voters(&[1, 2, 3]),
                    snapshot_id: "later".to_owned(),
                    offset: 0,
                    data: Vec::new(),
                    done: false,
                };
                let sent = client.install(addr, &request).await;
                assert!(sent.is_err(), "voter {id}, {request:?}: {sent:?}");
            }
        }
    }
    group.write_everywhere().await;
    group.assert_ordinary_terms();
    group.restart_all().await;
    group.write_everywhere().await;
    group.assert_ordinary_terms();
}

/// A group whose terms are above the clock goes on with them, and a new
/// learner, which has no term yet, joins it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_learner_joins_a_group_at_a_high_term() {
    let mut group = Group::of_three().await;
    for id in [1, 2, 3] {
        group.stop(id).await;
        group.members[&id].raise_saved_term(HIGH);
    }
    for id in [1, 2, 3] {
        group.start(id).await.unwrap();
    }
    group.write_everywhere().await;

    group.add(4).await;
    let deadline = Instant::now() + PATIENCE;
    'added: loop {
        for (id, node) in group.running() {
            if id == 4 {
                continue;
            }
            let added = tokio::time::timeout(
                Duration::from_secs(10),
                AdminHandler::add_learner(node.consensus.as_ref(), 4),
            )
            .await;
            if matches!(added, Ok(Ok(_))) {
                break 'added;
            }
            assert!(Instant::now() < deadline, "node {id}: {added:?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    group.write_everywhere().await;
    assert!(group.members[&4].saved().term > HIGH);
}

/// A snapshot is installed through the peer handler as before, by a node that
/// has never voted. After it the node has a term, and is measured by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_install_passes_and_sets_the_term_the_next_one_is_measured_by() {
    let (snapshot_id, data) = snapshot_of_ten();
    let install = |vote| PeerInstallRequest {
        vote,
        last_log_id: Some(WireLogId { term: 6, index: 10 }),
        membership_log_id: Some(WireLogId { term: 6, index: 1 }),
        last_membership: voters(&[1, 2]),
        snapshot_id: snapshot_id.clone(),
        offset: 0,
        data: data.clone(),
        done: true,
    };

    let group = Group::started(&[5]).await;
    let (client, addr) = group.client(5);
    let answer = client.install(addr, &install(vote(6, 1, true))).await;
    assert_eq!(answer.unwrap().vote.term, 6);
    let node = group.members[&5].node();
    let deadline = Instant::now() + PATIENCE;
    while node.consensus.observe().last_applied_index != Some(10) {
        assert!(Instant::now() < deadline, "the snapshot was not installed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    for refused in [vote(6, 2, true), vote(limit_now() + 60 * MINUTE, 2, true)] {
        let answer = client.install(addr, &install(refused)).await;
        assert!(answer.is_err(), "{refused:?}: {answer:?}");
    }
    assert_eq!(group.members[&5].saved(), vote(6, 1, true));
    // The leader of an older term is answered with the newer one.
    let older = PeerInstallRequest {
        last_log_id: Some(WireLogId { term: 5, index: 10 }),
        membership_log_id: Some(WireLogId { term: 5, index: 1 }),
        ..install(vote(5, 2, true))
    };
    let answer = client.install(addr, &older).await;
    assert_eq!(answer.unwrap().vote, vote(6, 1, true));
    let answer = client.append(addr, &append(vote(7, 2, true))).await;
    assert!(
        !matches!(answer, Err(_) | Ok(PeerAppendResponse::HigherVote(_))),
        "the leader of the next term is followed: {answer:?}"
    );
}

/// With the highest term there is a voter does not start. It says why each
/// time, and leaves the file as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_saved_term_is_checked_at_start() {
    let mut group = Group::of_three().await;
    group.stop(3).await;
    // The file by hand, since this build does not save such a term: magic (8)
    // and version (2), then the term, and a checksum over all but itself.
    let path = group.members[&3].path();
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[10..18].copy_from_slice(&u64::MAX.to_be_bytes());
    let body = bytes.len() - 32;
    let checksum = blake3::hash(&bytes[..body]);
    bytes[body..].copy_from_slice(checksum.as_bytes());
    std::fs::write(&path, &bytes).unwrap();

    for _ in 0..2 {
        let error = group.start(3).await.unwrap_err();
        assert!(
            error.contains(&u64::MAX.to_string()) && error.contains("change-membership"),
            "{error}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
    group.write_everywhere().await;
}

/// Voters that come among the last terms go on. Each start warns of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_group_at_the_last_term_elects_a_leader() {
    let mut group = Group::of_three().await;
    for id in [1, 2, 3] {
        group.stop(id).await;
        group.members[&id].raise_saved_term(LAST_TERM);
    }
    for id in [1, 2, 3] {
        group.start(id).await.unwrap();
    }
    group.write_everywhere().await;
    group.restart_all().await;
    group.write_everywhere().await;
    for (id, voter) in &group.members {
        let saved = voter.saved();
        assert!(saved.term > LAST_TERM, "voter {id} has saved {saved:?}");
    }
}

/// A node that has voted for node 1 in term 8. It is a learner, so it does not
/// ask for votes itself.
async fn a_learner_that_voted() -> Group {
    let mut group = Group::started(&[5]).await;
    group.stop(5).await;
    let voter = &group.members[&5];
    let mut storage = MetaStorage::open_in(&Env::real(), voter.dir.path(), CLUSTER).unwrap();
    let membership = MetaMembership {
        learners: vec![(MetaNodeId(5), String::new())],
        ..voters(&[1, 2])
    };
    storage
        .append(&[MetaLogEntry {
            term: 6,
            index: 1,
            payload: MetaLogPayload::Membership(membership),
        }])
        .unwrap();
    storage.save_hard_state(vote(8, 1, false)).unwrap();
    group
}

/// The vote that a raise forgets was cast in a lower term, where the node votes
/// no more. In the new one it votes once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_raised_voter_votes_once_in_a_term() {
    let mut group = a_learner_that_voted().await;
    let state_id = group.shown(5).await.id();
    let raise = TermRaise {
        term: 20,
        state_id: &state_id,
        confirmed: true,
        above_the_clock: false,
    };
    let voter = &group.members[&5];
    let (before, raised) = raise_saved_term(&Env::real(), voter.stopped(5), raise)
        .await
        .unwrap();
    assert_eq!((before.vote, raised), (vote(8, 1, false), Raised::Done));
    group.start(5).await.unwrap();

    let (client, addr) = group.client(5);
    for (term, candidate, granted) in [
        (8, 2, false),
        (19, 2, false),
        (20, 2, true),
        (20, 1, false),
        (19, 1, false),
        (21, 1, true),
        (21, 2, false),
    ] {
        let request = PeerVoteRequest {
            vote: vote(term, candidate, false),
            last_log_id: Some(WireLogId {
                term: 6,
                index: 1_000,
            }),
        };
        let answer = client.vote(addr, &request).await.unwrap();
        assert_eq!(
            answer.vote_granted, granted,
            "node {candidate} in term {term}: {answer:?}"
        );
    }
    assert_eq!(group.members[&5].saved(), vote(21, 1, false));
}

/// Voters with terms so far apart that they do not follow each other. Raised to
/// one term, above all of them, they do.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_group_whose_terms_are_far_apart_goes_on_after_a_raise() {
    let mut group = Group::of_three().await;
    let raise = TermRaise {
        term: HIGH,
        state_id: "",
        confirmed: true,
        above_the_clock: true,
    };
    let running = raise_saved_term(&Env::real(), group.members[&1].stopped(1), raise).await;
    assert!(
        matches!(&running, Err(RaiseTermError::Refused(why)) if why.contains("another process")),
        "{running:?}"
    );

    group.stop_with_equal_logs().await;
    // Without a vote, so none of them starts as the leader it was.
    let term = group.members[&1].saved().term + 1;
    group.members[&1].raise_saved_term(term);
    group.members[&2].raise_saved_term(HIGH);
    group.members[&3].raise_saved_term(HIGH << 10);
    for id in [1, 2, 3] {
        group.start(id).await.unwrap();
    }
    group.elects_nobody().await;
    group.commits_nothing().await;

    for id in [1, 2, 3] {
        group.stop(id).await;
    }
    assert_eq!(group.raise_all().await.voters, [1, 2, 3]);
    for id in [1, 2, 3] {
        group.start(id).await.unwrap();
    }
    group.write_everywhere().await;
    group.restart_all().await;
    group.write_everywhere().await;
}

/// Voter 1 was away while the others committed writes. Then it saved itself as the
/// leader and took a write of its own, so its log ends in the highest term. With
/// all three raised it would win, and the committed writes would be gone. The
/// comparison leaves it out, and the others go on with everything they had.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_voter_that_lacks_committed_entries_is_left_out_of_a_raise() {
    let mut group = Group::of_three().await;
    group.stop_with_equal_logs().await;
    let end_of_1 = group.shown(1).await.last_entry().unwrap();
    for id in [2, 3] {
        group.start(id).await.unwrap();
    }
    for _ in 0..3 {
        group.write_everywhere().await;
    }
    for id in [2, 3] {
        group.stop(id).await;
    }
    let mut committed = group.shown(2).await.entries;
    committed.retain(|entry| entry.index > end_of_1.index);
    assert!(committed.len() >= 3, "{committed:?}");

    let term = 1 + [1, 2, 3]
        .map(|id| group.members[&id].saved().term)
        .into_iter()
        .max()
        .unwrap();
    group.members[&1].save(vote(term, 1, true));
    group.start(1).await.unwrap();
    group.commits_nothing().await;
    group.stop(1).await;
    let end = group.shown(1).await.last_entry().unwrap();
    assert_eq!(end.term, term, "it has to end in the highest term: {end:?}");

    let usable = group.raise_all().await;
    assert_eq!(usable.voters, [2, 3]);
    assert_eq!(usable.left_out.len(), 1, "{usable:?}");
    assert_eq!(usable.left_out[0].0, 1);
    for id in [2, 3] {
        group.start(id).await.unwrap();
    }
    group.write_everywhere().await;
    for id in [2, 3] {
        group.stop(id).await;
        let entries = group.shown(id).await.entries;
        for entry in &committed {
            assert!(entries.contains(entry), "voter {id} lost {entry:?}");
        }
    }
}

/// Each voter has saved itself as the leader of one term, and took a write of
/// its own that none of the others has. The entries have one term and index, and
/// Raft would keep all of them. The comparison finds that they differ.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_group_with_different_entries_under_one_log_id_is_not_raised() {
    let mut group = Group::of_three().await;
    // The logs have to end alike, for the next entries to have one index.
    group.stop_with_equal_logs().await;
    let term = 1 + [1, 2, 3]
        .map(|id| group.members[&id].saved().term)
        .into_iter()
        .max()
        .unwrap();
    for id in [1, 2, 3] {
        group.members[&id].save(vote(term, id, true));
    }
    for id in [1, 2, 3] {
        group.start(id).await.unwrap();
    }
    group.commits_nothing().await;
    for id in [1, 2, 3] {
        group.stop(id).await;
    }

    let mut newest = Vec::new();
    for id in [1, 2, 3] {
        let shown = group.shown(id).await;
        assert_eq!(shown.vote, vote(term, id, true));
        assert_eq!(shown.highest_term, term);
        newest.push(shown.entries.last().unwrap().clone());
    }
    let index = newest[0].index;
    assert!(newest.iter().all(|entry| entry.index == index));
    let digests: BTreeSet<_> = newest.iter().map(|entry| &entry.digest).collect();
    assert_eq!(digests.len(), 3, "{newest:?}");

    let why = group.compared().await.unwrap_err();
    assert!(why.contains("have different entries at index"), "{why}");
}
