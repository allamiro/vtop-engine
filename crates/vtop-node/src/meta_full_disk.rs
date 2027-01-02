//! What a full disk on a metadata voter does to the range it grants (#727).
//!
//! A metadata write that fails ends the voter's Raft core for good. The
//! process around it used to stay up: its admin endpoint kept answering every
//! read with an error that names no other node, and a client took any answer
//! that was not a redirect as final and kept asking the node that gave it. In
//! steady state that node is the leader, so one full disk on the metadata
//! leader left every lease agent and every follower's lease watcher asking a
//! dead voter while two healthy ones had a leader. The voter's process now
//! ends, and a client leaves a voter that does not serve it; the last tests
//! here take the first away and hold the second to it alone.
//!
//! # What is real here
//!
//! Three metadata voters, each the real metadata role
//! ([`crate::meta_node::serve_on`]) on its own thread with its own runtime,
//! over loopback TCP and a real directory. When the role returns, its runtime
//! goes with it, so its sockets and tasks end the way a process's do. The
//! lease agents and the lease watcher are the ones a data node runs, with a
//! publisher that records what they decide. Only the disk is a double
//! ([`FullDisk`]): it refuses every write that needs space, as `ENOSPC`, and
//! goes on reading, syncing and truncating.

use crate::config::MetaNodeConfig;
use crate::lease_agent::{LeaseAgent, LeaseAgentConfig, LeasePublisher};
use crate::lease_watcher::{LeaseWatcher, LeaseWatcherConfig};
use crate::observe::NodeObservability;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use uuid::Uuid;
use vtop_broker::inherited::Rival;
use vtop_broker::lease_term::LeaseTerm;
use vtop_log::env::{DirEntryInfo, Env, OpenMode, RealStorage, Storage, StorageFile};
use vtop_meta::command::CommandEnvelope;
use vtop_meta::{
    AdminCandidate, AdminClient, AdminLeaseView, AdminStatusResponse, MetaNodeId, MetadataCommand,
    MetadataResponse,
};

mod audit_records;
mod backups;

const CLUSTER: Uuid = Uuid::from_u128(0xC0);
const TOPIC: Uuid = Uuid::from_u128(0x70);
const RANGE: Uuid = Uuid::from_u128(0x71);
const NODE_A: Uuid = Uuid::from_u128(0xA1);
const NODE_B: Uuid = Uuid::from_u128(0xA2);
/// How long anything that should happen may take: many times an election
/// (0.6 s) and a lease (2 s), on a loaded machine.
const PATIENCE: Duration = Duration::from_secs(15);
const LEASE: Duration = Duration::from_millis(2_000);

// --- the disk ---------------------------------------------------------------

/// A real directory on a filesystem that can run out of space.
#[derive(Default)]
struct FullDisk {
    full: Arc<AtomicBool>,
    refused: Arc<AtomicU64>,
}

struct FullDiskFile {
    file: Box<dyn StorageFile>,
    full: Arc<AtomicBool>,
    refused: Arc<AtomicU64>,
}

impl FullDisk {
    fn fill(&self) {
        self.full.store(true, Ordering::SeqCst);
    }

    fn give_space(&self) {
        self.full.store(false, Ordering::SeqCst);
    }

    fn refused(&self) -> u64 {
        self.refused.load(Ordering::SeqCst)
    }
}

impl Read for FullDiskFile {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.file.read(buffer)
    }
}

impl Write for FullDiskFile {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if self.full.load(Ordering::SeqCst) {
            self.refused.fetch_add(1, Ordering::SeqCst);
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "no space left on device",
            ));
        }
        self.file.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl Seek for FullDiskFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.file.seek(position)
    }
}

impl StorageFile for FullDiskFile {
    fn sync_data(&mut self) -> io::Result<()> {
        self.file.sync_data()
    }

    fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }

    fn len(&self) -> io::Result<u64> {
        self.file.len()
    }
}

impl Storage for FullDisk {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
        Ok(Box::new(FullDiskFile {
            file: RealStorage.open(path, mode)?,
            full: Arc::clone(&self.full),
            refused: Arc::clone(&self.refused),
        }))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        RealStorage.read(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        RealStorage.rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        RealStorage.remove_file(path)
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        RealStorage.exists(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
        RealStorage.read_dir(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        RealStorage.sync_dir(path)
    }
}

// --- the voters -------------------------------------------------------------

/// How a voter's process ended.
#[derive(Debug)]
enum Ended {
    /// The role returned: the process exits with this.
    Returned(Result<(), String>),
    /// The test killed it.
    Killed,
}

/// One running metadata process.
struct Process {
    kill: tokio::sync::oneshot::Sender<()>,
    shutdown: watch::Sender<bool>,
    thread: std::thread::JoinHandle<Ended>,
}

struct Voter {
    id: u64,
    yaml: String,
    admin: SocketAddr,
    disk: Arc<FullDisk>,
    /// What `/readyz` of the current process answers from.
    gate: vtop_observe::ReadinessGate,
    process: Option<Process>,
    _dir: tempfile::TempDir,
}

impl Voter {
    fn start(&mut self) {
        let (kill, killed) = tokio::sync::oneshot::channel();
        let (shutdown, stopping) = watch::channel(false);
        let env = Env {
            storage: Arc::clone(&self.disk) as Arc<dyn Storage>,
            ..Env::real()
        };
        let yaml = self.yaml.clone();
        let id = self.id;
        self.gate = vtop_observe::ReadinessGate::default();
        let gate = self.gate.clone();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let ended = runtime.block_on(async move {
                let config: MetaNodeConfig = serde_yaml::from_str(&yaml).unwrap();
                let mut observability = NodeObservability::new("meta", &id.to_string()).unwrap();
                observability.gate = gate;
                let role = crate::meta_node::serve_on(&env, config, &observability, None, stopping);
                tokio::select! {
                    returned = role => Ended::Returned(returned),
                    _ = killed => Ended::Killed,
                }
            });
            runtime.shutdown_timeout(Duration::from_secs(5));
            ended
        });
        self.process = Some(Process {
            kill,
            shutdown,
            thread,
        });
    }

    fn running(&self) -> bool {
        self.process
            .as_ref()
            .is_some_and(|process| !process.thread.is_finished())
    }

    /// `kill -9`, and wait until it is gone.
    fn kill(&mut self) -> Ended {
        let process = self.process.take().expect("a started voter");
        let _ = process.kill.send(());
        let until = Instant::now() + PATIENCE;
        while !process.thread.is_finished() {
            assert!(Instant::now() < until, "voter {} outlives a kill", self.id);
            std::thread::sleep(Duration::from_millis(5));
        }
        process.thread.join().unwrap()
    }

    /// How the process ended by itself, or `None` if it is still up after
    /// `patience`.
    async fn ended(&mut self, patience: Duration) -> Option<Ended> {
        let until = Instant::now() + patience;
        while self.running() {
            if Instant::now() >= until {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let process = self.process.take().expect("a started voter");
        Some(process.thread.join().unwrap())
    }

    fn client(&self) -> AdminClient {
        AdminClient::plaintext(vec![candidate(self.id, self.admin)]).unwrap()
    }

    async fn status(&self) -> Option<AdminStatusResponse> {
        within(self.client().status()).await
    }

    async fn state(&self) -> String {
        match self.status().await {
            Some(status) => format!("node {} says {}", self.id, status.server_state),
            None => format!("node {} does not answer", self.id),
        }
    }
}

fn candidate(id: u64, endpoint: SocketAddr) -> AdminCandidate {
    AdminCandidate {
        node_id: Some(MetaNodeId(id)),
        endpoint,
        host: None,
        server_name: String::new(),
        plaintext: true,
    }
}

/// `call`'s answer, or `None` when it fails or takes more than two seconds.
async fn within<T>(
    call: impl std::future::Future<Output = vtop_meta::TransportResult<T>>,
) -> Option<T> {
    tokio::time::timeout(Duration::from_secs(2), call)
        .await
        .ok()?
        .ok()
}

/// A loopback address nothing listens on. The voters name each other in their
/// configuration, so the ports are chosen before any of them starts.
///
/// Not a port the system picks: it can give the same one to another listener or
/// to an outgoing connection before the voter binds it, and then that voter does
/// not start, or is another cluster's. Those ports begin at 32768 on Linux.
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

struct Cluster {
    voters: Vec<Voter>,
}

impl Cluster {
    /// `count` voters, started and not yet formed into a cluster.
    async fn uninitialised(count: u64) -> Self {
        let addresses: Vec<(u64, SocketAddr, SocketAddr)> = (1..=count)
            .map(|id| (id, free_address(), free_address()))
            .collect();
        let peers: String = addresses
            .iter()
            .map(|(id, peer, _)| {
                format!("  - {{ id: {id}, addr: \"{peer}\", server_name: localhost }}\n")
            })
            .collect();
        let mut voters: Vec<Voter> = addresses
            .iter()
            .map(|(id, peer, admin)| {
                let dir = tempfile::tempdir().unwrap();
                let yaml = format!(
                    "node_id: {id}\ncluster_id: {CLUSTER}\ndata_dir: \"{}\"\n\
                     peer_listen: \"{peer}\"\nadmin_listen: \"{admin}\"\n\
                     peer_transport: plaintext\nadmin_transport: plaintext\npeers:\n{peers}",
                    dir.path().display()
                );
                Voter {
                    id: *id,
                    yaml,
                    admin: *admin,
                    disk: Arc::default(),
                    gate: vtop_observe::ReadinessGate::default(),
                    process: None,
                    _dir: dir,
                }
            })
            .collect();
        for voter in &mut voters {
            voter.start();
        }
        let cluster = Self { voters };
        for voter in &cluster.voters {
            let until = Instant::now() + PATIENCE;
            while voter.status().await.is_none() {
                assert!(Instant::now() < until, "voter {} did not start", voter.id);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        cluster
    }

    /// `count` voters with a leader, two data nodes and one range.
    async fn start(count: u64) -> Self {
        let cluster = Self::uninitialised(count).await;
        let client = cluster.voters[0].client();
        let init = client.init((1..=count).collect());
        let Ok(formed) = tokio::time::timeout(PATIENCE, init).await else {
            panic!("init is not answered: {}", cluster.states().await);
        };
        formed.unwrap();
        for (node_uuid, addr) in [(NODE_A, "10.0.0.1:9400"), (NODE_B, "10.0.0.2:9400")] {
            let answer = cluster
                .propose(MetadataCommand::RegisterNode {
                    env: envelope(),
                    node_uuid,
                    addr: addr.to_owned(),
                    expected_generation: None,
                })
                .await;
            assert!(matches!(answer, MetadataResponse::Ack { .. }), "{answer:?}");
        }
        let answer = cluster
            .propose(MetadataCommand::CreateTopic {
                env: envelope(),
                name: "telemetry".to_owned(),
                topic_uuid: TOPIC,
                root_range_uuid: RANGE,
            })
            .await;
        assert!(
            matches!(answer, MetadataResponse::TopicCreated { .. }),
            "{answer:?}"
        );
        cluster
    }

    /// The client a data node builds: every voter, in order.
    fn client(&self) -> AdminClient {
        AdminClient::plaintext(
            self.voters
                .iter()
                .map(|voter| candidate(voter.id, voter.admin))
                .collect(),
        )
        .unwrap()
    }

    async fn propose(&self, command: MetadataCommand) -> MetadataResponse {
        let client = self.client();
        let until = Instant::now() + PATIENCE;
        loop {
            let asked = client.propose(command.clone());
            let why = match tokio::time::timeout(Duration::from_secs(2), asked).await {
                Ok(Ok(answer)) => return answer.response,
                Ok(Err(error)) => error.to_string(),
                Err(_) => "no answer in 2 s".to_owned(),
            };
            assert!(
                Instant::now() < until,
                "nobody took {command:?}: {why}; {}",
                self.states().await
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The position of the voter that leads, other than `except`.
    async fn leader(&self, except: Option<usize>) -> usize {
        let until = Instant::now() + PATIENCE;
        loop {
            for (index, voter) in self.voters.iter().enumerate() {
                if Some(index) != except
                    && voter
                        .status()
                        .await
                        .is_some_and(|status| status.server_state == "Leader")
                {
                    return index;
                }
            }
            assert!(
                Instant::now() < until,
                "the metadata voters elected no leader: {}",
                self.states().await
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn states(&self) -> String {
        let mut states = Vec::new();
        for voter in &self.voters {
            states.push(voter.state().await);
        }
        states.join("; ")
    }

    /// The range's lease as the metadata leader has it now, asking every
    /// voter by itself: no answer here depends on which one a client prefers.
    async fn lease(&self) -> Option<AdminLeaseView> {
        for voter in &self.voters {
            if let Some(view) = within(voter.client().read_range_lease(TOPIC, RANGE)).await {
                return view.lease;
            }
        }
        None
    }

    /// The first lease `wanted` accepts, and how long it took.
    async fn wait_for_lease(
        &self,
        wanted: impl Fn(&AdminLeaseView) -> bool,
    ) -> Option<(AdminLeaseView, Duration)> {
        let began = Instant::now();
        while began.elapsed() < PATIENCE {
            if let Some(lease) = self.lease().await.filter(&wanted) {
                return Some((lease, began.elapsed()));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        None
    }

    /// The lease agent a data node runs for the range.
    fn agent(&self, node_uuid: Uuid, publisher: Arc<Published>) -> Running {
        let pace = LeaseAgentConfig {
            lease_duration: LEASE,
            renew_interval: Duration::from_millis(400),
            poll_interval: Duration::from_millis(100),
        };
        Self::agent_over(self.client(), pace, node_uuid, publisher)
    }

    fn agent_over(
        client: AdminClient,
        pace: LeaseAgentConfig,
        node_uuid: Uuid,
        publisher: Arc<Published>,
    ) -> Running {
        let agent =
            LeaseAgent::new(client, pace, node_uuid, TOPIC, RANGE, publisher, None).unwrap();
        let (stop, stopping) = watch::channel(false);
        Running {
            stop,
            task: tokio::spawn(agent.run(stopping)),
        }
    }

    /// The lease watcher a follower runs for the range.
    fn watcher(&self, publisher: Arc<Published>) -> Running {
        Self::watcher_over(self.client(), publisher)
    }

    fn watcher_over(client: AdminClient, publisher: Arc<Published>) -> Running {
        let watcher = LeaseWatcher::new(
            client,
            TOPIC,
            RANGE,
            LeaseWatcherConfig {
                poll_interval: Duration::from_millis(100),
                request_timeout: Duration::from_secs(2),
            },
            publisher,
            None,
        )
        .unwrap();
        let (stop, stopping) = watch::channel(false);
        Running {
            stop,
            task: tokio::spawn(watcher.run(stopping)),
        }
    }
}

struct Running {
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl Running {
    async fn stop(self) {
        let _ = self.stop.send(true);
        let _ = tokio::time::timeout(PATIENCE, self.task).await;
    }
}

/// The epoch an agent or a watcher currently serves.
#[derive(Default)]
struct Published(Mutex<Option<u64>>);

impl Published {
    fn epoch(&self) -> Option<u64> {
        *self.0.lock().unwrap()
    }

    fn end(&self, epoch: u64) {
        let mut served = self.0.lock().unwrap();
        if *served == Some(epoch) {
            *served = None;
        }
    }
}

impl LeasePublisher for Published {
    fn promote(&self, fencing_epoch: u64, _: Option<u64>, _: &[Rival]) {
        *self.0.lock().unwrap() = Some(fencing_epoch);
    }

    fn demote(&self, fencing_epoch: u64) {
        self.end(fencing_epoch);
    }

    fn suspend(&self, fencing_epoch: u64) {
        self.end(fencing_epoch);
    }

    fn observe_term(&self, _: u64, _: LeaseTerm) {}
}

fn envelope() -> CommandEnvelope {
    CommandEnvelope {
        request_id: Uuid::new_v4(),
        issued_at_ms: now_ms(),
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// A command that writes to the metadata log and changes nothing that
/// matters.
fn some_write() -> MetadataCommand {
    MetadataCommand::RegisterNode {
        env: envelope(),
        node_uuid: Uuid::new_v4(),
        addr: "10.0.0.9:9400".to_owned(),
        expected_generation: None,
    }
}

// --- the tests --------------------------------------------------------------

/// The whole chain: the metadata LEADER's disk fills while a data node holds
/// the range and everyone asks that leader.
///
/// Invariant (liveness): with two healthy voters and a leader among them, the
/// range has a holder again within seconds, without anybody touching the
/// voter whose disk is full, and followers follow that holder. Then, with
/// space back, a restart of that voter rejoins it, and no epoch went back.
///
/// Without the exit, this fails with what the range did: nobody held it for
/// as long as the stopped voter's process was up, and it was held again once
/// that process was killed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_disk_on_the_metadata_leader_does_not_leave_the_range_without_a_holder() {
    let mut cluster = Cluster::start(3).await;
    let (served_a, served_b, followed) = (
        Arc::new(Published::default()),
        Arc::new(Published::default()),
        Arc::new(Published::default()),
    );
    let running = [
        cluster.agent(NODE_A, Arc::clone(&served_a)),
        cluster.agent(NODE_B, Arc::clone(&served_b)),
        cluster.watcher(Arc::clone(&followed)),
    ];
    let (first, _) = cluster
        .wait_for_lease(|_| true)
        .await
        .expect("precondition: somebody holds the range");
    let until = Instant::now() + PATIENCE;
    while followed.epoch() != Some(first.fencing_epoch) {
        assert!(Instant::now() < until, "precondition: a follower follows");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // The holder's next renewal is a write to the metadata log.
    let stopped = cluster.leader(None).await;
    cluster.voters[stopped].disk.fill();
    let until = Instant::now() + PATIENCE;
    while cluster.voters[stopped].disk.refused() == 0 {
        assert!(Instant::now() < until, "precondition: the disk is written");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let healthy = cluster.leader(Some(stopped)).await;
    let elected_ms = now_ms();

    // A deadline this late was granted by the new leader.
    let granted_since = |lease: &AdminLeaseView| {
        lease
            .expires_at_ms
            .is_some_and(|expires| expires > elected_ms + LEASE.as_millis() as i64)
    };
    let Some((held, _)) = cluster.wait_for_lease(granted_since).await else {
        let states = cluster.states().await;
        let last = cluster.lease().await;
        let overdue_ms = last
            .and_then(|lease| lease.expires_at_ms)
            .map(|expires| now_ms() - expires);
        let served = (served_a.epoch(), served_b.epoch(), followed.epoch());
        cluster.voters[stopped].kill();
        let after = cluster.wait_for_lease(granted_since).await;
        panic!(
            "the metadata leader's disk filled, node {} was elected in its place, and nobody \
             held the range for {PATIENCE:?}: {states}; the lease on record is {last:?}, \
             {overdue_ms:?} ms past its deadline; the epochs served by A, by B and by the \
             follower are {served:?}. Once the process of node {} was killed, the range was \
             held again: {after:?}",
            cluster.voters[healthy].id, cluster.voters[stopped].id,
        );
    };
    let until = Instant::now() + PATIENCE;
    while followed
        .epoch()
        .is_none_or(|epoch| epoch < held.fencing_epoch)
    {
        assert!(
            Instant::now() < until,
            "the follower never followed epoch {}: it is at {:?}",
            held.fencing_epoch,
            followed.epoch()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Space is back, and the supervisor starts the voter again.
    let ended = cluster.voters[stopped].ended(PATIENCE).await;
    assert!(
        matches!(&ended, Some(Ended::Returned(Err(_)))),
        "the voter's process must end with an error: {ended:?}"
    );
    cluster.voters[stopped].disk.give_space();
    cluster.voters[stopped].start();
    let target = cluster.voters[healthy]
        .status()
        .await
        .and_then(|status| status.last_applied)
        .expect("the healthy leader has applied entries")
        .index;
    let until = Instant::now() + PATIENCE;
    loop {
        let status = cluster.voters[stopped].status().await;
        if status.as_ref().is_some_and(|status| {
            status
                .last_applied
                .is_some_and(|applied| applied.index >= target)
        }) {
            break;
        }
        assert!(
            Instant::now() < until,
            "the restarted voter did not catch up to index {target}: {status:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (settled, _) = cluster
        .wait_for_lease(|_| true)
        .await
        .expect("the range still has a holder");
    assert!(
        first.fencing_epoch <= held.fencing_epoch && held.fencing_epoch <= settled.fencing_epoch,
        "an epoch went back: {first:?}, {held:?}, {settled:?}"
    );
    for running in running {
        running.stop().await;
    }
}

/// The role itself: a voter whose Raft core stopped ends its process with an
/// error that names the cause and what to do. It used to stay up, answering
/// `/healthz` and `/readyz`, for as long as nobody looked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_disk_ends_the_metadata_process_with_an_error_that_says_what_to_do() {
    let mut cluster = Cluster::start(1).await;
    let voter = &mut cluster.voters[0];
    assert!(voter.gate.is_ready(), "precondition: a healthy voter");
    voter.disk.fill();
    let refused = within(voter.client().propose(some_write())).await;
    assert!(refused.is_none(), "a full disk took a write: {refused:?}");
    let Some(ended) = voter.ended(PATIENCE).await else {
        panic!(
            "the process is still up {PATIENCE:?} after its disk refused a write; {}",
            voter.state().await
        );
    };
    let Ended::Returned(Err(error)) = ended else {
        panic!("the process must end with an error: {ended:?}");
    };
    for needed in [
        "metadata node 1",
        // The cause, with the file and what the system said.
        "log-",
        "no space left on device",
        // What to do.
        "free space",
        "restart",
        "by hand",
    ] {
        assert!(
            error.to_lowercase().contains(needed),
            "the error must say {needed:?}: {error}"
        );
    }
    // Not ready from the stop on, also for a co-located data role that has
    // yet to finish starting.
    voter.gate.mark_ready();
    let answer = voter.gate.get().describe();
    assert!(answer.contains("its Raft core ended"), "/readyz: {answer}");
}

/// The client half: one that has been reading from the leader reaches the new
/// leader once the old one's disk is full.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_was_asking_the_stopped_leader_reaches_the_new_one() {
    let cluster = Cluster::start(3).await;
    let client = cluster.client();
    let until = Instant::now() + PATIENCE;
    while within(client.read_range_lease(TOPIC, RANGE))
        .await
        .is_none()
    {
        assert!(Instant::now() < until, "precondition: the leader answers");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let stopped = cluster.leader(None).await;
    cluster.voters[stopped].disk.fill();
    let refused = within(client.propose(some_write())).await;
    assert!(refused.is_none(), "a full disk took a write: {refused:?}");
    cluster.leader(Some(stopped)).await;

    let until = Instant::now() + PATIENCE;
    loop {
        let last_error = match tokio::time::timeout(
            Duration::from_secs(2),
            client.read_range_lease(TOPIC, RANGE),
        )
        .await
        {
            Ok(Ok(view)) => {
                assert!(view.found);
                break;
            }
            Ok(Err(error)) => error.to_string(),
            Err(_) => "no answer in two seconds".to_owned(),
        };
        assert!(
            Instant::now() < until,
            "two healthy voters have a leader and the client still gets {last_error:?}; {}",
            cluster.states().await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// How a voter that no longer works meets its clients.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unwell {
    /// It accepts connections and never answers, like a process that hangs.
    Silent,
    /// It answers every request with the error of its stopped Raft core, like
    /// a metadata node of v0.12.2 or older after a full disk.
    OnlyErrors,
    /// It works until it is sent a proposal, and hangs from then on with the
    /// proposal unread by its Raft core.
    HangsOnAProposal,
    /// The same, one step later: the proposal is committed, and the answer
    /// never leaves.
    HangsOnTheAnswer,
}

/// The admin address clients know a voter by. It passes connections on until
/// it is told how the voter is unwell; the port never closes, so no client is
/// helped along by a refused connection.
struct Front {
    address: SocketAddr,
    unwell: watch::Sender<Option<Unwell>>,
    task: tokio::task::JoinHandle<()>,
}

impl Front {
    async fn of(voter: SocketAddr) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (unwell, _) = watch::channel(None);
        let state = unwell.clone();
        let task = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                tokio::spawn(Self::connection(client, voter, state.clone()));
            }
        });
        Self {
            address,
            unwell,
            task,
        }
    }

    async fn connection(
        mut client: tokio::net::TcpStream,
        voter: SocketAddr,
        state: watch::Sender<Option<Unwell>>,
    ) {
        use vtop_meta::transport::{read_frame, wire, write_frame, AdminError, VtpmFrame};
        let unwell = *state.borrow();
        match unwell {
            None => {
                if let Ok(mut voter) = tokio::net::TcpStream::connect(voter).await {
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut voter).await;
                }
            }
            Some(Unwell::Silent) => {
                let _held_open = client;
                std::future::pending::<()>().await;
            }
            Some(Unwell::OnlyErrors) => {
                let error = VtpmFrame {
                    kind: vtop_meta::transport::wire::KIND_ADMIN_ERROR,
                    payload: AdminError {
                        message: "when Write Logs: no space left on device".to_owned(),
                        not_leader: None,
                    }
                    .encode()
                    .unwrap(),
                };
                while read_frame(&mut client).await.is_ok() {
                    if write_frame(&mut client, &error).await.is_err() {
                        return;
                    }
                }
            }
            Some(Unwell::HangsOnAProposal | Unwell::HangsOnTheAnswer) => {
                while let Ok(request) = read_frame(&mut client).await {
                    let proposal = request.kind == wire::KIND_ADMIN_PROPOSE_REQ;
                    if proposal && unwell == Some(Unwell::HangsOnAProposal) {
                        state.send_replace(Some(Unwell::Silent));
                        return std::future::pending().await;
                    }
                    let mut voter = tokio::net::TcpStream::connect(voter).await.unwrap();
                    write_frame(&mut voter, &request).await.unwrap();
                    let answer = read_frame(&mut voter).await.unwrap();
                    if proposal {
                        state.send_replace(Some(Unwell::Silent));
                        return std::future::pending().await;
                    }
                    if write_frame(&mut client, &answer).await.is_err() {
                        return;
                    }
                }
            }
        }
    }

    fn is(&self, unwell: Unwell) {
        self.unwell.send_replace(Some(unwell));
    }

    /// Wait until the proposal this voter hangs on has come.
    async fn hangs(&self) {
        let until = Instant::now() + PATIENCE;
        while *self.unwell.borrow() != Some(Unwell::Silent) {
            assert!(Instant::now() < until, "precondition: a proposal comes");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

impl Drop for Front {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The client a data node builds for these lease settings, knowing the voters
/// by their fronts.
fn client_over(fronts: &[Front], pace: LeaseAgentConfig) -> AdminClient {
    let candidates = (1..)
        .zip(fronts)
        .map(|(id, front)| candidate(id, front.address))
        .collect();
    AdminClient::plaintext(candidates)
        .unwrap()
        .paced(vtop_meta::transport::VoterPace::of_lease(
            pace.lease_duration,
            pace.renew_interval,
            pace.poll_interval,
        ))
}

/// For whoever meets a failure here on a change that has nothing to do with it.
const DISK_FIRST: &str = "Look at the machine's disk first: while its writes stall for seconds, \
                          the voters elect no leader and no client can renew a lease";

/// The client half with no help from the voter (#727): the metadata leader
/// stops working while a data node holds the range through it, and its
/// address goes on taking connections.
///
/// Invariant (liveness): two voters are healthy, so the holder keeps its lease
/// at the same epoch and never stops serving. One lease length and a bit is
/// watched, because a lease that is no longer renewed lasts that long.
///
/// Before clients went to another voter, both ways ended with the lease lapsed
/// and the holder demoted.
async fn the_lease_outlives_a_metadata_leader_that_is(unwell: Unwell) {
    // A renewal is due every 2 s, so an election on a loaded machine may cost
    // a round or two without costing the lease.
    let pace = LeaseAgentConfig {
        lease_duration: Duration::from_secs(10),
        renew_interval: Duration::from_secs(2),
        poll_interval: Duration::from_millis(300),
    };
    let watched = pace.lease_duration + Duration::from_secs(3);
    let mut cluster = Cluster::start(3).await;
    let mut fronts = Vec::new();
    for voter in &cluster.voters {
        fronts.push(Front::of(voter.admin).await);
    }
    let client = || client_over(&fronts, pace);
    let (served, followed) = (
        Arc::new(Published::default()),
        Arc::new(Published::default()),
    );
    let running = [
        Cluster::agent_over(client(), pace, NODE_A, Arc::clone(&served)),
        Cluster::watcher_over(client(), Arc::clone(&followed)),
    ];
    let until = Instant::now() + PATIENCE;
    while served.epoch().is_none() || followed.epoch() != served.epoch() {
        assert!(Instant::now() < until, "precondition: a holder, a follower");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let epoch = served.epoch().unwrap();

    let ill = cluster.leader(None).await;
    fronts[ill].is(unwell);
    let ill_since_ms = now_ms();
    cluster.voters[ill].kill();
    let until = Instant::now() + watched;
    while Instant::now() < until {
        assert_eq!(
            served.epoch(),
            Some(epoch),
            "the holder stopped serving {} ms after voter {} was {unwell:?}, with two healthy \
             voters: {}. {DISK_FIRST}",
            now_ms() - ill_since_ms,
            cluster.voters[ill].id,
            cluster.states().await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Waited for, because one look can fall between two leaders, or when the
    // leader cannot reach its quorum in time: a slow disk that holds a voter up
    // for 300 ms is enough. The claim is the same. A lease that lapsed is
    // granted again only at a higher epoch, and the holder must not have
    // stopped serving meanwhile either.
    let (lease, _) = cluster
        .wait_for_lease(|_| true)
        .await
        .unwrap_or_else(|| panic!("no healthy voter leads for {PATIENCE:?}. {DISK_FIRST}"));
    assert_eq!(
        (lease.holder_node_uuid, lease.fencing_epoch),
        (NODE_A, epoch)
    );
    assert_eq!(
        served.epoch(),
        Some(epoch),
        "the holder stopped serving while no voter told the lease. {DISK_FIRST}"
    );
    assert!(
        lease
            .expires_at_ms
            .is_some_and(|expires| expires > now_ms()),
        "the lease lapsed: {lease:?}. {DISK_FIRST}"
    );
    let until = Instant::now() + PATIENCE;
    while followed.epoch() != Some(epoch) {
        assert!(
            Instant::now() < until,
            "the follower lost epoch {epoch}: it is at {:?}",
            followed.epoch()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for running in running {
        running.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_lease_outlives_a_metadata_leader_that_never_answers() {
    the_lease_outlives_a_metadata_leader_that_is(Unwell::Silent).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_lease_outlives_a_metadata_leader_that_answers_only_errors() {
    the_lease_outlives_a_metadata_leader_that_is(Unwell::OnlyErrors).await;
}

/// The metadata leader hangs on the renewal itself, after it answered the read
/// before it. At the defaults the client waits a second, and by then the copy
/// it sends to the next voter is older than a metadata leader accepts.
///
/// Invariant (liveness): the round that met the hang still renews the lease, at
/// the same epoch. The voters are real, and so is their judgement of the age.
///
/// Before the request was made again, the round waited for the silent voter
/// until its 5 s were over, and the renewal came with the next one, 7 s after
/// the hang.
///
/// A round can also be lost with nothing wrong with the client: on a stalled
/// disk the two healthy voters have needed 5 s and more to elect a leader, or
/// to write what it was sent. So the test writes to them itself. A round lost
/// although they took those writes for [`ENOUGH_FOR_A_CLIENT`] is the client's
/// fault, at once; one lost without that says nothing, and the hang is tried
/// again. The test passes only with a round that met the hang and renewed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_that_hangs_on_the_renewal_does_not_cost_the_round() {
    let round = LeaseAgentConfig::default().renew_interval;
    let mut lost = Vec::new();
    while lost.len() < 3 {
        let (took, usable) = renewal_after_a_hang().await;
        println!("renewed {took:?} after the leader hung; writes were taken for {usable:?}");
        if took < round {
            return;
        }
        assert!(
            usable < ENOUGH_FOR_A_CLIENT,
            "the round that met the hang did not renew: the lease was renewed {took:?} later, \
             and within that round the healthy voters took writes for {usable:?} on end"
        );
        lost.push((took, usable));
    }
    panic!(
        "this machine is too slow for the test: in {} rounds the healthy voters never took \
         writes for {ENOUGH_FOR_A_CLIENT:?} on end (renewed after, writes taken for): {lost:?}. \
         {DISK_FIRST}",
        lost.len()
    );
}

/// A client at the default pace asks a voter that redirected again after 1.5 s
/// at most, and makes a request that got too old again at once.
const ENOUGH_FOR_A_CLIENT: Duration = Duration::from_secs(2);

/// Let the metadata leader hang on a renewal. How long after that the lease was
/// renewed, and [`usable_for`] of the healthy voters within the round.
async fn renewal_after_a_hang() -> (Duration, Duration) {
    let pace = LeaseAgentConfig::default();
    let mut cluster = Cluster::start(3).await;
    let mut fronts = Vec::new();
    for voter in &cluster.voters {
        fronts.push(Front::of(voter.admin).await);
    }
    let served = Arc::new(Published::default());
    let agent = Cluster::agent_over(
        client_over(&fronts, pace),
        pace,
        NODE_A,
        Arc::clone(&served),
    );
    let until = Instant::now() + PATIENCE;
    while served.epoch().is_none() {
        assert!(Instant::now() < until, "precondition: a holder");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let epoch = served.epoch().unwrap();
    let (before, _) = cluster
        .wait_for_lease(|_| true)
        .await
        .expect("precondition: a lease");

    let ill = cluster.leader(None).await;
    fronts[ill].is(Unwell::HangsOnAProposal);
    fronts[ill].hangs().await;
    let hung = Instant::now();
    cluster.voters[ill].kill();
    let healthy = cluster
        .voters
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != ill)
        .map(|(_, voter)| (voter.id, voter.admin))
        .collect();
    let round_ends = hung + pace.renew_interval;
    let (renewed, usable) = tokio::join!(
        async {
            let (lease, _) = cluster
                .wait_for_lease(|lease| lease.expires_at_ms > before.expires_at_ms)
                .await
                .unwrap_or_else(|| {
                    panic!("the lease is not renewed for {PATIENCE:?}. {DISK_FIRST}")
                });
            (lease, hung.elapsed(), now_ms())
        },
        usable_for(healthy, round_ends),
    );
    let (lease, took, seen_ms) = renewed;
    // Also after a lost round: a lease that was renewed before its deadline is
    // the same one, and its holder went on serving. The 2 s are for the answer
    // to reach the holder, which stops by itself at the deadline it knows.
    let in_time = before
        .expires_at_ms
        .is_some_and(|deadline| seen_ms + 2_000 < deadline);
    if took < pace.renew_interval || in_time {
        assert_eq!(
            (lease.holder_node_uuid, lease.fencing_epoch),
            (NODE_A, epoch)
        );
        assert_eq!(served.epoch(), Some(epoch), "it never stopped serving");
    }
    agent.stop().await;
    (took, usable)
}

/// The longest time on end, until `until`, in which one of these voters took
/// every write, each within half a second. Every voter is asked by a client of
/// its own, so no answer depends on how a client chooses between voters.
async fn usable_for(voters: Vec<(u64, SocketAddr)>, until: Instant) -> Duration {
    let mut longest = Duration::ZERO;
    let mut since = None;
    while Instant::now() < until {
        let began = Instant::now();
        let mut taken = false;
        for (id, admin) in &voters {
            let client = AdminClient::plaintext(vec![candidate(*id, *admin)]).unwrap();
            let write = client.propose(some_write());
            let limit = Duration::from_millis(500);
            if matches!(tokio::time::timeout(limit, write).await, Ok(Ok(_))) {
                taken = true;
                break;
            }
        }
        since = taken.then(|| since.unwrap_or(began));
        if let Some(since) = since {
            longest = longest.max(since.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    longest
}

/// The metadata leader hangs on the grant, with it committed or not. Both
/// times the node serves the range at one epoch, the first, and metadata has
/// its promotion on record: no lease that nobody serves under, and no epoch
/// for the copy.
async fn one_epoch_when_the_leader_hangs_on(ill_with: Unwell) {
    let pace = LeaseAgentConfig::default();
    let mut cluster = Cluster::start(3).await;
    let mut fronts = Vec::new();
    for voter in &cluster.voters {
        fronts.push(Front::of(voter.admin).await);
    }
    let ill = cluster.leader(None).await;
    fronts[ill].is(ill_with);
    let served = Arc::new(Published::default());
    let agent = Cluster::agent_over(
        client_over(&fronts, pace),
        pace,
        NODE_A,
        Arc::clone(&served),
    );
    fronts[ill].hangs().await;
    let hung = Instant::now();
    cluster.voters[ill].kill();
    while served.epoch().is_none() {
        assert!(
            hung.elapsed() < PATIENCE,
            "nobody serves the range {PATIENCE:?} after the hang; the lease is {:?}",
            cluster.lease().await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    println!("{ill_with:?}: served {:?} after the hang", hung.elapsed());
    assert_eq!(served.epoch(), Some(1));
    let (lease, _) = cluster.wait_for_lease(|_| true).await.expect("a lease");
    assert_eq!((lease.holder_node_uuid, lease.fencing_epoch), (NODE_A, 1));
    let until = Instant::now() + PATIENCE;
    let recorded = loop {
        let healthy = cluster.voters[cluster.leader(Some(ill)).await].client();
        let asked = healthy.read_range_transitions(TOPIC, RANGE, 0, 16);
        if let Some(recorded) = within(asked).await {
            break recorded;
        }
        assert!(Instant::now() < until, "nobody tells the transitions");
    };
    assert_eq!(recorded.transitions.len(), 1, "{recorded:?}");
    assert!(
        matches!(
            recorded.transitions[0].outcome,
            vtop_meta::TransitionOutcome::Reported {
                outcome: vtop_meta::PromotionOutcome::Established { .. },
                ..
            }
        ),
        "{recorded:?}"
    );
    agent.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grant_the_leader_hung_on_is_made_again_and_served() {
    one_epoch_when_the_leader_hangs_on(Unwell::HangsOnAProposal).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grant_whose_answer_was_lost_is_served_at_its_epoch() {
    one_epoch_when_the_leader_hangs_on(Unwell::HangsOnTheAnswer).await;
}

/// How long a voter that must stay up is watched.
const WATCHED: Duration = Duration::from_secs(3);

/// A voter that has not been initialised is waiting for `vtopctl meta init`
/// on the endpoint an exit would take away, and an orderly stop is not a
/// fault.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_that_waits_for_init_stays_up_and_stops_in_order() {
    let mut cluster = Cluster::uninitialised(1).await;
    let ended = cluster.voters[0].ended(WATCHED).await;
    assert!(ended.is_none(), "it must wait for init: {ended:?}");
    let process = cluster.voters[0].process.as_ref().unwrap();
    process.shutdown.send(true).unwrap();
    let ended = cluster.voters[0].ended(PATIENCE).await;
    assert!(
        matches!(&ended, Some(Ended::Returned(Ok(())))),
        "an orderly stop is not an error: {ended:?}"
    );
}

/// A voter that was removed from the membership runs on until its operator
/// stops it, whether it led or followed when it was removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_voter_stays_up() {
    for remove_the_leader in [false, true] {
        let mut cluster = Cluster::start(3).await;
        let leader = cluster.leader(None).await;
        let removed = if remove_the_leader {
            leader
        } else {
            (leader + 1) % 3
        };
        let kept: Vec<u64> = cluster
            .voters
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != removed)
            .map(|(_, voter)| voter.id)
            .collect();
        // The client waits for a membership change without a limit, and one of
        // the kept voters may not be up.
        let client = cluster.voters[leader].client();
        let change = client.change_membership(kept.clone(), false);
        let Ok(changed) = tokio::time::timeout(PATIENCE, change).await else {
            let states = cluster.states().await;
            panic!("the change of the voters to {kept:?} is not answered: {states}");
        };
        changed.unwrap();
        let ended = cluster.voters[removed].ended(WATCHED).await;
        assert!(
            ended.is_none(),
            "a removed voter (leader: {remove_the_leader}) must stay up: {ended:?}"
        );
        for voter in &mut cluster.voters {
            let process = voter.process.as_ref().unwrap();
            process.shutdown.send(true).unwrap();
            let ended = voter.ended(PATIENCE).await;
            assert!(
                matches!(&ended, Some(Ended::Returned(Ok(())))),
                "an orderly stop is not an error: {ended:?}"
            );
        }
    }
}
