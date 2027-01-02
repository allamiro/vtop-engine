//! A candidate that cannot open its range again to follow stops, and hands the
//! lease back before it does (#727). Until it is handed back, no other replica
//! can serve the range. The same for one that is told to stop while its disk
//! hangs, and until then its other tasks go on.

use super::*;
use std::sync::Mutex;
use stream_wait_tests::{creation, follower_of_the_live_peer, range, roll, EPOCH, LIVE_PEER, SELF};
use vtop_meta::transport::{
    AdminMembershipResponse, AdminProposeResponse, AdminReadRangeReplicaPositionsRequest,
    AdminReadRangeReplicaPositionsResponse, AdminReadRangeReplicaSetRequest,
    AdminReadRangeReplicaSetResponse, AdminReadSegmentPlacementRequest,
    AdminReadSegmentPlacementResponse, TransportError, TransportResult, WireLogId,
};
use vtop_meta::{
    AdminLeaseView, AdminReadRangeLeaseRequest, AdminReadRangeLeaseResponse,
    AdminReadRangeTransitionsRequest, AdminReadRangeTransitionsResponse, MetadataCommand,
    MetadataResponse,
};

mod ended_task_tests;
mod gives_way_tests;
mod last_commit_tests;

const TOPIC: Uuid = Uuid::from_u128(0x70);
const RIVAL: Uuid = Uuid::from_u128(0xBAD);

/// Who holds the range, and at which epoch.
type Lease = Option<(Uuid, u64)>;

struct Leases {
    now: Lease,
    /// What `now` becomes, and after how many reads of it.
    then: Option<(usize, Lease)>,
    highest: u64,
    renewals: usize,
    /// While this is so, its answers about the lease are errors.
    fails: Arc<std::sync::atomic::AtomicBool>,
    /// It answers nothing more from the first release on, as metadata without
    /// a majority does.
    silent_at_release: bool,
    silent_since: Option<std::time::Instant>,
}

/// Metadata that knows one range, and leases it to whoever asks.
struct Metadata(Mutex<Leases>);

impl Metadata {
    /// The range led by another node, until the test says otherwise.
    fn led_by_a_rival() -> Arc<Self> {
        Arc::new(Self(Mutex::new(Leases {
            now: Some((RIVAL, EPOCH - 1)),
            then: None,
            highest: EPOCH - 1,
            renewals: 0,
            fails: Arc::default(),
            silent_at_release: false,
            silent_since: None,
        })))
    }
    async fn served(self: &Arc<Self>) -> (std::net::SocketAddr, Aborting) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let server = vtop_meta::AdminServer::plaintext(
            Arc::clone(self) as Arc<dyn vtop_meta::AdminHandler>,
            vtop_meta::transport::AdminAuthorizer::permissive(),
        )
        .unwrap();
        let serving = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        (endpoint, Aborting(serving))
    }
    fn lease(&self) -> Lease {
        self.0.lock().unwrap().now
    }
    /// The highest epoch it ever granted.
    fn highest(&self) -> u64 {
        self.0.lock().unwrap().highest
    }
    fn renewals(&self) -> usize {
        self.0.lock().unwrap().renewals
    }
    async fn answers(&self) {
        if self.0.lock().unwrap().silent_since.is_some() {
            std::future::pending::<()>().await;
        }
    }
    fn error(&self) -> TransportResult<()> {
        let fails = &self.0.lock().unwrap().fails;
        if fails.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(unused());
        }
        Ok(())
    }
    fn is_free(&self) {
        self.0.lock().unwrap().now = None;
    }
    /// Another node takes the range, and after `reads` reads of that this one
    /// has it again: metadata commits an acquisition whenever it arrives.
    fn is_lost_and_won_again(&self, reads: usize) {
        let mut leases = self.0.lock().unwrap();
        leases.now = Some((RIVAL, EPOCH + 1));
        leases.then = Some((reads, Some((SELF, EPOCH + 2))));
        leases.highest = EPOCH + 2;
    }
}

fn unused() -> TransportError {
    TransportError::Protocol("not served by this fake".into())
}

#[async_trait::async_trait]
impl vtop_meta::AdminHandler for Metadata {
    async fn status(&self) -> TransportResult<vtop_meta::AdminStatusResponse> {
        Ok(vtop_meta::AdminStatusResponse {
            server_state: "Leader".to_owned(),
            ..vtop_meta::transport::stub_status(vtop_meta::MetaNodeId(1))
        })
    }
    async fn propose(&self, command: MetadataCommand) -> TransportResult<AdminProposeResponse> {
        self.error()?;
        if matches!(command, MetadataCommand::ReleaseRangeLeaseAsHolder { .. }) {
            {
                let mut leases = self.0.lock().unwrap();
                if leases.silent_at_release && leases.silent_since.is_none() {
                    leases.silent_since = Some(std::time::Instant::now());
                }
            }
            // Longer than a node that does not wait for it needs to end.
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        self.answers().await;
        let mut leases = self.0.lock().unwrap();
        let response = match command {
            // Its holder may take it too, at a new epoch, as in real metadata.
            MetadataCommand::AcquireRangeLease {
                holder_node_uuid, ..
            } if leases
                .now
                .is_none_or(|(holder, _)| holder == holder_node_uuid) =>
            {
                leases.highest += 1;
                leases.now = Some((holder_node_uuid, leases.highest));
                MetadataResponse::LeaseGranted {
                    fencing_epoch: leases.highest,
                }
            }
            MetadataCommand::RenewRangeLease {
                holder_node_uuid,
                expected_fencing_epoch,
                ..
            } if leases.now == Some((holder_node_uuid, expected_fencing_epoch)) => {
                leases.renewals += 1;
                MetadataResponse::LeaseGranted {
                    fencing_epoch: expected_fencing_epoch,
                }
            }
            MetadataCommand::ReleaseRangeLeaseAsHolder {
                holder_node_uuid,
                expected_fencing_epoch,
                ..
            } if leases.now == Some((holder_node_uuid, expected_fencing_epoch)) => {
                leases.now = None;
                MetadataResponse::Ack { generation: 1 }
            }
            MetadataCommand::ReportPromotionOutcome { fencing_epoch, .. } => {
                MetadataResponse::TransitionRecorded { fencing_epoch }
            }
            _ => return Err(unused()),
        };
        Ok(AdminProposeResponse {
            log_id: WireLogId { term: 1, index: 1 },
            response,
        })
    }
    async fn init(&self, _: Vec<u64>) -> TransportResult<AdminMembershipResponse> {
        Err(unused())
    }
    async fn add_learner(&self, _: u64) -> TransportResult<AdminMembershipResponse> {
        Err(unused())
    }
    async fn change_membership(
        &self,
        _: Vec<u64>,
        _: bool,
    ) -> TransportResult<AdminMembershipResponse> {
        Err(unused())
    }
    async fn read_range_lease(
        &self,
        _: AdminReadRangeLeaseRequest,
    ) -> TransportResult<AdminReadRangeLeaseResponse> {
        self.error()?;
        self.answers().await;
        let mut leases = self.0.lock().unwrap();
        let (lease, fencing_epoch) = (leases.now, leases.highest);
        if let Some((reads, next)) = leases.then.take() {
            if reads > 1 {
                leases.then = Some((reads - 1, next));
            } else {
                leases.now = next;
            }
        }
        Ok(AdminReadRangeLeaseResponse {
            found: true,
            range_generation: 0,
            fencing_epoch,
            lease: lease.map(|(holder_node_uuid, fencing_epoch)| AdminLeaseView {
                holder_node_uuid,
                fencing_epoch,
                expires_at_ms: Some(i64::MAX),
            }),
            read_at_applied_index: 1,
        })
    }
    async fn read_segment_placement(
        &self,
        _: AdminReadSegmentPlacementRequest,
    ) -> TransportResult<AdminReadSegmentPlacementResponse> {
        Err(unused())
    }
    async fn read_range_transitions(
        &self,
        _: AdminReadRangeTransitionsRequest,
    ) -> TransportResult<AdminReadRangeTransitionsResponse> {
        Ok(AdminReadRangeTransitionsResponse {
            found: true,
            transitions: Vec::new(),
            read_at_applied_index: 1,
        })
    }
    async fn read_range_replica_positions(
        &self,
        _: AdminReadRangeReplicaPositionsRequest,
    ) -> TransportResult<AdminReadRangeReplicaPositionsResponse> {
        Ok(AdminReadRangeReplicaPositionsResponse {
            range_found: true,
            feature_level: 1,
            positions: None,
            read_at_applied_index: 1,
        })
    }
    async fn read_range_replica_set(
        &self,
        _: AdminReadRangeReplicaSetRequest,
    ) -> TransportResult<AdminReadRangeReplicaSetResponse> {
        Ok(AdminReadRangeReplicaSetResponse {
            range_found: true,
            replica_set: None,
            read_at_applied_index: 1,
        })
    }
}

fn lease_block(endpoint: std::net::SocketAddr) -> String {
    format!(
        "lease:\n\
         \x20 admin_endpoint: \"{endpoint}\"\n\
         \x20 server_name: localhost\n\
         \x20 topic_uuid: {TOPIC}\n\
         \x20 transport: plaintext\n\
         \x20 renew_interval_ms: 1000\n\
         \x20 poll_interval_ms: 500\n"
    )
}

/// A node's certificate and key: the Common Name is its uuid, as the replica
/// plane reads identities.
fn certificate(node: Uuid) -> (String, String) {
    let key = rcgen::KeyPair::generate().unwrap();
    let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    params.distinguished_name = rcgen::DistinguishedName::new();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, node.to_string());
    let certificate = params.self_signed(&key).unwrap();
    (certificate.pem(), key.serialize_pem())
}

/// The files of the node at `own`, which trusts all `certificates`.
fn tls_files(dir: &Path, certificates: &[(String, String)], own: usize) -> crate::config::TlsPaths {
    let paths = crate::config::TlsPaths {
        ca: dir.join("ca.pem"),
        cert: dir.join("node.pem"),
        key: dir.join("node-key.pem"),
    };
    let trusted: String = certificates.iter().map(|(pem, _)| pem.as_str()).collect();
    std::fs::write(&paths.ca, trusted).unwrap();
    std::fs::write(&paths.cert, &certificates[own].0).unwrap();
    std::fs::write(&paths.key, &certificates[own].1).unwrap();
    // A node refuses a key that others can read.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&paths.key, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    paths
}

/// A node that runs, a candidate unless a test says otherwise, a peer that answers it, and their metadata.
struct Running {
    dir: tempfile::TempDir,
    _others: [tempfile::TempDir; 2],
    metadata: Arc<Metadata>,
    observability: Arc<NodeObservability>,
    has_ended: Box<dyn Fn() -> bool + Send + Sync>,
    /// What the node ended with, and the lease at that moment.
    ended: tokio::sync::oneshot::Receiver<(Result<(), String>, Lease)>,
    shutdown: tokio::sync::watch::Sender<bool>,
    _peer: tokio::sync::oneshot::Sender<()>,
    peer_log: Arc<InProcessFollower>,
    _serving: Aborting,
}

/// Where a node runs.
enum On {
    /// A thread of its own, as the main thread of a `vtop-node` process is. For
    /// a start whose files hang: a node reads them where it runs, and a worker
    /// may be the one that waits for all timers and sockets.
    AThread,
    /// A worker, which the node's other tasks need too.
    AWorker,
}

impl Running {
    /// Started, and following the rival.
    async fn start() -> Self {
        let running = Self::launch(tempfile::tempdir().unwrap(), On::AWorker).await;
        running.exports("vtop_broker_local_committed_offset").await;
        running
    }

    /// Started in `dir`, while the rival leads.
    async fn launch(dir: tempfile::TempDir, on: On) -> Self {
        Self::launch_with(dir, on, |_| {}).await
    }

    async fn launch_with(
        dir: tempfile::TempDir,
        on: On,
        change: impl FnOnce(&mut DataNodeConfig),
    ) -> Self {
        let [peer_dir, tls_dir] = [(); 2].map(|()| tempfile::tempdir().unwrap());
        // A candidate fences its peers, and only TLS says who asks for that.
        let certificates = [SELF, LIVE_PEER].map(certificate);
        // This node and its peer follow the rival. If one of them knew EPOCH
        // already, this node would not lead under it.
        let follower = follower_of_the_live_peer(peer_dir.path(), EPOCH - 1);
        follower.set_fencing_epoch_journal(
            vtop_broker::fencing_epochs::FencingEpochJournal::open(
                peer_dir.path().join("fencing-epochs"),
            )
            .unwrap(),
        );
        let peer_log = Arc::clone(&follower);
        let peer_tls = tls_files(peer_dir.path(), &certificates, 1);
        let peer_server = ReplicaPeerServer::new(
            tls::replica_material(&peer_tls).unwrap(),
            LIVE_PEER,
            follower as Arc<dyn ReplicaPeerHandler>,
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = listener.local_addr().unwrap();
        let (stop_peer, stopped) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let _ = peer_server.serve(listener, stopped).await;
        });

        let metadata = Metadata::led_by_a_rival();
        let (endpoint, serving) = metadata.served().await;
        let mut config = stream_wait_tests::candidate_config_with(
            dir.path(),
            &format!(
                "replica_listen: \"127.0.0.1:0\"\n\
                 native_listen: \"127.0.0.1:0\"\n\
                 principal_id: {TOPIC}\n\
                 peers:\n\
                 - {{ node_uuid: {SELF}, addr: \"127.0.0.1:1\", server_name: localhost }}\n\
                 - {{ node_uuid: {LIVE_PEER}, addr: \"{peer}\", server_name: localhost }}\n\
                 {}",
                lease_block(endpoint)
            ),
        );
        config.fencing_epoch = EPOCH - 1;
        config.replica_transport = PlaneTransport::Tls;
        config.replica_tls = Some(tls_files(tls_dir.path(), &certificates, 0));
        change(&mut config);
        let observability =
            Arc::new(NodeObservability::new("data-candidate", &SELF.to_string()).unwrap());
        let (shutdown, watched) = tokio::sync::watch::channel(false);
        let (tell, ended) = tokio::sync::oneshot::channel();
        let node = {
            let (metadata, observability) = (Arc::clone(&metadata), Arc::clone(&observability));
            async move {
                let result = serve(config, &observability, None, watched).await;
                let _ = tell.send((result, metadata.lease()));
            }
        };
        let has_ended: Box<dyn Fn() -> bool + Send + Sync> = match on {
            On::AThread => {
                let runtime = tokio::runtime::Handle::current();
                let node = std::thread::spawn(move || runtime.block_on(node));
                Box::new(move || node.is_finished())
            }
            On::AWorker => {
                let node = tokio::spawn(node);
                Box::new(move || node.is_finished())
            }
        };
        Self {
            dir,
            _others: [peer_dir, tls_dir],
            metadata,
            observability,
            has_ended,
            ended,
            shutdown,
            _peer: stop_peer,
            peer_log,
            _serving: serving,
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// Wait until the role that is installed exports `series`.
    async fn exports(&self, series: &str) {
        self.wait_for(series, || {
            use prometheus::Encoder as _;
            let mut text = Vec::new();
            prometheus::TextEncoder::new()
                .encode(&self.observability.registry.gather(), &mut text)
                .unwrap();
            let text = String::from_utf8(text).unwrap();
            text.lines()
                .any(|line| line.starts_with(&format!("{series}{{")))
        })
        .await;
    }

    async fn wait_for(&self, what: &str, is_so: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while !is_so() {
            assert!(!(self.has_ended)(), "the node ended before: {what}");
            assert!(std::time::Instant::now() < deadline, "never: {what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The node ends with an error about `file`, and nobody holds the range.
    async fn ends_with_the_range_handed_back(self, file: &str) {
        let (error, lease) = self.ends(Duration::from_secs(30)).await;
        assert_eq!(lease, None, "the node ended and still holds the range");
        assert!(error.contains("opened again to follow"), "{error}");
        assert!(error.contains(file), "{error}");
    }

    /// The error it ends with, and the lease at that moment.
    async fn ends(self, within: Duration) -> (String, Lease) {
        let (ended, lease) = self.result(within).await;
        (ended.expect_err("the node ends with an error"), lease)
    }

    async fn result(self, within: Duration) -> (Result<(), String>, Lease) {
        tokio::time::timeout(within, self.ended)
            .await
            .expect("the node ends")
            .unwrap()
    }
}

#[cfg(unix)]
fn make_pipe(path: &Path) {
    let made = std::process::Command::new("mkfifo").arg(path).status();
    assert!(made.unwrap().success());
}

/// The writing end of `pipe`, once the node reads it. The node waits in that
/// read until this is dropped.
#[cfg(unix)]
async fn opened_by_a_reader(pipe: &Path) -> std::fs::File {
    let to_write = pipe.to_owned();
    let mut writer =
        tokio::task::spawn_blocking(move || std::fs::OpenOptions::new().write(true).open(to_write));
    match tokio::time::timeout(Duration::from_secs(20), &mut writer).await {
        Ok(opened) => opened.unwrap().unwrap(),
        Err(_) => {
            // Frees that thread. The runtime would wait for it for ever.
            let _reader = std::fs::File::open(pipe).unwrap();
            let _ = writer.await;
            panic!("the node never read {}", pipe.display());
        }
    }
}

/// The leader does not build, and nor does the follower after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_candidate_whose_build_failed_hands_the_range_back_before_it_stops() {
    let running = Running::start().await;
    // A read of a directory fails, as one of a bad sector does.
    std::fs::create_dir(running.path("fencing-epochs.broken")).unwrap();
    running.metadata.is_free();
    running
        .ends_with_the_range_handed_back("fencing-epochs.broken")
        .await;
}

/// A leader that loses the range cannot follow, while metadata has given it the
/// range once more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_demoted_leader_hands_the_range_back_before_it_stops() {
    let running = Running::start().await;
    running.metadata.is_free();
    running.exports("vtop_broker_follower_connected").await;
    std::fs::create_dir(running.path("fencing-epochs.broken")).unwrap();
    running.metadata.is_lost_and_won_again(1);
    running
        .ends_with_the_range_handed_back("fencing-epochs.broken")
        .await;
}

/// The same for one that loses the range while its leader is being built.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_candidate_that_lost_the_range_in_the_build_hands_it_back_before_it_stops() {
    let running = Running::start().await;
    // The build reads this file, and waits in that read until it is written.
    let pipe = running.path("fencing-epochs.broken");
    make_pipe(&pipe);
    running.metadata.is_free();
    let writer = opened_by_a_reader(&pipe).await;

    // By the second read the round of the first is over, and the loss told.
    running.metadata.is_lost_and_won_again(2);
    running
        .wait_for("the range is won again", || {
            running.metadata.lease() == Some((SELF, EPOCH + 2))
        })
        .await;
    // The build has this journal open; the follower cannot open it any more.
    std::fs::remove_file(running.path("epochs")).unwrap();
    std::fs::create_dir(running.path("epochs")).unwrap();
    std::fs::remove_file(&pipe).unwrap();
    drop(writer);
    running.ends_with_the_range_handed_back("epochs").await;
}

/// A read of `pipe` that hangs until this is dropped, or for at most a minute.
/// The limit is for a node that hangs with it: the test must get to say so. The
/// pipe goes with it, or the next read of that file would hang for ever.
#[cfg(unix)]
struct HangingRead {
    let_go: std::sync::mpsc::Sender<()>,
    in_time: std::thread::JoinHandle<bool>,
}

#[cfg(unix)]
impl HangingRead {
    async fn of(pipe: PathBuf) -> Self {
        let writer = opened_by_a_reader(&pipe).await;
        let (let_go, told) = std::sync::mpsc::channel::<()>();
        let in_time = std::thread::spawn(move || {
            let told = told.recv_timeout(Duration::from_secs(60));
            let _ = std::fs::remove_file(pipe);
            drop(writer);
            told != Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        });
        Self { let_go, in_time }
    }

    /// All that was seen until now was seen while the read hung.
    fn ends(self) {
        drop(self.let_go);
        let in_time = self.in_time.join().unwrap();
        assert!(in_time, "the node did nothing until the read returned");
    }
}

/// What the node answers at `path` of its health and metrics port.
async fn answer(port: std::net::SocketAddr, path: &str) -> String {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let ask = async {
        let mut stream = tokio::net::TcpStream::connect(port).await.unwrap();
        let request = format!("GET {path} HTTP/1.1\r\nHost: node\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = Vec::new();
        stream.read_to_end(&mut answer).await.unwrap();
        String::from_utf8_lossy(&answer).into_owned()
    };
    tokio::time::timeout(Duration::from_secs(20), ask)
        .await
        .expect("the port answers")
}

/// The read of `file` hangs in the take-over, on a node with one worker thread.
/// It keeps the lease, says that it does not serve, and stops when it is told
/// to.
#[cfg(unix)]
async fn a_take_over_hangs_at(file: &str) {
    let running = Running::start().await;
    let port = crate::config::ObservabilityConfig {
        listen: Some("127.0.0.1:0".to_owned()),
        tls: None,
    };
    let port = running.observability.serve(&port).await.unwrap().unwrap();
    let pipe = running.path(file);
    make_pipe(&pipe);
    running.metadata.is_free();
    let read = HangingRead::of(pipe).await;

    let renewals = running.metadata.renewals();
    running
        .wait_for("two more renewals", || {
            running.metadata.renewals() >= renewals + 2
        })
        .await;
    assert_eq!(running.metadata.lease(), Some((SELF, EPOCH)));
    assert!(answer(port, "/healthz").await.contains(" 200 "));
    assert!(answer(port, "/metrics").await.contains(" 200 "));
    let ready = answer(port, "/readyz").await;
    assert!(ready.contains("role transition in progress"), "{ready}");

    running.shutdown.send(true).unwrap();
    let (ended, lease) = running.result(Duration::from_secs(20)).await;
    assert_eq!(ended, Ok(()));
    assert_eq!(lease, None, "the node ended and still holds the range");
    read.ends();
}

/// This file is read when the range is opened, before the streams start.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_candidate_whose_disk_hangs_as_it_opens_the_range_to_lead_goes_on_and_stops() {
    a_take_over_hangs_at("committed-floor").await;
}

/// And this one when the leader is built, after them.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_candidate_whose_disk_hangs_as_it_builds_the_leader_goes_on_and_stops() {
    a_take_over_hangs_at("fencing-epochs.broken").await;
}

/// The same on the way back, while metadata has given it the range once more.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_demoted_leader_whose_disk_hangs_goes_on_and_stops() {
    let running = Running::start().await;
    let port = crate::config::ObservabilityConfig {
        listen: Some("127.0.0.1:0".to_owned()),
        tls: None,
    };
    let port = running.observability.serve(&port).await.unwrap().unwrap();
    running.metadata.is_free();
    running.exports("vtop_broker_follower_connected").await;
    let pipe = running.path("fencing-epochs.broken");
    make_pipe(&pipe);
    running.metadata.is_lost_and_won_again(1);
    let read = HangingRead::of(pipe).await;

    assert!(answer(port, "/healthz").await.contains(" 200 "));
    let ready = answer(port, "/readyz").await;
    assert!(ready.contains("role transition in progress"), "{ready}");

    running.shutdown.send(true).unwrap();
    let (ended, lease) = running.result(Duration::from_secs(30)).await;
    assert_eq!(ended, Ok(()));
    assert_eq!(lease, None, "the node ended and still holds the range");
    read.ends();
}

/// Metadata that lost its majority does not answer the release: the agent gives
/// up, and the node ends with the same error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_candidate_ends_although_metadata_never_answers_the_release() {
    let running = Running::start().await;
    std::fs::create_dir(running.path("fencing-epochs.broken")).unwrap();
    running.metadata.0.lock().unwrap().silent_at_release = true;
    let metadata = Arc::clone(&running.metadata);
    running.metadata.is_free();
    let (error, lease) = running.ends(Duration::from_secs(30)).await;
    let asked = metadata.0.lock().unwrap().silent_since;
    // One second for each of the agent's two calls. The node itself waits 5 s.
    let waited = asked.expect("it asked for the release").elapsed();
    assert!(waited < Duration::from_secs(4), "{waited:?}");
    assert_eq!(lease, Some((SELF, EPOCH)), "no release was committed");
    assert!(error.contains("opened again to follow"), "{error}");
    assert!(error.contains("fencing-epochs.broken"), "{error}");
}

/// The next start of such a node: one that cannot open its files never asks for
/// the lease, however long the disk takes to say so.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_candidate_that_cannot_open_its_files_never_asks_for_the_range() {
    let dir = tempfile::tempdir().unwrap();
    let first = Uuid::from_u128(0xE0);
    drop(open_range(dir.path(), first, &range(), roll(), creation(SELF)).unwrap());
    let pipe = dir.path().join("fencing-epochs.broken");
    make_pipe(&pipe);
    let running = Running::launch(dir, On::AThread).await;
    running.metadata.is_free();
    // The start waits in the read of the first file, and then fails at the next.
    let writer = opened_by_a_reader(&pipe).await;
    std::fs::create_dir(running.path("fencing-epochs")).unwrap();
    // Four polls of the range, which is free.
    tokio::time::sleep(Duration::from_secs(2)).await;
    drop(writer);
    let metadata = Arc::clone(&running.metadata);
    let (error, lease) = running.ends(Duration::from_secs(30)).await;
    assert!(error.contains("fencing-epochs"), "{error}");
    assert_eq!(
        (lease, metadata.highest()),
        (None, EPOCH - 1),
        "it was granted"
    );
}

/// The supervisor of a candidate whose native server is `native`.
fn planes(
    shutdown: &tokio::sync::watch::Sender<bool>,
    native: tokio::task::JoinHandle<vtop_broker::BrokerResult<()>>,
) -> Planes {
    Planes {
        shutdown: shutdown.subscribe(),
        shutdown_closed: false,
        native,
        native_done: false,
        kafka: tokio::spawn(std::future::pending()),
        kafka_done: false,
        replica: tokio::spawn(std::future::pending()),
        agent: tokio::spawn(std::future::pending()),
        since: None,
    }
}

/// A stop, or a port that is gone, ends the wait for work that hangs.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn work_that_hangs_does_not_keep_a_candidate_that_has_to_stop() {
    for grace in [Duration::ZERO, Duration::from_millis(100)] {
        for told in [true, false] {
            let (shutdown, _watched) = tokio::sync::watch::channel(false);
            let (port_ends, port) = tokio::sync::oneshot::channel::<()>();
            let mut planes = planes(
                &shutdown,
                tokio::spawn(async move {
                    let _ = port.await;
                    Ok(())
                }),
            );
            // Dropped when this returns, which ends the work.
            let (_hangs, until) = std::sync::mpsc::channel::<()>();
            let (begins, begun) = tokio::sync::oneshot::channel();
            let work = off_the_runtime("the work", move || {
                begins.send(()).unwrap();
                let _ = until.recv();
            });
            let ends = async {
                begun.await.unwrap();
                if told {
                    shutdown.send(true).unwrap();
                } else {
                    port_ends.send(()).unwrap();
                }
                std::future::pending::<()>().await;
            };
            let waited = tokio::select! {
                waited = planes.unless_ended(grace, work) => waited,
                () = ends => unreachable!(),
                () = tokio::time::sleep(Duration::from_secs(20)) => panic!("it waits for the work"),
            };
            let Err(Ended { why, done }) = waited else {
                panic!("the work has not ended");
            };
            let expected = (!told).then(|| "candidate native server exited early".to_owned());
            assert_eq!(why, expected);
            assert!(done.is_none());
        }
    }
}

/// Work that ends within the time it still gets counts. With none, no further
/// step of it begins.
#[tokio::test(start_paused = true)]
async fn only_work_that_still_gets_time_goes_on_after_a_stop() {
    let (shutdown, _watched) = tokio::sync::watch::channel(true);
    let mut planes = planes(&shutdown, tokio::spawn(std::future::pending()));
    let told = tokio::time::Instant::now();
    let mut goes_on = false;
    let step = async { goes_on = true };
    let Err(ended) = planes.unless_ended(Duration::ZERO, step).await else {
        panic!("the node was told to stop");
    };
    assert_eq!((ended.why, ended.done), (None, None));
    assert!(!goes_on, "a step began after the stop");

    for (takes, done) in [(5, Some("done")), (15, None)] {
        let work = async {
            tokio::time::sleep(Duration::from_secs(takes)).await;
            "done"
        };
        let Err(ended) = planes.unless_ended(Duration::from_secs(10), work).await else {
            panic!("the node was told to stop");
        };
        assert_eq!((ended.why, ended.done), (None, done), "{takes} s");
    }
    assert_eq!(
        planes.since,
        Some(told),
        "the stop began with the first word"
    );
}

/// An agent that does not end, whatever holds it, does not keep the node up.
#[tokio::test(start_paused = true)]
async fn a_node_does_not_wait_for_ever_for_the_lease_to_be_handed_back() {
    const LIMIT: Duration = Duration::from_secs(15);
    let (release, released) = tokio::sync::watch::channel(false);
    let agent = tokio::spawn(std::future::pending());
    let began = tokio::time::Instant::now();
    let waited = hand_the_lease_back(&release, agent, || unreachable!(), LIMIT);
    let waited = tokio::time::timeout(LIMIT * 4, waited).await;
    assert!(waited.is_ok(), "it waits for as long as the agent runs");
    assert!(*released.borrow(), "the agent was never told");
    assert!(began.elapsed() >= LIMIT, "{:?}", began.elapsed());
}
