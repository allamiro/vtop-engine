//! What the replica plane does when its certificates end (#727).
//!
//! What is real: the leader a candidate builds, the follower's log and replica
//! plane, the TLS files and the time they are valid. What is not: metadata, so
//! the leader is not asked to renew a lease, which it could not do either.

use super::stream_wait_tests::{
    candidate_config_with, creation, peer, range, roll, EPOCH, LIVE_PEER, SELF,
};
use super::*;
use crate::config::TlsPaths;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use vtop_protocol::{Durability, Message, ProduceRecord, ProduceRequest, Role, WireFrame};

/// How long the first certificates are valid: time for a leader, a follower
/// and one write, on a loaded machine.
const VALID: u64 = 60;

fn now() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.unwrap().as_secs()
}

pub(super) struct Files {
    dir: tempfile::TempDir,
    ca: Issuer<'static, KeyPair>,
}

impl Files {
    pub(super) fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = params.self_signed(&key).unwrap().pem();
        std::fs::write(dir.path().join("ca.pem"), ca).unwrap();
        Self {
            dir,
            ca: Issuer::new(params, key),
        }
    }

    pub(super) fn of(&self, node: Uuid) -> TlsPaths {
        let file = |name: String| self.dir.path().join(name);
        TlsPaths {
            ca: file("ca.pem".to_owned()),
            cert: file(format!("{node}.pem")),
            key: file(format!("{node}-key.pem")),
        }
    }

    pub(super) fn issue(&self, node: Uuid, not_after: u64) {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params
            .distinguished_name
            .push(DnType::CommonName, node.to_string());
        params.not_after = rcgen::date_time_ymd(1970, 1, 1) + Duration::from_secs(not_after);
        let paths = self.of(node);
        let certificate = params.signed_by(&key, &self.ca).unwrap();
        std::fs::write(&paths.cert, certificate.pem()).unwrap();
        std::fs::write(&paths.key, key.serialize_pem()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let owner_only = std::fs::Permissions::from_mode(0o600);
            std::fs::set_permissions(&paths.key, owner_only).unwrap();
        }
    }
}

/// The follower's replica plane at `address`, with the files as they are now.
struct Serving {
    address: std::net::SocketAddr,
    stop: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl Serving {
    async fn start(files: &Files, log: &Arc<InProcessFollower>, address: &str) -> Self {
        let server = ReplicaPeerServer::new(
            tls::replica_material(&files.of(LIVE_PEER)).unwrap(),
            LIVE_PEER,
            Arc::clone(log) as Arc<dyn ReplicaPeerHandler>,
        )
        .unwrap();
        let listener = TcpListener::bind(address).await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let _ = server.serve(listener, stopped).await;
        });
        Self {
            address,
            stop,
            task,
        }
    }

    async fn restart(self, files: &Files, log: &Arc<InProcessFollower>) -> Self {
        let _ = self.stop.send(());
        let ended = tokio::time::timeout(Duration::from_secs(10), self.task).await;
        ended.expect("the listener stops").unwrap();
        Self::start(files, log, &self.address.to_string()).await
    }
}

/// Between the leader and its follower, to count the leader's connections. It
/// passes the bytes on and reads none of them.
struct Between {
    address: std::net::SocketAddr,
    /// Connections that reached the follower and have ended.
    ended: Arc<AtomicUsize>,
}

impl Between {
    async fn new(follower: std::net::SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let ended = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&ended);
        tokio::spawn(async move {
            while let Ok((mut leader, _)) = listener.accept().await {
                let count = Arc::clone(&count);
                tokio::spawn(async move {
                    // Nobody listens while the follower is being restarted.
                    if let Ok(mut to) = tokio::net::TcpStream::connect(follower).await {
                        let _ = tokio::io::copy_bidirectional(&mut leader, &mut to).await;
                        count.fetch_add(1, Ordering::SeqCst);
                    }
                });
            }
        });
        Self { address, ended }
    }

    /// Wait until `leader` has dialled the follower several times and each of
    /// these connections has ended without a stream. Several, because one from
    /// before may end in this time too.
    async fn refused(&self, leader: &BuiltLeader, why: &str) {
        let from = self.ended.load(Ordering::SeqCst);
        let waiting = async {
            while self.ended.load(Ordering::SeqCst) < from + 4 {
                assert_ne!(connected(leader), Some(true), "{why}");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let waited = tokio::time::timeout(Duration::from_secs(30), waiting).await;
        waited.unwrap_or_else(|_| panic!("the leader dials again: {why}"));
        assert_eq!(connected(leader), Some(false), "{why}");
    }
}

fn connected(leader: &BuiltLeader) -> Option<bool> {
    leader.replicas.follower_connected(LIVE_PEER)
}

/// A new leader drops its first stream once, to open the next with a fence.
async fn connects(leader: &BuiltLeader) {
    let waiting = async {
        while connected(leader) != Some(true) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(20), waiting).await;
    waited.expect("the leader has a stream to its follower");
}

/// Whether one record of `producer` is acknowledged at a quorum.
async fn acknowledged(broker: &Arc<LocalBroker>, producer: u128) -> bool {
    let broker = Arc::clone(broker);
    let request = ProduceRequest {
        range: range(),
        fencing_epoch: EPOCH,
        producer_id: Uuid::from_u128(producer),
        producer_epoch: 1,
        first_sequence: 0,
        durability: Durability::Quorum,
        records: vec![ProduceRecord {
            timestamp_millis: 1_000,
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        }],
    };
    let frame = WireFrame {
        request_id: 1,
        stream_id: 1,
        message: Message::ProduceRequest(request),
    };
    let answer = tokio::task::spawn_blocking(move || broker.handle(Role::Producer, frame));
    matches!(answer.await.unwrap().message, Message::ProduceResponse(_))
}

/// A stream that is open when its certificates end goes on, and one that
/// breaks comes back: it resumes the TLS session of the one before, and that
/// checks no certificate. So a range looks healthy until the follower is
/// restarted, which forgets the session. New files help a listener when it is
/// started again, and a candidate the next time it becomes leader, which reads
/// the files again without a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_outlives_its_certificates_until_a_restart_and_then_needs_new_ones() {
    let files = Files::new();
    let end = now() + VALID;
    files.issue(SELF, end);
    files.issue(LIVE_PEER, end);

    let log_dir = tempfile::tempdir().unwrap();
    let (set, _) = open_range(
        log_dir.path(),
        Uuid::from_u128(0xE1),
        &range(),
        roll(),
        creation(LIVE_PEER),
    )
    .unwrap();
    let log = InProcessFollower::new(
        LIVE_PEER,
        set,
        ProducerEpochJournal::open(log_dir.path().join("epochs")).unwrap(),
        range(),
        EPOCH,
        MetaFencingEpoch::new(EPOCH),
        ClusterCommittedOffset::new(0),
    );
    let log = Arc::new(log.unwrap());
    // Without a history of epochs a follower with records gets no stream.
    let history = log_dir.path().join("fencing-epochs");
    log.set_fencing_epoch_journal(
        vtop_broker::fencing_epochs::FencingEpochJournal::open(history).unwrap(),
    );
    let follower = Serving::start(&files, &log, "127.0.0.1:0").await;
    let between = Between::new(follower.address).await;

    let leader_dir = tempfile::tempdir().unwrap();
    let mut config = candidate_config_with(leader_dir.path(), "");
    config.replica_transport = PlaneTransport::Tls;
    config.replica_tls = Some(files.of(SELF));
    let peers = [peer(LIVE_PEER, between.address)];
    let range = range();
    let meta = MetaFencingEpoch::new(EPOCH);
    let lead = || build_leader_phase(&config, &range, &peers, roll(), &meta, EPOCH);

    let leader = lead().await.unwrap();
    connects(&leader).await;
    assert!(acknowledged(&leader.broker, 1).await);
    assert!(now() < end, "it took over {VALID} s to get here");
    while now() <= end {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(acknowledged(&leader.broker, 2).await);
    assert_eq!(connected(&leader), Some(true));

    assert!(leader.replicas.force_reconnect(LIVE_PEER));
    connects(&leader).await;
    assert!(acknowledged(&leader.broker, 3).await);

    let follower = follower.restart(&files, &log).await;
    // An idle leader finds out at its next write that the stream is gone.
    assert!(leader.replicas.force_reconnect(LIVE_PEER));
    between.refused(&leader, "both have ended").await;

    files.issue(SELF, end + 86_400);
    files.issue(LIVE_PEER, end + 86_400);
    between.refused(&leader, "nobody read the new files").await;

    let _follower = follower.restart(&files, &log).await;
    between.refused(&leader, "the leader's has ended").await;

    drop(leader);
    let leader = lead().await.unwrap();
    connects(&leader).await;
    assert!(acknowledged(&leader.broker, 4).await);
}
