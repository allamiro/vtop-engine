//! A node stops while an append hangs in its fsync (#727). The append holds the
//! locks that the last commit and the demotion need. A leader hands its lease
//! back all the same, and does not acknowledge the append when the disk answers.
//! A follower ends too, although the session of the append cannot.

use super::*;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::mpsc::{channel, Receiver, Sender};
use vtop_broker::lease_term::{LeaseClock, LeaseExpiry, LeaseStanding, LeaseTerm, Moment};
use vtop_log::env::{DirEntryInfo, OpenMode, RealStorage, Storage, StorageFile};
use vtop_protocol::{
    Durability as WireDurability, ErrorCode, ErrorResponse, Message, ProduceRecord, ProduceRequest,
    ProtocolLimits, ReplicaAppendRequest, Role, WireFrame,
};

/// What the next fsync of a disk tells, and what it waits for.
type Hang = Arc<Mutex<Option<(Sender<()>, Receiver<()>)>>>;

/// A disk whose next fsync hangs once `hang` is set.
struct HangingDisk {
    hang: Hang,
}

struct HangingFile {
    file: Box<dyn StorageFile>,
    hang: Hang,
}

impl Read for HangingFile {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        self.file.read(buffer)
    }
}

impl Write for HangingFile {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.file.write(buffer)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

impl Seek for HangingFile {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        self.file.seek(position)
    }
}

impl StorageFile for HangingFile {
    fn sync_data(&mut self) -> std::io::Result<()> {
        let hang = self.hang.lock().unwrap().take();
        if let Some((hangs, until)) = hang {
            hangs.send(()).unwrap();
            // Not for ever: a test whose node waits with it must get to say so.
            let _ = until.recv_timeout(Duration::from_secs(30));
        }
        self.file.sync_data()
    }
    fn set_len(&mut self, len: u64) -> std::io::Result<()> {
        self.file.set_len(len)
    }
    fn len(&self) -> std::io::Result<u64> {
        self.file.len()
    }
}

impl Storage for HangingDisk {
    fn open(&self, path: &Path, mode: OpenMode) -> std::io::Result<Box<dyn StorageFile>> {
        Ok(Box::new(HangingFile {
            file: RealStorage.open(path, mode)?,
            hang: Arc::clone(&self.hang),
        }))
    }
    fn read(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        RealStorage.read(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        RealStorage.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> std::io::Result<()> {
        RealStorage.remove_file(path)
    }
    fn exists(&self, path: &Path) -> std::io::Result<bool> {
        RealStorage.exists(path)
    }
    fn read_dir(&self, path: &Path) -> std::io::Result<Vec<DirEntryInfo>> {
        RealStorage.read_dir(path)
    }
    fn sync_dir(&self, path: &Path) -> std::io::Result<()> {
        RealStorage.sync_dir(path)
    }
}

/// A range on a disk that hangs once the [`Hang`] is set.
fn range_that_hangs(dir: &Path) -> (SegmentSet, Hang) {
    let hang = Hang::default();
    let env = Env {
        storage: Arc::new(HangingDisk {
            hang: Arc::clone(&hang),
        }),
        ..Env::real()
    };
    let first = FirstSegment::new(Uuid::from_u128(0xE0), &range(), roll(), creation(SELF));
    let data = dir.join("data");
    std::fs::create_dir(&data).unwrap();
    let (set, _) = open_segments(&env, &data, first, &range()).unwrap();
    (set, hang)
}

/// The next fsync hangs until the sender says otherwise. The receiver hears
/// when it does.
fn the_next_fsync_hangs(hang: &Hang) -> (Receiver<()>, Sender<()>) {
    let (hangs, is_hanging) = channel();
    let (goes_on, until) = channel();
    *hang.lock().unwrap() = Some((hangs, until));
    (is_hanging, goes_on)
}

async fn hears(is_hanging: Receiver<()>) {
    let heard = move || is_hanging.recv_timeout(Duration::from_secs(20));
    let heard = tokio::task::spawn_blocking(heard).await.unwrap();
    heard.expect("no fsync began");
}

/// A produce request that asks for no replica: it is answered right after the
/// fsync.
fn produce() -> WireFrame {
    WireFrame {
        request_id: 1,
        stream_id: 1,
        message: Message::ProduceRequest(ProduceRequest {
            range: range(),
            fencing_epoch: EPOCH,
            producer_id: Uuid::from_u128(0xB0),
            producer_epoch: 1,
            first_sequence: 0,
            durability: WireDurability::LocalFsync,
            records: vec![ProduceRecord {
                timestamp_millis: 1_000,
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            }],
        }),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leader_whose_fsync_hangs_hands_the_range_back_and_acknowledges_nothing_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let metadata = Metadata::led_by_a_rival();
    metadata.is_free();
    let (endpoint, _serving) = metadata.served().await;
    let config = stream_wait_tests::candidate_config_with(dir.path(), &lease_block(endpoint));
    let lease = config.lease.as_ref().unwrap();

    let (set, hang) = range_that_hangs(dir.path());
    let broker = Arc::new(
        LocalBroker::with_meta_fencing_epoch(
            set,
            ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
            range(),
            EPOCH,
            MetaFencingEpoch::new_inactive(EPOCH),
        )
        .unwrap(),
    );
    let publisher = Arc::new(crate::lease_agent::BrokerLeasePublisher::new(Arc::clone(
        &broker,
    )));
    let agent = lease_agent(&config, lease, publisher, None).unwrap();
    let (release, released) = tokio::sync::watch::channel(false);
    let agent = tokio::spawn(agent.run(released));
    let soon = std::time::Instant::now() + Duration::from_secs(20);
    while broker.meta_fencing_epoch().try_snapshot() != Some((EPOCH, true)) {
        assert!(std::time::Instant::now() < soon, "it never leads");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let (is_hanging, goes_on) = the_next_fsync_hangs(&hang);
    let append = tokio::task::spawn_blocking({
        let broker = Arc::clone(&broker);
        move || broker.handle(Role::Producer, produce())
    });
    hears(is_hanging).await;

    let limit = Duration::from_millis(500);
    let agent_limit = Duration::from_secs(25);
    let hand_back = hand_the_lease_back(&release, agent, || unreachable!(), agent_limit);
    let mut ends = std::pin::pin!(let_go_of_the_range(&broker, limit, async {}, hand_back));
    let is_back = async {
        while metadata.lease().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        _ = &mut ends => panic!("the agent demotes last, and needs a lock of the append for it"),
        () = is_back => {}
        () = tokio::time::sleep(Duration::from_secs(20)) => panic!("the lease waits for the disk"),
    }
    assert!(!append.is_finished(), "the lease waited for the append");

    goes_on.send(()).unwrap();
    match append.await.unwrap().message {
        Message::Error(ErrorResponse { code, .. }) => assert_eq!(code, ErrorCode::Fenced),
        other => panic!("acknowledged after the lease went back: {other:?}"),
    }
    assert_eq!(ends.await, None, "the commit needs a lock of the append");
}

/// The deadline passes while the last commit waits for an append that hangs. If
/// the disk answers before the commit is given up, the append is late. If not,
/// the lease has gone back, and the append gets the answer of the stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deadline_that_passes_under_the_last_commit_leaves_the_append_refused() {
    for before_the_limit in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (set, hang) = range_that_hangs(dir.path());
        let now = Arc::new(Mutex::new(Moment::now()));
        let of_the_lease = Arc::clone(&now);
        let clock = LeaseClock::from_fn(move || *of_the_lease.lock().unwrap());
        let view = MetaFencingEpoch::new_inactive(0).on_clock(clock);
        let broker = Arc::new(
            LocalBroker::with_meta_fencing_epoch(
                set,
                ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
                range(),
                EPOCH,
                view.clone(),
            )
            .unwrap(),
        );
        let granted = LeaseExpiry::of_request(*now.lock().unwrap(), Duration::from_secs(15));
        view.observe_term(EPOCH, LeaseTerm::Until(granted));
        view.set(EPOCH);

        let (is_hanging, goes_on) = the_next_fsync_hangs(&hang);
        let append = tokio::task::spawn_blocking({
            let broker = Arc::clone(&broker);
            move || broker.handle(Role::Producer, produce())
        });
        hears(is_hanging).await;
        {
            let mut now = now.lock().unwrap();
            now.monotonic += Duration::from_secs(14);
            now.wall_ms += 14_000;
        }
        let mut goes_on = Some(goes_on);
        let limit = if before_the_limit {
            let goes_on = goes_on.take().unwrap();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                goes_on.send(()).unwrap();
            });
            Duration::from_secs(20)
        } else {
            Duration::from_millis(200)
        };
        let mut answer = None;
        let hand_back = async {
            if let Some(goes_on) = goes_on {
                goes_on.send(()).unwrap();
            }
            answer = Some(append.await.unwrap().message);
        };
        let committed = let_go_of_the_range(&broker, limit, async {}, hand_back).await;
        let refused = match answer {
            Some(Message::Error(refused)) => refused,
            other => panic!("acknowledged past the deadline: {other:?}"),
        };
        assert_eq!(refused.code, ErrorCode::Fenced, "{refused:?}");
        assert_eq!(refused.retryable, before_the_limit, "{refused:?}");
        let (why, counted, expected) = if before_the_limit {
            ("not renewed in time", 1, Some(Ok(1)))
        } else {
            ("hands its range back", 0, None)
        };
        assert!(refused.message.contains(why), "{refused:?}");
        assert_eq!(view.refused_past_the_deadline(), counted);
        assert_eq!(committed, expected);
    }
}

/// Metadata is gone for longer than the lease while an append hangs. The agent
/// steps down and waits for the lock of that append, another node takes the
/// range, and then the node is told to stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_while_the_agent_steps_down_at_the_deadline_ends_and_leaves_the_rival_alone() {
    let dir = tempfile::tempdir().unwrap();
    let metadata = Metadata::led_by_a_rival();
    metadata.is_free();
    let (endpoint, _serving) = metadata.served().await;
    let mut config = stream_wait_tests::candidate_config_with(dir.path(), &lease_block(endpoint));
    config.lease.as_mut().unwrap().lease_duration_ms = 5_000;
    let (set, hang) = range_that_hangs(dir.path());
    let broker = Arc::new(
        LocalBroker::with_meta_fencing_epoch(
            set,
            ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
            range(),
            EPOCH,
            MetaFencingEpoch::new_inactive(EPOCH),
        )
        .unwrap(),
    );
    let publisher = Arc::new(crate::lease_agent::BrokerLeasePublisher::new(Arc::clone(
        &broker,
    )));
    let lease = config.lease.as_ref().unwrap();
    let agent = lease_agent(&config, lease, publisher, None).unwrap();
    let (release, released) = tokio::sync::watch::channel(false);
    let agent = tokio::spawn(agent.run(released));
    let stands = |expected| {
        let view = broker.meta_fencing_epoch().clone();
        async move {
            let soon = std::time::Instant::now() + Duration::from_secs(20);
            while view.standing(EPOCH) != expected {
                assert!(std::time::Instant::now() < soon, "never {expected:?}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    };
    stands(LeaseStanding::InTime).await;
    while broker.meta_fencing_epoch().try_snapshot() != Some((EPOCH, true)) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let (is_hanging, goes_on) = the_next_fsync_hangs(&hang);
    let append = tokio::task::spawn_blocking({
        let broker = Arc::clone(&broker);
        move || broker.handle(Role::Producer, produce())
    });
    hears(is_hanging).await;
    let gone = Arc::clone(&metadata.0.lock().unwrap().fails);
    gone.store(true, std::sync::atomic::Ordering::SeqCst);
    stands(LeaseStanding::Over).await;
    // The agent has stepped down at the end of the round before.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let rival = Some((RIVAL, EPOCH + 1));
    {
        let mut leases = metadata.0.lock().unwrap();
        (leases.now, leases.highest) = (rival, EPOCH + 1);
    }
    gone.store(false, std::sync::atomic::Ordering::SeqCst);

    let (limit, agent_limit) = (Duration::from_millis(500), Duration::from_secs(2));
    let hand_back = hand_the_lease_back(&release, agent, || unreachable!(), agent_limit);
    let ends = let_go_of_the_range(&broker, limit, async {}, hand_back);
    let committed = tokio::time::timeout(Duration::from_secs(15), ends)
        .await
        .expect("the stop waits for the disk");
    assert_eq!(committed, None);
    assert!(!append.is_finished(), "nothing hung");
    goes_on.send(()).unwrap();
    match append.await.unwrap().message {
        Message::Error(ErrorResponse { code, .. }) => assert_eq!(code, ErrorCode::Fenced),
        other => panic!("acknowledged while another node leads: {other:?}"),
    }
    // The agent goes on now, and hands back what it holds: nothing.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(metadata.lease(), rival);
}

/// With a disk that answers, the commit is done before the lease goes back.
#[tokio::test]
async fn the_last_commit_comes_before_the_lease_goes_back() {
    let dir = tempfile::tempdir().unwrap();
    let (set, hang) = range_that_hangs(dir.path());
    let epochs = ProducerEpochJournal::open(dir.path().join("epochs")).unwrap();
    let broker = Arc::new(LocalBroker::new(set, epochs, range(), EPOCH).unwrap());
    let answer = broker.handle(Role::Producer, produce());
    assert!(
        matches!(answer.message, Message::ProduceResponse(_)),
        "{answer:?}"
    );
    // The commit begins with an fsync. This one does not wait.
    let (has_synced, goes_on) = the_next_fsync_hangs(&hang);
    goes_on.send(()).unwrap();
    let mut seen = None;
    let hand_back = async {
        let later = broker.handle(Role::Producer, produce()).message;
        seen = Some((has_synced.try_recv().is_ok(), later));
    };
    let committed = let_go_of_the_range(&broker, LAST_COMMIT_LIMIT, async {}, hand_back).await;
    assert_eq!(committed, Some(Ok(1)));
    let (has_committed, later) = seen.expect("the lease goes back");
    assert!(has_committed, "the lease went back before the commit");
    assert!(matches!(later, Message::Error(_)), "{later:?}");
}

/// The calls in flight and the commit after them have one limit together.
#[tokio::test(start_paused = true)]
async fn calls_that_hang_and_the_last_commit_share_one_limit() {
    let began = tokio::time::Instant::now();
    let commit =
        || -> vtop_broker::BrokerResult<u64> { unreachable!("the calls still hold the broker") };
    let committed = last_commit(LAST_COMMIT_LIMIT, std::future::pending(), commit);
    let committed = tokio::time::timeout(3 * LAST_COMMIT_LIMIT, committed).await;
    assert_eq!(
        committed,
        Ok(None),
        "it waits for the calls without a limit"
    );
    assert!(began.elapsed() < LAST_COMMIT_LIMIT + Duration::from_millis(100));
}

/// Whatever came before the drain, the whole stop fits into its limit, and that
/// into the 60 seconds of the chart.
#[tokio::test(start_paused = true)]
async fn a_stop_leaves_time_to_hand_the_lease_back() {
    let since = tokio::time::Instant::now();
    let seconds = Duration::from_secs;
    // What the agent may take, and what that leaves for the drain.
    for (agent, drain) in [(5, 45), (15, 35), (60, 35)] {
        assert_eq!(time_to_drain(since, seconds(agent)), seconds(drain));
    }
    tokio::time::advance(seconds(15)).await;
    let left = time_to_drain(since, seconds(15));
    assert_eq!(left, seconds(20), "a change of role has taken 15 s of it");
    let whole = since.elapsed() + left + LAST_COMMIT_LIMIT + seconds(15);
    assert_eq!(whole, STOP_LIMIT);
    assert!(STOP_LIMIT < seconds(60));
    tokio::time::advance(seconds(60)).await;
    assert_eq!(time_to_drain(since, seconds(15)), Duration::ZERO);
}

/// A native server and a gateway that never end get the time that is left, also
/// after a change of role, and with a long renew interval (60 s for the agent).
#[tokio::test(start_paused = true)]
async fn servers_that_never_end_leave_time_for_the_rest_of_the_stop() {
    let seconds = Duration::from_secs;
    let kafka_drain = Some(seconds(46));
    for (agent, before, whole) in [(15, 0, 35), (15, 15, 35), (60, 15, 35), (5, 0, 45)] {
        let (shutdown, _watched) = tokio::sync::watch::channel(true);
        let mut planes = planes(&shutdown, tokio::spawn(std::future::pending()));
        assert_eq!(planes.ended().await, None);
        let since = planes.since.unwrap();
        tokio::time::sleep(seconds(before)).await;
        planes.drain(kafka_drain, seconds(agent)).await;
        let took = since.elapsed().as_secs();
        assert_eq!(took, whole, "the drain, {agent} s for the agent");
    }
}

/// A step of a change of role that does not end gets 15 s of a stop, and not
/// the 60 s that the agent has with a renew interval of 20 s.
#[tokio::test(start_paused = true)]
async fn a_long_renew_interval_does_not_prolong_a_change_of_role() {
    let (shutdown, _watched) = tokio::sync::watch::channel(true);
    let mut planes = planes(&shutdown, tokio::spawn(std::future::pending()));
    let agent_drain = Duration::from_secs(60);
    let step = std::future::pending::<()>();
    let ended = planes.unless_ended(agent_drain, step).await;
    assert!(ended.is_err_and(|ended| ended.done.is_none()));
    let took = planes.since.unwrap().elapsed().as_secs();
    assert_eq!(took, 15, "the step held up the stop");
}

/// The session of an append that hangs cannot end, and the follower stops
/// without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_whose_fsync_hangs_ends_without_the_session() {
    let dir = tempfile::tempdir().unwrap();
    let (set, hang) = range_that_hangs(dir.path());
    let follower = Arc::new(
        InProcessFollower::new(
            SELF,
            set,
            ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
            range(),
            EPOCH,
            MetaFencingEpoch::new(EPOCH),
            ClusterCommittedOffset::new(0),
        )
        .unwrap(),
    );
    let handler = Arc::clone(&follower) as Arc<dyn ReplicaPeerHandler>;
    let server = ReplicaPeerServer::plaintext(SELF, handler);
    let connections = server.connection_limit();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut leader = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();

    let config = stream_wait_tests::candidate_config_with(dir.path(), "");
    let observability = NodeObservability::new("data", &SELF.to_string()).unwrap();
    let (tell, told) = tokio::sync::watch::channel(false);
    let (stop, stopping) = tokio::sync::watch::channel(false);
    let serves = serve_until_stopped(
        &config,
        &observability,
        told,
        &stop,
        (
            "replica server",
            server.serve(listener, oneshot_on_shutdown(stopping)),
            || connections.open() as u64,
        ),
        std::future::pending(),
    );
    let (is_hanging, goes_on) = the_next_fsync_hangs(&hang);
    let hangs_and_stops = async {
        let Message::ProduceRequest(produce) = produce().message else {
            unreachable!()
        };
        let append = WireFrame {
            request_id: 1,
            stream_id: 1,
            message: Message::ReplicaAppendRequest(ReplicaAppendRequest {
                range: produce.range,
                fencing_epoch: EPOCH,
                leader_node_id: LIVE_PEER,
                expected_base_offset: 0,
                producer_id: produce.producer_id,
                producer_epoch: 1,
                first_sequence: 0,
                records: produce.records,
            }),
        };
        vtop_protocol::write_frame(&mut leader, &append, ProtocolLimits::default())
            .await
            .unwrap();
        hears(is_hanging).await;
        tell.send(true).unwrap();
    };
    let ends = async { tokio::join!(serves, hangs_and_stops).0 };
    let ended = tokio::time::timeout(Duration::from_secs(25), ends)
        .await
        .expect("the follower waits for the disk");
    assert_eq!(ended.fatal, None);
    assert_eq!(connections.open(), 1, "the session ended, so nothing hung");
    let commit = move || follower.quiesce();
    let committed = last_commit(Duration::from_millis(200), async {}, commit).await;
    assert_eq!(committed, None);
    goes_on.send(()).unwrap();
}
