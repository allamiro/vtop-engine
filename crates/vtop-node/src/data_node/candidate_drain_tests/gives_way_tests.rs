//! A candidate that leads and finds that it lacks acknowledged records hands its
//! lease back, and does not take it again. The node, its lease agent, and the
//! session over TLS that finds it are the real ones.

use super::*;
use crate::lease_agent::{QuorumProbe as _, ReplicaPlaneProbe};
use vtop_broker::fencing_epochs::EpochStart;
use vtop_broker::inherited::FencedHistory;
use vtop_broker::lease_term::{LeaseExpiry, LeaseTerm, Moment};
use vtop_broker::missing_records::{MissingRecords, GIVES_WAY_FOR};
use vtop_broker::replication::{LeaderLineage as _, ReplicaStatusClient};
use vtop_protocol::{CommittedHwmUpdate, ProduceRecord, ReplicaAppendRequest};

/// Carries the node's connections to `peer`, and drops them at each `cut`.
async fn cable(listener: TcpListener, peer: std::net::SocketAddr, cut: Arc<tokio::sync::Notify>) {
    while let Ok((mut node, _)) = listener.accept().await {
        let cut = Arc::clone(&cut);
        tokio::spawn(async move {
            let mut peer = tokio::net::TcpStream::connect(peer).await.unwrap();
            tokio::select! {
                _ = tokio::io::copy_bidirectional(&mut node, &mut peer) => {}
                () = cut.notified() => {}
            }
        });
    }
}

/// The agent asks through four views whether its node waits for records. One that
/// does not pass the question on has the node campaign again at once. The broker that
/// led answers too: it stays installed until the follower is.
#[test]
fn the_agent_hears_that_its_node_waits_for_records() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let replica = follower_of_the_live_peer(dirs[0].path(), EPOCH);
    let switching = Arc::new(SwitchingLocalView::empty());
    switching.install(Arc::clone(&replica) as Arc<dyn CandidateSurface>);
    let probe = ReplicaPlaneProbe::new(
        Arc::clone(&switching) as Arc<dyn crate::lease_agent::CandidateLocalView>,
        SELF,
        ReplicaStatusClient::plaintext(),
        Vec::new(),
        range(),
    );
    assert_eq!(probe.waits_for_missing_records(), None);

    // This node led, on the view that its replica votes by, and lacks a record.
    let view = replica.meta_fencing_epoch().clone();
    view.another_node_can_lead();
    let hour = Duration::from_secs(3_600);
    let lease = LeaseExpiry::of_request(Moment::now(), hour);
    view.observe_term(EPOCH, LeaseTerm::Until(lease));
    let dir = dirs[1].path();
    let id = Uuid::from_u128(0xE2);
    let (log, _) = open_range(dir, id, &range(), roll(), creation(SELF)).unwrap();
    let leader = vtop_broker::LocalBroker::with_replication(
        log,
        vtop_broker::ProducerEpochJournal::open(dir.join("epochs")).unwrap(),
        range(),
        EPOCH,
        view,
        SELF,
        None,
        None,
    )
    .unwrap();
    let leader = Arc::new(leader);
    let holder = FencedHistory {
        node_id: LIVE_PEER,
        fencing_epoch: EPOCH,
        epoch_starts: vec![EpochStart {
            epoch: EPOCH,
            start_offset: 0,
        }],
        next_offset: 1,
    };
    leader.lacks_acknowledged_records(&holder, 1, Some(0));
    let expected = MissingRecords {
        held_by: LIVE_PEER,
        epoch: EPOCH,
        log_end: 0,
        acknowledged: 1,
    };
    let (missing, left) = probe.waits_for_missing_records().expect("it waits");
    assert_eq!(missing, expected);
    assert!(left <= GIVES_WAY_FOR);

    switching.install(leader as Arc<dyn CandidateSurface>);
    let as_leader = probe.waits_for_missing_records();
    assert_eq!(as_leader.map(|(missing, _)| missing), Some(expected));
}

/// With the longest lease there is, 2 minutes, so that a slow machine does not end it.
/// After the node handed it back it would stand aside for longer than that in any
/// case: that it then waits for the records is for the test above and `wedged_range`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_without_acknowledged_records_hands_the_range_back() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let through = listener.local_addr().unwrap();
    let (tell, peer) = std::sync::mpsc::channel::<std::net::SocketAddr>();
    let dir = tempfile::tempdir().unwrap();
    let running = Running::launch_with(dir, On::AWorker, |config| {
        let lease = config.lease.as_mut().unwrap();
        lease.lease_duration_ms = vtop_meta::MAX_LEASE_DURATION_MS;
        lease.renew_interval_ms = 500;
        lease.poll_interval_ms = 200;
        let addr = std::mem::replace(&mut config.peers[1].addr, through.to_string());
        tell.send(addr.parse().unwrap()).unwrap();
    })
    .await;
    let cut = Arc::new(tokio::sync::Notify::new());
    let _cable = Aborting(tokio::spawn(cable(
        listener,
        peer.recv().unwrap(),
        Arc::clone(&cut),
    )));
    running.exports("vtop_broker_local_committed_offset").await;
    running.metadata.is_free();
    running.exports("vtop_broker_follower_connected").await;
    assert_eq!(running.metadata.lease(), Some((SELF, EPOCH)));

    // The peer has a record that this leader wrote, had acknowledged, and lost.
    let record = ReplicaAppendRequest {
        range: range(),
        fencing_epoch: EPOCH,
        leader_node_id: SELF,
        expected_base_offset: 0,
        producer_id: Uuid::from_u128(0xB1),
        producer_epoch: 1,
        first_sequence: 0,
        records: vec![ProduceRecord {
            timestamp_millis: 1_000,
            key: b"k".to_vec(),
            value: b"acknowledged".to_vec(),
        }],
    };
    let log = &running.peer_log;
    running
        .wait_for("the leader has fenced its peer", || {
            log.apply_append(&record).is_ok()
        })
        .await;
    log.observe_hwm(&CommittedHwmUpdate {
        range: range(),
        fencing_epoch: EPOCH,
        committed_high_watermark: 1,
    })
    .unwrap();
    assert_eq!(log.cluster_committed().get(), 1);
    // Again after a while: the first session may not be there yet.
    let last_cut = std::cell::Cell::new(None::<std::time::Instant>);
    running
        .wait_for("the range is handed back", || {
            if last_cut
                .get()
                .is_none_or(|at| at.elapsed() > Duration::from_secs(3))
            {
                cut.notify_waiters();
                last_cut.set(Some(std::time::Instant::now()));
            }
            running.metadata.lease().is_none()
        })
        .await;

    // A few rounds of its agent.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(running.metadata.lease(), None, "it took the lease again");
    assert_eq!(running.metadata.highest(), EPOCH);
    assert!(!(running.has_ended)(), "it goes on, as a follower");
    assert_eq!(log.next_offset(), 1, "the record is still there");
    running.shutdown.send(true).unwrap();
    let (ended, _) = running.result(Duration::from_secs(20)).await;
    assert_eq!(ended, Ok(()));
}
