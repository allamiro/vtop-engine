//! Who leads after a leader found that it lacks acknowledged records.
//!
//! [`LEADER`] leads on an old copy of its disk. [`FULL`] holds the records it lacks,
//! which were acknowledged, and [`BEHIND`] never had them. So `BEHIND` and the old
//! leader are a majority without the records, and only a vote that the old leader
//! withholds keeps `BEHIND` from being elected.

use super::*;
use vtop_broker::lease_term::{LeaseExpiry, Moment};
use vtop_broker::missing_records::GIVES_WAY_FOR;
use vtop_broker::replication::LeaderLineage as _;
use vtop_broker::LocalBroker;

const LEADER: usize = LOST;
const FULL: usize = HEALTHY;
const BEHIND: usize = BROKEN;
/// What the old copy and the replica that was behind hold.
const OLD: u64 = 2;

async fn a_leader_on_an_old_copy() -> (Cluster, Led) {
    let mut cluster = Cluster::new();
    let led = cluster.led_first_by(LEADER).await;
    cluster.send(led, FULL, 0..RECORDS);
    cluster.send(led, LEADER, 0..OLD);
    cluster.send(led, BEHIND, 0..OLD);
    (cluster, led)
}

/// The session of `FULL` shows the leader what it lacks. The sessions of a real
/// leader are not here; the broker that decides is the real one, over the view
/// that the agent and the follower of this node share.
fn it_finds_out(cluster: &Cluster, led: Led) {
    let view = cluster.replica(led.node).meta_fencing_epoch().clone();
    let expiry = LeaseExpiry::of_request(Moment::now(), Duration::from_secs(3_600));
    view.observe_term(led.fencing_epoch, LeaseTerm::Until(expiry));
    let disk = SimStorage::new();
    disk.create_dir_all(std::path::Path::new(DATA_DIR));
    let env = disk.env(SEED);
    drop(replica_on(&env, led.node, 0));
    let broker = LocalBroker::with_replication(
        SegmentSet::open_in(&env, DATA_DIR).unwrap().unwrap(),
        ProducerEpochJournal::open_in(&env, format!("{DATA_DIR}/epochs")).unwrap(),
        range(),
        led.fencing_epoch,
        view,
        node_id(led.node),
        None,
        None,
    )
    .unwrap();
    let holder = FencedHistory {
        node_id: node_id(FULL),
        fencing_epoch: led.fencing_epoch,
        epoch_starts: vec![EpochStart {
            epoch: led.fencing_epoch,
            start_offset: 0,
        }],
        next_offset: RECORDS,
    };
    // This broker's own log is empty, so nothing of it differs.
    broker.lacks_acknowledged_records(&holder, RECORDS, Some(0));
}

/// The range waits for the replica that holds the records, however long the one
/// without them campaigns, and that replica leads as soon as it can. The old leader
/// votes for it, takes the records from it, and then counts as before.
#[tokio::test(start_paused = true)]
async fn the_replica_that_holds_the_records_leads_next() {
    let _clock = virtual_clock::follow();
    let (mut cluster, first) = a_leader_on_an_old_copy().await;
    // It is there and cannot lead yet.
    cluster.kill(FULL).await;
    cluster.start_follower(FULL, 0);
    it_finds_out(&cluster, first);
    tokio::time::sleep(Duration::from_secs(60)).await;
    let led = cluster.led.lock().unwrap().last().copied();
    assert_eq!(
        led,
        Some(first),
        "LOST: a replica without the records leads"
    );
    let lease = cluster.metadata.range().lease;
    assert!(
        lease.is_none_or(|lease| lease.holder_node_uuid != node_id(LEADER)),
        "it took the lease again"
    );
    assert!(cluster.says_it_waits(LEADER).await);

    let epoch = cluster.metadata.range().fencing_epoch;
    cluster.kill(FULL).await;
    cluster.start(FULL);
    let second = cluster
        .leader_after(epoch, 10 * CONFIG.lease_duration)
        .await
        .expect("the replica with the records leads");
    assert_eq!(second.node, FULL);

    for node in [LEADER, BEHIND] {
        cluster.send(second, node, OLD..RECORDS);
    }
    cluster.kill(FULL).await;
    let third = cluster
        .leader_after(second.fencing_epoch, 10 * CONFIG.lease_duration)
        .await
        .expect("the other two are a majority, with the vote of the old leader");
    assert_eq!(cluster.replica(third.node).next_offset(), RECORDS);
}

/// Nobody takes the range, because the replica with the records is gone. The old
/// leader waits for it, and then leads again. The word of that replica, which may
/// be wrong, takes it down only once.
#[tokio::test(start_paused = true)]
async fn a_leader_that_gave_way_for_nobody_leads_again_and_then_stays() {
    let _clock = virtual_clock::follow();
    let (mut cluster, first) = a_leader_on_an_old_copy().await;
    cluster.kill(FULL).await;
    // Nobody else campaigns.
    cluster.kill(BEHIND).await;
    cluster.start_follower(BEHIND, 0);
    it_finds_out(&cluster, first);
    tokio::time::sleep(GIVES_WAY_FOR - Duration::from_secs(1)).await;
    let led = cluster.led.lock().unwrap().last().copied();
    assert_eq!(
        led,
        Some(first),
        "it waits for the replica with the records"
    );
    let second = cluster
        .leader_after(first.fencing_epoch, 2 * CONFIG.lease_duration)
        .await
        .expect("it leads again once the time is over");
    assert_eq!(second.node, LEADER);

    it_finds_out(&cluster, second);
    tokio::time::sleep(10 * CONFIG.lease_duration).await;
    let lease = cluster.metadata.range().lease.expect("it still leads");
    assert_eq!(
        (lease.holder_node_uuid, lease.fencing_epoch),
        (node_id(LEADER), second.fencing_epoch)
    );
}

/// The replica with the records is gone for good, and an operator chooses between
/// the two that lack them. Neither waits for it then, nor keeps the other waiting.
#[tokio::test(start_paused = true)]
async fn an_operators_choice_ends_the_wait() {
    let _clock = virtual_clock::follow();
    for named in [LEADER, BEHIND] {
        for granted in [false, true] {
            let (mut cluster, first) = a_leader_on_an_old_copy().await;
            cluster.kill(FULL).await;
            it_finds_out(&cluster, first);
            tokio::time::sleep(Duration::from_secs(60)).await;
            let epoch = cluster.metadata.range().fencing_epoch;
            let led = cluster.led.lock().unwrap().last().copied();
            assert_eq!(led, Some(first), "nobody leads");
            if granted {
                operator_grants(&cluster, named).await;
            } else {
                cluster.attest(named);
            }
            let led = cluster
                .leader_after(epoch, 10 * CONFIG.lease_duration)
                .await
                .unwrap_or_else(|| panic!("{named} does not lead, granted: {granted}"));
            assert_eq!(led.node, named, "granted: {granted}");
        }
    }
}

/// The operator named the replica that holds the records, and it is slow to come up.
/// The vote that the choice sets free is for that one. The other replica without the
/// records campaigns meanwhile, and would win with it: one record of its own, and the
/// named one cannot lead any more.
#[tokio::test(start_paused = true)]
async fn an_operators_choice_is_a_vote_for_the_named_replica_only() {
    let _clock = virtual_clock::follow();
    let (mut cluster, first) = a_leader_on_an_old_copy().await;
    cluster.kill(FULL).await;
    it_finds_out(&cluster, first);
    cluster.attest(FULL);
    tokio::time::sleep(Duration::from_secs(60)).await;
    let led = cluster.led.lock().unwrap().last().copied();
    assert_eq!(
        led,
        Some(first),
        "LOST: a replica leads that lacks the records and was not named"
    );
    let epoch = cluster.metadata.range().fencing_epoch;
    cluster.start(FULL);
    let second = cluster
        .leader_after(epoch, 10 * CONFIG.lease_duration)
        .await
        .expect("the named replica leads");
    assert_eq!(second.node, FULL);
}

/// Metadata tells this node once whom the operator named, and then answers no such
/// question any more. The node has heard it, and leads, or votes for the other one.
#[tokio::test(start_paused = true)]
async fn an_operators_choice_outlasts_a_read_that_fails() {
    let _clock = virtual_clock::follow();
    for named in [LEADER, BEHIND] {
        let (mut cluster, first) = a_leader_on_an_old_copy().await;
        cluster.kill(FULL).await;
        // Nobody else campaigns, and so nobody else asks.
        cluster.kill(BEHIND).await;
        if named == LEADER {
            cluster.start_follower(BEHIND, 0);
        }
        it_finds_out(&cluster, first);
        assert!(cluster.says_it_waits(LEADER).await);
        cluster.attest(named);
        cluster
            .metadata
            .tells_attestations
            .store(1, Ordering::SeqCst);
        if named == BEHIND {
            tokio::time::sleep(10 * CONFIG.poll_interval).await;
            cluster.start(BEHIND);
        }
        let led = cluster
            .leader_after(first.fencing_epoch, 10 * CONFIG.lease_duration)
            .await
            .unwrap_or_else(|| panic!("{named} does not lead"));
        assert_eq!(led.node, named);
    }
}

/// The operator named a replica without the records, and before it was up again the
/// one that holds them led. An attestation is for one promotion, so nothing is given
/// up any more. The vote is for the named one no longer.
#[tokio::test(start_paused = true)]
async fn an_operators_choice_ends_when_another_replica_leads() {
    let _clock = virtual_clock::follow();
    let (mut cluster, first) = a_leader_on_an_old_copy().await;
    cluster.kill(FULL).await;
    cluster.kill(BEHIND).await;
    it_finds_out(&cluster, first);
    cluster.attest(BEHIND);
    let choice = |cluster: &Cluster| {
        let replica = cluster.replica(LEADER);
        replica.meta_fencing_epoch().operators_choice()
    };
    tokio::time::sleep(2 * CONFIG.lease_duration).await;
    assert_eq!(choice(&cluster), Some(node_id(BEHIND)));
    cluster.start(FULL);
    let second = cluster
        .leader_after(first.fencing_epoch, 10 * CONFIG.lease_duration)
        .await
        .expect("the replica with the records leads");
    assert_eq!(second.node, FULL);
    tokio::time::sleep(10 * CONFIG.poll_interval).await;

    cluster.kill(FULL).await;
    cluster.start(BEHIND);
    let third = cluster
        .leader_after(second.fencing_epoch, 20 * CONFIG.lease_duration)
        .await;
    assert_eq!(third, None, "LOST: a replica without the records leads");
    assert_eq!(choice(&cluster), None);
}

/// The named replica led, and its promotion used the attestation up. It fences this
/// node once more, for the session that it sends its records over.
#[tokio::test(start_paused = true)]
async fn an_operators_choice_lasts_while_the_named_replica_leads() {
    let _clock = virtual_clock::follow();
    let (mut cluster, first) = a_leader_on_an_old_copy().await;
    cluster.kill(FULL).await;
    it_finds_out(&cluster, first);
    cluster.attest(BEHIND);
    let led = cluster
        .leader_after(first.fencing_epoch, 10 * CONFIG.lease_duration)
        .await
        .expect("the named replica leads");
    assert_eq!(led.node, BEHIND);
    tokio::time::sleep(2 * CONFIG.lease_duration).await;
    let old_leader = cluster.replica(LEADER);
    assert!(old_leader.waits_for_missing_records().is_some());
    let history = cluster.replica(BEHIND).epoch_starts();
    let fenced = old_leader.fence_sent_by(Some(node_id(BEHIND)), led.fencing_epoch, &history);
    assert!(fenced.is_ok(), "nobody follows it: {fenced:?}");
}

/// An operator gave the records up and named a replica without them, and it won as in
/// any election, since the other one answers with a history that agrees. Then the
/// replica that holds them comes back. The choice stands: the leader goes on.
#[tokio::test(start_paused = true)]
async fn a_named_leader_goes_on_when_the_records_come_back() {
    let _clock = virtual_clock::follow();
    for named in [LEADER, BEHIND] {
        let (mut cluster, first) = a_leader_on_an_old_copy().await;
        cluster.kill(FULL).await;
        it_finds_out(&cluster, first);
        tokio::time::sleep(Duration::from_secs(60)).await;
        let epoch = cluster.metadata.range().fencing_epoch;
        cluster.attest(named);
        let led = cluster
            .leader_after(epoch, 10 * CONFIG.lease_duration)
            .await
            .unwrap_or_else(|| panic!("{named} does not lead"));
        assert_eq!(led.node, named);

        cluster.start(FULL);
        it_finds_out(&cluster, led);
        tokio::time::sleep(10 * CONFIG.lease_duration).await;
        let lease = cluster.metadata.range().lease.expect("it still leads");
        assert_eq!(
            (lease.holder_node_uuid, lease.fencing_epoch),
            (node_id(named), led.fencing_epoch),
            "{named} gave up what the operator decided"
        );
    }
}

/// `vtopctl meta grant-range-lease`, until no candidate holds the lease.
pub(super) async fn operator_grants(cluster: &Cluster, holder: usize) {
    for _ in 0..1_000 {
        let (_, answer) = cluster.metadata.apply(&MetadataCommand::GrantRangeLease {
            env: CommandEnvelope {
                request_id: Uuid::new_v4(),
                issued_at_ms: wall_ms(),
            },
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: node_id(holder),
            expected_range_generation: cluster.metadata.range().generation,
        });
        if matches!(answer, MetadataResponse::LeaseGranted { .. }) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the lease was never free");
}
