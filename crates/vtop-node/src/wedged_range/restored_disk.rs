//! A replica whose disk was put back from an older copy, with the real agents:
//! nobody leads without its records, the wait costs few epochs, and it ends.

use super::*;

const A: usize = LOST;
const B: usize = BROKEN;
const C: usize = HEALTHY;
/// The records every replica held at A's last promotion.
const HELD: u64 = 3;
/// The records on the older copy.
const COPIED: u64 = 2;

/// A leads for the second time. It and B hold every record, and C has received
/// none since that promotion. Then B's disk is put back from a copy made before
/// it, and A goes down. Returns what A was promoted at.
async fn restored_below_the_last_promotion(cluster: &mut Cluster) -> Led {
    let first = cluster.led_first_by(A).await;
    for node in [A, B, C] {
        cluster.send(first, node, 0..COPIED);
    }
    let older_copy = cluster.disks[B].snapshot();
    for node in [A, B, C] {
        cluster.send(first, node, COPIED..HELD);
    }
    for node in [A, B, C] {
        cluster.kill(node).await;
    }
    tokio::time::sleep(2 * CONFIG.lease_duration).await;
    let led = cluster.led_by(A, first.fencing_epoch).await;
    assert_eq!(led.committed_offset, Some(HELD), "precondition");
    for node in [A, B] {
        cluster.send(led, node, HELD..RECORDS);
    }

    cluster.kill(B).await;
    cluster.disks[B] = SimStorage::new();
    cluster.disks[B].restore(&older_copy);
    cluster.start(B);
    assert_eq!(cluster.replica(B).next_offset(), COPIED, "precondition");
    cluster.kill(A).await;
    led
}

/// #727: without the rule, B's answer and C's are a majority once A is down, and
/// C is elected without the last two records. With it nobody leads, the refusals
/// go on being counted, C says it waits, and the epochs do not run away. When A
/// returns it leads with every record. Once it has filled B again, B counts: A
/// can go down.
#[tokio::test(start_paused = true)]
async fn a_disk_put_back_from_an_older_copy_does_not_elect_a_replica_that_lacks_records() {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    let before = restored_below_the_last_promotion(&mut cluster).await;
    tokio::time::sleep(150 * lease).await;
    let refused_by_half = cluster.refused();
    tokio::time::sleep(150 * lease).await;
    let epoch = cluster.metadata.range().fencing_epoch;
    println!("300 lease lifetimes took the range to epoch {epoch}");
    assert_eq!(cluster.led.lock().unwrap().last(), Some(&before));
    assert!(cluster.refused() > refused_by_half);
    assert!(cluster.says_it_waits(C).await);
    assert!(epoch <= 24, "epoch {epoch} with nobody able to lead");

    cluster.start(A);
    let back = cluster
        .leader_after(epoch, 4 * lease)
        .await
        .expect("a leader soon after a replica with every record is back");
    assert_eq!(back.node, A);
    assert_eq!(cluster.replica(A).next_offset(), RECORDS);

    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    cluster.send(back, B, COPIED..RECORDS);
    cluster.send(back, C, HELD..RECORDS);
    cluster.kill(A).await;
    let next = cluster
        .leader_after(back.fencing_epoch, 4 * lease)
        .await
        .expect("B holds every record again, so it and C are a majority");
    assert_eq!(cluster.replica(next.node).next_offset(), RECORDS);
    assert_eq!(next.committed_offset, Some(RECORDS));
}

/// The wait ends as soon as it can. A stays down, and B is rebuilt with what it
/// once confirmed. C leads soon after, though the last epoch was another node's,
/// so that it may only look at the replicas.
#[tokio::test(start_paused = true)]
async fn a_waiting_candidate_leads_soon_after_the_restored_replica_is_rebuilt() {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    restored_below_the_last_promotion(&mut cluster).await;
    tokio::time::sleep(Duration::from_secs(20 * 60)).await;
    let is_held = |cluster: &Cluster| {
        let lease = cluster.metadata.range().lease;
        lease.is_some_and(|lease| lease.expires_at_ms.is_none_or(|at| at > wall_ms()))
    };
    let waits_until = tokio::time::Instant::now() + 20 * lease;
    while is_held(&cluster) {
        assert!(
            tokio::time::Instant::now() < waits_until,
            "the lease is renewed although nobody can lead"
        );
        tokio::time::sleep(CONFIG.poll_interval).await;
    }
    let epoch = cluster.grant_to_the_unreachable(A);
    tokio::time::sleep(2 * lease).await;
    assert_eq!(
        cluster.metadata.range().fencing_epoch,
        epoch,
        "precondition: C waits"
    );

    // What a repair copies. Only C campaigns from here on.
    let copy_of_c = cluster.disks[C].snapshot();
    cluster.kill(B).await;
    cluster.disks[B].restore(&copy_of_c);
    cluster.start_follower(B, 0);
    let led = cluster
        .leader_after(epoch, 4 * lease)
        .await
        .expect("B holds again what it confirmed, so it and C are a majority");
    assert_eq!((led.node, led.committed_offset), (C, Some(HELD)));
}
