//! A node that is killed and started again while its own lease still runs.
//!
//! It asks the replicas before it uses that lease. Mostly they know its epoch, and
//! it takes a new one: at once if metadata renewed the lease a whole lease length
//! after the grant and the process that led under it held the lock of the directory on
//! this machine, and else when the lease has run out.

use super::*;

/// Long enough for a node to find its own lease, to take a new epoch, and for the
/// others to hear of it before they answer a fence.
const AT_ONCE: Duration = Duration::from_millis(450);
const _: () = assert!(
    AT_ONCE.as_millis() == 9 * CONFIG.poll_interval.as_millis() / 2
        && 2 * CONFIG.renew_interval.as_millis() + AT_ONCE.as_millis() < LEASE.as_millis(),
    "after a renewal, time down as long as one more, and this, the old lease still runs"
);

/// A directory that is not there, so nothing can be written in it.
const GONE: &str = "/node/gone";

impl Cluster {
    /// A leads a range of `size` replicas, and metadata has renewed its lease for
    /// three lease lengths. The others follow.
    async fn leads_for_long(size: usize) -> (Self, Led) {
        let mut cluster = Self::led_once().await;
        if size < 3 {
            cluster.record_set(0..size, 0);
        }
        for node in 1..size {
            cluster.start_follower(node, 0);
        }
        cluster.start(A);
        let led = cluster.leader_after(FIRST, SOON).await.expect("a leader");
        assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 1));
        tokio::time::sleep(3 * LEASE).await;
        assert_eq!(cluster.granted(), led.fencing_epoch, "precondition");
        (cluster, led)
    }

    /// C led at `FIRST + 1` with the vote of B, and wrote a record that nobody else
    /// has. Metadata was restored from a copy without that, and has granted the
    /// same epoch to A, which was killed before it led. B is up.
    async fn granted_an_epoch_of_c() -> Self {
        let mut cluster = Self::led_once().await;
        let copy = cluster.metadata.copy();
        cluster.start_follower(B, 0);
        cluster.start(C);
        let used = cluster.leader_after(FIRST, SOON).await;
        let used = used.expect("B and C are a majority");
        assert_eq!((used.node, used.fencing_epoch), (C, FIRST + 1));
        cluster.send(used, C, RECORDS..RECORDS + 1);
        cluster.stop_all().await;

        cluster.metadata.restore(&copy);
        // C's time as the leader is older than the restore, and is not waited for.
        cluster.led.lock().unwrap().clear();
        cluster.start_follower(B, 0);
        let known = cluster.highest_epoch(B);
        assert_eq!(known, Some(used.fencing_epoch), "precondition");
        assert_eq!(cluster.grant_to_the_unreachable(A), used.fencing_epoch);
        cluster
    }

    /// A leads and has written down under which grant. It is killed within its first
    /// lease length, and the others follow.
    async fn leads_and_wrote_it_down() -> (Self, Led) {
        let mut cluster = Self::led_once().await;
        cluster.start_follower(B, 0);
        cluster.start_follower(C, 0);
        cluster.start(A);
        let led = cluster.leader_after(FIRST, SOON).await.expect("a leader");
        tokio::time::sleep(CONFIG.renew_interval + CONFIG.poll_interval).await;
        let written = cluster.wrote_down(A);
        assert_eq!(written, Some(led.fencing_epoch), "precondition");
        cluster.kill(A).await;
        (cluster, led)
    }

    /// Which epoch `node` has written down that it led under.
    fn wrote_down(&self, node: usize) -> Option<u64> {
        let file = Path::new(DATA_DIR).join("led-grant");
        let text = self.disks[node].env(SEED).storage.read(&file).ok()?;
        let text = String::from_utf8(text).unwrap();
        let epoch = text.split(" epoch=").nth(1)?.split(' ').next()?;
        Some(epoch.parse().unwrap())
    }

    /// Metadata has another promotion under the grant that `node` wrote down, as it can
    /// after it was restored from an older copy.
    fn names_another_promotion(&self, node: usize) {
        let storage = self.disks[node].env(SEED).storage;
        let path = Path::new(DATA_DIR).join("led-grant");
        let text = String::from_utf8(storage.read(&path).unwrap()).unwrap();
        let (grant, promotion) = text.split_once(" reported_at_ms=").unwrap();
        let text = format!("{grant} reported_at_ms=1{promotion}");
        let mut file = storage.open(&path, OpenMode::CreateAppend).unwrap();
        file.set_len(0).unwrap();
        file.write_all(text.as_bytes()).unwrap();
        file.sync_data().unwrap();
    }

    fn lease_deadline(&self) -> Option<i64> {
        self.metadata.range().lease.expect("a lease").expires_at_ms
    }

    /// The lease is not renewed and no epoch is taken until it has run out. Then
    /// `node` leads at the next one.
    async fn leads_when_the_lease_has_run_out(&self, node: usize) -> Led {
        let (epoch, deadline) = (self.granted(), self.lease_deadline());
        tokio::time::sleep(self.lease_ends_in() - Duration::from_millis(1)).await;
        assert_eq!((self.granted(), self.lease_deadline()), (epoch, deadline));
        let led = self
            .leader_after(epoch, AT_ONCE + CONFIG.poll_interval)
            .await
            .expect("a leader as soon as the lease has run out");
        assert_eq!((led.node, led.fencing_epoch), (node, epoch + 1));
        led
    }

    async fn stop_every_node(&mut self) {
        for node in [A, B, C] {
            self.kill(node).await;
        }
    }
}

/// An ordinary restart of a leader: killed, and up again while its own lease has
/// most of its time left. Metadata keeps one promotion for an epoch, so it needs a
/// new one, and it takes that at once. The range does not wait for the old lease to
/// run out.
#[tokio::test(start_paused = true)]
async fn a_leader_killed_and_started_again_leads_before_its_old_lease_runs_out() {
    let _clock = virtual_clock::follow();
    for size in [3, 2] {
        let (mut cluster, before) = Cluster::leads_for_long(size).await;
        cluster.kill(A).await;
        tokio::time::sleep(CONFIG.renew_interval).await;
        cluster.start(A);
        let led = cluster.leader_after(before.fencing_epoch, AT_ONCE).await;
        let led = led.expect("a leader without a wait for the old lease");
        assert_eq!((led.node, led.fencing_epoch), (A, before.fencing_epoch + 1));
        assert_eq!(led.committed_offset, Some(RECORDS), "{size} replicas");
        // One new epoch is all it takes, and it holds that one as any leader does.
        tokio::time::sleep(4 * LEASE).await;
        assert_eq!(cluster.granted(), led.fencing_epoch, "{size} replicas");
        cluster.stop_every_node().await;
    }
}

/// The process before may only be paused if it did not hold the lock of the directory, or
/// held it on another machine. So the node takes no epoch until the old lease has run out, however old the grant is and
/// however many replicas there are. It is the same if this node cannot tell.
#[tokio::test(start_paused = true)]
async fn a_restarted_leader_waits_if_the_process_before_may_be_paused() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Before {
        /// Neither process can lock the directory.
        NoLocks,
        /// The first process of a release that locks, after one that did not.
        Upgraded,
        /// The same, and before that one the directory was locked already. What is
        /// written down names an older grant, as in a directory from a backup.
        BackAndForward,
        /// The leader had the lock, and could not write its grant down.
        NotWritten,
        /// The file names the grant, and not the promotion that metadata has for it.
        OtherPromotion,
        /// The leader had the lock and wrote its grant down, on another machine or before
        /// this one was started again.
        OtherBoot,
        /// The machine has no boot id that can be read.
        NoBootId,
    }
    use Before::*;
    let _clock = virtual_clock::follow();
    for size in [3, 2] {
        for case in [
            NoLocks,
            Upgraded,
            BackAndForward,
            NotWritten,
            OtherPromotion,
            OtherBoot,
            NoBootId,
        ] {
            let mut cluster = Cluster::led_once().await;
            if size < 3 {
                cluster.record_set(0..size, 0);
            }
            for node in 1..size {
                cluster.start_follower(node, 0);
            }
            cluster.led_grant_in = match case {
                NoLocks | Upgraded => None,
                BackAndForward | OtherPromotion | OtherBoot | NoBootId => Some(DATA_DIR),
                NotWritten => Some(GONE),
            };
            cluster.boot = (case != NoBootId).then_some(BOOT);
            cluster.start(A);
            let mut before = cluster.leader_after(FIRST, SOON).await.expect("a leader");
            tokio::time::sleep(3 * LEASE).await;
            if case == BackAndForward {
                let written = cluster.wrote_down(A);
                assert_eq!(written, Some(before.fencing_epoch), "precondition");
                cluster.kill(A).await;
                cluster.led_grant_in = None;
                cluster.start(A);
                before = cluster.leads_when_the_lease_has_run_out(A).await;
                tokio::time::sleep(3 * LEASE).await;
            }
            // It leads all the same.
            assert_eq!(cluster.granted(), before.fencing_epoch, "{case:?}");
            cluster.kill(A).await;
            let written = cluster.wrote_down(A) == Some(before.fencing_epoch);
            let names_it = matches!(case, OtherPromotion | OtherBoot);
            assert_eq!(written, names_it, "{case:?}");
            match case {
                OtherPromotion => cluster.names_another_promotion(A),
                OtherBoot => cluster.boot = Some(Uuid::from_u128(0xB1)),
                _ => {}
            }

            cluster.led_grant_in = (case != NoLocks).then_some(DATA_DIR);
            cluster.start(A);
            let led = cluster.leads_when_the_lease_has_run_out(A).await;
            assert_eq!(led.fencing_epoch, before.fencing_epoch + 1, "{case:?}");

            // From then on only the one that cannot lock waits, or cannot tell its machine.
            tokio::time::sleep(3 * LEASE).await;
            cluster.kill(A).await;
            cluster.start(A);
            if matches!(case, NoLocks | NoBootId) {
                cluster.leads_when_the_lease_has_run_out(A).await;
            } else {
                let next = cluster.leader_after(led.fencing_epoch, AT_ONCE).await;
                let next = next.expect("a leader without a wait for its own lease");
                assert_eq!((next.node, next.fencing_epoch), (A, led.fencing_epoch + 1));
            }
            cluster.stop_every_node().await;
        }
    }
}

/// A was granted the lease and killed before it led. Its next process finds that
/// lease running, and nobody has asked about its epoch: C led under it before
/// metadata was restored from an older copy. B followed C and says so. A does not
/// lead under that epoch.
#[tokio::test(start_paused = true)]
async fn a_node_does_not_go_on_under_a_lease_whose_epoch_was_used() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::granted_an_epoch_of_c().await;
    cluster.start(A);
    let led = cluster
        .leader_after(FIRST, 2 * SOON)
        .await
        .expect("A and B are a majority");
    assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 2));
}

/// The same after the clocks of the metadata leaders jumped forward, or the node's
/// with them, between the grant and the renewals, so that the grant looks old. Nobody
/// led under it, so nothing is written down about it, and A waits all the same.
#[tokio::test(start_paused = true)]
async fn a_node_waits_for_a_lease_that_it_never_led_under() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::granted_an_epoch_of_c().await;
    cluster.metadata.renewed_by_a_clock_ahead(A, FIRST + 1);
    cluster.start(A);
    let led = cluster.leads_when_the_lease_has_run_out(A).await;
    assert_eq!(led.fencing_epoch, FIRST + 2);
}

/// The clocks jumped forward while A led. Its grant looks old when it is not, so A does
/// not wait. That happens once: the next grant has the new time, and at the next restart
/// A waits.
#[tokio::test(start_paused = true)]
async fn a_clock_that_jumped_costs_one_epoch() {
    let _clock = virtual_clock::follow();
    let (mut cluster, before) = Cluster::leads_and_wrote_it_down().await;
    let epoch = before.fencing_epoch;
    cluster.metadata.renewed_by_a_clock_ahead(A, epoch);
    cluster.start(A);
    let led = cluster.leader_after(epoch, AT_ONCE).await;
    let led = led.expect("a leader without a wait");
    assert_eq!((led.node, led.fencing_epoch), (A, epoch + 1));

    cluster.kill(A).await;
    cluster.start(A);
    cluster.leads_when_the_lease_has_run_out(A).await;
}

/// A process that did not lock the directory was granted the lease while the clock was
/// ahead, and then the clock was set back. Its grant is from after everything that is
/// written down here, by its time, and A waits all the same.
#[tokio::test(start_paused = true)]
async fn a_clock_that_was_set_back_makes_no_grant_a_known_one() {
    let _clock = virtual_clock::follow();
    let (mut cluster, before) = Cluster::leads_and_wrote_it_down().await;
    tokio::time::sleep(2 * LEASE).await;
    let epoch = cluster
        .metadata
        .grant_by_a_clock_ahead(node_id(A), LEASE / 2);
    assert_eq!(epoch, before.fencing_epoch + 1);
    cluster.metadata.renewed_by_a_clock_ahead(A, epoch);
    // The others hear of it, as of any grant.
    tokio::time::sleep(CONFIG.poll_interval).await;
    cluster.start(A);
    let led = cluster.leads_when_the_lease_has_run_out(A).await;
    assert_eq!(led.fencing_epoch, epoch + 1);
}

/// A grant that could not be written down is written after a later renewal, so the next
/// restart does not wait.
#[tokio::test(start_paused = true)]
async fn a_grant_that_could_not_be_written_down_is_written_later() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    cluster.led_grant_in = Some(GONE);
    cluster.start_follower(B, 0);
    cluster.start_follower(C, 0);
    cluster.start(A);
    let before = cluster.leader_after(FIRST, SOON).await.expect("a leader");
    tokio::time::sleep(LEASE).await;
    assert_eq!(cluster.granted(), before.fencing_epoch, "it leads");
    cluster.disks[A].create_dir_all(Path::new(GONE));
    tokio::time::sleep(LEASE).await;
    cluster.kill(A).await;
    cluster.start(A);
    let led = cluster.leader_after(before.fencing_epoch, AT_ONCE).await;
    let led = led.expect("a leader without a wait for the old lease");
    assert_eq!((led.node, led.fencing_epoch), (A, before.fencing_epoch + 1));
}

/// The grant is young: the leader was killed soon after it. The node takes no epoch
/// before the lease has run out, and does not renew it.
#[tokio::test(start_paused = true)]
async fn a_leader_with_a_young_grant_waits_for_the_end_of_its_lease() {
    let _clock = virtual_clock::follow();
    let (mut cluster, before) = Cluster::leads_and_wrote_it_down().await;
    cluster.start(A);
    let led = cluster.leads_when_the_lease_has_run_out(A).await;
    assert_eq!(led.fencing_epoch, before.fencing_epoch + 1);
    assert_eq!(led.committed_offset, Some(RECORDS));
}

/// A leader that crashes soon after every start, for ten minutes and more. A history
/// holds 4,096 epochs, so a start must not cost one each. It is one for a lease
/// length at most, and the range has a leader again and again.
#[tokio::test(start_paused = true)]
async fn a_leader_that_crashes_again_and_again_takes_one_epoch_for_a_lease_length() {
    const STARTS: u32 = 500;
    // Long enough to lead and to write down under which grant.
    const UP: Duration = Duration::from_millis(1500);
    const DOWN: Duration = Duration::from_millis(200);
    let _clock = virtual_clock::follow();
    let (mut cluster, before) = Cluster::leads_for_long(3).await;
    let began = Instant::now();
    for _ in 0..STARTS {
        cluster.kill(A).await;
        tokio::time::sleep(DOWN).await;
        cluster.start(A);
        tokio::time::sleep(UP).await;
    }
    let leases = (began.elapsed().as_millis() / LEASE.as_millis()) as u64;
    let taken = cluster.granted() - before.fencing_epoch;
    let led = cluster.led.lock().unwrap().len() as u64;
    println!("{STARTS} starts in {leases} lease lengths: {taken} epochs, led {led} times");
    assert!(taken <= leases + 1, "{taken} epochs in {leases} leases");
    assert!(led >= leases / 4, "led {led} times in {leases} leases");
}

/// The old leader is back and too few others are. It renews nothing and takes no
/// epoch, before its lease has run out and after. In the round that hears enough of
/// them the range has a leader.
#[tokio::test(start_paused = true)]
async fn a_restarted_leader_without_a_majority_renews_nothing() {
    let _clock = virtual_clock::follow();
    for (size, ran_out) in [(3, false), (3, true), (2, false), (2, true)] {
        let (mut cluster, before) = Cluster::leads_for_long(size).await;
        cluster.stop_every_node().await;
        let deadline = cluster.lease_deadline();
        cluster.start(A);
        tokio::time::sleep(if ran_out {
            2 * LEASE
        } else {
            CONFIG.renew_interval
        })
        .await;
        let case = format!("{size} replicas, ran out: {ran_out}");
        assert_eq!(cluster.granted(), before.fencing_epoch, "{case}");
        assert_eq!(cluster.lease_deadline(), deadline, "{case}");
        assert!(cluster.refusals[A].campaign_withheld(), "{case}");

        cluster.start_follower(B, 0);
        let led = cluster.leader_after(before.fencing_epoch, AT_ONCE).await;
        let led = led.unwrap_or_else(|| panic!("no leader with B: {case}"));
        assert_eq!((led.node, led.fencing_epoch), (A, before.fencing_epoch + 1));
        cluster.stop_every_node().await;
    }
}

/// Metadata does not say when it granted the lease. The node waits for its end, as
/// with a young grant.
#[tokio::test(start_paused = true)]
async fn a_grant_that_cannot_be_read_counts_as_a_young_one() {
    let _clock = virtual_clock::follow();
    let (mut cluster, before) = Cluster::leads_for_long(3).await;
    cluster.kill(A).await;
    let silent = &cluster.metadata.tells_no_grants;
    silent.store(true, Ordering::SeqCst);
    let deadline = cluster.lease_deadline();
    cluster.start(A);
    tokio::time::sleep(cluster.lease_ends_in() - Duration::from_millis(1)).await;
    assert_eq!(cluster.granted(), before.fencing_epoch);
    assert_eq!(cluster.lease_deadline(), deadline);
    // A promotion reads the grants too.
    let silent = &cluster.metadata.tells_no_grants;
    silent.store(false, Ordering::SeqCst);
    let led = cluster
        .leader_after(before.fencing_epoch, AT_ONCE + CONFIG.poll_interval)
        .await
        .expect("a leader as soon as the lease has run out");
    assert_eq!((led.node, led.fencing_epoch), (A, before.fencing_epoch + 1));
}

/// The others hold records that the restarted leader lost with its machine. It could
/// not be elected, and nobody can take the range while its lease runs. So it takes
/// no epoch and lets the lease run out, and one of the others leads at the next.
#[tokio::test(start_paused = true)]
async fn a_restarted_leader_that_holds_less_takes_no_epoch() {
    let _clock = virtual_clock::follow();
    let (mut cluster, before) = Cluster::leads_for_long(3).await;
    for node in [B, C] {
        cluster.send(before, node, RECORDS..RECORDS + 2);
        cluster.kill(node).await;
        cluster.start(node);
    }
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    assert_eq!(cluster.granted(), before.fencing_epoch, "precondition");
    cluster.kill(A).await;
    cluster.start(A);
    let within = cluster.lease_ends_in() + 2 * AT_ONCE;
    let led = cluster.leader_after(before.fencing_epoch, within).await;
    let led = led.expect("B and C are a majority");
    assert_ne!(led.node, A);
    assert_eq!(led.fencing_epoch, before.fencing_epoch + 1);
}

/// `lease_duration_ms` was changed before the restart. Metadata does not keep the
/// length a lease was granted with, so the node judges the age of the grant by its
/// own setting of now.
///
/// With a shorter one a young grant looks old, and costs an epoch at once. Only
/// that one: the next was granted with the new length. With a longer one an old
/// grant looks young. The node waits for the end of the old lease, which is no later
/// for it.
#[tokio::test(start_paused = true)]
async fn a_changed_lease_length_costs_one_epoch_or_the_rest_of_the_old_lease() {
    let _clock = virtual_clock::follow();
    let (mut cluster, before) = Cluster::leads_and_wrote_it_down().await;
    cluster.config = LeaseAgentConfig {
        lease_duration: Duration::from_millis(1200),
        renew_interval: Duration::from_millis(300),
        ..CONFIG
    };
    cluster.start(A);
    let led = cluster.leader_after(before.fencing_epoch, AT_ONCE).await;
    let led = led.expect("the grant looks old");
    assert_eq!((led.node, led.fencing_epoch), (A, before.fencing_epoch + 1));
    cluster.kill(A).await;
    cluster.start(A);
    cluster.leads_when_the_lease_has_run_out(A).await;
    cluster.stop_every_node().await;

    let (mut cluster, _) = Cluster::leads_for_long(3).await;
    cluster.kill(A).await;
    cluster.config = LeaseAgentConfig {
        lease_duration: 3 * LEASE,
        renew_interval: 3 * CONFIG.renew_interval,
        ..CONFIG
    };
    cluster.start(A);
    cluster.leads_when_the_lease_has_run_out(A).await;
}

/// An operator named the restarted leader, because no majority can tell. It reads
/// that before it judges its own lease, and leads above every epoch that is known.
#[tokio::test(start_paused = true)]
async fn an_attested_leader_that_is_restarted_takes_a_new_epoch_too() {
    let _clock = virtual_clock::follow();
    let (mut cluster, before) = Cluster::leads_for_long(3).await;
    cluster.stop_every_node().await;
    break_the_epoch_history(&cluster.disks[B].env(SEED));
    cluster.start_follower(B, 0);
    cluster.attest(A);
    cluster.start(A);
    // The old lease still runs then.
    let led = cluster.leader_after(before.fencing_epoch, LEASE / 2).await;
    let led = led.expect("the replica the operator named");
    assert_eq!((led.node, led.fencing_epoch), (A, before.fencing_epoch + 1));
}

/// The same for a node without a history of its own, which leads only because an
/// operator named it. It was granted an epoch that B knows, and killed.
#[tokio::test(start_paused = true)]
async fn an_attested_leader_without_a_history_does_not_use_a_known_epoch() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    break_the_epoch_history(&cluster.disks[A].env(SEED));
    cluster.heard_of(B, FIRST + 1);
    cluster.start_follower(B, 0);
    cluster.attest(A);
    assert_eq!(cluster.grant_to_the_unreachable(A), FIRST + 1);
    cluster.start(A);
    let led = cluster
        .leader_after(FIRST, 2 * SOON)
        .await
        .expect("the replica the operator named");
    assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 2));
}

/// The same, and the operator's word comes after the restart. The epoch that the node
/// found was never checked, so it uses the attestation with the next one.
#[tokio::test(start_paused = true)]
async fn a_restarted_node_without_a_history_uses_an_attestation_with_the_next_epoch() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    break_the_epoch_history(&cluster.disks[A].env(SEED));
    cluster.heard_of(B, FIRST + 1);
    cluster.start_follower(B, 0);
    assert_eq!(cluster.grant_to_the_unreachable(A), FIRST + 1);
    cluster.start(A);
    tokio::time::sleep(CONFIG.poll_interval).await;
    assert_eq!(cluster.granted(), FIRST + 1, "precondition");
    cluster.attest(A);
    let led = cluster
        .leader_after(FIRST, LONG)
        .await
        .expect("the replica the operator named");
    assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 2));
}

/// An operator named the restarted leader, though the others hold more. It does not
/// leave the range to them.
#[tokio::test(start_paused = true)]
async fn an_attested_leader_that_holds_less_does_not_wait_for_the_others() {
    let _clock = virtual_clock::follow();
    let (mut cluster, before) = Cluster::leads_for_long(3).await;
    for node in [B, C] {
        cluster.send(before, node, RECORDS..RECORDS + 2);
        cluster.kill(node).await;
        cluster.start(node);
    }
    cluster.attest(A);
    cluster.kill(A).await;
    cluster.start(A);
    assert!(cluster.lease_ends_in() > 2 * AT_ONCE, "precondition");
    tokio::time::sleep(AT_ONCE).await;
    assert_eq!(cluster.granted(), before.fencing_epoch + 1);
}
