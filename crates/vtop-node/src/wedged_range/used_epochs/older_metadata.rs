//! Metadata that was put back from an older copy, under real agents and the real
//! follower's watcher: nobody acts on it, the wait takes no epoch, and it ends with
//! the newer metadata or with an operator's word. And what only looks like it.

use super::*;
use crate::wedged_range::missing_records::operator_grants;

/// The epoch of the last leader, which the older copy does not have.
const USED: u64 = FIRST + 1;
/// What everybody holds after that leader.
const HELD: u64 = RECORDS + 1;
/// A node that has stopped asks after at most five polls, and acts on the answer.
const NOTICED: Duration = Duration::from_millis(600);

impl Cluster {
    /// C has led at [`USED`] with the vote of B, and both hold its record. A was down.
    /// Every node is down, and metadata is from before. The newer one comes with it.
    /// If an operator named C before C led, it is with the time it was given at.
    async fn older_than_the_last_leader(named_before: Option<i64>) -> (Self, (Vec<u8>, u64)) {
        let mut cluster = Self::led_once().await;
        if let Some(at_ms) = named_before {
            cluster.attest_at(C, at_ms);
        }
        let older = cluster.metadata.copy();
        cluster.start_follower(B, 0);
        cluster.start(C);
        let led = cluster.leader_after(FIRST, SOON).await;
        let led = led.expect("B and C are a majority");
        assert_eq!((led.node, led.fencing_epoch), (C, USED), "precondition");
        for node in [B, C] {
            cluster.send(led, node, RECORDS..HELD);
        }
        cluster.stop_all().await;
        let newer = cluster.metadata.copy();
        cluster.metadata.restore(&older);
        // C's time as the leader is older than the restore, and is not waited for.
        cluster.led.lock().unwrap().clear();
        (cluster, newer)
    }

    fn is_behind(&self, node: usize) -> bool {
        self.behind[node].is_behind()
    }

    /// `node` has stopped for the older metadata, and the range stays as it is:
    /// without a leader, and without an epoch taken for it.
    pub(super) async fn stays_stopped(&self, node: usize) {
        let before = self.granted();
        assert_eq!(self.leader_after(before, LONG).await, None);
        assert_eq!(self.granted(), before, "an epoch was taken for nothing");
        assert!(self.is_behind(node), "node {node} does not say why");
        assert!(self.refusals[node].campaign_withheld(), "node {node}");
    }

    /// Whether any node has said that metadata is behind, from now on.
    fn notes_a_stop(&self) -> Arc<AtomicBool> {
        let (behind, noted) = (self.behind.clone(), Arc::new(AtomicBool::new(false)));
        let notes = Arc::clone(&noted);
        tokio::spawn(async move {
            loop {
                if behind.iter().any(|node| node.is_behind()) {
                    notes.store(true, Ordering::SeqCst);
                }
                tokio::time::sleep(CONFIG.poll_interval / 10).await;
            }
        });
        noted
    }

    /// Every node in `nodes` is up. One of them leads above `epoch`, the others take a
    /// record of it, and none says any more that metadata is behind.
    async fn goes_on_above(&self, epoch: u64, nodes: &[usize]) -> Led {
        let led = self.leader_after(epoch, 2 * SOON).await;
        let led = led.expect("nothing is in the way any more");
        tokio::time::sleep(NOTICED).await;
        for node in nodes {
            assert!(!self.is_behind(*node), "node {node} still says it");
            self.send(led, *node, RECORDS..HELD);
        }
        led
    }

    fn lease_view_is_active(&self, node: usize) -> bool {
        self.replica(node).meta_fencing_epoch().lease_active()
    }
}

/// The epoch of the last leader would be granted once more. Nobody asks for it: not
/// the two that followed that leader, whether the others say a number or are of an
/// older release, and not the third, which hears them. Nor does a restart of every
/// node end it. With the newer metadata back the range has a leader, and the same
/// older copy a second time stops it again.
#[tokio::test(start_paused = true)]
async fn nobody_leads_on_metadata_from_before_the_last_leader_and_no_epoch_is_taken() {
    let _clock = virtual_clock::follow();
    for says in [Says::Everything, Says::NoNumber] {
        let (mut cluster, newer) = Cluster::older_than_the_last_leader(None).await;
        let older = cluster.metadata.copy();
        for node in [A, B, C] {
            cluster.says(node, says);
        }
        cluster.start(B);
        tokio::time::sleep(CONFIG.poll_interval).await;
        assert!(cluster.is_behind(B), "its own history is enough");
        cluster.start(A);
        cluster.start(C);
        for node in [A, B, C] {
            cluster.stays_stopped(node).await;
        }

        for node in [A, B, C] {
            cluster.kill(node).await;
        }
        for node in [A, B, C] {
            cluster.start(node);
        }
        cluster.stays_stopped(A).await;

        cluster.metadata.restore(&newer);
        let led = cluster.leader_after(USED, SOON).await;
        let led = led.expect("the metadata that the replicas followed");
        assert_eq!(led.fencing_epoch, USED + 1);
        // Its vote can be from A, which lacks that record. The nodes that stopped go on each in
        // their own time.
        assert_eq!(cluster.replica(led.node).next_offset(), HELD, "{led:?}");
        tokio::time::sleep(NOTICED).await;
        assert!([A, B, C].iter().all(|node| !cluster.is_behind(*node)));

        cluster.metadata.restore(&older);
        tokio::time::sleep(LEASE).await;
        for node in [A, B, C] {
            assert!(cluster.is_behind(node), "node {node}, the second time");
            assert!(!cluster.lease_view_is_active(node), "node {node} serves");
        }
        assert_eq!(cluster.granted(), FIRST);
        cluster.stop_all().await;
    }
}

/// A replica without an epoch history asks nobody and campaigns, as rarely as it may.
/// One that did so here would count metadata past the number, and after that nobody
/// could see that it is older.
#[tokio::test(start_paused = true)]
async fn a_replica_without_a_history_does_not_count_older_metadata_past_the_number() {
    let _clock = virtual_clock::follow();
    let (mut cluster, _) = Cluster::older_than_the_last_leader(None).await;
    break_the_epoch_history(&cluster.disks[B].env(SEED));
    cluster.start(B);
    cluster.start(C);
    tokio::time::sleep(Duration::from_secs(2 * 3_600)).await;
    assert_eq!(cluster.granted(), FIRST, "after two hours");
    cluster.stays_stopped(B).await;
    cluster.stays_stopped(C).await;
}

/// Metadata is put back under a running leader, and it has the range with another
/// node by then, at an epoch the leader has passed. The leader stops and takes
/// nothing. Its followers take no record of it any more, and no fence at a later
/// epoch. When the newer metadata comes back the range has a leader again, at the
/// next epoch of that one.
#[tokio::test(start_paused = true)]
async fn a_leader_and_its_followers_stop_and_go_on_with_the_newer_metadata() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    let older = cluster.metadata.copy();
    cluster.start_watcher(B);
    cluster.start_watcher(C);
    cluster.start(A);
    let led = cluster.leader_after(FIRST, SOON).await.expect("a leader");
    let led = cluster.restart_the_leader(led).await;
    assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 2));
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    for node in [A, B, C] {
        cluster.send(led, node, RECORDS..HELD);
        assert!(!cluster.is_behind(node), "precondition");
    }

    let newer = cluster.metadata.copy();
    cluster.metadata.restore(&older);
    assert_eq!(cluster.grant_to_the_unreachable(C), FIRST + 1);
    tokio::time::sleep(CONFIG.renew_interval + 2 * CONFIG.poll_interval).await;
    let history = cluster.replica(A).epoch_starts();
    for node in [A, B, C] {
        assert!(cluster.is_behind(node), "node {node}");
        assert!(!cluster.lease_view_is_active(node), "node {node} serves");
    }
    for node in [B, C] {
        let follower = cluster.replica(node);
        let record = append(led.fencing_epoch, A, HELD);
        assert!(follower.apply_append(&record).is_err(), "node {node}");
        let later = led.fencing_epoch + 1;
        let fenced = follower.fence_sent_by(Some(node_id(A)), later, &history);
        assert!(fenced.is_err(), "node {node}");
    }
    assert_eq!(cluster.granted(), FIRST + 1, "nobody took a turn");

    cluster.metadata.restore(&newer);
    let next = cluster.leader_after(led.fencing_epoch, SOON).await;
    let next = next.expect("the metadata that the replicas followed");
    assert_eq!((next.node, next.fencing_epoch), (A, FIRST + 3));
    tokio::time::sleep(NOTICED).await;
    for node in [A, B, C] {
        assert!(!cluster.is_behind(node), "node {node}");
        cluster.send(next, node, HELD..HELD + 1);
    }
}

/// Older metadata that is there for less than a renewal: the followers see it and the
/// leader does not. They take its records again as soon as it is gone.
#[tokio::test(start_paused = true)]
async fn followers_go_on_at_the_same_epoch_when_the_leader_noticed_nothing() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    let older = cluster.metadata.copy();
    cluster.start_watcher(B);
    cluster.start_watcher(C);
    cluster.start(A);
    let led = cluster.leader_after(FIRST, SOON).await.expect("a leader");
    let deadline = || cluster.metadata.range().lease.expect("A's").expires_at_ms;
    let before = deadline();
    while deadline() == before {
        tokio::time::sleep(CONFIG.poll_interval / 10).await;
    }
    let newer = cluster.metadata.copy();
    cluster.metadata.restore(&older);
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    for node in [B, C] {
        assert!(cluster.is_behind(node), "node {node}");
        assert!(!cluster.lease_view_is_active(node), "node {node}");
    }
    assert!(!cluster.is_behind(A), "precondition: it was not its turn");
    cluster.metadata.restore(&newer);
    tokio::time::sleep(NOTICED).await;
    for node in [A, B, C] {
        assert!(!cluster.is_behind(node), "node {node}");
        cluster.send(led, node, RECORDS..HELD);
    }
    tokio::time::sleep(2 * LEASE).await;
    assert_eq!(cluster.granted(), led.fencing_epoch, "A goes on");
}

/// One replica that followed a later leader is enough, also beside two that know
/// nothing of it. One that only names such an epoch and has no entry for it is not:
/// it can have that number from its configuration.
#[tokio::test(start_paused = true)]
async fn one_replica_that_followed_a_later_leader_stops_a_candidate() {
    let _clock = virtual_clock::follow();
    for has_an_entry in [true, false] {
        let mut cluster = Cluster::led_once().await;
        if has_an_entry {
            cluster.adopted(C, USED);
        } else {
            cluster.heard_of(C, USED);
        }
        cluster.start_follower(B, 0);
        cluster.start_follower(C, 0);
        cluster.start(A);
        if has_an_entry {
            cluster.stays_stopped(A).await;
        } else {
            let led = cluster.leader_after(FIRST, SOON).await;
            assert_eq!(
                led.map(|led| (led.node, led.fencing_epoch)),
                Some((A, USED))
            );
            assert!(!cluster.is_behind(A));
        }
        cluster.stop_all().await;
    }
}

/// The way out where the newer metadata is lost: an operator names a replica. It
/// takes epochs until one is above what anybody knows, and asks for the votes. A lacks the
/// last record, and here both others have a longer log, so naming A loses nothing: one that
/// holds the record leads. That is not so in general, see
/// [`known_gap_the_longest_log_is_elected_without_acknowledged_records`]. After that the
/// range needs no operator.
#[tokio::test(start_paused = true)]
async fn an_operator_who_names_a_replica_ends_the_stop() {
    let _clock = virtual_clock::follow();
    for named in [C, A] {
        let (mut cluster, _) = Cluster::older_than_the_last_leader(None).await;
        for node in [A, B, C] {
            cluster.start(node);
        }
        tokio::time::sleep(LEASE).await;
        assert!([A, B, C].iter().all(|node| cluster.is_behind(*node)));
        cluster.attest(named);
        let led = cluster.leader_after(USED, 2 * SOON).await;
        let led = led.unwrap_or_else(|| panic!("no leader after naming {named}"));
        if named == C {
            assert_eq!((led.node, led.fencing_epoch), (C, USED + 1));
        }
        assert_ne!(led.node, A, "it lacks a record that was acknowledged");
        // As above.
        assert_eq!(cluster.replica(led.node).next_offset(), HELD, "{led:?}");
        tokio::time::sleep(NOTICED).await;
        assert!([A, B, C].iter().all(|node| !cluster.is_behind(*node)));

        cluster.send(led, A, RECORDS..HELD);
        cluster.kill(led.node).await;
        let next = cluster.leader_after(led.fencing_epoch, SOON).await;
        let next = next.expect("the other two are a majority");
        assert_eq!(next.committed_offset, Some(HELD), "{next:?}");
        cluster.stop_all().await;
    }
}

/// Records that were acknowledged at the end: from [`RECORDS`] up to this.
const ACKNOWLEDGED: u64 = RECORDS + 10;

impl Cluster {
    /// The epoch that `node` has for its record at `offset`, if it has one there.
    fn epoch_of_record(&self, node: usize, offset: u64) -> Option<u64> {
        let replica = self.replica(node);
        let history = replica.epoch_starts();
        let owner = history
            .iter()
            .rev()
            .find(|entry| entry.start_offset <= offset);
        owner
            .filter(|_| offset < replica.next_offset())
            .map(|entry| entry.epoch)
    }

    /// A replica that passes the runbook's checks: the epoch of the last record decides,
    /// and then the length of the log. The runbook also asks who led last and whether
    /// that one has its own disk still, which is not looked at here.
    fn by_the_runbook(&self) -> usize {
        let last = |node: &usize| {
            let end = self.replica(*node).next_offset();
            (self.epoch_of_record(*node, end - 1), end)
        };
        [A, B, C].into_iter().max_by_key(last).expect("three")
    }

    /// Metadata is put back from `older`. Every node is up, and the operator names one:
    /// `wrong`, or else the one of [`Self::by_the_runbook`]. Returns who leads then.
    async fn led_after_naming(
        &mut self,
        wrong: Option<usize>,
        older: &(Vec<u8>, u64),
        last: u64,
    ) -> Led {
        self.metadata.restore(older);
        self.led.lock().unwrap().clear();
        for node in [A, B, C] {
            self.start(node);
        }
        tokio::time::sleep(LEASE).await;
        assert!([A, B, C].iter().all(|node| self.is_behind(*node)));
        let named = wrong.unwrap_or_else(|| self.by_the_runbook());
        self.attest(named);
        let led = self.leader_after(last, 2 * SOON).await;
        let led = led.expect("a majority votes for the one that was named");
        assert_eq!(led.node, named);
        led
    }
}

/// KNOWN GAP, pinned and not wanted. It is why the runbook does not go by the longest
/// log. A led, and its last records reached nobody. B was elected with the vote of C. A
/// heard of that epoch and went down, and B and C acknowledged records where A has its
/// own. Every replica names the same epoch, and A has the longest log. If the operator
/// names A, it is elected and lacks what was acknowledged.
///
/// If a later version refuses that, this test fails, and the runbook can say so.
#[tokio::test(start_paused = true)]
async fn known_gap_the_longest_log_is_elected_without_acknowledged_records() {
    let _clock = virtual_clock::follow();
    for wrong in [Some(A), None] {
        let mut cluster = Cluster::led_once().await;
        let older = cluster.metadata.copy();
        cluster.start_follower(B, 0);
        cluster.start_follower(C, 0);
        cluster.start(A);
        let old = cluster.leader_after(FIRST, SOON).await.expect("a leader");
        assert_eq!((old.node, old.fencing_epoch), (A, USED), "precondition");
        cluster.send(old, A, RECORDS..ACKNOWLEDGED + 5);
        cluster.stop_all().await;

        cluster.start_follower(A, 0);
        cluster.start_follower(C, 0);
        cluster.start(B);
        let last = cluster.leader_after(USED, 2 * SOON).await;
        let last = last.expect("B and C are a majority");
        assert_eq!(last.node, B, "precondition");
        assert_eq!(cluster.highest_epoch(A), Some(last.fencing_epoch));
        cluster.kill(A).await;
        for node in [B, C] {
            cluster.send(last, node, RECORDS..ACKNOWLEDGED);
        }
        cluster.stop_all().await;

        let led = cluster
            .led_after_naming(wrong, &older, last.fencing_epoch)
            .await;
        for offset in RECORDS..ACKNOWLEDGED {
            let holds = cluster.epoch_of_record(led.node, offset) == Some(last.fencing_epoch);
            assert_eq!(holds, wrong.is_none(), "{offset} on {led:?}");
        }
        // A says that its own records there are the acknowledged ones. The right one can
        // begin lower: if only A votes for it, they have just the older records in common.
        // It holds the others all the same, as checked above.
        if wrong.is_some() {
            assert!(led.committed_offset >= Some(ACKNOWLEDGED), "{led:?}");
        }
        cluster.stop_all().await;
    }
}

/// KNOWN GAP, pinned and not wanted. It is why the runbook does not go by the highest
/// `known_epoch`, and has no replica started whose disk was put back. C led, and B and C
/// acknowledged records that A lacks. B stopped, and C was elected with the vote of A.
/// Then C's disk went back to an older copy. A names the highest epoch. If the operator
/// names A, the answer of C counts for it, and A is elected without what was acknowledged.
#[tokio::test(start_paused = true)]
async fn known_gap_the_highest_known_epoch_is_elected_without_acknowledged_records() {
    const ON_A: u64 = RECORDS + 5;
    let _clock = virtual_clock::follow();
    for wrong in [Some(A), None] {
        let mut cluster = Cluster::led_once().await;
        let older = cluster.metadata.copy();
        let older_disk = cluster.disks[C].snapshot();
        cluster.start_follower(A, 0);
        cluster.start_follower(B, 0);
        cluster.start(C);
        let led = cluster.leader_after(FIRST, SOON).await.expect("a leader");
        assert_eq!((led.node, led.fencing_epoch), (C, USED), "precondition");
        for (node, end) in [(C, ACKNOWLEDGED), (B, ACKNOWLEDGED), (A, ON_A)] {
            cluster.send(led, node, RECORDS..end);
        }
        cluster.stop_all().await;

        cluster.start_follower(A, 0);
        cluster.start(C);
        let last = cluster.leader_after(USED, 2 * SOON).await;
        let last = last.expect("A and C are a majority");
        assert_eq!(last.node, C, "precondition");
        assert_eq!(cluster.highest_epoch(A), Some(last.fencing_epoch));
        cluster.stop_all().await;
        cluster.disks[C] = SimStorage::new();
        cluster.disks[C].restore(&older_disk);

        let led = cluster
            .led_after_naming(wrong, &older, last.fencing_epoch)
            .await;
        let end = if wrong.is_some() { ON_A } else { ACKNOWLEDGED };
        assert_eq!(cluster.replica(led.node).next_offset(), end, "{led:?}");
        cluster.stop_all().await;
    }
}

/// The operator had named C before C led, so its word was used up by then, and the
/// older copy has it unused again. It does not count, also if the operator's clock was
/// ahead and it looks newer than the stop. The same word given anew does.
#[tokio::test(start_paused = true)]
async fn an_attestation_that_came_back_with_the_copy_does_not_end_the_stop() {
    let _clock = virtual_clock::follow();
    for ahead_ms in [0, 3_600_000] {
        let given_at = wall_ms() + ahead_ms;
        let (mut cluster, _) = Cluster::older_than_the_last_leader(Some(given_at)).await;
        for node in [A, B, C] {
            cluster.start(node);
        }
        cluster.stays_stopped(C).await;
        cluster.attest(C);
        let led = cluster.leader_after(USED, SOON).await;
        let led = led.expect("the replica the operator named");
        assert_eq!((led.node, led.fencing_epoch), (C, USED + 1));
        cluster.stop_all().await;
    }
}

/// A and B have both heard a number that only C names, and the operator stops C. The
/// first of them to ask again leads. The other one follows it and would not ask any
/// more on its own account, and it must not say for ever that metadata is behind. The
/// number is from C's history, or from its configuration while A and B do not hear each
/// other.
#[tokio::test(start_paused = true)]
async fn nodes_that_only_heard_a_number_go_on_when_its_replica_is_stopped() {
    const THEIRS: u64 = FIRST + 4;
    let _clock = virtual_clock::follow();
    for from_the_configuration in [false, true] {
        let mut cluster = Cluster::led_once().await;
        if from_the_configuration {
            *cluster.unheard.lock().unwrap() = vec![(A, B), (B, A)];
            cluster.configured_epoch = THEIRS;
        } else {
            cluster.adopted(C, THEIRS);
        }
        cluster.start_follower(C, 0);
        cluster.configured_epoch = 0;
        cluster.start(A);
        // Not at the same moment: the one that asks second sees the other's lease.
        tokio::time::sleep(CONFIG.poll_interval / 2).await;
        cluster.start(B);
        for node in [A, B] {
            cluster.stays_stopped(node).await;
        }

        cluster.kill(C).await;
        cluster.unheard.lock().unwrap().clear();
        let led = cluster.goes_on_above(FIRST, &[A, B]).await;
        assert_eq!(led.fencing_epoch, FIRST + 1);
        cluster.stop_all().await;
    }
}

/// A has heard C's number, and B does not hear C. So B takes an epoch, and A gives it
/// no vote for as long as C names the number to A. B comes to that again now and then,
/// as any node does that is refused. When C is stopped the range goes on.
#[tokio::test(start_paused = true)]
async fn a_node_that_heard_a_number_gives_no_vote_while_it_hears_it() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    cluster.adopted(C, FIRST + 50);
    cluster.start_watcher(C);
    cluster.start(A);
    cluster.stays_stopped(A).await;

    cluster.unheard.lock().unwrap().push((B, C));
    cluster.start(B);
    assert_eq!(cluster.leader_after(FIRST, LONG).await, None);
    let taken = cluster.granted() - FIRST;
    println!("B took {taken} epochs in {LONG:?}");
    assert!((1..=10).contains(&taken), "B took {taken} epochs");
    assert!(cluster.is_behind(A) && !cluster.lease_view_is_active(A));

    cluster.kill(C).await;
    cluster.goes_on_above(FIRST, &[A, B]).await;
}

/// A followed B, and B is gone. A hears C's number when it asks for the lease, and takes
/// no more records from that moment on. It does not wait for its next round.
#[tokio::test(start_paused = true)]
async fn a_node_that_hears_a_number_takes_no_more_records_at_once() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    cluster.adopted(C, FIRST + 4);
    cluster.grant_to_the_unreachable(B);
    cluster.start(A);
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    cluster.start_follower(C, 0);
    let until = Instant::now() + SOON;
    let mut took_records = false;
    while !cluster.is_behind(A) {
        took_records = cluster.lease_view_is_active(A);
        assert!(Instant::now() < until, "A did not hear it");
        tokio::time::sleep(CONFIG.poll_interval / 20).await;
    }
    assert!(took_records, "precondition: it followed B until then");
    assert!(!cluster.lease_view_is_active(A));
}

/// Metadata answers now and then, and has the range with B. A node that could not read it
/// looks again before its next round is due, and adopts what it sees. Not one that has
/// stopped.
#[tokio::test(start_paused = true)]
async fn a_look_between_two_rounds_does_not_follow_older_metadata() {
    // As by default. Where the rounds are closer than the looks there are no looks.
    const POLL: Duration = Duration::from_secs(2);
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    cluster.config = LeaseAgentConfig {
        lease_duration: Duration::from_secs(15),
        renew_interval: Duration::from_secs(5),
        poll_interval: POLL,
    };
    cluster.adopted(C, FIRST + 4);
    cluster.start_follower(C, 0);
    cluster.start(A);
    tokio::time::sleep(CONFIG.poll_interval).await;
    assert!(cluster.is_behind(A), "precondition");
    operator_grants(&cluster, B).await;
    for round in 0..50 {
        cluster.metadata.cut_off(true);
        // So that the cut meets the rounds of A at another point each time.
        tokio::time::sleep(POLL * 11 / 10).await;
        cluster.metadata.cut_off(false);
        for _ in 0..40 {
            tokio::time::sleep(POLL / 20).await;
            assert!(!cluster.lease_view_is_active(A), "round {round}");
        }
    }
    assert!(cluster.is_behind(A));
}

/// The replica with the number comes back while A leads and B follows. It is of no use to
/// either of them, and that is all: A keeps its epoch, and B takes its records, says
/// nothing of older metadata and gives its vote, once that replica is stopped again. The
/// number is from C's history or from its configuration.
#[tokio::test(start_paused = true)]
async fn a_replica_with_a_wrong_number_does_not_disturb_a_range_that_has_a_leader() {
    const THEIRS: u64 = FIRST + 4;
    let _clock = virtual_clock::follow();
    for from_the_configuration in [false, true] {
        let mut cluster = Cluster::led_once().await;
        cluster.start(B);
        cluster.start(A);
        let led = cluster.leader_after(FIRST, SOON).await.expect("a leader");
        let (leader, follower) = (led.node, A + B - led.node);

        if from_the_configuration {
            cluster.configured_epoch = THEIRS;
        } else {
            cluster.adopted(C, THEIRS);
        }
        cluster.start(C);
        cluster.configured_epoch = 0;
        for end in RECORDS..RECORDS + 80 {
            tokio::time::sleep(LEASE / 8).await;
            for node in [leader, follower] {
                assert!(!cluster.is_behind(node), "node {node} at {end}");
                assert!(cluster.lease_view_is_active(node), "node {node} at {end}");
                cluster.send(led, node, end..end + 1);
            }
        }
        assert_eq!(cluster.granted(), led.fencing_epoch, "the leader goes on");
        assert_eq!(cluster.is_behind(C), !from_the_configuration);

        cluster.kill(C).await;
        cluster.restart_the_leader(led).await;
        assert!(!cluster.is_behind(leader) && !cluster.is_behind(follower));
        cluster.stop_all().await;
    }
}

/// What a node that has stopped costs metadata, for its own number, for one it heard,
/// and as a follower: whether the range was led is asked once and in small, and after
/// that the lease and the operator's word, less often than a poll.
#[tokio::test(start_paused = true)]
async fn a_node_that_has_stopped_asks_metadata_for_little() {
    let _clock = virtual_clock::follow();
    for (node, follows) in [(C, false), (A, false), (B, true)] {
        let (mut cluster, _) = Cluster::older_than_the_last_leader(None).await;
        if node == A {
            cluster.start_follower(C, 0);
        }
        *cluster.metadata.asked.lock().unwrap() = Asked::default();
        if follows {
            cluster.start_watcher(node);
        } else {
            cluster.start(node);
        }
        tokio::time::sleep(LEASE).await;
        assert!(cluster.is_behind(node), "precondition");
        let asked = std::mem::take(&mut *cluster.metadata.asked.lock().unwrap());
        assert_eq!((asked.grants, asked.grants_at_once), (1, 8), "{asked:?}");

        // 4 polls each, by up to a quarter more or less.
        tokio::time::sleep(600 * CONFIG.poll_interval).await;
        let asked = *cluster.metadata.asked.lock().unwrap();
        println!("node {node}: {asked:?}");
        assert!((119..=201).contains(&asked.leases), "{asked:?}");
        let attestations = if follows { 0 } else { asked.leases };
        assert!(asked.attestations.abs_diff(attestations) <= 1, "{asked:?}");
        assert_eq!(asked.grants, 0, "{asked:?}");
        assert!(cluster.is_behind(node));
        cluster.stop_all().await;
    }
}

/// The second copy is from before the first promotion. The nodes stopped in metadata that
/// had one, and that no longer says anything: they ask again, and go on above what the
/// replicas know.
#[tokio::test(start_paused = true)]
async fn nodes_that_stopped_see_that_a_second_copy_has_no_promotion() {
    let _clock = virtual_clock::follow();
    let (mut cluster, _) = Cluster::older_than_the_last_leader(None).await;
    let never_led = Metadata::with_the_range().copy();
    cluster.start_watcher(B);
    tokio::time::sleep(LEASE).await;
    assert!(cluster.is_behind(B), "precondition");
    let older = cluster.metadata.copy();
    cluster.metadata.restore(&never_led);
    tokio::time::sleep(NOTICED).await;
    assert!(!cluster.is_behind(B));

    cluster.metadata.restore(&older);
    cluster.start(C);
    tokio::time::sleep(LEASE).await;
    assert!(cluster.is_behind(B) && cluster.is_behind(C), "precondition");
    cluster.metadata.restore(&never_led);
    let led = cluster.leader_after(0, 2 * SOON).await.expect("a leader");
    assert_eq!((led.node, led.fencing_epoch), (C, USED + 1));
    tokio::time::sleep(NOTICED).await;
    assert!(!cluster.is_behind(B) && !cluster.is_behind(C));
}

/// C's answer comes late, and A has enough without it. A has heard its number before,
/// so it waits for C and does not take the silence for an answer.
#[tokio::test(start_paused = true)]
async fn a_late_answer_does_not_take_a_number_back() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    cluster.adopted(C, FIRST + 4);
    cluster.start_follower(B, 0);
    cluster.start_follower(C, 0);
    cluster.start(A);
    tokio::time::sleep(CONFIG.poll_interval / 2).await;
    assert!(cluster.is_behind(A), "precondition");
    *cluster.slow.lock().unwrap() = Some(C);
    cluster.stays_stopped(A).await;
}

/// Metadata is put back a second time, under nodes that run. The operator had named C
/// before C led, so that word was used up, and the second copy has it unused. It was not
/// there when C stopped, and it does not count all the same: it is older than the stop.
/// If the operator's clock was ahead it does not look older, and then metadata's applied
/// index tells, which went back.
#[tokio::test(start_paused = true)]
async fn an_attestation_that_comes_with_a_second_copy_does_not_end_the_stop() {
    let _clock = virtual_clock::follow();
    for clock_was_ahead in [false, true] {
        let mut cluster = Cluster::led_once().await;
        let first_copy = cluster.metadata.copy();
        let ahead = if clock_was_ahead { 3_600_000 } else { 0 };
        cluster.attest_at(C, wall_ms() + ahead);
        let second_copy = cluster.metadata.copy();
        cluster.start_follower(B, 0);
        cluster.start(C);
        let led = cluster.leader_after(FIRST, SOON).await.expect("C");
        assert_eq!((led.node, led.fencing_epoch), (C, USED), "precondition");
        let left = |state: &MetaStateMachine, _| state.promotion_attestation(TOPIC, RANGE).cloned();
        assert_eq!(cluster.metadata.read(left), None, "precondition");
        cluster.stop_all().await;

        cluster.metadata.restore(&first_copy);
        cluster.led.lock().unwrap().clear();
        if clock_was_ahead {
            // What else happened in the cluster since.
            cluster.metadata.applied.lock().unwrap().index += 9;
        }
        for node in [A, B, C] {
            cluster.start(node);
        }
        cluster.stays_stopped(C).await;
        cluster.metadata.restore(&second_copy);
        cluster.stays_stopped(C).await;

        cluster.attest(C);
        let led = cluster.leader_after(USED, SOON).await;
        let led = led.expect("the replica the operator named");
        assert_eq!((led.node, led.fencing_epoch), (C, USED + 1));
        cluster.stop_all().await;
    }
}

/// C was named after it had stopped, and led. Before it reads metadata again, that is
/// put back from a copy made between the operator's word and its use. The word is used
/// up, and C knows it. A range of one leads in the round in which it takes the lease, so
/// there nothing else has told it.
#[tokio::test(start_paused = true)]
async fn an_attestation_that_was_used_does_not_count_again() {
    let _clock = virtual_clock::follow();
    for alone in [false, true] {
        let (mut cluster, _) = Cluster::older_than_the_last_leader(None).await;
        if alone {
            cluster.members = vec![C];
            cluster.start_agent(C, None);
        } else {
            for node in [A, B, C] {
                cluster.start(node);
            }
        }
        tokio::time::sleep(LEASE).await;
        assert!(cluster.is_behind(C), "precondition");
        cluster.attest(C);
        let unused = cluster.metadata.copy();
        let led = cluster.leader_after(USED, SOON).await;
        let led = led.expect("the replica the operator named");
        assert_eq!((led.node, led.fencing_epoch), (C, USED + 1));
        cluster.metadata.restore(&unused);
        tokio::time::sleep(LEASE).await;
        cluster.led.lock().unwrap().clear();
        cluster.stays_stopped(C).await;
        cluster.stop_all().await;
    }
}

/// The older copy has the range with B, by an operator's lease that never ends. The
/// node that is named, for its own number or for one it heard, follows B as little as
/// before, and takes nothing. Once the lease is given back it goes on.
#[tokio::test(start_paused = true)]
async fn a_named_node_waits_for_the_end_of_an_operators_lease() {
    const THEIRS: u64 = FIRST + 4;
    let _clock = virtual_clock::follow();
    for named in [C, A] {
        let mut cluster = Cluster::led_once().await;
        cluster.adopted(C, THEIRS);
        cluster.start(C);
        cluster.start(A);
        tokio::time::sleep(LEASE).await;
        operator_grants(&cluster, B).await;
        cluster.attest(named);
        tokio::time::sleep(CONFIG.poll_interval).await;
        assert_eq!(cluster.leader_after(FIRST, LONG).await, None);
        assert_eq!(cluster.granted(), FIRST + 1, "B's");
        assert!(cluster.is_behind(named));
        assert!(!cluster.lease_view_is_active(named), "{named} follows B");

        let (_, answer) = cluster.metadata.apply(&MetadataCommand::ReleaseRangeLease {
            env: CommandEnvelope {
                request_id: Uuid::new_v4(),
                issued_at_ms: wall_ms(),
            },
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            expected_fencing_epoch: FIRST + 1,
        });
        assert!(
            !matches!(answer, MetadataResponse::Rejected(_)),
            "{answer:?}"
        );
        let led = cluster.goes_on_above(THEIRS, &[A, C]).await;
        assert_eq!((led.node, led.fencing_epoch), (named, THEIRS + 1));
        cluster.stop_all().await;
    }
}

/// Metadata is further behind than a node climbs on its own account. One that an
/// operator named goes on, a bounded number of epochs in a round, and does not wait for
/// the end of its own leases on the way. So does a range of one, which has nobody else
/// who could lead. In the last case nobody led under a lease, so that no node stops for
/// older metadata, and the distance alone is in the way. Where it did stop, it says so
/// until it is above the number.
#[tokio::test(start_paused = true)]
async fn a_named_node_climbs_as_far_as_it_takes() {
    const FAR: u64 = FIRST + 600;
    /// What a node climbs on its own account, and one it can lead at.
    const A_ROUND: u64 = 256 + 1;
    let _clock = virtual_clock::follow();
    for (alone, was_led) in [(true, true), (false, true), (false, false)] {
        let mut cluster = if was_led {
            Cluster::led_once().await
        } else {
            Cluster::led_without_a_record().await
        };
        cluster.led.lock().unwrap().clear();
        if alone {
            cluster.members = vec![A];
            cluster.adopted(A, FAR);
            cluster.start_agent(A, None);
        } else {
            for node in [B, C] {
                cluster.adopted(node, FAR);
            }
            for node in [A, B, C] {
                cluster.start(node);
            }
        }
        let before = cluster.granted();
        assert_eq!(cluster.leader_after(before, 2 * LEASE).await, None);
        assert_eq!(cluster.granted(), before, "nobody was named");

        cluster.attest(A);
        let (since, mut last) = (Instant::now(), before);
        let led = loop {
            let led = cluster.led.lock().unwrap().last().copied();
            let now = cluster.granted();
            assert!(now - last <= A_ROUND, "{} epochs in a round", now - last);
            last = now;
            assert!(cluster.is_behind(A) == was_led || now >= FAR, "at {now}");
            if let Some(led) = led {
                break led;
            }
            assert!(since.elapsed() < LEASE, "at {now}: {alone} {was_led}");
            tokio::time::sleep(CONFIG.poll_interval / 10).await;
        };
        assert_eq!((led.node, led.fencing_epoch), (A, FAR + 1));
        cluster.stop_all().await;
    }
}

/// Metadata answers for the lease and not for the promotions, so a node cannot tell
/// whether the range was led. It waits for that answer and takes nothing.
#[tokio::test(start_paused = true)]
async fn a_node_that_cannot_read_the_promotions_takes_no_epoch() {
    let _clock = virtual_clock::follow();
    let (mut cluster, _) = Cluster::older_than_the_last_leader(None).await;
    let silent = &cluster.metadata.tells_no_grants;
    silent.store(true, Ordering::SeqCst);
    for node in [A, B, C] {
        cluster.start(node);
    }
    assert_eq!(cluster.leader_after(FIRST, LONG).await, None);
    assert_eq!(cluster.granted(), FIRST);
    let silent = &cluster.metadata.tells_no_grants;
    silent.store(false, Ordering::SeqCst);
    cluster.stays_stopped(A).await;
}

/// A range with one replica has only its own history to go by. It stops while it
/// leads, and an operator ends that as well. Then it takes epochs until one is above
/// its own history, or its records would be filed under an epoch they do not have. It
/// does not go on under a lease of its own that is below that either.
#[tokio::test(start_paused = true)]
async fn a_range_of_one_stops_and_goes_on_above_its_own_history() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::new();
    cluster.members = vec![A];
    cluster.start_agent(A, None);
    let mut led = cluster.leader_after(0, LEASE).await.expect("it is alone");
    cluster.send(led, A, 0..RECORDS);
    let older = cluster.metadata.copy();
    for _ in 0..2 {
        cluster.kill(A).await;
        tokio::time::sleep(2 * LEASE).await;
        assert!(!cluster.is_behind(A));
        cluster.start_agent(A, None);
        let next = cluster.leader_after(led.fencing_epoch, SOON).await;
        led = next.expect("it is alone");
    }
    let used = led.fencing_epoch;
    assert_eq!(used, FIRST + 2, "precondition");

    cluster.metadata.restore(&older);
    tokio::time::sleep(CONFIG.renew_interval + CONFIG.poll_interval).await;
    assert!(cluster.is_behind(A) && !cluster.lease_view_is_active(A));
    cluster.led.lock().unwrap().clear();
    cluster.stays_stopped(A).await;
    assert_eq!(cluster.grant_to_the_unreachable(A), FIRST + 1);
    cluster.attest(A);
    let led = cluster.leader_after(FIRST, SOON).await;
    let led = led.expect("the replica the operator named");
    assert_eq!(led.fencing_epoch, used + 1);
    cluster.send(led, A, RECORDS..HELD);
    let history = cluster.replica(A).epoch_starts();
    assert_eq!(history.last().map(|last| last.epoch), Some(used + 1));
    assert!(!cluster.replica(A).epoch_history_broken());
}

/// B has a number from before the range had leases, and the others do not. The first
/// leader under a lease is above it all the same. If it were not, B's history would
/// look newer than metadata from then on, and stop every later candidate.
#[tokio::test(start_paused = true)]
async fn the_first_leader_is_above_a_number_that_only_one_replica_has() {
    const THEIRS: u64 = FIRST + 3;
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_without_a_record().await;
    let noted = cluster.notes_a_stop();
    cluster.adopted(B, THEIRS);
    for node in [A, B, C] {
        cluster.start(node);
    }
    let led = cluster.leader_after(FIRST, SOON).await.expect("a leader");
    assert_eq!(led.fencing_epoch, THEIRS + 1);
    cluster.kill(led.node).await;
    let next = cluster.leader_after(led.fencing_epoch, SOON).await;
    assert!(next.is_some(), "the other two are a majority");
    assert!(!noted.load(Ordering::SeqCst));
}

/// Another node is granted the lease after the candidate has read it, and the
/// replicas follow that grant before they answer. That is no older metadata.
#[tokio::test(start_paused = true)]
async fn a_grant_between_the_read_and_the_answers_is_no_older_metadata() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    let noted = cluster.notes_a_stop();
    cluster.start_follower(B, 0);
    cluster.start_follower(C, 0);
    let metadata = Arc::clone(&cluster.metadata);
    let replicas = Arc::clone(&cluster.replicas);
    *cluster.meanwhile.lock().unwrap() = Some(Box::new(move || {
        let epoch = metadata.grant(node_id(C));
        for node in [B, C] {
            let replica = up(&replicas, node).expect("it is up");
            let view = replica.meta_fencing_epoch();
            view.observe_holder(epoch, node_id(C));
            replica.adopt_fencing_epoch(epoch);
            view.set(epoch);
        }
    }));
    cluster.start(A);
    tokio::time::sleep(CONFIG.poll_interval / 2).await;
    assert!(cluster.meanwhile.lock().unwrap().is_none(), "precondition");
    assert_eq!(cluster.granted(), USED, "precondition: C's, and A got none");
    let led = cluster.leader_after(USED, 2 * SOON).await;
    let led = led.expect("C's lease has run out");
    assert_eq!((led.node, led.fencing_epoch), (A, USED + 1));
    assert!(!noted.load(Ordering::SeqCst));
}

/// A `fencing_epoch` above metadata's in the configuration of every node is no grant,
/// and they climb above it. One that only B has is not told apart from a later leader
/// while C is missing. C ends that.
#[tokio::test(start_paused = true)]
async fn an_epoch_from_the_configuration_is_no_older_metadata() {
    const CONFIGURED: u64 = FIRST + 4;
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    let noted = cluster.notes_a_stop();
    cluster.configured_epoch = CONFIGURED;
    for node in [A, B, C] {
        cluster.start(node);
    }
    let led = cluster.leader_after(FIRST, SOON).await.expect("a leader");
    assert_eq!(led.fencing_epoch, CONFIGURED + 1);
    tokio::time::sleep(2 * LEASE).await;
    assert!(!noted.load(Ordering::SeqCst));
    cluster.stop_all().await;

    let mut cluster = Cluster::led_once().await;
    cluster.configured_epoch = CONFIGURED;
    cluster.start_follower(B, 0);
    cluster.configured_epoch = 0;
    cluster.start(A);
    cluster.stays_stopped(A).await;
    cluster.start_follower(C, 0);
    let led = cluster.leader_after(FIRST, LEASE).await;
    let led = led.expect("a leader in the round that hears C");
    assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 1));
    assert!(!cluster.is_behind(A));
}

/// An operator grants the lease past the agents, and the next leader comes after it.
#[tokio::test(start_paused = true)]
async fn an_operators_grant_is_no_older_metadata() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    let noted = cluster.notes_a_stop();
    operator_grants(&cluster, B).await;
    for node in [A, B, C] {
        cluster.start(node);
    }
    let led = cluster.leader_after(FIRST, SOON).await.expect("B has it");
    assert_eq!((led.node, led.fencing_epoch), (B, USED));
    tokio::time::sleep(2 * LEASE).await;
    assert!(!noted.load(Ordering::SeqCst));
}

/// The changes a range lives through: leaders that are killed, a replica whose disk
/// is a copy of another's, one that is replaced by an empty disk, a restart of all.
/// Nobody finds metadata behind in any of them, also among replicas of an older
/// release, and the range has a leader after each.
#[tokio::test(start_paused = true)]
async fn nothing_in_the_life_of_a_range_looks_like_older_metadata() {
    let _clock = virtual_clock::follow();
    for says in [Says::Everything, Says::NoNumber] {
        let mut cluster = Cluster::new();
        for node in [A, B, C] {
            cluster.says(node, says);
        }
        let noted = cluster.notes_a_stop();
        let mut led = cluster.led_first_by(A).await;
        let mut end = 0;
        for round in 0..6 {
            for node in [A, B, C] {
                cluster.send(led, node, end..end + 1);
            }
            end += 1;
            let gone = led.node;
            let copied = cluster.disks[(gone + 1) % 3].snapshot();
            cluster.kill(gone).await;
            if round == 3 {
                cluster.stop_all().await;
                for node in [(gone + 1) % 3, (gone + 2) % 3] {
                    cluster.start(node);
                }
            }
            let next = cluster.leader_after(led.fencing_epoch, 2 * SOON).await;
            led = next.unwrap_or_else(|| panic!("no leader in round {round}"));
            assert_eq!(led.committed_offset, Some(end), "round {round}");
            if round % 2 == 1 {
                cluster.disks[gone] = SimStorage::new();
                cluster.disks[gone].restore(&copied);
            }
            cluster.start(gone);
            tokio::time::sleep(2 * CONFIG.poll_interval).await;
        }
        let empty = (led.node + 1) % 3;
        cluster.kill_and_replace_the_disk(empty).await;
        cluster.start(empty);
        tokio::time::sleep(2 * LEASE).await;
        assert_eq!(cluster.granted(), led.fencing_epoch, "the leader goes on");
        assert!(!noted.load(Ordering::SeqCst), "{says:?}");
        cluster.stop_all().await;
    }
}
