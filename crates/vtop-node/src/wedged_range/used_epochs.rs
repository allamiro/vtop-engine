//! A node does not lead under an epoch that replicas of the range know already.
//!
//! Metadata that was restored from an older copy grants epochs a second time.
//! The replicas still know them, so a node asks them before it campaigns, and
//! leads above what they name. Here metadata is that older copy, or the replicas
//! hold epochs that it never granted, which is the same to it.

use super::*;
use std::path::Path;

const A: usize = 0;
const B: usize = 1;
const C: usize = 2;
const LEASE: Duration = CONFIG.lease_duration;
/// Long enough for every wait before the first campaign, and none after it.
const SOON: Duration = Duration::from_secs(4 * LEASE.as_secs());
/// Longer than the first blind campaign would take.
const LONG: Duration = Duration::from_secs(2 * BLIND_CAMPAIGN_FIRST.as_secs());
/// The epoch of the first leader, and metadata's in the older copy.
const FIRST: u64 = 1;

impl Metadata {
    /// A copy of the whole state, as a backup of the voters' directories is.
    fn copy(&self) -> (Vec<u8>, u64) {
        self.read(|state, index| (state.encode_snapshot().expect("a copy"), index))
    }

    fn restore(&self, (state, index): &(Vec<u8>, u64)) {
        *self.applied.lock().unwrap() = Applied {
            state: MetaStateMachine::decode_snapshot(state).expect("the copy is whole"),
            index: *index,
        };
    }
}

impl Cluster {
    /// A led at [`FIRST`] and every replica holds its records. Nobody is up, and
    /// the lease has run out.
    async fn led_once() -> Self {
        let mut cluster = Self::new();
        cluster.start_follower(B, 0);
        cluster.start_follower(C, 0);
        cluster.start(A);
        let first = cluster.leader_after(0, SOON).await.expect("a leader");
        assert_eq!((first.node, first.fencing_epoch), (A, FIRST));
        for node in [A, B, C] {
            cluster.send(first, node, 0..RECORDS);
        }
        cluster.stop_all().await;
        cluster
    }

    async fn stop_all(&mut self) {
        for node in [A, B, C] {
            self.kill(node).await;
        }
        tokio::time::sleep(2 * LEASE).await;
    }

    /// Have the history of `node`, which is down, end with `epoch`, as after a
    /// leader that wrote nothing.
    fn adopted(&self, node: usize, epoch: u64) {
        let mut history = self.history_of(node);
        history.record(epoch, RECORDS).unwrap();
    }

    /// Have `node`, which is down, know `epoch` only from the leader that was
    /// catching it up, as a fence leaves it.
    fn heard_of(&self, node: usize, epoch: u64) {
        let mut history = self.history_of(node);
        let mut leader = history.entries().to_vec();
        leader.push(EpochStart {
            epoch,
            start_offset: RECORDS + 1,
        });
        assert!(history
            .take_leader_lineage(epoch, &leader, RECORDS, 0)
            .unwrap());
    }

    fn history_of(&self, node: usize) -> FencingEpochJournal {
        let path = Path::new(DATA_DIR).join("fencing-epochs");
        FencingEpochJournal::open_in(&self.disks[node].env(SEED), path).unwrap()
    }

    /// [`Self::heard_of`], and the file that says so can no longer be read.
    fn cannot_tell_from_now_on(&self, node: usize) {
        self.heard_of(node, FIRST + 1);
        let file = Path::new(DATA_DIR).join("fencing-epochs.leader");
        let bytes = self.disks[node].env(SEED).storage.read(&file).unwrap();
        self.disks[node].corrupt(&file, bytes.len() - 1, 0x40);
    }

    fn highest_epoch(&self, node: usize) -> Option<u64> {
        self.replica(node).known_epochs().highest_epoch
    }

    fn says(&self, node: usize, says: Says) {
        self.says.lock().unwrap()[node] = says;
    }

    fn granted(&self) -> u64 {
        self.metadata.range().fencing_epoch
    }

    /// The range stays without a leader, no epoch is taken for it, and the
    /// metrics say so.
    async fn nobody_campaigns(&self, node: usize) {
        let before = self.granted();
        assert_eq!(self.leader_after(before, LONG).await, None);
        assert_eq!(self.granted(), before, "an epoch nobody can lead at");
        assert!(self.refusals[node].campaign_withheld());
        assert!(self.refused() > 0);
    }
}

/// The three steps to two different records under one epoch. A leads a second
/// time with the vote of C, which is behind, so C's history does not name the
/// epoch: only the file with the leader's history does. A writes records that
/// reach nobody. Metadata is restored from a copy that lacks this epoch, and B
/// leads. Had it been under the same epoch, A's log would look like B's and be
/// the longer one, and A would take the range from C, which holds what B
/// acknowledged.
#[tokio::test(start_paused = true)]
async fn an_epoch_that_only_the_leaders_history_names_is_not_used_again() {
    let _clock = virtual_clock::follow();
    const BEHIND: u64 = RECORDS - 2;
    let mut cluster = Cluster::new();
    cluster.start_follower(B, 0);
    cluster.start_follower(C, 0);
    cluster.start(A);
    let first = cluster.leader_after(0, SOON).await.expect("a leader");
    cluster.send(first, A, 0..RECORDS);
    cluster.send(first, B, 0..RECORDS);
    cluster.send(first, C, 0..BEHIND);
    let copy = cluster.metadata.copy();

    cluster.stop_all().await;
    cluster.start_follower(C, 0);
    cluster.start(A);
    let second = cluster
        .leader_after(FIRST, SOON)
        .await
        .expect("A and C are a majority");
    let used = second.fencing_epoch;
    assert_eq!((second.node, used), (A, FIRST + 1));
    cluster.send(second, A, RECORDS..RECORDS + 3);
    cluster.stop_all().await;

    cluster.metadata.restore(&copy);
    // A's second time as the leader is older than the restore, and is not waited for.
    cluster.led.lock().unwrap().clear();
    cluster.start_follower(C, 0);
    let named = cluster.replica(C).epoch_starts();
    assert_eq!(named.last().map(|last| last.epoch), Some(FIRST));
    assert_eq!(cluster.highest_epoch(C), Some(used), "precondition");
    cluster.start(B);
    let third = cluster
        .leader_after(FIRST, SOON)
        .await
        .expect("B and C are a majority");
    assert_eq!((third.node, third.fencing_epoch), (B, used + 1));
    assert_eq!(cluster.refusals[B].unused_epochs(), 1);
    cluster.send(third, B, RECORDS..RECORDS + 2);
    cluster.send(third, C, BEHIND..RECORDS + 2);

    cluster.stop_all().await;
    cluster.start(C);
    cluster.start(A);
    let next = cluster
        .leader_after(third.fencing_epoch, 2 * SOON)
        .await
        .expect("A and C are a majority");
    assert_eq!(next.node, C, "it holds what B acknowledged");
    assert_eq!(cluster.replica(C).next_offset(), RECORDS + 2);
}

/// The replicas' histories need not agree for the question. A wrote records that
/// reached nobody and stopped; B led after it and stopped before it reached A.
/// With C gone, B asks A, whose history differs from its own. It campaigns all
/// the same, and its fence cuts what only A holds.
#[tokio::test(start_paused = true)]
async fn a_replica_with_records_nobody_acknowledged_still_says_which_epochs_it_knows() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::new();
    cluster.start_follower(C, 0);
    cluster.start_follower(B, 0);
    cluster.start(A);
    let first = cluster.leader_after(0, SOON).await.expect("a leader");
    for node in [A, B, C] {
        cluster.send(first, node, 0..RECORDS);
    }
    cluster.send(first, A, RECORDS..RECORDS + 5);
    cluster.stop_all().await;

    cluster.start_follower(C, 0);
    cluster.start(B);
    let second = cluster
        .leader_after(FIRST, SOON)
        .await
        .expect("B and C are a majority");
    cluster.send(second, B, RECORDS..RECORDS + 1);
    cluster.send(second, C, RECORDS..RECORDS + 1);
    cluster.start_follower(A, 0);
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    let differs = cluster.replica(A).epoch_starts();
    assert_eq!(
        differs.last(),
        Some(&EpochStart {
            epoch: second.fencing_epoch,
            start_offset: RECORDS + 5,
        }),
        "precondition: A files the epoch at its own end"
    );
    cluster.kill(B).await;
    cluster.kill(C).await;
    tokio::time::sleep(2 * LEASE).await;

    cluster.start(B);
    let led = cluster
        .leader_after(second.fencing_epoch, SOON)
        .await
        .expect("A votes for B once its own records are cut");
    assert_eq!((led.node, led.fencing_epoch), (B, second.fencing_epoch + 1));
    assert_eq!(cluster.replica(A).next_offset(), RECORDS);
}

/// A gap is climbed at once, one grant after the other, and up to the limit.
/// Beyond it nobody takes any.
#[tokio::test(start_paused = true)]
async fn a_node_climbs_above_what_a_majority_may_have_followed() {
    let _clock = virtual_clock::follow();
    for gap in [1, 100, 256, 257] {
        let mut cluster = Cluster::led_once().await;
        cluster.adopted(B, FIRST + gap);
        cluster.heard_of(C, FIRST + gap);
        cluster.start_follower(B, 0);
        cluster.start_follower(C, 0);
        cluster.start(A);
        if gap > 256 {
            cluster.nobody_campaigns(A).await;
            assert_eq!(cluster.granted(), FIRST);
            continue;
        }
        let led = cluster.leader_after(FIRST, SOON).await;
        let led = led.unwrap_or_else(|| panic!("no leader above a gap of {gap}"));
        assert_eq!((led.node, led.fencing_epoch), (A, FIRST + gap + 1));
        assert_eq!(cluster.refusals[A].unused_epochs(), gap);
        for node in [A, B, C] {
            cluster.send(led, node, RECORDS..RECORDS + 1);
        }
        // It holds the range as any leader does.
        tokio::time::sleep(4 * LEASE).await;
        assert_eq!(cluster.granted(), led.fencing_epoch);
        for node in [A, B, C] {
            cluster.kill(node).await;
        }
    }
}

/// One replica that names an epoch nobody had does not matter while the others
/// are up. While one of them is down it stops the range, also where it is the
/// only one that answers beside the node that asks: that epoch may have been
/// used. No epoch is taken meanwhile, and the range has a leader as soon as the
/// other is back.
#[tokio::test(start_paused = true)]
async fn one_wrong_number_counts_only_while_a_replica_is_missing() {
    const WRONG: u64 = 900;
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    cluster.adopted(B, WRONG);
    cluster.start_follower(B, 0);
    cluster.start_follower(C, 0);
    cluster.start(A);
    let led = cluster
        .leader_after(FIRST, SOON)
        .await
        .expect("A and C do not know that epoch");
    assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 1));

    cluster.stop_all().await;
    cluster.start_follower(B, 0);
    cluster.start(A);
    assert_eq!(cluster.highest_epoch(B), Some(WRONG), "precondition");
    cluster.nobody_campaigns(A).await;
    cluster.start_follower(C, 0);
    let led = cluster
        .leader_after(FIRST + 1, LEASE)
        .await
        .expect("a leader in the round that hears C");
    assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 2));
}

/// An operator's attestation does without the majority that could tell, and not
/// without an epoch above every one that is known. That holds as well when the
/// answer to a request is lost, and the node finds itself the holder of an epoch
/// it does not lead under.
#[tokio::test(start_paused = true)]
async fn an_attested_leader_takes_an_epoch_above_every_one_that_is_known() {
    const KNOWN: u64 = FIRST + 3;
    let _clock = virtual_clock::follow();
    for loses_an_answer in [false, true] {
        let mut cluster = Cluster::led_once().await;
        cluster.adopted(A, KNOWN);
        break_the_epoch_history(&cluster.disks[B].env(SEED));
        cluster.start_follower(B, 0);
        cluster.start(A);
        cluster.nobody_campaigns(A).await;
        assert_eq!(cluster.granted(), FIRST);

        let loses = &cluster.metadata.loses_a_grant;
        loses.store(loses_an_answer, Ordering::SeqCst);
        cluster.attest(A);
        let led = cluster
            .leader_after(FIRST, SOON)
            .await
            .expect("the replica the operator named");
        assert_eq!(led.node, A);
        assert_eq!(led.fencing_epoch, KNOWN + 1, "lost: {loses_an_answer}");
        for node in [A, B] {
            cluster.kill(node).await;
        }
    }
}

/// A replica that does not answer the question in time counts as not heard, also
/// if it would take the fence. When it answers, the range has a leader.
#[tokio::test(start_paused = true)]
async fn a_replica_that_is_too_slow_to_say_is_not_counted() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    cluster.adopted(B, FIRST + 1);
    cluster.says(B, Says::Nothing);
    cluster.start_follower(B, 0);
    cluster.start(A);
    cluster.nobody_campaigns(A).await;
    cluster.says(B, Says::Everything);
    let led = cluster
        .leader_after(FIRST, LEASE)
        .await
        .expect("a leader in the round that hears B");
    assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 2));
}

/// B and C followed an epoch that metadata has forgotten, and B lost its disk
/// since. An empty replica may have known any epoch, so C's word is enough.
#[tokio::test(start_paused = true)]
async fn a_replica_that_lost_its_disk_does_not_speak_against_an_epoch() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    cluster.adopted(C, FIRST + 1);
    cluster.kill_and_replace_the_disk(B).await;
    cluster.start_follower(B, 0);
    cluster.start_follower(C, 0);
    cluster.start(A);
    let led = cluster
        .leader_after(FIRST, SOON)
        .await
        .expect("A and C hold every record");
    assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 2));
}

/// A new range gets its first leader with one of three down, whose host does not
/// even refuse a connection. A `fencing_epoch` in the configuration is an epoch
/// the replicas know, so the first leader is above it.
#[tokio::test(start_paused = true)]
async fn a_new_range_gets_its_first_leader_with_one_of_three_down() {
    let _clock = virtual_clock::follow();
    for configured in [0, 1] {
        let mut cluster = Cluster::new();
        cluster.hosts_drop.store(true, Ordering::SeqCst);
        cluster.configured_epoch = configured;
        cluster.start_follower(B, 0);
        cluster.start(A);
        let led = cluster
            .leader_after(0, SOON)
            .await
            .expect("two of three are a majority");
        assert_eq!((led.node, led.fencing_epoch), (A, configured + 1));
        assert_eq!(cluster.refusals[A].unused_epochs(), configured);
        for node in [A, B] {
            cluster.kill(node).await;
        }
    }
}

/// B's file with its last leader's history is damaged, so it cannot tell which
/// epochs it knows, and C is down: there is no majority that can. Nobody has to
/// do more than start C. The next round has a leader.
#[tokio::test(start_paused = true)]
async fn a_replica_that_cannot_tell_is_waited_for_no_longer_than_the_missing_one() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    cluster.cannot_tell_from_now_on(B);
    cluster.start_follower(B, 0);
    cluster.start(A);
    assert_eq!(cluster.highest_epoch(B), None, "precondition");
    assert!(!cluster.replica(B).epoch_history_broken(), "precondition");
    cluster.nobody_campaigns(A).await;

    cluster.start_follower(C, 0);
    let led = cluster
        .leader_after(FIRST, LEASE)
        .await
        .expect("a leader in the round that hears C");
    assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 1));
}

/// A replica that cannot tell is asked again in every round, since the reason
/// may be over: a node between two roles, or a disk that has room again.
#[tokio::test(start_paused = true)]
async fn a_replica_that_cannot_tell_is_asked_again_each_round() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    cluster.says(B, Says::CannotTell);
    cluster.start_follower(B, 0);
    cluster.start(A);
    cluster.nobody_campaigns(A).await;
    cluster.says(B, Says::Everything);
    let led = cluster.leader_after(FIRST, LEASE).await;
    assert_eq!(led.map(|led| led.fencing_epoch), Some(FIRST + 1));
}

/// In a pair one number is enough: every epoch that was used had both. A damaged
/// file does not stop it, on either side.
#[tokio::test(start_paused = true)]
async fn a_pair_has_a_leader_while_one_of_the_two_cannot_tell() {
    let _clock = virtual_clock::follow();
    for damaged in [A, B] {
        let mut cluster = Cluster::led_once().await;
        cluster.record_set(0..2, 0);
        cluster.cannot_tell_from_now_on(damaged);
        cluster.adopted(A + B - damaged, FIRST + 1);
        cluster.start_follower(B, 0);
        cluster.start(A);
        let led = cluster
            .leader_after(FIRST, SOON)
            .await
            .unwrap_or_else(|| panic!("no leader with node {damaged} damaged"));
        assert_eq!(led.node, A);
        assert!(led.fencing_epoch > FIRST + 1, "{led:?}");
        for node in [A, B] {
            cluster.kill(node).await;
        }
    }
}

/// A replica that cannot tell and then leads can tell again, without a repair
/// and also after a restart. It counted as not heard when it asked, so nobody
/// had a majority at its epoch or above, whatever the damaged file named. That
/// does not hold if a replica of an older release was counted, whose number can
/// be too low.
#[tokio::test(start_paused = true)]
async fn a_replica_that_cannot_tell_can_again_once_it_leads() {
    let _clock = virtual_clock::follow();
    for older in [false, true] {
        let mut cluster = Cluster::led_once().await;
        cluster.cannot_tell_from_now_on(A);
        if older {
            cluster.says(B, Says::NoNumber);
        }
        cluster.start_follower(B, 0);
        cluster.start_follower(C, 0);
        cluster.start(A);
        assert_eq!(cluster.highest_epoch(A), None, "precondition");
        let led = cluster
            .leader_after(FIRST, SOON)
            .await
            .expect("the others can tell");
        assert_eq!(led.node, A);
        tokio::time::sleep(CONFIG.poll_interval).await;
        let expected = (!older).then_some(led.fencing_epoch);
        assert_eq!(cluster.highest_epoch(A), expected, "older: {older}");
        cluster.stop_all().await;
        cluster.start(A);
        assert_eq!(cluster.highest_epoch(A), expected, "older: {older}");
        cluster.kill(A).await;
    }
}

/// A node that holds records and has no history can prove no answer, so it asks
/// nobody and campaigns as it always did: only that finds an attestation. The
/// epoch it holds when the attestation comes was never checked, so it leads
/// under a later one, above what the other replica knows.
#[tokio::test(start_paused = true)]
async fn a_node_without_a_history_campaigns_and_uses_an_attestation_with_the_next_epoch() {
    const KNOWN: u64 = FIRST + 3;
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    break_the_epoch_history(&cluster.disks[A].env(SEED));
    cluster.heard_of(B, KNOWN);
    cluster.start_follower(B, 0);
    cluster.start(A);
    tokio::time::sleep(CONFIG.poll_interval).await;
    let unchecked = cluster.granted();
    assert_eq!(unchecked, FIRST + 1, "it campaigned");
    cluster.attest(A);
    let led = cluster
        .leader_after(FIRST, LONG)
        .await
        .expect("the replica the operator named");
    assert_eq!((led.node, led.fencing_epoch), (A, KNOWN + 1));
}

/// A node that is restarted within its own lease goes on under that grant only if
/// it has not led under it: metadata records one promotion for an epoch. If it has
/// led, it lets the lease run out, and asks and campaigns like any other.
#[tokio::test(start_paused = true)]
async fn a_node_restarted_within_its_lease_does_not_lead_twice_under_one_epoch() {
    let _clock = virtual_clock::follow();
    for had_led in [true, false] {
        let mut cluster = Cluster::led_once().await;
        cluster.start_follower(B, 0);
        cluster.start_follower(C, 0);
        let mut before = FIRST;
        if had_led {
            cluster.start(A);
            let led = cluster.leader_after(FIRST, SOON).await.expect("a leader");
            before = led.fencing_epoch;
            cluster.kill(A).await;
        } else {
            cluster.grant_to_the_unreachable(A);
        }
        assert_eq!(cluster.granted(), FIRST + 1, "precondition");
        cluster.start(A);
        let led = cluster
            .leader_after(before, 2 * SOON)
            .await
            .expect("it leads again");
        let expected = FIRST + 1 + u64::from(had_led);
        assert_eq!((led.node, led.fencing_epoch), (A, expected));
        for node in [A, B, C] {
            cluster.kill(node).await;
        }
    }
}
