//! A node does not lead under an epoch that replicas of the range know already.
//!
//! Metadata that was restored from an older copy grants epochs a second time.
//! The replicas still know them, so a node asks them before it campaigns, and
//! leads above what they name. Where metadata has a promotion of the range, a
//! number above its own stops the node instead ([`older_metadata`]). So most
//! clusters here have metadata without one ([`Cluster::led_without_a_record`]).

use super::*;
use std::path::Path;

/// Metadata that is older than the replicas.
mod older_metadata;
/// A node that is restarted while its own lease still runs.
mod own_lease;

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
    pub(super) fn copy(&self) -> (Vec<u8>, u64) {
        self.read(|state, index| (state.encode_snapshot().expect("a copy"), index))
    }

    /// The transitions of the range that metadata has from `epoch` on.
    pub(super) fn grants_from(&self, epoch: u64) -> Vec<AdminTransitionView> {
        let grants = self.read(|state, _| state.range_transitions(TOPIC, RANGE, epoch, 8));
        grants.into_iter().map(AdminTransitionView::from).collect()
    }

    pub(super) fn restore(&self, (state, index): &(Vec<u8>, u64)) {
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

    /// [`Self::led_once`], and metadata has the epoch and no promotion: as where a
    /// range was led before it had leases, or its metadata was made anew.
    async fn led_without_a_record() -> Self {
        let cluster = Self::led_once().await;
        cluster.metadata.restore(&Metadata::with_the_range().copy());
        assert_eq!(cluster.grant_to_the_unreachable(A), FIRST);
        tokio::time::sleep(2 * LEASE).await;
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

    /// How long the lease still runs.
    fn lease_ends_in(&self) -> Duration {
        let lease = self.metadata.range().lease.expect("a lease");
        let left = lease.expires_at_ms.expect("not an operator's") - wall_ms();
        Duration::from_millis(u64::try_from(left).expect("it runs"))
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
/// reach nobody. Metadata is restored from a copy that lacks this epoch. Nobody
/// leads until an operator names B. Had B led under the same epoch, A's log would
/// look like B's and be the longer one, and A would take the range from C, which
/// holds what B acknowledged.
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
    cluster.stays_stopped(B).await;
    cluster.attest(B);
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
///
/// A holds more, so B leaves it the lease first. A does not take it, and B waits
/// no longer than three polls.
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
        .leader_after(second.fencing_epoch, 8 * CONFIG.poll_interval)
        .await
        .expect("A votes for B once its own records are cut");
    assert_eq!((led.node, led.fencing_epoch), (B, second.fencing_epoch + 1));
    assert_eq!(cluster.replica(A).next_offset(), RECORDS);
}

/// The leader is gone and both others are up. The one with the shorter log cannot
/// be elected without the leader's vote. Whichever of them polls first, it leaves
/// the lease to the other, so the next epoch has a leader and no lease runs out in
/// between.
#[tokio::test(start_paused = true)]
async fn the_shorter_log_leaves_the_lease_of_a_lost_leader_to_the_longer_one() {
    let _clock = virtual_clock::follow();
    for polls_first in [B, C] {
        let mut cluster = Cluster::new();
        cluster.start_follower(B, 0);
        cluster.start_follower(C, 0);
        cluster.start(A);
        let first = cluster.leader_after(0, SOON).await.expect("a leader");
        for node in [A, B, C] {
            cluster.send(first, node, 0..RECORDS + 1);
        }
        for node in [A, C] {
            cluster.send(first, node, RECORDS + 1..RECORDS + 2);
        }
        for node in [polls_first, B + C - polls_first] {
            cluster.kill(node).await;
            cluster.start(node);
        }
        tokio::time::sleep(2 * CONFIG.poll_interval).await;
        assert_eq!(cluster.granted(), FIRST, "precondition: A leads");

        cluster.kill(A).await;
        let led = cluster
            .leader_after(FIRST, LEASE + 6 * CONFIG.poll_interval)
            .await
            .expect("B and C are a majority");
        assert_eq!((led.node, led.fencing_epoch), (C, FIRST + 1));
        for node in [B, C] {
            cluster.kill(node).await;
        }
    }
}

/// A holds more than B, and C holds no more, so B and C are enough. A answers
/// first, and B hears C as well before it decides. So it waits for nobody.
#[tokio::test(start_paused = true)]
async fn a_node_that_enough_others_can_elect_does_not_give_way() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    let first = *cluster.led.lock().unwrap().last().expect("A led");
    cluster.start_follower(A, 0);
    cluster.start_follower(C, 0);
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    cluster.send(first, A, RECORDS..RECORDS + 3);
    cluster.start(B);
    // A grant has to reach the others before they answer a fence at it.
    let at_once = 3 * CONFIG.poll_interval + CONFIG.poll_interval / 2;
    let led = cluster.leader_after(FIRST, at_once).await;
    let led = led.expect("a leader without a wait");
    assert_eq!((led.node, led.fencing_epoch), (B, FIRST + 1));
}

/// A was killed while its request was on the way. Its next process has heard that
/// the epoch was used, and is leaving the lease to the others, when the old request
/// is granted. It does not try to lead under that grant.
#[tokio::test(start_paused = true)]
async fn a_late_grant_is_held_against_what_the_replicas_said() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_without_a_record().await;
    let first = *cluster.led.lock().unwrap().last().expect("A led");
    for node in [B, C] {
        cluster.start_follower(node, 0);
        tokio::time::sleep(CONFIG.poll_interval).await;
        cluster.send(first, node, RECORDS..RECORDS + 1);
        cluster.kill(node).await;
        let mut history = cluster.history_of(node);
        history.record(FIRST + 1, RECORDS + 1).unwrap();
        cluster.start_follower(node, 0);
    }
    cluster.start(A);
    tokio::time::sleep(CONFIG.poll_interval / 2).await;
    assert_eq!(cluster.granted(), FIRST, "precondition: A gives way");
    assert_eq!(cluster.grant_to_the_unreachable(A), FIRST + 1);
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    let grants = cluster.metadata.grants_from(FIRST + 1);
    assert!(
        matches!(grants[0].outcome, vtop_meta::TransitionOutcome::Pending),
        "A tried to lead under it: {grants:?}"
    );
}

/// A gap is climbed at once, one grant after the other, and up to the limit.
/// Beyond it nobody takes any.
#[tokio::test(start_paused = true)]
async fn a_node_climbs_above_what_a_majority_may_have_followed() {
    let _clock = virtual_clock::follow();
    for gap in [1, 100, 256, 257] {
        let mut cluster = Cluster::led_without_a_record().await;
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

/// An epoch far above metadata's that only one replica names does not matter while
/// the others are up. While one of them is down it stops the range, also where it
/// comes from the only one that answers beside the node that asks: that epoch may
/// have been used. No epoch is taken meanwhile, and the range has a leader as soon
/// as the other is back.
#[tokio::test(start_paused = true)]
async fn an_epoch_that_only_one_replica_names_counts_while_another_is_missing() {
    const NAMED: u64 = 900;
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_without_a_record().await;
    cluster.adopted(B, NAMED);
    cluster.start_follower(B, 0);
    cluster.start_follower(C, 0);
    cluster.start(A);
    let led = cluster
        .leader_after(FIRST, SOON)
        .await
        .expect("A and C do not know that epoch");
    assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 1));
    cluster.stop_all().await;

    let mut cluster = Cluster::led_without_a_record().await;
    cluster.adopted(B, NAMED);
    cluster.start_follower(B, 0);
    cluster.start(A);
    assert_eq!(cluster.highest_epoch(B), Some(NAMED), "precondition");
    cluster.nobody_campaigns(A).await;
    cluster.start_follower(C, 0);
    let led = cluster
        .leader_after(FIRST, LEASE)
        .await
        .expect("a leader in the round that hears C");
    assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 1));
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
        let mut cluster = Cluster::led_without_a_record().await;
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

/// B tells its number, but A cannot tell its own, so one number is not enough. Then
/// B is gone, C runs, and the operator names A. C does not know what B said, and A
/// still does.
#[tokio::test(start_paused = true)]
async fn an_attested_leader_remembers_the_number_of_a_replica_that_is_gone() {
    const KNOWN: u64 = FIRST + 3;
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_without_a_record().await;
    cluster.adopted(B, KNOWN);
    cluster.says(A, Says::CannotTell);
    cluster.start_follower(B, 0);
    cluster.start(A);
    assert_eq!(cluster.highest_epoch(B), Some(KNOWN), "precondition");
    cluster.nobody_campaigns(A).await;

    cluster.kill(B).await;
    cluster.start_follower(C, 0);
    assert_eq!(cluster.highest_epoch(C), Some(FIRST), "precondition");
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    assert_eq!(cluster.granted(), FIRST, "precondition: C is not enough");
    cluster.attest(A);
    let led = cluster
        .leader_after(FIRST, SOON)
        .await
        .expect("the replica the operator named");
    assert_eq!((led.node, led.fencing_epoch), (A, KNOWN + 1));
}

/// A replica that does not answer the question in time counts as not heard, also
/// if it would take the fence. When it answers, the range has a leader.
#[tokio::test(start_paused = true)]
async fn a_replica_that_is_too_slow_to_say_is_not_counted() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_without_a_record().await;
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

/// What B said in one round says nothing in a later one. A asks B, which knows no
/// epoch above [`FIRST`], and its request for the lease is late: C has the lease by
/// then, and leads with B. Metadata is restored from a copy without C's epoch
/// before A reads it again, so A sees no epoch go back, and B does not answer the
/// next question in time. With B's first answer A would lead under C's epoch,
/// since B takes the fence. It waits for B's next answer, and leads above C's.
#[tokio::test(start_paused = true)]
async fn an_answer_from_before_a_restore_does_not_count_in_a_later_round() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_without_a_record().await;
    let copy = cluster.metadata.copy();
    cluster.start_follower(B, 0);
    cluster.metadata.holds_back.send_replace(Some(node_id(A)));
    cluster.start(A);
    tokio::time::sleep(CONFIG.poll_interval / 10).await;
    assert_eq!(cluster.highest_epoch(B), Some(FIRST), "what A has heard");
    assert_eq!(
        cluster.granted(),
        FIRST,
        "precondition: A's request is late"
    );

    cluster.start(C);
    let rival = cluster
        .leader_after(FIRST, CONFIG.renew_interval / 2)
        .await
        .expect("B and C are a majority");
    let used = rival.fencing_epoch;
    assert_eq!((rival.node, used), (C, FIRST + 1));
    assert_eq!(cluster.highest_epoch(B), Some(used), "it follows C");
    cluster.send(rival, C, RECORDS..RECORDS + 1);
    cluster.kill(C).await;

    let requests = || cluster.metadata.grants_asked.lock().unwrap().len();
    let before = requests();
    cluster.metadata.holds_back.send_replace(None);
    tokio::time::sleep(CONFIG.poll_interval / 10).await;
    assert_eq!(requests(), before + 1, "precondition: A's request was made");
    assert_eq!(cluster.granted(), used, "precondition: and was refused");
    cluster.metadata.restore(&copy);
    cluster.says(B, Says::Nothing);
    // C's time as the leader is older than the restore, and is not waited for.
    cluster.led.lock().unwrap().clear();
    cluster.nobody_campaigns(A).await;

    cluster.says(B, Says::Everything);
    let led = cluster
        .leader_after(FIRST, LEASE)
        .await
        .expect("a leader in the round that hears B");
    assert_eq!((led.node, led.fencing_epoch), (A, used + 1));
}

/// What it costs that only answers to the same question count together. C is down
/// and B answers every second question: the range has its leader one poll later.
#[tokio::test(start_paused = true)]
async fn a_replica_that_answers_every_second_question_costs_one_poll() {
    let _clock = virtual_clock::follow();
    let mut leads_after = [Duration::ZERO; 2];
    for (first, after) in [true, false].into_iter().zip(&mut leads_after) {
        let mut cluster = Cluster::led_once().await;
        cluster.says(B, Says::EverySecondTime { first });
        cluster.start_follower(B, 0);
        cluster.start(A);
        let started = Instant::now();
        let led = cluster.leader_after(FIRST, SOON).await.expect("a leader");
        assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 1));
        *after = started.elapsed();
        for node in [A, B] {
            cluster.kill(node).await;
        }
    }
    let [at_once, later] = leads_after;
    assert!(
        later < at_once + 2 * CONFIG.poll_interval,
        "{later:?} instead of {at_once:?}"
    );
}

/// The other half of that cost. A cannot tell, so it needs the numbers of both
/// others, and each answers every second question. In turns they are never heard
/// together, and the range has no leader. Once both answer the same question it has.
#[tokio::test(start_paused = true)]
async fn replicas_that_only_answer_in_turns_are_not_a_majority() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    cluster.says(A, Says::CannotTell);
    cluster.says(B, Says::EverySecondTime { first: true });
    cluster.says(C, Says::EverySecondTime { first: false });
    cluster.start_follower(B, 0);
    cluster.start_follower(C, 0);
    cluster.start(A);
    cluster.nobody_campaigns(A).await;
    cluster.says(C, Says::EverySecondTime { first: true });
    let led = cluster
        .leader_after(FIRST, LEASE)
        .await
        .expect("a leader in the round that hears both");
    assert_eq!((led.node, led.fencing_epoch), (A, FIRST + 1));
}

/// B and C followed an epoch that metadata has forgotten, and B lost its disk
/// since. An empty replica may have known any epoch, so C's word is enough.
#[tokio::test(start_paused = true)]
async fn a_replica_that_lost_its_disk_does_not_speak_against_an_epoch() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_without_a_record().await;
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
        let mut cluster = Cluster::led_without_a_record().await;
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
    let mut cluster = Cluster::led_without_a_record().await;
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

/// Nobody was asked whether the epoch of a node without a history is a new one.
/// What metadata keeps about its refusal says so, also when too few answered, so
/// that a later leader does not take it for a verdict on that epoch.
#[tokio::test(start_paused = true)]
async fn metadata_keeps_that_a_refused_node_had_no_history() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::led_once().await;
    break_the_epoch_history(&cluster.disks[A].env(SEED));
    cluster.start(A);
    tokio::time::sleep(CONFIG.poll_interval).await;
    let grants = cluster.metadata.grants_from(FIRST + 1);
    assert_eq!(grants.len(), 1, "it campaigned: {grants:?}");
    assert!(
        matches!(
            grants[0].outcome,
            vtop_meta::TransitionOutcome::Reported {
                outcome: vtop_meta::PromotionOutcome::Refused {
                    reason: vtop_meta::PromotionRefusal::LineageUnproven,
                },
                ..
            }
        ),
        "{grants:?}"
    );
}

/// A node that asked and was refused says so in metadata, and a later leader takes
/// it for a verdict on the epoch. A node that found the grant when it started cannot
/// speak for the process before it, so it only counts the refusal, and metadata keeps
/// no verdict.
#[tokio::test(start_paused = true)]
async fn metadata_keeps_no_verdict_of_a_node_that_did_not_ask() {
    let _clock = virtual_clock::follow();
    for asked in [true, false] {
        let mut cluster = Cluster::led_once().await;
        if !asked {
            cluster.grant_to_the_unreachable(A);
        }
        // It can be read, and refuses every fence.
        cluster.start_cut_off_follower(B);
        cluster.start(A);
        tokio::time::sleep(2 * CONFIG.poll_interval).await;
        let grants = cluster.metadata.grants_from(FIRST + 1);
        assert_eq!(grants.len(), 1, "{grants:?}");
        let refused = vtop_meta::PromotionOutcome::Refused {
            reason: vtop_meta::PromotionRefusal::QuorumUnavailable,
        };
        match &grants[0].outcome {
            vtop_meta::TransitionOutcome::Reported { outcome, .. } => {
                assert!(asked && *outcome == refused, "{grants:?}");
            }
            vtop_meta::TransitionOutcome::Pending => assert!(!asked, "{grants:?}"),
        }
        assert!(cluster.refused() > 0, "the metrics have it either way");
        for node in [A, B] {
            cluster.kill(node).await;
        }
    }
}

/// A node that is restarted within its own lease goes on under that grant only if
/// nobody can have led under it. If it has led itself, or if a follower has seen the
/// epoch and the replicas cannot tell that apart, it takes the next one. The grants
/// here are younger than a lease, so it waits for the old one to run out.
#[tokio::test(start_paused = true)]
async fn a_node_restarted_within_its_lease_does_not_lead_twice_under_one_epoch() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Before {
        ItLed,
        FollowersSawTheGrant,
        NobodySawIt,
    }
    let _clock = virtual_clock::follow();
    for case in [
        Before::ItLed,
        Before::FollowersSawTheGrant,
        Before::NobodySawIt,
    ] {
        let mut cluster = Cluster::led_once().await;
        cluster.start_follower(B, 0);
        cluster.start_follower(C, 0);
        let mut before = FIRST;
        if case == Before::ItLed {
            cluster.start(A);
            let led = cluster.leader_after(FIRST, SOON).await.expect("a leader");
            before = led.fencing_epoch;
            cluster.kill(A).await;
        } else {
            tokio::time::sleep(CONFIG.poll_interval / 2).await;
            cluster.grant_to_the_unreachable(A);
        }
        if case == Before::FollowersSawTheGrant {
            tokio::time::sleep(CONFIG.poll_interval).await;
        }
        assert_eq!(cluster.granted(), FIRST + 1, "precondition");
        let is_seen = case != Before::NobodySawIt;
        let seen = Some(FIRST + u64::from(is_seen));
        assert_eq!(cluster.highest_epoch(B), seen, "precondition: {case:?}");
        let ends = cluster.lease_ends_in();
        cluster.start(A);
        let started = Instant::now();
        let led = cluster
            .leader_after(before, 2 * SOON)
            .await
            .expect("it leads again");
        let expected = FIRST + 1 + u64::from(is_seen);
        assert_eq!((led.node, led.fencing_epoch), (A, expected), "{case:?}");
        let waited = started.elapsed() >= ends;
        assert_eq!(waited, is_seen, "{case:?}: after {:?}", started.elapsed());
        for node in [A, B, C] {
            cluster.kill(node).await;
        }
    }
}

/// What the question costs a range whose metadata was never restored. Alone a
/// node cannot lead, and takes no epoch. The round that hears a second one has a
/// leader: when a new range's nodes start one after another, after all of them
/// were restarted at once, and when one comes back to the last that was up.
#[tokio::test(start_paused = true)]
async fn a_range_has_a_leader_as_soon_as_a_majority_is_up() {
    let _clock = virtual_clock::follow();
    for size in [2, 3] {
        let mut cluster = Cluster::new();
        cluster.members = (0..size).collect();
        cluster.start(0);
        cluster.nobody_campaigns(0).await;
        cluster.start(1);
        let first = cluster.leader_after(0, LEASE).await.expect("two are up");
        assert_eq!(first.fencing_epoch, 1, "{size} replicas");
        for node in 2..size {
            cluster.start(node);
        }
        tokio::time::sleep(2 * CONFIG.poll_interval).await;
        for node in 0..size {
            cluster.send(first, node, 0..RECORDS);
        }

        for node in 0..size {
            cluster.kill(node).await;
        }
        for node in 0..size {
            cluster.start(node);
        }
        let again = cluster
            .leader_after(first.fencing_epoch, 2 * SOON)
            .await
            .expect("all are up again");
        assert_eq!(again.committed_offset, Some(RECORDS), "{size} replicas");

        let last = usize::from(again.node == 0);
        for node in (0..size).filter(|node| *node != last) {
            cluster.kill(node).await;
        }
        cluster.nobody_campaigns(last).await;
        let before = cluster.granted();
        cluster.start(again.node);
        let led = cluster.leader_after(before, LEASE).await;
        let led = led.expect("one of the others is back");
        assert_eq!(led.committed_offset, Some(RECORDS), "{size} replicas");
        for node in 0..size {
            cluster.kill(node).await;
        }
    }
}
