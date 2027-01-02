//! Records that were acknowledged after the last promotion, with the real agents
//! (from v0.14.0): the leader tells metadata what its replicas confirmed, and no
//! replica that lacks it leads. A wait costs few epochs, and ends.
//!
//! The leaders of these clusters have no broker, so the tests send the renewal
//! that reports the positions in the leader's name.

use super::*;
use vtop_meta::{ConfirmedOffset, FollowerPosition};

const A: usize = LOST;
const B: usize = BROKEN;
const C: usize = HEALTHY;
/// The records that every replica holds.
const SHARED: u64 = 3;
/// The most epochs that 300 lease lifetimes without a leader may take.
const FEW: u64 = 24;

impl Cluster {
    /// What `leader` says with a renewal: up to [`RECORDS`] everything is held by it
    /// and by `followers`, and its history gives the last record `epoch`.
    fn report(&self, leader: Led, epoch: u64, followers: &[usize]) {
        self.report_up_to(RECORDS, leader, epoch, followers);
    }

    /// The same up to `offset`.
    fn report_up_to(&self, offset: u64, leader: Led, epoch: u64, followers: &[usize]) {
        let mark = ConfirmedOffset { offset, epoch };
        let lease_duration_ms = self.config.lease_duration.as_millis() as u64;
        let (_, answer) = self
            .metadata
            .apply(&MetadataCommand::RenewRangeLeaseWithPositions {
                env: CommandEnvelope {
                    request_id: Uuid::new_v4(),
                    issued_at_ms: wall_ms(),
                },
                topic_uuid: TOPIC,
                range_uuid: RANGE,
                holder_node_uuid: node_id(leader.node),
                expected_fencing_epoch: leader.fencing_epoch,
                lease_duration_ms,
                holder_log_end: self.replica(leader.node).next_offset(),
                mark,
                followers: followers
                    .iter()
                    .map(|node| FollowerPosition {
                        node_uuid: node_id(*node),
                        confirmed: mark,
                    })
                    .collect(),
            });
        assert!(
            matches!(answer, MetadataResponse::LeaseGranted { .. }),
            "{answer:?}"
        );
    }

    fn recorded(&self) -> Option<RangeReplicaPositionsRecord> {
        self.metadata
            .read(|state, _| state.range_replica_positions(TOPIC, RANGE).cloned())
    }

    /// An operator accepts for `node` that the records up to where they are known to be
    /// acknowledged are lost.
    fn accept_the_loss(&self, node: usize) {
        let recorded = self.recorded().expect("a mark is recorded");
        let accepted_mark = self.metadata.read(|state, _| {
            let chain = state.range_transitions(TOPIC, RANGE, 1, usize::MAX);
            let outcomes = chain.iter().map(|it| (it.epoch_to, &it.outcome));
            let published = vtop_meta::published_boundaries(outcomes);
            vtop_meta::acknowledged_through(Some(&recorded), &published)
        });
        let (_, answer) = self.metadata.apply(&MetadataCommand::AcceptLostRecords {
            env: CommandEnvelope {
                request_id: Uuid::new_v4(),
                issued_at_ms: wall_ms(),
            },
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            replica_node_uuid: node_id(node),
            operator: "a test".to_owned(),
            accepted_mark,
        });
        assert!(
            !matches!(answer, MetadataResponse::Rejected(_)),
            "{answer:?}"
        );
    }

    /// 300 lease lifetimes in which nobody leads after `last`, `waiting` says that it
    /// waits, and the epochs do not run away.
    async fn waits_for_long(&self, last: Led, waiting: usize) {
        let before = self.metadata.range().fencing_epoch;
        tokio::time::sleep(150 * CONFIG.lease_duration).await;
        let refused_by_half = self.refused();
        tokio::time::sleep(150 * CONFIG.lease_duration).await;
        let took = self.metadata.range().fencing_epoch - before;
        println!("300 lease lifetimes took {took} epochs");
        assert_eq!(self.led.lock().unwrap().last(), Some(&last));
        assert!(self.refused() > refused_by_half);
        assert!(self.says_it_waits(waiting).await);
        assert!(took <= FEW, "{took} epochs with nobody able to lead");
    }
}

/// A acknowledged records with B after its promotion, which C has not received. Then
/// B's disk is put back from a copy made before them, and A goes down. B and C are a
/// majority, and the last promotion knows of no record. What A reported keeps them
/// from leading, also when an operator names C, until A is back with the records.
/// Without a report the two lead and the records are lost, as in a release before
/// v0.14.0.
#[tokio::test(start_paused = true)]
async fn records_acknowledged_since_the_last_promotion_are_not_lost() {
    for is_reported in [false, true] {
        let _clock = virtual_clock::follow();
        let lease = CONFIG.lease_duration;
        let mut cluster = Cluster::new();
        let led = cluster.led_first_by(A).await;
        for node in [A, B, C] {
            cluster.send(led, node, 0..SHARED);
        }
        let older_copy = cluster.disks[B].snapshot();
        for node in [A, B] {
            cluster.send(led, node, SHARED..RECORDS);
        }
        if is_reported {
            cluster.report(led, led.fencing_epoch, &[B]);
        }
        cluster.kill(B).await;
        cluster.disks[B] = SimStorage::new();
        cluster.disks[B].restore(&older_copy);
        cluster.start(B);
        cluster.kill(A).await;

        if !is_reported {
            let next = cluster.leader_after(led.fencing_epoch, 4 * lease).await;
            let next = next.expect("two of three answer, and nothing speaks against them");
            assert_eq!(next.committed_offset, Some(SHARED));
            continue;
        }
        cluster.waits_for_long(led, C).await;
        // The operator names the wrong one. It lacks the records, so it does not lead.
        cluster.attest(C);
        tokio::time::sleep(20 * lease).await;
        assert_eq!(cluster.led.lock().unwrap().last(), Some(&led));
        cluster.start(A);
        let back = cluster
            .leader_after(cluster.metadata.range().fencing_epoch, 4 * lease)
            .await
            .expect("a leader soon after the replica with the records is back");
        assert_eq!(back.node, A);
        assert_eq!(cluster.replica(A).next_offset(), RECORDS);

        // Filled again, B counts again.
        tokio::time::sleep(2 * CONFIG.poll_interval).await;
        for node in [B, C] {
            cluster.send(back, node, SHARED..RECORDS);
        }
        cluster.kill(A).await;
        let next = cluster
            .leader_after(back.fencing_epoch, 4 * lease)
            .await
            .expect("B and C hold what was confirmed");
        assert_eq!(next.committed_offset, Some(RECORDS));
    }
}

/// C led first and wrote two records that it got to nobody. Then another one led
/// without C, and had other records confirmed at the same offsets. That one is down
/// now, and the one that confirmed them has lost its epoch history. So C has as many
/// records as were acknowledged, and not the same ones. No attestation of its log
/// makes it lead: metadata compares offsets only and would record it. An accepted loss
/// does not either while the other one answers, which may have the acknowledged records
/// for all that anybody can tell. It is the one to attest. C leads once it is stopped.
#[tokio::test(start_paused = true)]
async fn an_attested_log_with_another_record_at_the_mark_does_not_lead() {
    for is_given_up in [false, true] {
        another_record_beside_a_broken_history(is_given_up).await;
    }
}

/// `is_given_up`: the operator stops the replica without a history and replaces the disk
/// of the last leader, instead of attesting the log of the first one.
async fn another_record_beside_a_broken_history(is_given_up: bool) {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    let first = cluster.led_first_by(C).await;
    for node in [A, B, C] {
        cluster.send(first, node, 0..SHARED);
    }
    cluster.send(first, C, SHARED..RECORDS);
    cluster.kill(C).await;
    let led = cluster
        .leader_after(first.fencing_epoch, 4 * lease)
        .await
        .expect("A and B are a majority");
    let other = A + B - led.node;
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    for node in [led.node, other] {
        cluster.send(led, node, SHARED..RECORDS);
    }
    cluster.report(led, led.fencing_epoch, &[other]);

    cluster.kill(other).await;
    cluster.kill(led.node).await;
    break_the_epoch_history(&cluster.disks[other].env(SEED));
    cluster.start(other);
    cluster.start(C);
    assert_eq!(cluster.replica(C).next_offset(), RECORDS, "precondition");
    assert_eq!(
        cluster.replica(other).next_offset(),
        RECORDS,
        "precondition"
    );
    tokio::time::sleep(4 * lease).await;
    cluster.attest(C);
    cluster.waits_for_long(led, C).await;

    cluster.accept_the_loss(C);
    tokio::time::sleep(crate::lease_agent::BLIND_CAMPAIGN_FIRST + 20 * lease).await;
    assert_eq!(
        cluster.led.lock().unwrap().last(),
        Some(&led),
        "a replica that may hold the records is up"
    );
    assert_eq!(cluster.replica(other).next_offset(), RECORDS);

    if !is_given_up {
        cluster.attest(other);
        let next = cluster
            .leader_after(led.fencing_epoch, 20 * lease)
            .await
            .expect("it reaches the mark, and has the operator's word");
        assert_eq!(next.node, other);
        assert_eq!(next.committed_offset, Some(RECORDS));
        return;
    }
    cluster.kill(other).await;
    cluster.kill_and_replace_the_disk(led.node).await;
    cluster.start_follower(led.node, 0);
    let next = cluster
        .leader_after(led.fencing_epoch, 20 * lease)
        .await
        .expect("the operator gave the other records up");
    assert_eq!(next.node, C);
    assert_eq!(
        cluster.recorded(),
        None,
        "the range begins again from what C holds"
    );
}

/// The order of events in which only the name at an inherited mark gives a loss away.
/// A wrote two records that it got to nobody, and its disk was copied. B led next and
/// replaced them on A. A led again, B confirmed its records to it, and A reported them
/// with the epoch they have, which is B's. Then A's disk is put back from the copy,
/// and B goes down. A has as many records as were acknowledged.
///
/// `more`: how many records B has beyond them, which nobody else ever had. Returns what A
/// was promoted at last. A and B are down, and C follows.
async fn a_copy_from_before_its_records_were_replaced(cluster: &mut Cluster, more: u64) -> Led {
    let lease = CONFIG.lease_duration;
    let first = cluster.led_first_by(A).await;
    for node in [A, B, C] {
        cluster.send(first, node, 0..SHARED);
    }
    cluster.send(first, A, SHARED..RECORDS);
    let older_copy = cluster.disks[A].snapshot();
    cluster.kill(A).await;

    // C only follows from here on, and lacks the last two records all the time.
    cluster.kill(C).await;
    cluster.start_follower(C, 0);
    let second = cluster
        .leader_after(first.fencing_epoch, 4 * lease)
        .await
        .expect("B and C are a majority");
    assert_eq!(second.node, B, "precondition");
    cluster.send(second, B, SHARED..RECORDS + more);
    cluster.start_follower(A, 0);
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    cluster
        .replica(A)
        .fence_sent_by(
            Some(node_id(B)),
            second.fencing_epoch,
            &cluster.replica(B).epoch_starts(),
        )
        .expect("A follows B");
    // The first of these records replaces what A had written there.
    cluster.send(second, A, SHARED..RECORDS);
    assert_eq!(
        cluster.replica(A).epoch_starts(),
        cluster.replica(B).epoch_starts(),
        "precondition"
    );

    cluster.kill(B).await;
    cluster.kill(A).await;
    cluster.start(A);
    let third = cluster
        .leader_after(second.fencing_epoch, 4 * lease)
        .await
        .expect("A and C are a majority");
    assert_eq!(third.node, A, "precondition");
    cluster.report(third, second.fencing_epoch, &[B]);

    cluster.kill(A).await;
    cluster.disks[A] = SimStorage::new();
    cluster.disks[A].restore(&older_copy);
    third
}

/// C votes for A. So A waits for B, which leads when it is back.
#[tokio::test(start_paused = true)]
async fn a_copy_from_before_its_records_were_replaced_does_not_lead() {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    let third = a_copy_from_before_its_records_were_replaced(&mut cluster, 0).await;
    cluster.start(A);
    assert_eq!(cluster.replica(A).next_offset(), RECORDS, "precondition");
    cluster.waits_for_long(third, A).await;

    cluster.start(B);
    let back = cluster
        .leader_after(cluster.metadata.range().fencing_epoch, 8 * lease)
        .await
        .expect("a leader soon after B is back");
    assert_eq!(back.node, B);
    assert_eq!(cluster.replica(B).next_offset(), RECORDS);
}

/// A range that nobody writes to changes its leader as it always did. Every later
/// leader reports the mark as one that it inherited, and nobody has to wait for the
/// one that went down.
#[tokio::test(start_paused = true)]
async fn a_quiet_range_goes_on_changing_its_leader() {
    quiet_range(true).await;
}

/// The writer went down before its first report. The next leader reports the
/// same records under a later grant, by the name that its history has, which is the
/// writer's.
#[tokio::test(start_paused = true)]
async fn a_quiet_range_first_reported_by_the_next_leader_keeps_making_progress() {
    quiet_range(false).await;
}

/// Every replica files the last records under the epoch of the leader that reported
/// them, and the mark names the one that wrote them. A release before v0.8.0 left such
/// histories (#640), and a repair copies them. A mark of its writer would keep them all
/// from leading for ever. This one was reported by a later leader, so they lead once all
/// three answer and agree. That leader reports the name that they have, and from then on
/// any two are enough again.
#[tokio::test(start_paused = true)]
async fn a_range_whose_replicas_all_have_another_name_than_the_mark_goes_on() {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    let first = cluster.led_first_by(A).await;
    for node in [A, B, C] {
        cluster.send(first, node, 0..RECORDS);
    }
    cluster.kill(A).await;
    let second = cluster
        .leader_after(first.fencing_epoch, 4 * lease)
        .await
        .expect("the two that are up hold every record");
    cluster.report(second, name(&cluster, second.node), &[B + C - second.node]);
    for node in [B, C] {
        cluster.kill(node).await;
    }
    for node in [A, B, C] {
        let path = format!("{DATA_DIR}/fencing-epochs");
        let env = cluster.disks[node].env(SEED);
        let mut history = FencingEpochJournal::open_in(&env, path).unwrap();
        history.drop_leader_lineage(second.fencing_epoch).unwrap();
        history.truncate_to(SHARED).unwrap();
        history.record(second.fencing_epoch, SHARED).unwrap();
        drop(history);
        cluster.start(node);
        assert_eq!(
            name(&cluster, node),
            second.fencing_epoch,
            "precondition: node {node}"
        );
    }

    let next = cluster
        .leader_after(second.fencing_epoch, 8 * lease)
        .await
        .expect("nobody has another record than the others");
    assert_eq!(next.committed_offset, Some(RECORDS));
    changes_its_leader_quietly(&mut cluster, next, second.fencing_epoch).await;
}

/// The epoch that the history of `node` gives the last record.
fn name(cluster: &Cluster, node: usize) -> u64 {
    let history = cluster.replica(node).epoch_starts();
    let owner = history.iter().rfind(|it| it.start_offset < RECORDS);
    owner.expect("the log has every record").epoch
}

async fn quiet_range(writer_reported: bool) {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    let first = cluster.led_first_by(A).await;
    for node in [A, B, C] {
        cluster.send(first, node, 0..RECORDS);
    }
    let mut led = first;
    if !writer_reported {
        cluster.kill(A).await;
        led = cluster
            .leader_after(first.fencing_epoch, 4 * lease)
            .await
            .expect("the two that are up hold every record");
        cluster.start(A);
        tokio::time::sleep(2 * CONFIG.poll_interval).await;
    }
    changes_its_leader_quietly(&mut cluster, led, first.fencing_epoch).await;
    let mark = cluster.recorded().expect("the leaders reported it").mark;
    assert_eq!(mark.confirmed_under == first.fencing_epoch, writer_reported);
}

/// Every leader after `led` reports the mark by its own history, as a broker does, and
/// goes down. The next one leads at the next epoch, and `epoch` stays the name of the last
/// record.
async fn changes_its_leader_quietly(cluster: &mut Cluster, mut led: Led, epoch: u64) {
    let lease = CONFIG.lease_duration;
    for _ in 0..4 {
        let others: Vec<usize> = [A, B, C].into_iter().filter(|it| *it != led.node).collect();
        cluster.report(led, name(cluster, led.node), &others);
        let mark = cluster
            .recorded()
            .expect("the leader reported the mark")
            .mark;
        assert_eq!(mark.epoch, epoch);
        cluster.kill(led.node).await;
        let next = cluster
            .leader_after(led.fencing_epoch, 4 * lease)
            .await
            .expect("the two that are up hold every record");
        assert_eq!(next.committed_offset, Some(RECORDS));
        assert_eq!(
            next.fencing_epoch,
            led.fencing_epoch + 1,
            "no epoch is lost"
        );
        cluster.start(led.node);
        tokio::time::sleep(2 * CONFIG.poll_interval).await;
        led = next;
    }
}

/// What a replica has: where its log ends, and the epoch of the first record that is
/// not on every one.
fn holds(cluster: &Cluster, node: usize) -> (u64, Option<u64>) {
    let replica = cluster.replica(node);
    let history = replica.epoch_starts();
    let owner = history.iter().rev().find(|it| it.start_offset <= SHARED);
    (replica.next_offset(), owner.map(|owner| owner.epoch))
}

/// C holds a record that nobody else ever had, of a newer epoch than the acknowledged
/// ones at that place. Its disk was copied then, and went back to it after it had
/// confirmed the acknowledged ones. So its history says that the others have to give
/// theirs up, while metadata says that it lacks them.
///
/// `lost`: how many records only A has now. Returns what A was promoted at last. All
/// three are down.
async fn went_back_to_a_newer_record(cluster: &mut Cluster, lost: u64) -> Led {
    went_back_and_so_did_the_leader(cluster, lost, 0).await
}

/// The same, and the disk of A went back as well, by the last `gone` records. They were
/// acknowledged too, and are on no disk any more. So A has more of them than C, and does
/// not reach the mark either.
async fn went_back_and_so_did_the_leader(cluster: &mut Cluster, lost: u64, gone: u64) -> Led {
    let lease = CONFIG.lease_duration;
    let mark = SHARED + lost;
    let first = cluster.led_first_by(A).await;
    for node in [A, B, C] {
        cluster.send(first, node, 0..SHARED);
    }
    cluster.send(first, A, SHARED..mark);
    cluster.kill(A).await;

    // B only follows, and never receives more than what all have.
    cluster.kill(B).await;
    cluster.start_follower(B, 0);
    let second = cluster
        .leader_after(first.fencing_epoch, 4 * lease)
        .await
        .expect("B and C are a majority");
    assert_eq!(second.node, C, "precondition");
    cluster.send(second, C, SHARED..SHARED + 1);
    let older_copy = cluster.disks[C].snapshot();
    cluster.kill(C).await;

    // A leads without having heard of that record, and sends its own in its place.
    cluster.start(A);
    let third = cluster
        .leader_after(second.fencing_epoch, 4 * lease)
        .await
        .expect("A and B are a majority");
    assert_eq!(third.node, A, "precondition");
    cluster.start_follower(C, 0);
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    cluster
        .replica(C)
        .fence_sent_by(
            Some(node_id(A)),
            third.fencing_epoch,
            &cluster.replica(A).epoch_starts(),
        )
        .expect("C follows A");
    cluster.send(third, C, SHARED..mark);

    // Now C has answered that it holds nothing of its own epoch, so what A has there
    // can be acknowledged, and is.
    cluster.kill(A).await;
    cluster.start(A);
    let fourth = cluster
        .leader_after(third.fencing_epoch, 4 * lease)
        .await
        .expect("all three are up");
    assert_eq!(fourth.node, A, "precondition");
    for node in [A, C] {
        let held = (mark, Some(first.fencing_epoch));
        assert_eq!(holds(cluster, node), held, "precondition: node {node}");
    }
    let copy_of_a = cluster.disks[A].snapshot();
    for node in [A, C] {
        cluster.send(fourth, node, mark..mark + gone);
    }
    let wrote_the_last = if gone > 0 { fourth } else { first };
    cluster.report_up_to(mark + gone, fourth, wrote_the_last.fencing_epoch, &[C]);

    for node in [A, B, C] {
        cluster.kill(node).await;
    }
    if gone > 0 {
        cluster.disks[A] = SimStorage::new();
        cluster.disks[A].restore(&copy_of_a);
    }
    cluster.disks[C] = SimStorage::new();
    cluster.disks[C].restore(&older_copy);
    fourth
}

/// C stands for election alone, with A and, from the beginning or later, B. It does
/// not lead, and A still holds the acknowledged records. So A leads once it stands too.
async fn a_candidate_that_went_back_cuts_nobody(lost: u64, b_is_late: bool) {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    let led = went_back_to_a_newer_record(&mut cluster, lost).await;
    let acknowledged = (SHARED + lost, Some(1));

    cluster.start_follower(A, 0);
    if !b_is_late {
        cluster.start_follower(B, 0);
    }
    cluster.start(C);
    assert_eq!(holds(&cluster, C), (SHARED + 1, Some(2)), "precondition");
    if b_is_late {
        tokio::time::sleep(20 * lease).await;
        assert!(cluster.refused() > 0, "precondition: C stood for election");
        assert_eq!(holds(&cluster, A), acknowledged, "B is down");
        cluster.start_follower(B, 0);
    }
    tokio::time::sleep(20 * lease).await;
    assert!(cluster.refused() > 0, "precondition: C stood for election");
    assert_eq!(holds(&cluster, A), acknowledged);
    assert_eq!(
        cluster.led.lock().unwrap().last(),
        Some(&led),
        "a replica without the acknowledged records leads"
    );

    for node in [A, B] {
        cluster.kill(node).await;
        cluster.start(node);
    }
    let back = cluster.leader_after(led.fencing_epoch, 8 * lease).await;
    let back = back.unwrap_or_else(|| {
        let histories = [A, B, C].map(|node| cluster.replica(node).epoch_starts());
        let refused = [A, B, C].map(|node| cluster.refusals[node].snapshot());
        let range = cluster.metadata.range();
        panic!("A does not lead, and B votes for it: {histories:?}, {refused:?}, {range:?}")
    });
    assert_eq!(back.node, A);
    assert_eq!(holds(&cluster, A), acknowledged);
}

/// Both others answer C. Its fence is sent before it knows that it lacks something.
#[tokio::test(start_paused = true)]
async fn a_restored_candidate_does_not_cut_the_last_copy_of_a_record() {
    a_candidate_that_went_back_cuts_nobody(1, false).await;
}

/// Only A answers at first, and C is refused. That alone must leave A as it is, or C
/// finds a replica that agrees when B is back.
#[tokio::test(start_paused = true)]
async fn a_restored_candidate_that_is_refused_has_cut_nothing() {
    a_candidate_that_went_back_cuts_nobody(1, true).await;
}

/// C ends below the mark, so it is refused in any case. If A were cut all the same,
/// nobody would reach the mark any more.
#[tokio::test(start_paused = true)]
async fn a_candidate_below_the_mark_leaves_the_replicas_that_reach_it() {
    a_candidate_that_went_back_cuts_nobody(2, false).await;
}

/// The same cluster, and the operator attests the log of the wrong replica. C is refused
/// at the mark, and A, the only one with the last records, still has them. So the
/// operator can name A, and it leads.
#[tokio::test(start_paused = true)]
async fn an_operator_who_names_the_wrong_replica_costs_no_record() {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    let led = went_back_to_a_newer_record(&mut cluster, 2).await;
    let acknowledged = (SHARED + 2, Some(1));
    cluster.start_follower(A, 0);
    cluster.start(C);
    tokio::time::sleep(20 * lease).await;
    let refused = cluster.refused();
    assert!(refused > 0, "precondition: C stood for election");

    cluster.attest(C);
    tokio::time::sleep(crate::lease_agent::BLIND_CAMPAIGN_FIRST + 20 * lease).await;
    assert!(cluster.refused() > refused, "precondition: C stood again");
    assert_eq!(cluster.led.lock().unwrap().last(), Some(&led));
    assert_eq!(holds(&cluster, A), acknowledged);

    cluster.kill(A).await;
    cluster.start(A);
    cluster.attest(A);
    let back = cluster
        .leader_after(led.fencing_epoch, 20 * lease)
        .await
        .expect("A has every record and the operator's word");
    assert_eq!(back.node, A);
    assert_eq!(holds(&cluster, A), acknowledged);
}

/// The same with a loss that the operator accepts for C. That word is about the disks
/// that do not answer. Here A answers and holds more than C, so C does not lead and A
/// keeps what it has. C leads without A, with any other replica, also with one on a new
/// disk, and soon: what A answered in the meantime does not make it wait longer.
#[tokio::test(start_paused = true)]
async fn an_accepted_loss_takes_nothing_from_a_replica_that_holds_more() {
    for gone in [0, 1] {
        for is_replaced in [false, true] {
            an_accepted_loss_beside_a_longer_replica(gone, is_replaced).await;
        }
    }
}

/// `gone`: how many of the last acknowledged records A has lost as well. With none it
/// reaches the mark, and keeps the acceptance from being used. Otherwise all that speaks
/// for it is that it holds more than C.
/// `is_replaced`: B, which votes for C at last, comes back on a new disk.
async fn an_accepted_loss_beside_a_longer_replica(gone: u64, is_replaced: bool) {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    let led = went_back_and_so_did_the_leader(&mut cluster, 2, gone).await;
    cluster.start_follower(A, 0);
    cluster.start(C);
    tokio::time::sleep(20 * lease).await;
    let refused = cluster.refused();

    cluster.accept_the_loss(C);
    tokio::time::sleep(crate::lease_agent::BLIND_CAMPAIGN_FIRST + 20 * lease).await;
    assert!(cluster.refused() > refused, "precondition: C stood again");
    assert_eq!(cluster.led.lock().unwrap().last(), Some(&led));
    assert_eq!(holds(&cluster, A), (SHARED + 2, Some(1)));

    cluster.kill(A).await;
    if is_replaced {
        cluster.kill_and_replace_the_disk(B).await;
    }
    cluster.start_follower(B, 0);
    let next = cluster
        .leader_after(led.fencing_epoch, 20 * lease)
        .await
        .expect("the operator gave A's records up, and B votes for C");
    assert_eq!(next.node, C);
    assert_eq!(holds(&cluster, C), (SHARED + 1, Some(2)));
}

/// The operator accepted the loss for C while A and B were down. Then A is back with
/// every acknowledged record, and does not lead: it only follows, or C has a record of a
/// newer epoch, for which A would have to give its own up. At last B is started on an
/// empty disk. C and B are a majority now, and A has the last copy of the records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LastCopy {
    /// The operator sees that A has the records, and names A.
    IsNamed,
    /// A can never lead, and the operator stops it.
    IsStopped,
}

/// The history of C ends with the epoch of the acknowledged records.
#[tokio::test(start_paused = true)]
async fn an_accepted_loss_leaves_the_last_copy_beside_a_candidate_of_the_same_epoch() {
    for then in [LastCopy::IsNamed, LastCopy::IsStopped] {
        an_accepted_loss_beside_the_last_copy(false, then).await;
    }
}

/// C has a record of a newer epoch than the acknowledged ones.
#[tokio::test(start_paused = true)]
async fn an_accepted_loss_leaves_the_last_copy_beside_a_candidate_of_a_newer_epoch() {
    for then in [LastCopy::IsNamed, LastCopy::IsStopped] {
        an_accepted_loss_beside_the_last_copy(true, then).await;
    }
}

async fn an_accepted_loss_beside_the_last_copy(is_newer: bool, then: LastCopy) {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    let led = if is_newer {
        went_back_to_a_newer_record(&mut cluster, 2).await
    } else {
        let led = cluster.led_first_by(A).await;
        for node in [A, B, C] {
            cluster.send(led, node, 0..SHARED);
        }
        for node in [A, B] {
            cluster.send(led, node, SHARED..RECORDS);
        }
        cluster.report(led, led.fencing_epoch, &[B]);
        for node in [A, B, C] {
            cluster.kill(node).await;
        }
        led
    };
    let acknowledged = (RECORDS, Some(1));
    cluster.kill_and_replace_the_disk(B).await;
    cluster.start(C);
    let of_c = holds(&cluster, C);
    assert!(of_c.0 < RECORDS, "precondition: {of_c:?}");
    // Not while A still holds the lease.
    tokio::time::sleep(2 * lease).await;
    cluster.accept_the_loss(C);

    cluster.start_follower(A, 0);
    assert_eq!(holds(&cluster, A), acknowledged, "precondition");
    tokio::time::sleep(20 * lease).await;
    cluster.start_follower(B, 0);
    tokio::time::sleep(crate::lease_agent::BLIND_CAMPAIGN_FIRST + 20 * lease).await;
    assert_eq!(
        holds(&cluster, A),
        acknowledged,
        "A discards the last copy of acknowledged records, {is_newer}"
    );
    assert_eq!(cluster.led.lock().unwrap().last(), Some(&led), "{is_newer}");

    cluster.kill(A).await;
    if then == LastCopy::IsNamed {
        cluster.start(A);
        cluster.attest(A);
    }
    let next = cluster
        .leader_after(led.fencing_epoch, 20 * lease)
        .await
        .unwrap_or_else(|| panic!("nobody leads soon after A {then:?}, {is_newer}"));
    if then == LastCopy::IsNamed {
        assert_eq!(next.node, A);
        assert_eq!(holds(&cluster, A), acknowledged);
    } else {
        assert_eq!(next.node, C);
        assert_eq!(cluster.replica(C).next_offset(), of_c.0);
    }
}

/// The same copy, and an operator attests it: A reaches the mark, so a plain word is
/// enough for what its history leaves open. B answers, with one record more than was
/// acknowledged, and gives no vote. Then B goes down, and C is back on a new disk. A
/// leads soon. What it was refused for at last is what the operator's word is about, so
/// it is no reason to wait for its next campaign, an hour later.
#[tokio::test(start_paused = true)]
async fn an_attested_copy_leads_as_soon_as_a_longer_replica_is_gone() {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    let third = a_copy_from_before_its_records_were_replaced(&mut cluster, 1).await;
    cluster.kill_and_replace_the_disk(C).await;
    cluster.start_follower(B, 0);
    assert_eq!(holds(&cluster, B).0, RECORDS + 1, "precondition");
    cluster.start(A);
    tokio::time::sleep(crate::lease_agent::BLIND_CAMPAIGN_FIRST + 20 * lease).await;
    let refused = cluster.refused();
    assert!(refused > 0, "precondition: A stood for election");
    cluster.attest(A);
    tokio::time::sleep(2 * crate::lease_agent::BLIND_CAMPAIGN_FIRST + 20 * lease).await;
    assert!(cluster.refused() > refused, "precondition: A stood again");
    assert_eq!(cluster.led.lock().unwrap().last(), Some(&third));
    assert_eq!(holds(&cluster, B).0, RECORDS + 1, "B has discarded nothing");

    cluster.kill(B).await;
    cluster.start_follower(C, 0);
    let next = cluster
        .leader_after(third.fencing_epoch, 20 * lease)
        .await
        .expect("A reaches the mark, and has the operator's word and one answer");
    assert_eq!(next.node, A);
    assert_eq!(next.committed_offset, Some(RECORDS));
}

/// C has every acknowledged record. B's disk is gone, and A only follows, with a record
/// more that nobody else has. So A does not vote, and an operator attests C. That helps
/// only without A. Then A goes down and B is back on a new disk. C leads soon: that it has
/// stood in vain until now does not make it wait for its next campaign, an hour later.
#[tokio::test(start_paused = true)]
async fn a_plain_attestation_helps_as_soon_as_a_longer_replica_is_gone() {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    let led = cluster.led_first_by(A).await;
    for node in [A, B, C] {
        cluster.send(led, node, 0..RECORDS);
    }
    cluster.report(led, led.fencing_epoch, &[B, C]);
    cluster.send(led, A, RECORDS..RECORDS + 1);
    for node in [A, B, C] {
        cluster.kill(node).await;
    }
    cluster.kill_and_replace_the_disk(B).await;
    cluster.start_follower(A, 0);
    cluster.start(C);
    tokio::time::sleep(crate::lease_agent::BLIND_CAMPAIGN_FIRST + 20 * lease).await;
    let refused = cluster.refused();
    assert!(refused > 0, "precondition: C stood for election");
    cluster.attest(C);
    tokio::time::sleep(2 * crate::lease_agent::BLIND_CAMPAIGN_FIRST + 20 * lease).await;
    assert!(cluster.refused() > refused, "precondition: C stood again");
    assert_eq!(cluster.led.lock().unwrap().last(), Some(&led));

    cluster.kill(A).await;
    cluster.start_follower(B, 0);
    let next = cluster
        .leader_after(led.fencing_epoch, 20 * lease)
        .await
        .expect("C has every record, the operator's word and one answer");
    assert_eq!(next.node, C);
    assert_eq!(next.committed_offset, Some(RECORDS));
}

/// A and B acknowledged records that C does not have, and both disks are gone. The
/// operator accepts the loss for C. That alone is not enough: C needs the answer of one
/// more replica, as always. One that starts on an empty disk will do now, and C fills it.
#[tokio::test(start_paused = true)]
async fn an_accepted_loss_needs_a_second_replica_and_an_empty_one_will_do() {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    let led = cluster.led_first_by(A).await;
    for node in [A, B, C] {
        cluster.send(led, node, 0..SHARED);
    }
    for node in [A, B] {
        cluster.send(led, node, SHARED..RECORDS);
    }
    cluster.report(led, led.fencing_epoch, &[B]);
    for node in [A, B, C] {
        cluster.kill(node).await;
    }
    cluster.kill_and_replace_the_disk(B).await;
    cluster.start(C);
    // Not while A still holds the lease.
    tokio::time::sleep(2 * lease).await;
    cluster.accept_the_loss(C);
    tokio::time::sleep(20 * lease).await;
    assert_eq!(cluster.led.lock().unwrap().last(), Some(&led), "C is alone");

    cluster.start_follower(B, 0);
    let next = cluster
        .leader_after(led.fencing_epoch, 8 * lease)
        .await
        .expect("C has the operator's word and one answer");
    assert_eq!(next.node, C);
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    cluster.send(next, B, 0..SHARED);
    assert_eq!(cluster.replica(B).next_offset(), SHARED);
}

/// C holds every acknowledged record. B's disk was put back from a copy made before the
/// last ones, and A's disk is new. If only one of them answers, C waits, because that
/// answer does not count. No loss has to be accepted for it: an operator who attests its
/// log is enough. If both answer, nobody has a record that C lacks, and it leads by itself.
#[tokio::test(start_paused = true)]
async fn a_holder_beside_disks_that_went_back_leads_under_a_plain_attestation() {
    for answering in [&[A, B][..], &[A], &[B]] {
        let _clock = virtual_clock::follow();
        let lease = CONFIG.lease_duration;
        let mut cluster = Cluster::new();
        let led = cluster.led_first_by(A).await;
        for node in [A, B, C] {
            cluster.send(led, node, 0..SHARED);
        }
        let older_copy = cluster.disks[B].snapshot();
        for node in [A, B, C] {
            cluster.send(led, node, SHARED..RECORDS);
        }
        cluster.report(led, led.fencing_epoch, &[B, C]);
        cluster.kill_and_replace_the_disk(A).await;
        cluster.kill(B).await;
        cluster.disks[B] = SimStorage::new();
        cluster.disks[B].restore(&older_copy);
        for node in answering {
            cluster.start(*node);
        }
        if answering.len() == 1 {
            cluster.waits_for_long(led, C).await;
            cluster.attest(C);
        }
        let next = cluster
            .leader_after(led.fencing_epoch, 8 * lease)
            .await
            .expect("C has every record, and the operator's word or every answer");
        assert_eq!(next.node, C, "{answering:?}");
        assert_eq!(next.committed_offset, Some(RECORDS));
        assert_eq!(cluster.replica(C).next_offset(), RECORDS);
    }
}
