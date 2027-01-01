//! A disk that is put back from an older copy.
//!
//! A replica that is restored holds some records, less than it acknowledged,
//! and says so. Nothing on its disk tells it, or whoever asks it, that it ever
//! held more. An election that counts it can make a leader of a replica that
//! lacks an acknowledged record.
//!
//! Metadata knows what each replica held at the last promotion it answered, up
//! to the boundary of that promotion, and one that holds less does not count
//! ([`crate::confirmed`]). So a copy that ends below that elects nobody it should
//! not. What stays are the orders of events that the `known_limit` tests keep:
//!
//! - A follower comes back with a part of the records it acknowledged since. If
//!   that is more than the third replica has, it leads, and if it is less, the
//!   third one does.
//! - The leader itself comes back like that while the follower that has the rest
//!   is down.
//! - A replica held more than the boundary at the last promotion, because the
//!   other one that answered had lagged, and comes back with a part of that.
//! - A replica that is being filled again has reached what it confirmed, and not
//!   yet what it held, when the leader that fills it dies.
//! - A follower comes back empty on a range that only its first leader led. No
//!   promotion published a boundary above 0, and the third replica has never
//!   been told of a mark, so nothing says that there were records.
//!
//! [`every_copy_put_back_after_every_step`] runs all of it: a copy of each log
//! end a node had, put back after each later step.

use super::*;

/// The shapes swept, with the disks that are put back in each. L is down in
/// the first and R in the second until two elections have failed, so a copy
/// put back there changes no vote before that.
const SWEPT: [(Shape, [usize; 2]); 2] = [
    (Shape::PromotedTwice, [R, C]),
    (Shape::PromotedTwiceFollowerDown, [L, C]),
];

fn lost_an_acknowledged_record(outcome: &Outcome) -> bool {
    outcome.violations.iter().any(|violation| {
        matches!(
            violation,
            Violation::AckedRecordLost { .. } | Violation::AcknowledgedRecordReplaced { .. }
        )
    })
}

fn clean_run(shape: Shape, setup: &[SimDiskState]) -> Outcome {
    let clean = run(shape, Fault::None, setup);
    assert!(
        clean.violations.is_empty(),
        "{}",
        clean.report(shape, &Fault::None)
    );
    clean
}

/// `shape` with the newest copy of `node`'s disk whose log ends at `end`, put
/// back at the moment L dies. That is right after L has written its last record, so if
/// it is L's disk, this record is not acknowledged any more, and 0 to 10 are.
fn put_back_at_the_failover(shape: Shape, node: usize, end: u64) -> (Fault, Outcome) {
    let setup = setup_disks();
    let clean = clean_run(shape, &setup);
    let restored_after = clean.leader_died_after;
    let copied_after = (1..restored_after)
        .rev()
        .find(|step| clean.ends[*step as usize - 1][node] == end)
        .unwrap_or_else(|| panic!("{} never ended at {end}", NAMES[node]));
    let fault = Fault::DiskRestored {
        node,
        copied_after,
        restored_after,
    };
    (fault, run(shape, fault, &setup))
}

/// What the tests below rely on. L was promoted twice, the second time with 7
/// records on every replica. At its death it and R hold 12 and C holds 9, and
/// all 12 are acknowledged.
#[test]
fn the_shapes_acknowledge_records_that_the_third_replica_lacks() {
    let setup = setup_disks();
    for (shape, _) in SWEPT {
        let clean = clean_run(shape, &setup);
        let report = clean.report(shape, &Fault::None);
        let at_the_failover = clean.ends[clean.leader_died_after as usize - 1];
        assert_eq!(at_the_failover, [12, 12, 9], "{report}");
        assert!(
            (0..12).all(|offset| clean.acknowledged.contains_key(&offset)),
            "{report}"
        );
        assert_ne!(clean.final_leader, Some(C), "{report}");
    }
}

/// The first election after L died: C asks, one replica answers, and C counts
/// nobody but itself.
fn c_waits() -> Option<(usize, Promotion)> {
    let refused = Promotion::LineageUnproven {
        answered: 1,
        required: 2,
        unproven: 1,
    };
    Some((C, refused))
}

/// R is put back at 6, where it held 7 when L was last promoted. C, at 9, led
/// with its vote, and 9 to 11 were gone. Now C waits. L returns and leads with
/// every record, and R is filled again.
#[test]
fn a_follower_put_back_below_its_last_promotion_elects_nobody_without_its_records() {
    let (fault, outcome) = put_back_at_the_failover(Shape::PromotedTwice, R, 6);
    let report = outcome.report(Shape::PromotedTwice, &fault);
    assert_eq!(outcome.first_promotion, c_waits(), "{report}");
    assert!(outcome.violations.is_empty(), "{report}");
    assert_eq!(outcome.final_leader, Some(L), "{report}");
}

/// L is put back at 6 and R, which has every record, is down. C led with L's
/// vote. Now it waits, and R returns and leads.
#[test]
fn a_leader_put_back_below_its_last_promotion_elects_nobody_without_its_records() {
    let (fault, outcome) = put_back_at_the_failover(Shape::PromotedTwiceFollowerDown, L, 6);
    let report = outcome.report(Shape::PromotedTwiceFollowerDown, &fault);
    assert_eq!(outcome.first_promotion, c_waits(), "{report}");
    assert!(outcome.violations.is_empty(), "{report}");
    assert_eq!(outcome.final_leader, Some(R), "{report}");
}

/// NOT WANTED, and written down so that a fix is noticed: R is put back at 10,
/// with a part of the records that only L and it acknowledged. It holds more
/// than C and leads, and 10 and 11 are gone. Nothing outside R's disk says that
/// it held more: no promotion was made since.
#[test]
fn known_limit_a_follower_put_back_above_the_third_replica_leads_without_the_newest_records() {
    let (fault, outcome) = put_back_at_the_failover(Shape::PromotedTwice, R, 10);
    let report = outcome.report(Shape::PromotedTwice, &fault);
    assert!(lost_an_acknowledged_record(&outcome), "{report}");
}

/// NOT WANTED, as the one above: R is put back at 8 and L at 8. That is less
/// than C holds, and more than either held at the last promotion.
#[test]
fn known_limit_a_copy_newer_than_the_last_promotion_elects_a_replica_without_its_records() {
    for (shape, node) in [
        (Shape::PromotedTwice, R),
        (Shape::PromotedTwiceFollowerDown, L),
    ] {
        let (fault, outcome) = put_back_at_the_failover(shape, node, 8);
        let report = outcome.report(shape, &fault);
        assert!(lost_an_acknowledged_record(&outcome), "{report}");
    }
}

/// NOT WANTED, and written down so that a fix is noticed: L is the first leader
/// the range has had, C is started for the first time, and R comes back empty.
/// Nothing C can ask says that there are records, so the two empty replicas
/// elect C, and everything is gone.
#[test]
fn known_limit_an_empty_replica_counts_on_a_range_that_had_only_its_first_leader() {
    let shape = Shape::AckedLeaderStaysDown;
    let fault = Fault::DirectoryEmptied { node: R };
    let (mut cluster, first_op) = open_cluster(shape, &setup_disks());
    cluster.fault = fault;
    cluster.lose_files(C, "");
    let outcome = cluster.run(first_op);
    let report = outcome.report(shape, &fault);
    assert!(
        matches!(
            outcome.first_promotion,
            Some((
                C,
                Promotion::Established {
                    committed_offset: 0,
                    ..
                }
            ))
        ),
        "{report}"
    );
    assert!(lost_an_acknowledged_record(&outcome), "{report}");
}

/// L has led twice, and R acknowledged every record with it, 12, while C was cut
/// off at 9. Returns the range, with every replica up.
fn led_twice_with_c_behind() -> Cluster {
    let (mut cluster, _) = open_cluster(Shape::PromotedTwice, &setup_disks());
    assert!(cluster.lead_twice(), "precondition");
    cluster.leader_appends_the_disputed_suffix(cluster.granted, 9..12);
    assert!(
        cluster.acknowledged.contains_key(&11),
        "precondition: {:?}",
        cluster.log
    );
    cluster
}

impl Cluster {
    /// `copy` is the copy that [`Cluster::put_the_copy_back`] puts on `node`'s
    /// disk, whenever that is called.
    fn prepare_copy(&mut self, node: usize, copy: SimDiskState) {
        self.copy = Some(copy);
        self.fault = Fault::DiskRestored {
            node,
            copied_after: u64::MAX,
            restored_after: u64::MAX,
        };
    }

    fn elect_next(&mut self, candidate: usize) -> Option<Promotion> {
        let promotion = self.elect(candidate, self.granted + 1);
        if let Some(Promotion::Established {
            committed_offset, ..
        }) = promotion
        {
            self.published = self.published.max(committed_offset);
        }
        promotion
    }

    fn stop(&mut self, node: usize) {
        self.kill(node);
        self.nodes[node].disk.reboot();
    }

    fn lost_an_acknowledged_record(&self) -> bool {
        let is_loss =
            |found: &Violation| matches!(found, Violation::AcknowledgedRecordReplaced { .. });
        self.violations.iter().any(is_loss)
    }
}

/// R is put back at 5, where it held 7 when L was last promoted, and L dies. C
/// waits for L. L returns, all three answer, and L leads, as it holds all there
/// is. It fills R up to `filled_to` and dies again. Returns the range and what
/// came of C's next election.
fn the_leader_dies_again(filled_to: u64) -> (Cluster, Option<Promotion>) {
    let older_copy = setup_disks().swap_remove(R);
    let mut cluster = led_twice_with_c_behind();
    cluster.stop(L);
    cluster.prepare_copy(R, older_copy);
    cluster.put_the_copy_back(R);
    assert_eq!(cluster.up(R).map(|replica| replica.next_offset()), Some(5));
    let waits = cluster.elect_next(C);
    assert!(matches!(waits, Some(Promotion::LineageUnproven { .. })));

    cluster.restart(L);
    let led = cluster.elect_next(L);
    assert!(
        matches!(led, Some(Promotion::Established { .. })),
        "{led:?}"
    );
    cluster.leading = cluster.up(L);
    let log = durable_records(&cluster.nodes[L].disk);
    for offset in 5..filled_to {
        let mut request = cluster.templates[&log[&offset]].clone();
        request.fencing_epoch = cluster.granted;
        request.leader_node_id = node_id(L);
        request.expected_base_offset = offset;
        assert!(cluster.send(R, &request), "{:?}", cluster.log);
    }
    cluster.stop(L);
    let next = cluster.elect_next(C);
    (cluster, next)
}

/// The promotion that counted R says that R held 5. Were that its position, C
/// would lead with its vote, and 9 to 11 would be gone. C waits until L is back.
#[test]
fn a_leader_that_dies_before_it_has_filled_the_replica_does_not_make_it_count() {
    for filled_to in [5, 6] {
        let (mut cluster, next) = the_leader_dies_again(filled_to);
        assert!(
            matches!(next, Some(Promotion::LineageUnproven { .. })),
            "R at {filled_to}: {next:?}"
        );
        cluster.restart(L);
        let led = cluster.elect_next(L);
        assert!(
            matches!(led, Some(Promotion::Established { .. })),
            "{led:?}"
        );
        let epoch = cluster.granted;
        assert!(cluster.lead(L, epoch), "{:?}", cluster.log);
        cluster.check(L);
        assert!(cluster.violations.is_empty(), "{:?}", cluster.violations);
    }
}

/// NOT WANTED, and written down so that a fix is noticed: L has filled R up to
/// what R confirmed, 7, and not yet up to what it once held. R counts again, C
/// leads with its vote, and 9 to 11 are gone.
#[test]
fn known_limit_a_replica_counts_before_it_has_caught_up_with_the_leader() {
    let (mut cluster, next) = the_leader_dies_again(7);
    assert!(
        matches!(next, Some(Promotion::Established { .. })),
        "{next:?}"
    );
    let epoch = cluster.granted;
    cluster.lead(C, epoch);
    assert!(cluster.lost_an_acknowledged_record(), "{:?}", cluster.log);
}

/// NOT WANTED, as the one above, and the usual shape of a failover: L dies, and R,
/// with every record, is elected with C, which lagged. So the boundary is what C
/// held, 9, and that is all that R is known to have held. R goes back to a copy
/// from before that election, with 10 records. It leads with them, and 10 and 11
/// are gone.
#[test]
fn known_limit_a_copy_above_the_boundary_of_the_last_promotion_counts() {
    let (mut cluster, _) = open_cluster(Shape::PromotedTwice, &setup_disks());
    assert!(cluster.lead_twice(), "precondition");
    let epoch = cluster.granted;
    cluster.leader_appends_the_disputed_suffix(epoch, 9..10);
    let older_copy = cluster.nodes[R].disk.snapshot();
    cluster.leader_appends_the_disputed_suffix(epoch, 10..12);
    cluster.stop(L);
    let led = cluster.elect_next(R);
    let Some(Promotion::Established {
        committed_offset: 9,
        answered,
        ..
    }) = &led
    else {
        panic!("R leads with the vote of C: {led:?}");
    };
    assert_eq!(answered.get(&node_id(R)), Some(&12));

    cluster.prepare_copy(R, older_copy);
    cluster.put_the_copy_back(R);
    let put_back = cluster.copy_put_back.expect("the copy was put back");
    assert_eq!((put_back.end, put_back.confirmed), (10, 9));
    let next = cluster.elect_next(R);
    assert!(
        matches!(next, Some(Promotion::Established { .. })),
        "{next:?}"
    );
    let epoch = cluster.granted;
    cluster.lead(R, epoch);
    assert!(cluster.lost_an_acknowledged_record(), "{:?}", cluster.log);
}

/// Every copy of a disk, put back after every later step. For each log end the
/// node had there are two copies, the first and the last with it: in between
/// only the small files beside the log change.
fn every_copy_put_back_after_every_step(shape: Shape, nodes: [usize; 2]) {
    let setup = setup_disks();
    let clean = clean_run(shape, &setup);
    let (mut runs, mut lost, mut found_out) = (0, 0, 0);
    let mut wrong = Vec::new();
    for node in nodes {
        let end_after = |step: u64| clean.ends[step as usize - 1][node];
        let copies: Vec<u64> = (1..clean.steps)
            .filter(|step| {
                *step == 1
                    || end_after(*step) != end_after(*step - 1)
                    || end_after(*step) != end_after(*step + 1)
            })
            .collect();
        for copied_after in copies {
            for restored_after in copied_after + 1..=clean.steps {
                let fault = Fault::DiskRestored {
                    node,
                    copied_after,
                    restored_after,
                };
                let outcome = run(shape, fault, &setup);
                runs += 1;
                // A copy that lacks no record the node had is as good as a
                // restart. One that lacks a record the node held at the last
                // promotion it answered is found out. After the last step of a run
                // nobody is left to send a follower its records again.
                let put_back = outcome.copy_put_back.expect("the copy was put back");
                let lacks_nothing = end_after(copied_after) == end_after(restored_after);
                let is_behind = put_back.end < put_back.confirmed;
                lost += usize::from(!is_behind && lost_an_acknowledged_record(&outcome));
                let goes_on = outcome.steps > restored_after;
                if goes_on && (lacks_nothing || is_behind) && !outcome.violations.is_empty() {
                    eprintln!("wrong: {fault:?}, {put_back:?}");
                    wrong.push(outcome.report(shape, &fault));
                }
                found_out += usize::from(goes_on && is_behind);
            }
        }
    }
    eprintln!(
        "{shape:?}: {runs} runs with a disk put back, {found_out} of them from before the node's \
         last promotion; {lost} of the others lost an acknowledged record"
    );
    assert!(
        wrong.is_empty(),
        "{} of {runs} runs, the first: {}",
        wrong.len(),
        wrong[0]
    );
    assert!(found_out > 0, "{runs} runs");
    // NOT WANTED: see the known limits above.
    assert!(lost > 0, "{runs} runs");
}

#[test]
fn no_copy_from_before_the_last_promotion_loses_an_acknowledged_record() {
    let [(shape, nodes), _] = SWEPT;
    every_copy_put_back_after_every_step(shape, nodes);
}

#[test]
fn no_copy_from_before_the_last_promotion_loses_a_record_with_the_follower_down() {
    let [_, (shape, nodes)] = SWEPT;
    every_copy_put_back_after_every_step(shape, nodes);
}
