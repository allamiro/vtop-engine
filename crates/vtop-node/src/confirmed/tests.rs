use super::*;
use crate::promotion::{establish, fenced_lineage, held_by, Promotion, ReplicaProbe};
use std::collections::HashSet;
use vtop_broker::fencing_epochs::{caller_supersedes_suffix, compare_lineages, Lineage};
use vtop_meta::{AnswerLineage, PromotionAttestation};

const A: Uuid = Uuid::from_u128(1);
const B: Uuid = Uuid::from_u128(2);
const C: Uuid = Uuid::from_u128(3);
const D: Uuid = Uuid::from_u128(4);

fn granted(epoch: u64, holder: Uuid) -> AdminTransitionView {
    AdminTransitionView {
        epoch_from: epoch - 1,
        epoch_to: epoch,
        holder_from: None,
        holder_to: holder,
        grant: vtop_meta::GrantKind::Election,
        granted_at_ms: 0,
        granted_apply_index: epoch,
        outcome: TransitionOutcome::Pending,
        mac: None,
    }
}

fn answers(offsets: &[(Uuid, u64)]) -> Vec<QuorumAnswer> {
    offsets
        .iter()
        .map(|(node_uuid, offset)| QuorumAnswer {
            node_uuid: *node_uuid,
            offset: *offset,
            lineage: Some(AnswerLineage::Agreed),
        })
        .collect()
}

fn promoted(
    epoch: u64,
    holder: Uuid,
    boundary_offset: u64,
    quorum: Vec<QuorumAnswer>,
    attestation: Option<PromotionAttestation>,
) -> AdminTransitionView {
    AdminTransitionView {
        outcome: TransitionOutcome::Reported {
            outcome: PromotionOutcome::Established {
                boundary_offset: Some(boundary_offset),
                sealed_prefix_end: None,
                quorum,
                votes: 2,
                required: 2,
                attestation,
            },
            reported_at_ms: 0,
            reported_apply_index: epoch,
        },
        ..granted(epoch, holder)
    }
}

fn established(
    epoch: u64,
    holder: Uuid,
    boundary: u64,
    offsets: &[(Uuid, u64)],
) -> AdminTransitionView {
    promoted(epoch, holder, boundary, answers(offsets), None)
}

fn positions(
    viewer: Uuid,
    set: Option<&AdminRangeReplicaSetView>,
    chain: &[AdminTransitionView],
) -> ConfirmedPositions {
    let mut positions = ConfirmedPositions::new(viewer, set);
    chain.iter().for_each(|view| positions.note(view));
    positions
}

fn holding(offsets: &[(Uuid, u64)]) -> Vec<HeldBy> {
    offsets
        .iter()
        .map(|(node, offset)| HeldBy {
            node: *node,
            offset: *offset,
            is_provable: true,
        })
        .collect()
}

fn starting_at(starts: &[(u64, u64)]) -> Vec<EpochStart> {
    starts
        .iter()
        .map(|(epoch, start_offset)| EpochStart {
            epoch: *epoch,
            start_offset: *start_offset,
        })
        .collect()
}

/// The nodes `viewer` calls behind, with a history that began at 0.
fn behind(
    viewer: Uuid,
    set: Option<&AdminRangeReplicaSetView>,
    chain: &[AdminTransitionView],
    offsets: &[(Uuid, u64)],
) -> Vec<Uuid> {
    positions(viewer, set, chain)
        .behind(&starting_at(&[(1, 0)]), &holding(offsets))
        .into_iter()
        .map(|replica| replica.node)
        .collect()
}

/// B was promoted at 5 with boundary 7. Of what each replica answered, the part
/// up to the boundary is its position, and below it the replica is behind.
#[test]
fn a_replica_is_behind_below_what_it_held_up_to_the_boundary() {
    let chain = [
        established(5, B, 7, &[(A, 12), (B, 7), (C, 5)]),
        granted(6, C),
    ];
    let seen_by_c = positions(C, None, &chain);
    assert_eq!(
        seen_by_c.behind(&starting_at(&[(1, 0)]), &holding(&[(A, 6), (B, 3)])),
        [
            Behind {
                node: A,
                holds: 6,
                confirmed: 7,
                epoch: 5,
            },
            Behind {
                node: B,
                holds: 3,
                confirmed: 7,
                epoch: 5,
            },
        ]
    );
    for (case, held, expected) in [
        ("at the boundary", vec![(A, 7), (B, 7)], vec![]),
        ("the candidate itself", vec![(C, 1)], vec![]),
        ("empty: another rule's", vec![(A, 0)], vec![]),
        ("never answered", vec![(D, 1)], vec![]),
        ("one of two", vec![(A, 6), (B, 8)], vec![A]),
    ] {
        assert_eq!(behind(C, None, &chain, &held), expected, "{case}");
    }
    // C answered 5 itself, below the boundary.
    for (held, expected) in [(5, vec![]), (4, vec![C])] {
        assert_eq!(behind(B, None, &chain, &[(C, held)]), expected);
    }
    // The offset of an answer without a proven lineage says nothing.
    let unproven = [HeldBy {
        is_provable: false,
        ..holding(&[(A, 1)])[0]
    }];
    assert!(seen_by_c.behind(&[], &unproven).is_empty());
}

/// What makes a position worth nothing. In each case A holds 1, less than the 7
/// it once answered, and is not behind.
#[test]
fn what_ends_a_position() {
    let led = || established(5, B, 7, &[(A, 7), (B, 7), (C, 7)]);
    assert_eq!(
        behind(C, None, &[led(), granted(6, C)], &[(A, 1)]),
        [A],
        "the case to compare with"
    );

    let recorded = |recorded_at_epoch| AdminRangeReplicaSetView {
        generation: 2,
        members: vec![A, B, C],
        recorded_at_epoch,
    };
    let (before, since) = (recorded(4), recorded(5));
    let after = |set, chain: &[AdminTransitionView]| behind(C, set, chain, &[(A, 1)]);
    assert_eq!(after(Some(&before), &[led(), granted(6, C)]), [A]);
    assert!(
        after(Some(&since), &[led(), granted(6, C)]).is_empty(),
        "the replica set was recorded since"
    );

    let attestation = PromotionAttestation {
        attestation_id: Uuid::from_u128(9),
        replica_node_uuid: B,
        operator: "ops".to_owned(),
        attested_at_ms: 0,
        accepted_mark: None,
    };
    let of_an_operator = promoted(6, B, 7, answers(&[(B, 7), (C, 7)]), Some(attestation));
    let mut without_verdicts = answers(&[(B, 7), (C, 7)]);
    without_verdicts[1].lineage = None;
    let folded = AdminTransitionView {
        epoch_from: 5,
        ..granted(8, B)
    };
    for (case, next, epoch) in [
        ("an operator's promotion", of_an_operator, 7),
        (
            "a promotion recorded without verdicts",
            promoted(6, B, 7, without_verdicts, None),
            7,
        ),
        ("a standalone one", promoted(6, B, 7, Vec::new(), None), 7),
        ("a folded run", folded, 9),
        ("a gap", granted(7, B), 8),
    ] {
        assert!(
            after(None, &[led(), next, granted(epoch, C)]).is_empty(),
            "{case}"
        );
    }
}

/// A replica that is behind may be counted, if the new leader holds all there is.
/// Until that leader has filled it, which it may not live to do, the replica holds
/// as little as before. So its position stays, whoever asks next. C, which that
/// promotion counted too, agrees with it from then on, and its grant ends nothing.
#[test]
fn a_promotion_that_counted_a_replica_with_less_leaves_its_position() {
    let led = || established(5, A, 7, &[(A, 7), (B, 7)]);
    let counted_with_less = || established(6, A, 8, &[(A, 9), (B, 1), (C, 8)]);
    for asked_by in [A, C] {
        let chain = [
            led(),
            counted_with_less(),
            granted(7, C),
            granted(8, asked_by),
        ];
        let seen = positions(asked_by, None, &chain);
        let own = starting_at(&[(1, 0)]);
        for (holds, expected) in [(1, true), (6, true), (7, false)] {
            let lost = Behind {
                node: B,
                holds,
                confirmed: 7,
                epoch: 5,
            };
            let expected: Vec<Behind> = expected.then_some(lost).into_iter().collect();
            assert_eq!(seen.behind(&own, &holding(&[(B, holds)])), expected);
        }
    }
    // One that answered with as much or more has the newer position.
    let answered_again = established(6, A, 8, &[(A, 9), (B, 8), (C, 8)]);
    let found = positions(C, None, &[led(), answered_again, granted(7, C)])
        .behind(&starting_at(&[(1, 0)]), &holding(&[(B, 7)]));
    assert_eq!(
        found.first().map(|lost| (lost.confirmed, lost.epoch)),
        Some((8, 6))
    );
}

/// An epoch granted to a node that may not hold the records up to the boundary
/// ends the positions, since its fence may have cut them. One granted to a node
/// that agreed, then or at a later promotion, does not.
#[test]
fn a_grant_to_a_node_that_did_not_agree_ends_a_position() {
    let led = || established(5, A, 7, &[(A, 7), (B, 7)]);
    let held = [(A, 1)];
    assert_eq!(
        behind(B, None, &[led(), granted(6, A), granted(7, B)], &held),
        [A]
    );
    assert!(behind(B, None, &[led(), granted(6, C), granted(7, B)], &held).is_empty());
    let led_again = established(6, B, 7, &[(B, 7), (C, 7)]);
    assert_eq!(
        behind(
            B,
            None,
            &[led(), led_again, granted(7, C), granted(8, B)],
            &held
        ),
        [A]
    );
}

/// If the candidate is the one that did not answer, it knows where its own fence
/// can have cut: where a stretch of its log begins.
#[test]
fn a_candidate_knows_where_its_own_fence_can_have_cut() {
    let chain = [
        established(5, A, 7, &[(A, 7), (B, 7)]),
        granted(6, C),
        granted(7, C),
    ];
    let seen_by_c = positions(C, None, &chain);
    let own = starting_at(&[(1, 0), (4, 3), (7, 9)]);
    for (holds, own, expected) in [
        (2, &own[..], vec![B]),
        (3, &own[..], vec![]),
        (4, &own[..], vec![B]),
        // Without a history nothing is known.
        (2, &own[..0], vec![]),
    ] {
        let found = seen_by_c.behind(own, &holding(&[(B, holds), (C, 9)]));
        let nodes: Vec<Uuid> = found.iter().map(|replica| replica.node).collect();
        assert_eq!(nodes, expected, "B holds {holds}, C's history {own:?}");
    }
    // A agreed with B's log, was asked with C's, and was not cut at 3. So B was
    // not either. That needs A to hold what it confirmed, and C to go on.
    for (a, c, expected) in [(7, 9, vec![B]), (6, 9, vec![A]), (7, 3, vec![])] {
        let found = seen_by_c.behind(&own, &holding(&[(A, a), (B, 3), (C, c)]));
        let nodes: Vec<Uuid> = found.iter().map(|replica| replica.node).collect();
        assert_eq!(nodes, expected, "A holds {a}, C {c}");
    }
    // Another leader since may have brought C the records it lacked, and then
    // its history shows the fence at 6 no more.
    let led_since = [
        established(5, A, 7, &[(A, 7), (B, 7)]),
        granted(6, C),
        established(7, A, 7, &[(A, 7), (C, 7)]),
        granted(8, C),
    ];
    assert!(behind(C, None, &led_since, &[(B, 2)]).is_empty());
}

/// One that is behind counts only if nothing can be missing: everybody answered,
/// the lineage of all is proven, and the candidate holds the most.
#[test]
fn a_replica_that_is_behind_counts_only_if_the_candidate_holds_all_there_is() {
    let lost = [Behind {
        node: B,
        holds: 3,
        confirmed: 7,
        epoch: 5,
    }];
    let held = |offsets: &[(Uuid, u64)]| left_out(&lost, 3, A, &holding(offsets));
    assert!(held(&[(A, 9), (B, 3), (C, 9)]).is_empty());
    assert!(held(&[(A, 9), (B, 3), (C, 0)]).is_empty());
    assert_eq!(held(&[(A, 9), (B, 3)]), [B], "C did not answer");
    assert_eq!(held(&[(A, 9), (B, 3), (C, 10)]), [B], "C holds more");
    let mut unproven = holding(&[(A, 9), (B, 3), (C, 9)]);
    unproven[2].is_provable = false;
    assert_eq!(left_out(&lost, 3, A, &unproven), [B]);
}

/// A range whose disks keep everything, for the search below. Records are the
/// epochs they were written under; everything that judges them is the real code.
#[derive(Clone, PartialEq, Eq, Hash)]
struct World {
    logs: Vec<Vec<u64>>,
    epoch: u64,
    leader: Option<usize>,
    published: u64,
    /// What each node derives from metadata's chain.
    positions: Vec<ConfirmedPositions>,
}

fn node(index: usize) -> Uuid {
    Uuid::from_u128(index as u128 + 1)
}

/// The history of a log that adopts `adopted` at its end.
fn history(log: &[u64], adopted: u64) -> Vec<EpochStart> {
    let mut starts: Vec<EpochStart> = Vec::new();
    for (offset, epoch) in (0..).zip(log.iter().chain([&adopted])) {
        if starts.last().is_none_or(|last| last.epoch != *epoch) {
            starts.push(EpochStart {
                epoch: *epoch,
                start_offset: offset,
            });
        }
    }
    starts
}

impl World {
    /// Node 0 leads at 1, and its first record is on every replica.
    fn new(size: usize) -> Self {
        let empty: Vec<(Uuid, u64)> = (0..size).map(|index| (node(index), 0)).collect();
        let first = established(1, node(0), 0, &empty);
        Self {
            logs: vec![vec![1]; size],
            epoch: 1,
            leader: Some(0),
            published: 0,
            positions: (0..size)
                .map(|viewer| positions(node(viewer), None, std::slice::from_ref(&first)))
                .collect(),
        }
    }

    fn append(&self) -> Option<Self> {
        let mut next = self.clone();
        next.logs[self.leader?].push(self.epoch);
        Some(next)
    }

    /// The leader sends `to` the first record it lacks, over whatever it holds
    /// there.
    fn copy(&self, to: usize) -> Option<Self> {
        let leader = self.leader.filter(|leader| *leader != to)?;
        let (from, held) = (&self.logs[leader], &self.logs[to]);
        let same = from.iter().zip(held).take_while(|(a, b)| a == b).count();
        let record = *from.get(same)?;
        let mut next = self.clone();
        next.logs[to].truncate(same);
        next.logs[to].push(record);
        Some(next)
    }

    /// What `follower` holds after the fence of `candidate`, and the verdict.
    fn fence(&self, candidate: usize, follower: usize, epoch: u64) -> (Vec<u64>, AnswerLineage) {
        let caller = history(&self.logs[candidate], epoch);
        let mut log = self.logs[follower].clone();
        let mine = history(&log, epoch);
        let mut cut = 0;
        if let Lineage::DivergesAt(at) = compare_lineages(&mine, &caller) {
            let tail = log.len() as u64;
            if at < tail && caller_supersedes_suffix(&mine, &caller, at, tail, epoch) {
                log.truncate(at as usize);
                cut = tail - at;
            }
        }
        let verdict = fenced_lineage(
            &caller,
            &history(&log, epoch),
            log.len() as u64,
            cut,
            self.logs[candidate].len() as u64,
        );
        (log, verdict)
    }

    /// An election in which `candidate` reaches `others`: the range after it, if
    /// nobody leads and if the candidate does, and who was called behind.
    fn elect(&self, candidate: usize, others: &[usize]) -> (Self, Option<Self>, Vec<Behind>) {
        let epoch = self.epoch + 1;
        let id = node(candidate);
        let own = history(&self.logs[candidate], epoch);
        let mut next = self.clone();
        next.epoch = epoch;
        next.leader = None;
        let probe = |index: usize, held: &[u64], lineage| ReplicaProbe {
            node_id: node(index),
            local_committed_offset: Some(held.len() as u64),
            lineage,
            holds: None,
        };
        let mut probes = vec![probe(
            candidate,
            &self.logs[candidate],
            AnswerLineage::Agreed,
        )];
        for other in others {
            let (log, lineage) = self.fence(candidate, *other, epoch);
            probes.push(probe(*other, &log, lineage));
            next.logs[*other] = log;
        }
        let mut seen = self.positions[candidate].clone();
        seen.note(&granted(epoch, id));
        let behind = seen.behind(&own, &held_by(&probes));

        let noted = |world: &Self, view: &AdminTransitionView| {
            let mut world = world.clone();
            world.positions.iter_mut().for_each(|seen| seen.note(view));
            world
        };
        let promotion = establish(&probes, self.logs.len(), id, Some(self.published));
        let led = match promotion {
            Promotion::Established {
                committed_offset, ..
            } => {
                let quorum = probes.iter().map(|probe| QuorumAnswer {
                    node_uuid: probe.node_id,
                    offset: probe.local_committed_offset.unwrap_or_default(),
                    lineage: Some(probe.lineage),
                });
                let view = promoted(epoch, id, committed_offset, quorum.collect(), None);
                let mut led = noted(&next, &view);
                led.leader = Some(candidate);
                led.published = self.published.max(committed_offset);
                Some(led)
            }
            _ => None,
        };
        (noted(&next, &granted(epoch, id)), led, behind)
    }
}

/// Liveness: no replica whose disk kept everything is ever called behind. Every
/// order of up to seven appends, copies and elections of three replicas, with
/// logs of up to four records. Seven is enough to find what goes wrong if a
/// candidate does not look for its own cuts. What goes wrong if a position
/// outlives a grant to another node that did not agree takes longer, and the
/// random runs below find it.
#[test]
fn no_replica_with_an_intact_disk_is_behind_in_any_order_of_events() {
    const STEPS: usize = 7;
    let start = World::new(3);
    let mut seen: HashSet<World> = HashSet::from([start.clone()]);
    let mut newest = vec![start];
    let (mut judged, mut led) = (0, 0);
    for _ in 0..STEPS {
        let mut found = Vec::new();
        for world in newest {
            let is_short = world.logs.iter().all(|log| log.len() < 4);
            let mut next: Vec<World> = (0..3).filter_map(|to| world.copy(to)).collect();
            next.extend(world.append().filter(|_| is_short));
            for candidate in 0..3 {
                let (one, other) = ((candidate + 1) % 3, (candidate + 2) % 3);
                for others in [&[one][..], &[other], &[one, other]] {
                    let (refused, promoted, behind) = world.elect(candidate, others);
                    judged += 1;
                    assert!(
                        behind.is_empty(),
                        "node {candidate} with {others:?}: {}, of logs {:?}",
                        listed(&behind),
                        world.logs
                    );
                    led += usize::from(promoted.is_some());
                    next.push(refused);
                    next.extend(promoted);
                }
            }
            found.extend(next.into_iter().filter(|world| seen.insert(world.clone())));
        }
        newest = found;
    }
    assert!(
        judged > 100_000 && led > 10_000,
        "{judged} judged, {led} led"
    );
}

/// The same for larger sets and longer runs, at random from a fixed seed.
#[test]
fn no_replica_with_an_intact_disk_is_behind_in_long_runs_of_larger_sets() {
    for size in 3..=5_usize {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64 ^ size as u64;
        let mut below = |limit: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % limit as u64) as usize
        };
        let mut led = 0;
        for _ in 0..1_500 {
            let mut world = World::new(size);
            for _ in 0..40 {
                let next = match below(20) {
                    0..=4 => world.append().filter(|next| next.logs[0].len() < 12),
                    5..=12 => world.copy(below(size)),
                    _ => {
                        let candidate = below(size);
                        let others: Vec<usize> = (0..size)
                            .filter(|other| *other != candidate && below(5) < 3)
                            .collect();
                        let (refused, promoted, behind) = world.elect(candidate, &others);
                        assert!(behind.is_empty(), "{size} replicas: {}", listed(&behind));
                        let promoted = promoted.filter(|_| below(5) > 0);
                        led += usize::from(promoted.is_some());
                        Some(promoted.unwrap_or(refused))
                    }
                };
                world = next.unwrap_or(world);
            }
        }
        assert!(led > 1_000, "{size} replicas: {led} led");
    }
}
