//! A range nobody can lead stops growing the metadata state (#727).
//!
//! Every epoch a range takes leaves a transition record, and none was ever
//! removed: 6.5 days without a leader left 87,021 of them on every metadata
//! node. From feature level 11 each run of old epochs with no recorded
//! promotion is one record. What the records of every epoch would have been is
//! known here from the same commands applied below that level.

use std::io::Write as _;
use std::time::Instant;
use uuid::Uuid;
use vtop_meta::{
    AnswerLineage, Attribution, CommandActor, CommandEnvelope, GrantKind, MetaKey,
    MetaStateMachine, MetaValue, MetadataCommand, MetadataError, MetadataResponse,
    PromotionOutcome, PromotionRefusal, QuorumAnswer, RangeTransitionRecord, TransitionOutcome,
    DEDUP_CAPACITY, MEMBERSHIP_INTENT_FEATURE_LEVEL, NODE_VERSION_REPORTS_FEATURE_LEVEL,
    RETAINED_TRANSITION_EPOCHS, SUPPORTED_FEATURE_LEVEL, TRANSITION_FOLDING_FEATURE_LEVEL,
};

const TOPIC: Uuid = Uuid::from_u128(0x20);
const RANGE: Uuid = Uuid::from_u128(0x21);
const NODES: [Uuid; 3] = [
    Uuid::from_u128(0xA0),
    Uuid::from_u128(0xA1),
    Uuid::from_u128(0xA2),
];
const START_MS: i64 = 1_750_000_000_000;
const BELOW: u32 = TRANSITION_FOLDING_FEATURE_LEVEL - 1;
const FOLDING: u32 = TRANSITION_FOLDING_FEATURE_LEVEL;

/// The two nodes that take the range in turn.
fn holder_of(epoch: u64) -> Uuid {
    NODES[(epoch % 2) as usize]
}

/// A metadata state and every command that led to it.
#[derive(Clone)]
struct Meta {
    state: MetaStateMachine,
    log: Vec<MetadataCommand>,
}

impl Meta {
    /// Three data nodes that can run this build, a range, and `level`.
    fn at(level: u32) -> Self {
        let mut meta = Self {
            state: MetaStateMachine::new(),
            log: Vec::new(),
        };
        for (port, node_uuid) in (9200..).zip(NODES) {
            meta.apply(|env| MetadataCommand::RegisterNode {
                env,
                node_uuid,
                addr: format!("10.0.0.1:{port}"),
                expected_generation: None,
            });
        }
        meta.apply(|env| MetadataCommand::CreateTopic {
            env,
            name: "events.v1".to_owned(),
            topic_uuid: TOPIC,
            root_range_uuid: RANGE,
        });
        meta.raise(NODE_VERSION_REPORTS_FEATURE_LEVEL);
        for node_uuid in NODES {
            meta.apply(|env| MetadataCommand::ReportNodeVersion {
                env,
                node_uuid,
                release: "0.13.0".to_owned(),
                max_replica_protocol: 2,
                supported_feature_level: FOLDING,
            });
        }
        meta.raise(level);
        meta
    }

    fn apply(
        &mut self,
        command: impl FnOnce(CommandEnvelope) -> MetadataCommand,
    ) -> MetadataResponse {
        let index = self.log.len() as u64 + 1;
        let command = command(CommandEnvelope {
            request_id: Uuid::from_u128(0xF00D_0000 + u128::from(index)),
            issued_at_ms: START_MS + 1_000 * index as i64,
        });
        let response = self.state.apply(index, &command);
        self.log.push(command);
        response
    }

    fn raise(&mut self, level: u32) {
        let raised = self.apply(|env| MetadataCommand::SetFeatureLevel {
            env,
            feature_level: level,
        });
        assert!(
            matches!(raised, MetadataResponse::Ack { generation } if generation >= u64::from(level)),
            "raise to {level}: {raised:?}"
        );
    }

    /// The range's next epoch, taken once the lease before it has run out.
    fn take_epoch(&mut self) -> u64 {
        let (last, generation) = self.epoch_and_generation(TOPIC, RANGE);
        let epoch = last + 1;
        let granted = self.apply(|env| MetadataCommand::AcquireRangeLease {
            env,
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: holder_of(epoch),
            expected_range_generation: generation,
            lease_duration_ms: 1,
        });
        assert_eq!(
            granted,
            MetadataResponse::LeaseGranted {
                fencing_epoch: epoch
            }
        );
        epoch
    }

    /// `epochs` more epochs of a range, one after another.
    fn grant(&mut self, (topic_uuid, range_uuid, epochs): (Uuid, Uuid, u64)) {
        for _ in 0..epochs {
            let (epoch, generation) = self.epoch_and_generation(topic_uuid, range_uuid);
            let granted = self.apply(|env| MetadataCommand::GrantRangeLease {
                env,
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder_of(epoch + 1),
                expected_range_generation: generation,
            });
            assert_eq!(
                granted,
                MetadataResponse::LeaseGranted {
                    fencing_epoch: epoch + 1
                }
            );
        }
    }

    /// Split a range at the epoch it is in.
    fn split(
        &mut self,
        (topic_uuid, parent_range_uuid, _): (Uuid, Uuid, u64),
        left_range_uuid: Uuid,
        right_range_uuid: Uuid,
    ) {
        let (epoch, generation) = self.epoch_and_generation(topic_uuid, parent_range_uuid);
        let split = self.apply(|env| MetadataCommand::SplitRange {
            env,
            topic_uuid,
            parent_range_uuid,
            left_range_uuid,
            right_range_uuid,
            transition_id: Uuid::from_u128(0x5711 + parent_range_uuid.as_u128()),
            barrier_offset: 0,
            expected_range_generation: generation,
            holder_node_uuid: holder_of(epoch),
            fencing_epoch: epoch,
        });
        assert!(matches!(split, MetadataResponse::Ack { .. }), "{split:?}");
    }

    fn epoch_and_generation(&self, topic_uuid: Uuid, range_uuid: Uuid) -> (u64, u64) {
        let range = MetaKey::Range {
            topic_uuid,
            range_uuid,
        };
        let Some(MetaValue::Range(range)) = self.state.record(&range) else {
            panic!("no such range");
        };
        (range.fencing_epoch, range.generation)
    }

    fn report(&mut self, epoch: u64, outcome: PromotionOutcome) -> MetadataResponse {
        self.apply(|env| MetadataCommand::ReportPromotionOutcome {
            env,
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: holder_of(epoch),
            fencing_epoch: epoch,
            outcome,
        })
    }

    fn set_replicas(&mut self, members: &[Uuid], expected_generation: u64) -> MetadataResponse {
        self.apply(|env| MetadataCommand::SetRangeReplicaSet {
            env,
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            members: members.to_vec(),
            expected_generation,
        })
    }

    fn chain(&self) -> Vec<RangeTransitionRecord> {
        self.state.range_transitions(TOPIC, RANGE, 0, usize::MAX)
    }

    fn bytes(&self) -> Vec<u8> {
        self.state.encode_snapshot().expect("a snapshot")
    }
}

fn refused() -> PromotionOutcome {
    PromotionOutcome::Refused {
        reason: PromotionRefusal::QuorumUnavailable,
    }
}

/// Both nodes that take turns answered, and hold `boundary` records.
fn established(boundary: u64) -> PromotionOutcome {
    PromotionOutcome::Established {
        boundary_offset: Some(boundary),
        sealed_prefix_end: None,
        quorum: NODES[..2]
            .iter()
            .map(|node_uuid| QuorumAnswer {
                node_uuid: *node_uuid,
                offset: boundary,
                lineage: Some(AnswerLineage::Agreed),
            })
            .collect(),
        votes: 2,
        required: 2,
        attestation: None,
    }
}

fn is_established(transition: &RangeTransitionRecord) -> bool {
    matches!(
        transition.outcome,
        TransitionOutcome::Reported {
            outcome: PromotionOutcome::Established { .. },
            ..
        }
    )
}

/// One epoch of a range that is mostly refused. Now and then it is led, for
/// one epoch or three in a row; one holder in 500 never reports, and another
/// reports 900 epochs late that it was promoted after all.
fn one_epoch(meta: &mut Meta) -> Vec<MetadataResponse> {
    let epoch = meta.take_epoch();
    let mut responses = Vec::new();
    if epoch.is_multiple_of(500) || (2_101..=2_103).contains(&epoch) {
        responses.push(meta.report(epoch, established(epoch)));
    } else if ![1, 2].contains(&(epoch % 500)) {
        responses.push(meta.report(epoch, refused()));
    }
    if epoch > 900 && (epoch - 900) % 500 == 1 {
        responses.push(meta.report(epoch - 900, established(epoch - 900)));
    }
    for response in &responses {
        assert!(
            matches!(response, MetadataResponse::TransitionRecorded { .. }),
            "epoch {epoch}: {response:?}"
        );
    }
    responses
}

/// What the records of every epoch come to once the old ones are folded.
fn folded(every: &[RangeTransitionRecord]) -> Vec<RangeTransitionRecord> {
    let current = every.last().map_or(0, |newest| newest.epoch_to);
    let folds = |transition: &RangeTransitionRecord| {
        transition.epoch_to + RETAINED_TRANSITION_EPOCHS <= current && !is_established(transition)
    };
    every
        .chunk_by(|one, next| folds(one) && folds(next))
        .map(|run| {
            let (first, last) = (&run[0], &run[run.len() - 1]);
            RangeTransitionRecord {
                epoch_from: first.epoch_from,
                epoch_to: last.epoch_to,
                holder_from: first.holder_from,
                holder_to: last.holder_to,
                grant: last.grant,
                granted_at_ms: first.granted_at_ms,
                granted_apply_index: first.granted_apply_index,
                outcome: last.outcome.clone(),
            }
        })
        .collect()
}

/// #727: a range that is refused for ever costs what it cost after its first
/// 1,024 epochs.
#[test]
fn a_range_nobody_can_lead_stops_growing_the_state() {
    const SETTLED: u64 = 40_000;
    const EPOCHS: u64 = 60_000;
    // Two commands an epoch, so the table of request ids is full by then.
    assert!(2 * SETTLED > DEDUP_CAPACITY as u64);
    let mut meta = Meta::at(FOLDING);
    let before = meta.state.record_count();
    let mut settled = 0;
    for _ in 0..EPOCHS {
        let epoch = meta.take_epoch();
        meta.report(epoch, refused());
        if epoch == SETTLED {
            settled = meta.bytes().len();
        }
    }
    let chain = meta.chain();
    assert_eq!(chain.len() as u64, 1 + RETAINED_TRANSITION_EPOCHS);
    assert_eq!(meta.state.record_count(), before + chain.len());
    assert_eq!(
        meta.bytes().len(),
        settled,
        "the snapshot grew between epoch {SETTLED} and {EPOCHS}"
    );

    // The one record says which epochs it stands for, and how many.
    let old = EPOCHS - RETAINED_TRANSITION_EPOCHS;
    let run = &chain[0];
    assert_eq!((run.epoch_from, run.epoch_to), (0, old));
    assert_eq!((run.holder_from, run.holder_to), (None, holder_of(old)));
    assert_eq!(run.grant, GrantKind::Election);
    assert!(chain[1..]
        .iter()
        .all(|transition| transition.epoch_to - transition.epoch_from == 1));
    assert!(chain
        .windows(2)
        .all(|pair| pair[0].epoch_to == pair[1].epoch_from));
    assert_eq!(chain.last().unwrap().epoch_to, EPOCHS);
}

/// The same commands, applied at level 10 and at 11: the same answers, every
/// established promotion as it was reported, and between them the runs that
/// the records of level 10 fold into, at every step.
#[test]
fn the_chain_is_what_the_records_of_every_epoch_fold_into() {
    let (mut every, mut meta) = (Meta::at(BELOW), Meta::at(FOLDING));
    for epoch in 1..=6_000u64 {
        assert_eq!(one_epoch(&mut every), one_epoch(&mut meta), "epoch {epoch}");
        if epoch % 487 == 0 || epoch == 6_000 {
            let expected = folded(&every.chain());
            assert_eq!(meta.chain(), expected, "at epoch {epoch}");
        }
    }
    let (every, chain) = (every.chain(), meta.chain());
    assert_eq!(every.len(), 6_000);
    let led = |chain: &[RangeTransitionRecord]| -> Vec<RangeTransitionRecord> {
        chain
            .iter()
            .filter(|t| is_established(t))
            .cloned()
            .collect()
    };
    assert_eq!(led(&chain), led(&every));
    let epochs: u64 = chain.iter().map(|t| t.epoch_to - t.epoch_from).sum();
    assert_eq!(epochs, 6_000, "each epoch is covered once");
    // The newest 1,024, and below them 22 promotions with a run around each.
    assert!(chain.len() < 1_024 + 2 * 25, "{} records", chain.len());
}

/// What reads the chain to decide something: whether a replica set may change
/// (`MetaStateMachine::established_under`), and a candidate's scan for the
/// highest boundary and the newest promotion. All of it is the same.
#[test]
fn nothing_that_decides_on_the_chain_sees_a_difference() {
    /// As the lease agent reads it: page after page, from epoch 1.
    fn scan(state: &MetaStateMachine) -> (Option<u64>, Option<(u64, Uuid)>, usize) {
        let (mut floor, mut newest, mut pages, mut from) = (None::<u64>, None, 0, 1);
        loop {
            let page = state.range_transitions(TOPIC, RANGE, from, 256);
            pages += 1;
            for transition in &page {
                if let TransitionOutcome::Reported {
                    outcome:
                        PromotionOutcome::Established {
                            boundary_offset, ..
                        },
                    ..
                } = &transition.outcome
                {
                    floor = floor.max(*boundary_offset);
                    newest = Some((transition.epoch_to, transition.holder_to));
                }
            }
            match page.last() {
                Some(last) if page.len() == 256 => from = last.epoch_to + 1,
                _ => return (floor, newest, pages),
            }
        }
    }

    let mut machines = [Meta::at(BELOW), Meta::at(FOLDING)];
    let answers = machines.each_mut().map(|meta| {
        let mut answers = Vec::new();
        answers.push(meta.set_replicas(&NODES, 0));
        // Led under that set once, early on, and never again.
        for _ in 0..5 {
            meta.take_epoch();
        }
        answers.push(meta.report(5, established(70)));
        for _ in 0..10_000 {
            let epoch = meta.take_epoch();
            answers.push(meta.report(epoch, refused()));
        }
        // The promotion of epoch 5 still allows the change...
        let allowed = meta.set_replicas(&NODES[..2], 1);
        assert_eq!(allowed, MetadataResponse::Ack { generation: 2 });
        answers.push(allowed);
        // ...and none was made under the set that is recorded now.
        for _ in 0..3_000 {
            let epoch = meta.take_epoch();
            answers.push(meta.report(epoch, refused()));
        }
        let too_early = meta.set_replicas(&NODES, 2);
        assert!(
            matches!(&too_early, MetadataResponse::Rejected(why)
                if why.to_string().contains("has not been led under the current replica set")),
            "{too_early:?}"
        );
        answers.push(too_early);
        answers
    });
    assert_eq!(answers[0], answers[1]);

    let [every, meta] = machines.map(|meta| scan(&meta.state));
    assert_eq!((every.0, every.1), (Some(70), Some((5, holder_of(5)))));
    assert_eq!((meta.0, meta.1), (every.0, every.1));
    assert_eq!((every.2, meta.2), (51, 5), "pages a candidate reads");
}

/// A report about an old epoch changes nothing, whatever holds the epoch now,
/// and is refused in the same words by a voter that folded the epochs one by
/// one, one that folded them at the raise, and one restored from a snapshot.
#[test]
fn a_late_report_for_an_old_epoch_is_refused() {
    const EPOCHS: u64 = 3_000;
    const LED: [u64; 2] = [1_000, 1_002];
    let run = |level: u32| {
        let mut meta = Meta::at(level);
        for _ in 0..EPOCHS {
            let epoch = meta.take_epoch();
            let outcome = if LED.contains(&epoch) {
                established(epoch)
            } else {
                refused()
            };
            meta.report(epoch, outcome);
        }
        meta.raise(FOLDING);
        meta
    };
    let one_by_one = run(FOLDING);
    let at_the_raise = run(BELOW);
    let mut restored = one_by_one.clone();
    restored.state = MetaStateMachine::decode_snapshot(&one_by_one.bytes()).unwrap();
    let newest_old = EPOCHS - RETAINED_TRANSITION_EPOCHS;
    let covered: Vec<(u64, u64)> = one_by_one.chain()[..5]
        .iter()
        .map(|transition| (transition.epoch_from, transition.epoch_to))
        .collect();
    assert_eq!(
        covered,
        [
            (0, 999),
            (999, 1_000),
            (1_000, 1_001),
            (1_001, 1_002),
            (1_002, newest_old)
        ]
    );

    // In a run, the last of one, led, alone between two that were led, and the
    // last of the newest run.
    for epoch in [1, 500, 999, 1_000, 1_001, newest_old] {
        let mut answers = Vec::new();
        for voter in [&one_by_one, &at_the_raise, &restored] {
            let mut voter = voter.clone();
            let before = voter.chain();
            answers.push(voter.report(epoch, established(9_999)));
            assert_eq!(voter.chain(), before, "epoch {epoch}");
        }
        assert!(
            matches!(&answers[0], MetadataResponse::Rejected(why)
                if why.to_string().contains("takes no more reports")),
            "epoch {epoch}: {:?}",
            answers[0]
        );
        assert!(answers.iter().all(|answer| *answer == answers[0]));
    }

    // The oldest epoch with a record of its own still takes one, and keeps it
    // when its turn comes. An epoch never granted is not found, as before.
    let mut meta = one_by_one;
    assert_eq!(
        meta.report(newest_old + 1, established(9_999)),
        MetadataResponse::TransitionRecorded {
            fencing_epoch: newest_old + 1
        }
    );
    meta.take_epoch();
    meta.take_epoch();
    let led = meta.chain();
    let led = led.iter().find(|t| t.epoch_to == newest_old + 1).unwrap();
    assert!(is_established(led) && led.epoch_from == newest_old);
    assert_eq!(
        meta.report(EPOCHS + 3, refused()),
        MetadataResponse::Rejected(MetadataError::NotFound)
    );
}

/// The raise folds every range it finds, each from its own records: a long one
/// after a short one and after one of exactly 1,024 epochs, two in one topic,
/// one in another, and one that was never granted. It is sent as `vtopctl`'s is
/// committed from level 9 on, with who asked for it.
#[test]
fn the_raise_folds_each_range_on_its_own() {
    const OTHER_TOPIC: Uuid = Uuid::from_u128(0x30);
    const OTHER_RANGE: Uuid = Uuid::from_u128(0x12);
    // In the order of their keys, with the epochs each takes.
    const RANGES: [(Uuid, Uuid, u64); 6] = [
        (TOPIC, Uuid::from_u128(0x11), 500),
        (TOPIC, RANGE, 1_024),
        (TOPIC, Uuid::from_u128(0x31), 3_000),
        (OTHER_TOPIC, OTHER_RANGE, 1_025),
        (OTHER_TOPIC, Uuid::from_u128(0x13), 2_000),
        (OTHER_TOPIC, Uuid::from_u128(0x14), 0),
    ];
    let chains = |meta: &Meta| {
        RANGES.map(|(topic_uuid, range_uuid, _)| {
            meta.state
                .range_transitions(topic_uuid, range_uuid, 0, usize::MAX)
        })
    };
    let build = |level: u32| {
        let mut meta = Meta::at(level);
        meta.apply(|env| MetadataCommand::CreateTopic {
            env,
            name: "events.v2".to_owned(),
            topic_uuid: OTHER_TOPIC,
            root_range_uuid: OTHER_RANGE,
        });
        let [short, first, long, second, middle, unused] = RANGES;
        for (parent, left, right) in [(first, short, long), (second, middle, unused)] {
            meta.grant(parent);
            meta.split(parent, left.1, right.1);
        }
        for range in [middle, long, short] {
            meta.grant(range);
        }
        meta
    };
    let mut meta = build(BELOW);
    let every = chains(&meta);
    let taken = RANGES.map(|(_, _, epochs)| epochs);
    assert_eq!(every.each_ref().map(|chain| chain.len() as u64), taken);

    let raised = meta.apply(|env| MetadataCommand::Attributed {
        attribution: Attribution {
            actor: CommandActor::Named("ops-alice".to_owned()),
            peer: None,
            vouched_by: 1,
            recorded_at_ms: START_MS,
        },
        subject: Box::new(MetadataCommand::SetFeatureLevel {
            env,
            feature_level: FOLDING,
        }),
    });
    assert_eq!(
        raised,
        MetadataResponse::Ack {
            generation: u64::from(FOLDING)
        }
    );
    let after = chains(&meta);
    assert_eq!(after, every.each_ref().map(|chain| folded(chain)));
    assert_eq!(
        after.each_ref().map(Vec::len),
        [500, 1_024, 1_025, 1_025, 1_025, 0]
    );
    assert_eq!(after, chains(&build(FOLDING)), "folded from the start");
}

/// The raise finds the soak's chain. What it leaves is what folding from the
/// start would have left, on every voter, and it takes one apply.
///
/// Apply holds the store's lock, and a leader silent for the shortest election
/// timeout (300 ms) is replaced. The time it takes here, in a build without
/// optimisation, is printed past the test harness, beside that of encoding a
/// snapshot of the same state, which every voter does under that lock each
/// 5,000 commands anyway. The raise takes about a third of that. It is held to
/// ten times, about 30 times what it takes, so a slow runner does not fail it:
/// the check is for a cost that grows faster than the chain.
#[test]
fn the_raise_folds_a_long_chain_at_once_and_alike_on_every_voter() {
    const EPOCHS: u64 = 90_000;
    let build = |level: u32| {
        let mut meta = Meta::at(level);
        for _ in 0..EPOCHS {
            let epoch = meta.take_epoch();
            if epoch.is_multiple_of(1_000) {
                meta.report(epoch, established(epoch));
            }
        }
        meta
    };
    let mut meta = build(BELOW);
    let every = meta.chain();
    assert_eq!(every.len() as u64, EPOCHS);
    let started = Instant::now();
    let snapshot = meta.bytes();
    let encoding = started.elapsed();
    let mut restored = meta.clone();
    restored.state = MetaStateMachine::decode_snapshot(&snapshot).unwrap();

    let started = Instant::now();
    meta.raise(FOLDING);
    let raising = started.elapsed();
    let _ = writeln!(
        std::io::stderr(),
        "the raise folded {EPOCHS} transition records into {} in {raising:?}; encoding the \
         snapshot of that state took {encoding:?}",
        meta.chain().len()
    );
    assert!(
        raising < 10 * encoding,
        "the raise took {raising:?}, the snapshot {encoding:?}"
    );
    assert_eq!(meta.chain(), folded(&every));

    restored.raise(FOLDING);
    let mut replayed = MetaStateMachine::new();
    for (index, command) in (1..).zip(&meta.log) {
        replayed.apply(index, command);
    }
    assert!(replayed == meta.state && restored.state == meta.state);
    assert_eq!(replayed.encode_snapshot().unwrap(), meta.bytes());
    assert_eq!(restored.bytes(), meta.bytes());

    let mut from_the_start = build(FOLDING);
    from_the_start.raise(FOLDING);
    assert_eq!(from_the_start.chain(), meta.chain());
}

/// Snapshots taken anywhere, before the raise, across it and in the middle of
/// a run: a voter restored from each goes on exactly as one that never stopped.
#[test]
fn a_restored_voter_goes_on_exactly_as_one_that_never_stopped() {
    let mut meta = Meta::at(BELOW);
    for _ in 0..2_000 {
        one_epoch(&mut meta);
    }
    meta.raise(FOLDING);
    for _ in 0..2_500 {
        one_epoch(&mut meta);
    }
    let (mut steady, mut restored) = (MetaStateMachine::new(), MetaStateMachine::new());
    let raise = meta
        .log
        .iter()
        .rposition(|command| matches!(command, MetadataCommand::SetFeatureLevel { .. }));
    let raise = raise.unwrap() as u64 + 1;
    for (index, command) in (1..).zip(&meta.log) {
        assert_eq!(
            restored.apply(index, command),
            steady.apply(index, command),
            "command {index}"
        );
        if index % 211 == 0 || (raise - 1..=raise + 1).contains(&index) {
            let bytes = restored.encode_snapshot().unwrap();
            assert_eq!(bytes, steady.encode_snapshot().unwrap(), "at {index}");
            restored = MetaStateMachine::decode_snapshot(&bytes).unwrap();
        }
    }
    assert!(steady == meta.state && restored == meta.state);
    assert_eq!(restored.encode_snapshot().unwrap(), meta.bytes());
}

/// Below the level nothing is different: each epoch keeps its record, the
/// oldest still takes a report, and the state is, byte for byte, the one the
/// code before this change made of the same commands.
#[test]
fn below_the_level_the_state_is_the_one_before_this_change() {
    /// The snapshot's BLAKE3 hash with the `state.rs` of 7fb1dcbc.
    const BEFORE: &str = "81b3f9319c6b3b7da916656f0919ab8d607f9e94a6dcdcce3ef482588d4677d0";
    assert_eq!(BELOW, MEMBERSHIP_INTENT_FEATURE_LEVEL);
    const { assert!(FOLDING <= SUPPORTED_FEATURE_LEVEL) };
    let mut meta = Meta::at(BELOW);
    for _ in 0..3_000 {
        one_epoch(&mut meta);
    }
    assert_eq!(
        meta.report(3, established(3)),
        MetadataResponse::TransitionRecorded { fencing_epoch: 3 }
    );
    let chain = meta.chain();
    assert_eq!(chain.len(), 3_000);
    assert!(chain
        .iter()
        .all(|transition| transition.epoch_to - transition.epoch_from == 1));
    let hash = blake3::hash(&meta.bytes()).to_hex();
    assert_eq!(hash.as_str(), BEFORE);
}
