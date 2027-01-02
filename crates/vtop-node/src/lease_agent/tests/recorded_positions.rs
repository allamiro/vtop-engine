//! What a candidate does with what the range's leaders reported (from v0.14.0):
//! from metadata's own state machine to the verdict, the wait and the operator's
//! word. [`crate::lease_agent::recorded`] has the rules.

use super::*;
use crate::lease_agent::recorded::{self, Objection};
use vtop_broker::fencing_epochs::EpochStart;
use vtop_meta::{ConfirmedOffset, Disagreement, PromotionRefusal};

const ME: Uuid = MetadataOf::NODE;

/// The fixed answers, with this node's own history. A replica that agrees with it has the
/// same one, as far as its log reaches, and one of an unknown lineage has none.
struct WithOwnHistory(Arc<FixedProbe>, Vec<EpochStart>);

impl WithOwnHistory {
    fn own_end(&self) -> Option<u64> {
        let probes = self.0.probes.lock().unwrap();
        let own = probes.iter().find(|probe| probe.node_id == ME)?;
        own.local_committed_offset
    }

    fn history_of(&self, answer: &crate::promotion::ReplicaProbe) -> Vec<EpochStart> {
        let mut history = self.1.clone();
        if answer.node_id != ME {
            let end = match answer.lineage {
                vtop_meta::AnswerLineage::Unknown => 0,
                _ => answer.local_committed_offset.unwrap_or(0),
            };
            history.retain(|it| it.start_offset < end);
        }
        history
    }
}

/// Whether each fence of `probe` since the last time let the others discard records.
fn cuts(probe: &FixedProbe) -> Vec<bool> {
    std::mem::take(&mut *probe.cuts.lock().unwrap())
}

#[async_trait::async_trait]
impl QuorumProbe for WithOwnHistory {
    async fn probe(&self, fencing_epoch: u64) -> Vec<crate::promotion::ReplicaProbe> {
        self.0.probe(fencing_epoch).await
    }
    async fn probe_within(
        &self,
        fencing_epoch: u64,
        _budget: Option<Duration>,
        may_cut: MayCut<'_>,
        only: Option<&[Uuid]>,
    ) -> Vec<crate::promotion::ReplicaProbe> {
        let may_cut = may_cut(self.own_end().unwrap(), &self.1);
        self.0.cuts.lock().unwrap().push(may_cut);
        let mut answers = self.0.probe(fencing_epoch).await;
        answers.retain(|answer| {
            only.is_none_or(|only| answer.node_id == ME || only.contains(&answer.node_id))
        });
        let others = answers.iter().filter(|answer| answer.node_id != ME);
        self.0.sent_to.lock().unwrap().push(others.count());
        answers
    }
    fn replication_factor(&self) -> usize {
        self.0.replication_factor()
    }
    fn members(&self) -> Option<Vec<Uuid>> {
        self.0.members()
    }
    fn candidate_history_is_provable(&self) -> bool {
        self.0.candidate_history_is_provable()
    }
    fn adopt_attested_history(&self, fencing_epoch: u64) -> Result<bool, String> {
        self.0.adopt_attested_history(fencing_epoch)
    }
    fn histories(&self, fencing_epoch: u64) -> Vec<FencedHistory> {
        let refusing = self.0.takes_no_fence.lock().unwrap().clone();
        let probes = self.0.probes.lock().unwrap();
        let fenced = probes.iter().filter(|it| !refusing.contains(&it.node_id));
        let histories = fenced.filter_map(|answer| {
            Some(FencedHistory {
                node_id: answer.node_id,
                fencing_epoch,
                epoch_starts: self.history_of(answer),
                next_offset: answer.local_committed_offset?,
            })
        });
        histories.collect()
    }
    async fn known_epochs(
        &self,
        _budget: Option<Duration>,
        _enough: Enough<'_>,
    ) -> Vec<EpochAnswer> {
        unreachable!("a promoter does not campaign")
    }
    fn drop_refused_lineage(&self, _fencing_epoch: u64) -> Result<bool, String> {
        unreachable!("a promoter does not campaign")
    }
    async fn peek(
        &self,
        budget: Option<Duration>,
        known: Option<&KnownReplicas>,
    ) -> Vec<ReplicaPeek> {
        let mut peeked = self.0.peek(budget, known).await;
        let probes = self.0.probes.lock().unwrap();
        for peek in &mut peeked {
            let answer = probes.iter().find(|it| it.node_id == peek.node_uuid);
            peek.epoch_starts = answer.map_or(Vec::new(), |it| self.history_of(it));
        }
        peeked
    }
}

fn place(offset: u64, epoch: u64) -> ConfirmedOffset {
    ConfirmedOffset { offset, epoch }
}

/// Metadata of the range of replicas 1, 2 and 3, which replica 3 led up to epoch
/// `under` and then reported `mark`, and that the `followers` confirmed it.
fn reported(mark: ConfirmedOffset, under: u64, followers: &[u128]) -> Arc<MetadataOf> {
    let metadata = MetadataOf::new(vtop_meta::SUPPORTED_FEATURE_LEVEL, &uuids(&[1, 2, 3]));
    let leader = Uuid::from_u128(3);
    for epoch in 1..=under {
        metadata.lease(epoch, leader);
    }
    metadata.establish(under, leader, 0);
    let followers: Vec<_> = uuids(followers).into_iter().map(|it| (it, mark)).collect();
    metadata.confirm(under, leader, mark, &followers);
    Arc::new(metadata)
}

fn floor_source(metadata: &Arc<MetadataOf>) -> AdminFloorSource {
    AdminFloorSource {
        admin: Arc::clone(metadata) as Arc<dyn LeaseMetadata>,
        node_uuid: ME,
        topic_uuid: MetadataOf::TOPIC,
        range_uuid: MetadataOf::RANGE,
        round: RoundClock::default(),
        rpc_deadline: Duration::from_secs(5),
        scan: std::sync::Mutex::new(None),
    }
}

/// This node is granted `epoch`, and reads and is helped by what is in `metadata`.
fn stands_at(
    epoch: u64,
    metadata: &Arc<MetadataOf>,
    probe: Option<Arc<dyn QuorumProbe>>,
) -> (Promoter, Arc<Recorder>) {
    metadata.lease(epoch, ME);
    let recorder = Arc::new(Recorder::default());
    let mut promoter = promoter(Arc::clone(&recorder), probe);
    promoter.floor = Some(Arc::new(floor_source(metadata)));
    promoter.attestations = Some(Arc::new(AdminAttestationSource {
        admin: Arc::clone(metadata) as Arc<dyn LeaseMetadata>,
        topic_uuid: MetadataOf::TOPIC,
        range_uuid: MetadataOf::RANGE,
        round: RoundClock::default(),
        rpc_deadline: Duration::from_secs(5),
    }));
    (promoter, recorder)
}

/// The same over `answers` of the three replicas. This node's log begins each of
/// its epochs at the offset given in `own`.
fn candidate(
    epoch: u64,
    metadata: &Arc<MetadataOf>,
    own: &[(u64, u64)],
    answers: Vec<crate::promotion::ReplicaProbe>,
) -> (Promoter, Arc<Recorder>, Arc<FixedProbe>) {
    let fixed = configured(answers, &[1, 2, 3]);
    fixed
        .history
        .store(!own.is_empty(), std::sync::atomic::Ordering::SeqCst);
    let probe = WithOwnHistory(Arc::clone(&fixed), starts(own));
    let (promoter, recorder) = stands_at(epoch, metadata, Some(Arc::new(probe)));
    (promoter, recorder, fixed)
}

fn starts(own: &[(u64, u64)]) -> Vec<EpochStart> {
    own.iter()
        .map(|(epoch, start_offset)| EpochStart {
            epoch: *epoch,
            start_offset: *start_offset,
        })
        .collect()
}

/// Whether a look at the replicas says that there is no reason to campaign, and
/// whether `promoter` foresees a refusal for `reason` at `epoch`.
async fn waits(promoter: &mut Promoter, epoch: u64, reason: PromotionRefusal) -> bool {
    let outlook = promoter.outlook(None, WARN_EVERY).await;
    let prospect = promoter.prospect(Some(epoch)).await;
    !outlook.majority && prospect == Prospect::Refusal(reason)
}

fn accepted_loss(recorder: &Recorder) -> Option<ConfirmedOffset> {
    let outcome = recorder.last_reported()?;
    outcome.attestation()?.accepted_mark
}

/// A majority confirmed 50 records to replica 3. Every replica is up and none
/// holds more than 45, so the answers alone elect this node. The records are lost,
/// and only an operator who says so makes it lead. One who attests its log does
/// not, nor does one who was shown less than what is lost.
#[tokio::test]
async fn a_log_that_ends_below_the_mark_leads_only_when_the_loss_is_accepted() {
    let below = PromotionRefusal::BelowPublished;
    let answers = vec![at(1, Some(45)), at(2, Some(40)), at(3, Some(45))];
    let refused = |metadata: &Arc<MetadataOf>, epoch| {
        let (mut candidate, recorder, _) = candidate(epoch, metadata, &[(1, 0)], answers.clone());
        async move {
            assert!(!candidate.ensure(epoch).await);
            assert_eq!(refused_for(&candidate, below), 1);
            assert!(candidate.take_stand_aside());
            (candidate, recorder)
        }
    };

    let metadata = reported(place(50, 1), 1, &[2]);
    // Accepted while replica 3 still led, and then it had 5 more confirmed.
    metadata.attest(ME, Some(place(50, 1)));
    let more = place(55, 1);
    metadata.confirm(1, Uuid::from_u128(3), more, &[(Uuid::from_u128(2), more)]);
    let (mut candidate, _) = refused(&metadata, 2).await;
    assert_eq!(candidate.published_floor, Some(55));
    assert!(waits(&mut candidate, 2, below).await);

    metadata.attest(ME, None);
    let (mut candidate, _) = refused(&metadata, 3).await;
    assert!(waits(&mut candidate, 3, below).await);

    // For another one.
    metadata.attest(Uuid::from_u128(2), Some(more));
    let (mut candidate, recorder) = refused(&metadata, 4).await;
    assert!(waits(&mut candidate, 4, below).await);

    metadata.attest(ME, Some(more));
    assert_eq!(candidate.prospect(Some(4)).await, Prospect::Promising);
    metadata.lease(5, ME);
    assert!(candidate.ensure(5).await);
    assert_eq!(accepted_loss(&recorder), Some(more));
    let led = recorder.promoted.lock().unwrap().clone();
    assert_eq!(led, vec![(5, Some(45))], "the boundary is what is left");
}

/// Replica 2 confirmed 50 to a leader that no promotion followed, and holds 40
/// now. Its answer is not counted until it has caught up. What it confirmed at a
/// promotion is not known here.
#[tokio::test]
async fn a_replica_below_its_recorded_position_is_not_counted() {
    let metadata = reported(place(50, 1), 1, &[1, 2]);
    let answers = |second| vec![at(1, Some(60)), at(2, Some(second)), at(3, None)];
    let (mut candidate, _, fixed) = candidate(2, &metadata, &[(1, 0)], answers(40));
    assert!(!candidate.ensure(2).await);
    let unproven = PromotionRefusal::LineageUnproven;
    assert_eq!(refused_for(&candidate, unproven), 1);
    let found = Behind {
        node: Uuid::from_u128(2),
        holds: 40,
        confirmed: 50,
        epoch: 1,
    };
    assert_eq!(candidate.behind, vec![found]);
    assert!(waits(&mut candidate, 2, unproven).await);

    *fixed.probes.lock().unwrap() = answers(50);
    assert!(candidate.outlook(None, WARN_EVERY).await.majority);
    assert_eq!(candidate.prospect(Some(2)).await, Prospect::Promising);
    metadata.lease(3, ME);
    assert!(candidate.ensure(3).await);
}

/// Replica 3 wrote the record before offset 50 itself at epoch 2, and a majority
/// confirmed it. This node has one of epoch 1 there, or none that it can name. A
/// majority votes for it, which is what makes the case: metadata compares offsets
/// only. So neither the votes nor a plain attestation let it lead, whoever answers.
#[tokio::test]
async fn another_record_at_a_mark_of_its_writer_is_a_loss() {
    let below = PromotionRefusal::BelowPublished;
    let wrote = place(50, 2);
    for (own, name) in [(vec![(1, 0)], Some(1)), (vec![(1, 50)], None)] {
        for (third, lineage) in [
            (Some(60), vtop_meta::AnswerLineage::Agreed),
            (None, vtop_meta::AnswerLineage::Agreed),
            // No answer but its own can be proven: what a plain one is for.
            (None, vtop_meta::AnswerLineage::Unknown),
        ] {
            let metadata = reported(wrote, 2, &[]);
            let answers = vec![at(1, Some(60)), at_with(2, 60, lineage), at(3, third)];
            let (mut candidate, recorder, fixed) = candidate(3, &metadata, &own, answers);
            metadata.attest(ME, None);
            assert!(!candidate.ensure(3).await, "{own:?} {third:?} {lineage:?}");
            let found = Disagreement {
                offset: 50,
                recorded: 2,
                own: name,
            };
            assert_eq!(
                candidate.recorded.objection(),
                Some(Objection::Lacks(found))
            );
            assert_eq!(refused_for(&candidate, below), 1);
            assert!(candidate.take_stand_aside());
            assert!(waits(&mut candidate, 3, below).await);

            metadata.attest(ME, Some(wrote));
            let mut epoch = 3;
            // Replica 2 reaches the mark. If its history cannot be read, or does not reach
            // down to there, it may have the record that this node gives up. Then this node
            // leads once replica 2 has none.
            if name.is_none() || lineage == vtop_meta::AnswerLineage::Unknown {
                assert!(waits(&mut candidate, 3, below).await, "{own:?} {lineage:?}");
                metadata.lease(4, ME);
                assert!(!candidate.ensure(4).await, "{own:?} {lineage:?}");
                assert_eq!(accepted_loss(&recorder), None);
                *fixed.probes.lock().unwrap() = vec![at(1, Some(60)), at(2, Some(0)), at(3, None)];
                epoch = 4;
            }
            assert_eq!(
                candidate.prospect(Some(epoch)).await,
                Prospect::Promising,
                "{own:?} {lineage:?}"
            );
            metadata.lease(epoch + 1, ME);
            assert!(candidate.ensure(epoch + 1).await, "{own:?} {lineage:?}");
            assert_eq!(accepted_loss(&recorder), Some(wrote));
        }
    }
}

/// Under an operator's word the answers of a replica without a history, of an empty one
/// and of one that is behind count as votes, so they do not show that the wrong replica
/// was named. The mark does: this node ends below it, whatever it can prove. Where no
/// leader reported one, the same choice makes this node lead without the records. Until
/// the verdict nobody has discarded anything for it, or the right replica, which may be
/// one of the two, would have nothing left to lead with.
#[tokio::test]
async fn the_wrong_replica_is_refused_at_the_mark_also_if_an_operator_names_it() {
    let below = PromotionRefusal::BelowPublished;
    let (agreed, unknown) = (
        vtop_meta::AnswerLineage::Agreed,
        vtop_meta::AnswerLineage::Unknown,
    );
    for is_reported in [true, false] {
        for second in [
            at_with(2, 45, unknown),
            at_with(2, 0, agreed),
            at_with(2, 40, agreed),
        ] {
            for (own, lineage) in [(vec![(1, 0)], agreed), (vec![], unknown)] {
                let metadata = match is_reported {
                    true => reported(place(50, 1), 1, &[2]),
                    false => {
                        let level = vtop_meta::SUPPORTED_FEATURE_LEVEL;
                        let metadata = MetadataOf::new(level, &uuids(&[1, 2, 3]));
                        metadata.lease(1, Uuid::from_u128(3));
                        metadata.establish(1, Uuid::from_u128(3), 0);
                        Arc::new(metadata)
                    }
                };
                let answers = vec![at_with(1, 45, lineage), second, at(3, None)];
                let (mut candidate, _, fixed) = candidate(2, &metadata, &own, answers);
                metadata.attest(ME, None);
                let leads = candidate.ensure(2).await;
                assert_eq!(leads, !is_reported, "{lineage:?} {second:?}");
                // A node without a history sends none, whatever it may.
                let sends_none = own.is_empty();
                let cuts = cuts(&fixed);
                assert_eq!(cuts, [!is_reported || sends_none], "{lineage:?} {second:?}");
                assert_eq!(refused_for(&candidate, below), u64::from(is_reported));
            }
        }
    }
}

/// Replica 3 reported at epoch 3 the record before offset 50 under the epoch 1 that
/// it had for it. This node has epoch 2 there, or none that it can name. It may be
/// the same record, and it may not. Then this node leads once all three answer and
/// agree, with no more than it holds, or when an operator attests its log.
#[tokio::test]
async fn another_name_at_an_inherited_mark_waits_for_every_replica() {
    let unproven = PromotionRefusal::LineageUnproven;
    let agreed = vtop_meta::AnswerLineage::Agreed;
    for (own, name) in [(vec![(2, 0)], Some(2)), (vec![(2, 50)], None)] {
        let metadata = reported(place(50, 1), 3, &[]);
        let answers = |third| vec![at(1, Some(60)), at(2, Some(60)), third];
        let (mut candidate, recorder, fixed) = candidate(4, &metadata, &own, answers(at(3, None)));
        let found = Disagreement {
            offset: 50,
            recorded: 1,
            own: name,
        };
        let mut epoch = 4;
        for third in [
            at(3, None),
            at(3, Some(61)),
            at_with(3, 60, vtop_meta::AnswerLineage::Unknown),
        ] {
            *fixed.probes.lock().unwrap() = answers(third);
            cuts(&fixed);
            assert!(!candidate.ensure(epoch).await, "{third:?}");
            assert_eq!(cuts(&fixed), [false], "nobody is cut for it, {third:?}");
            assert_eq!(
                candidate.recorded.objection(),
                Some(Objection::MayLack(found))
            );
            assert_eq!(candidate.not_in_agreement(), uuids(&[3]));
            assert!(candidate.take_stand_aside());
            assert!(waits(&mut candidate, epoch, unproven).await, "{third:?}");
            epoch += 1;
            metadata.lease(epoch, ME);
        }
        assert_eq!(refused_for(&candidate, unproven), 3);

        *fixed.probes.lock().unwrap() = answers(at_with(3, 60, agreed));
        assert!(candidate.outlook(None, WARN_EVERY).await.majority);
        assert_eq!(
            candidate.prospect(Some(epoch - 1)).await,
            Prospect::Promising
        );
        // They agree with its log as they are. So they may get its history then.
        cuts(&fixed);
        assert!(candidate.ensure(epoch).await);
        assert_eq!(cuts(&fixed), [false, true]);
        assert!(accepted_loss(&recorder).is_none());

        *fixed.probes.lock().unwrap() = answers(at(3, None));
        epoch += 1;
        metadata.lease(epoch, ME);
        assert!(!candidate.ensure(epoch).await);
        metadata.attest(ME, None);
        assert_eq!(candidate.prospect(Some(epoch)).await, Prospect::Promising);
        epoch += 1;
        metadata.lease(epoch, ME);
        cuts(&fixed);
        assert!(candidate.ensure(epoch).await);
        assert_eq!(cuts(&fixed), [false, true], "the operator chose its log");
    }
}

/// A fence makes the others discard what this node's history shows to be replaced. So
/// it does not before this node knows that it holds what was acknowledged, or an
/// operator accepts that it does not. The answers are those of replicas that would
/// vote for it.
#[tokio::test]
async fn nobody_discards_a_record_for_a_node_that_lacks_one() {
    for (case, mark, own, end, holds_it) in [
        (
            "it holds the mark",
            place(50, 2),
            vec![(1, 0), (2, 20)],
            60,
            true,
        ),
        ("another record", place(50, 2), vec![(1, 0)], 60, false),
        (
            "it ends below",
            place(50, 2),
            vec![(1, 0), (2, 20)],
            49,
            false,
        ),
    ] {
        let metadata = reported(mark, 2, &[]);
        let answers = vec![at(1, Some(end)), at(2, Some(end)), at(3, None)];
        let (mut candidate, _, fixed) = candidate(3, &metadata, &own, answers);
        assert_eq!(candidate.ensure(3).await, holds_it, "{case}");
        assert_eq!(cuts(&fixed), [holds_it], "{case}");
        if holds_it {
            continue;
        }
        candidate.prospect(Some(3)).await;
        assert_eq!(
            cuts(&fixed),
            [false],
            "{case}: a look before the next campaign"
        );

        metadata.attest(ME, Some(mark));
        metadata.lease(4, ME);
        fixed.sent_to.lock().unwrap().clear();
        assert!(candidate.ensure(4).await, "{case}");
        assert_eq!(cuts(&fixed), [false, true], "{case}: accepted");
        // Replica 3 did not answer, and nobody waits for it twice.
        assert_eq!(*fixed.sent_to.lock().unwrap(), [2, 1], "{case}");
    }
}

/// An operator accepted the loss for this node while replica 3 was down. Then replica 3
/// answers, with every acknowledged record, and replica 2 on an empty disk votes for this
/// node. The acceptance is not used, and nobody is asked to discard anything, whether
/// replica 3 takes the fence, or has not heard of the new epoch and refuses it. Without it
/// this node leads.
#[tokio::test]
async fn an_accepted_loss_is_not_used_while_a_replica_has_the_records() {
    let third = Uuid::from_u128(3);
    let mark = place(50, 1);
    for (case, under, own, end, holder, reason) in [
        (
            "it ends below the mark",
            1,
            vec![(1, 0)],
            45,
            at(3, Some(61)),
            PromotionRefusal::BelowPublished,
        ),
        // Reported by a later leader, so that may be the same record. Replica 3 has no
        // history that would show it.
        (
            "it has another name there",
            3,
            vec![(2, 0)],
            60,
            at_with(3, 60, vtop_meta::AnswerLineage::Unknown),
            PromotionRefusal::LineageUnproven,
        ),
    ] {
        for takes_the_fence in [true, false] {
            let metadata = reported(mark, under, &[]);
            metadata.attest(ME, Some(mark));
            let answers = vec![at(1, Some(end)), at(2, Some(0)), holder];
            let epoch = under + 1;
            let (mut candidate, recorder, fixed) = candidate(epoch, &metadata, &own, answers);
            if !takes_the_fence {
                fixed.takes_no_fence.lock().unwrap().push(third);
            }
            let case = format!("{case}, the fence is taken: {takes_the_fence}");
            assert!(!candidate.ensure(epoch).await, "{case}");
            assert_eq!(cuts(&fixed), [false], "{case}");
            assert_eq!(accepted_loss(&recorder), None, "{case}");
            assert!(candidate.take_stand_aside(), "{case}");
            assert_eq!(refused_for(&candidate, reason), 1, "{case}");
            assert!(waits(&mut candidate, epoch, reason).await, "{case}");

            fixed.probes.lock().unwrap()[2] = at(3, None);
            assert!(candidate.outlook(None, WARN_EVERY).await.majority, "{case}");
            let prospect = candidate.prospect(Some(epoch)).await;
            assert_eq!(prospect, Prospect::Promising, "{case}");
            metadata.lease(epoch + 1, ME);
            assert!(candidate.ensure(epoch + 1).await, "{case}");
            assert_eq!(accepted_loss(&recorder), Some(mark), "{case}");
        }
    }
}

/// A replica that holds more than this node votes for nobody that holds less. So it is no
/// reason to campaign, and its answer does not end a look that the others are a part of.
#[tokio::test]
async fn a_longer_replica_is_no_reason_to_campaign() {
    let metadata = reported(place(50, 1), 1, &[2]);
    let answers = vec![at(1, Some(50)), at(2, Some(60)), at(3, None)];
    let (candidate, _, fixed) = candidate(2, &metadata, &[(1, 0)], answers);
    let first = candidate.outlook(None, WARN_EVERY).await;
    assert!(!first.majority);
    let provable: Vec<_> = first
        .replicas
        .iter()
        .map(|peek| peek.answer.map(|answer| answer.provable))
        .collect();
    assert_eq!(provable, [Some(true), Some(false), None]);

    // It grows, which is an answer that this node does not know, and replica 3 is back.
    let known = KnownReplicas::of(&first.replicas);
    *fixed.probes.lock().unwrap() = vec![at(1, Some(50)), at(2, Some(61)), at(3, Some(50))];
    let second = candidate.outlook(Some(&known), WARN_EVERY).await;
    assert_eq!(second.replicas.len(), 3, "{second:?}");
    assert!(second.majority, "replica 3 votes for it");
}

/// This node stood for election before an operator gave up records for another replica,
/// which then led from less. What was published before that binds nobody, so this node
/// does not hold its history back for it.
#[tokio::test]
async fn an_older_floor_does_not_outlive_an_accepted_loss() {
    let (metadata, boundary) = a_loss_was_accepted_for_the_second(Some(place(50, 1)));
    let answers = vec![at(1, Some(40)), at(2, Some(boundary)), at(3, None)];
    let (mut candidate, _, fixed) = candidate(3, &metadata, &[(1, 0)], answers);
    candidate.published_floor = Some(50);
    assert!(candidate.ensure(3).await);
    assert_eq!(cuts(&fixed), [true]);
}

/// Metadata has promotions from before the epochs that were read for the last boundary.
/// So nobody discards a record before the floor is read.
#[tokio::test]
async fn a_boundary_that_was_not_found_holds_the_history_back() {
    let metadata = reported(place(50, 1), 1, &[2]);
    let (mut candidate, _, _) = candidate(2, &metadata, &[(1, 0)], vec![at(1, Some(60))]);
    let own = starts(&[(1, 0)]);
    for (boundary, may) in [
        (LastBoundary::None, true),
        (LastBoundary::At(60), true),
        (LastBoundary::At(61), false),
        (LastBoundary::FurtherBack, false),
    ] {
        candidate.recorded = recorded::Recorded::read_for(2, None, boundary);
        assert_eq!(candidate.may_cut_others(2, 60, &own), may, "{boundary:?}");
    }
}

/// A promotion published a boundary above the mark, and nobody reported since. A node
/// that ends below the boundary cannot lead, and its history may be that of a disk that
/// went back. The floor is read after the fence, so the last boundary is read before.
#[tokio::test]
async fn nobody_discards_a_record_for_a_node_below_a_published_boundary() {
    for (end, cuts_others) in [(45, false), (50, true)] {
        let third = Uuid::from_u128(3);
        let metadata = reported(place(40, 1), 1, &[2]);
        metadata.lease(2, third);
        metadata.establish(2, third, 50);
        // One that did not come about has no boundary.
        metadata.lease(3, Uuid::from_u128(2));
        let answers = vec![at(1, Some(end)), at(2, Some(45)), at(3, None)];
        let (mut candidate, _, fixed) = candidate(4, &metadata, &[(1, 0)], answers);
        assert_eq!(candidate.ensure(4).await, cuts_others);
        assert_eq!(cuts(&fixed), [cuts_others], "it ends at {end}");
        // Whoever led, the next election reads everything again.
        assert_eq!(candidate.recorded.mark().is_none(), cuts_others);
    }
}

/// An operator accepted that records up to 50 are lost, and a majority confirmed more
/// since. This node cannot use that word. So if it leads because it holds them all, it
/// does not go on as one whose loss was accepted.
#[tokio::test]
async fn an_acceptance_that_does_not_cover_the_mark_does_not_name_the_node() {
    let (accepted, more) = (place(50, 1), place(55, 1));
    for (mark, named) in [(accepted, Some(2)), (more, None)] {
        let metadata = reported(accepted, 1, &[2]);
        metadata.attest(ME, Some(accepted));
        metadata.confirm(1, Uuid::from_u128(3), mark, &[(Uuid::from_u128(2), mark)]);
        let answers = vec![at(1, Some(60)), at(2, Some(60)), at(3, None)];
        let (mut candidate, _, _) = candidate(2, &metadata, &[(1, 0)], answers);
        candidate.lease_view = Some(vtop_broker::MetaFencingEpoch::new(2));
        assert!(candidate.ensure(2).await);
        assert_eq!(candidate.named_at, named);
    }
}

/// Where the epochs are the same or the recorded one is not known, and for a log
/// without a history, the mark is a matter of the offset. The last is not proven
/// either, so it needs the operator's word, and a plain one is enough.
#[tokio::test]
async fn the_same_epoch_or_none_is_compared_by_offset() {
    for (case, epoch, own) in [
        ("the same epoch", 1, vec![(1, 0), (2, 50)]),
        ("unknown in metadata", 0, vec![(2, 0)]),
        ("no history of its own", 1, vec![]),
    ] {
        let metadata = reported(place(50, epoch), 2, &[]);
        let lineage = match own.is_empty() {
            true => vtop_meta::AnswerLineage::Unknown,
            false => vtop_meta::AnswerLineage::Agreed,
        };
        let answers = vec![
            at_with(1, 50, lineage),
            at_with(2, 50, lineage),
            at(3, None),
        ];
        let (mut candidate, _, _) = candidate(3, &metadata, &own, answers);
        assert_eq!(candidate.ensure(3).await, !own.is_empty(), "{case}");
        assert_eq!(candidate.recorded.objection(), None, "{case}");
        metadata.attest(ME, None);
        metadata.lease(4, ME);
        assert!(candidate.ensure(4).await, "{case}");
    }
}

/// Without an answer about the positions this node does not know whether it lacks
/// something. So it fences nobody, which could cut them, and the round ends, as it does
/// when the chain cannot be read. That is no refusal. The positions are read once for
/// each epoch, however many rounds it takes.
#[tokio::test]
async fn a_round_without_the_positions_fences_nobody_and_the_next_one_goes_on() {
    use std::sync::atomic::Ordering::{Relaxed, SeqCst};
    let metadata = reported(place(50, 1), 1, &[2]);
    let answers = |second| vec![at(1, Some(60)), at(2, second), at(3, None)];
    let (mut candidate, recorder, fixed) = candidate(2, &metadata, &[(1, 0)], answers(None));
    metadata.tells_no_positions.store(true, Relaxed);
    assert!(!candidate.ensure(2).await);
    assert_eq!(fixed.calls.load(SeqCst), 0);
    assert_eq!(recorder.reported_count(), 0);
    assert!(candidate.take_quorum_miss() && !candidate.take_stand_aside());
    assert_eq!(candidate.cut_short, Some(2), "the round is not a verdict");

    metadata.tells_no_positions.store(false, Relaxed);
    let before = metadata.positions_read.load(Relaxed);
    assert!(!candidate.ensure(2).await, "nobody else answers");
    *fixed.probes.lock().unwrap() = answers(Some(60));
    assert!(candidate.ensure(2).await);
    assert_eq!(cuts(&fixed), [true, true]);
    assert_eq!(metadata.positions_read.load(Relaxed), before + 1);
}

/// Replica 3 led from offset 50, and then replica 2 from the offset that is returned, by
/// the word of an operator who gave up what was `lost`.
fn a_loss_was_accepted_for_the_second(lost: Option<ConfirmedOffset>) -> (Arc<MetadataOf>, u64) {
    const BOUNDARY: u64 = 30;
    let level = vtop_meta::SUPPORTED_FEATURE_LEVEL;
    let metadata = Arc::new(MetadataOf::new(level, &uuids(&[1, 2, 3])));
    let (second, third) = (Uuid::from_u128(2), Uuid::from_u128(3));
    metadata.lease(1, third);
    metadata.establish(1, third, 50);
    metadata.attest(second, lost);
    metadata.lease(2, second);
    let live = metadata
        .state
        .lock()
        .unwrap()
        .promotion_attestation(MetadataOf::TOPIC, MetadataOf::RANGE)
        .cloned();
    metadata.report(
        2,
        second,
        vtop_meta::PromotionOutcome::Established {
            boundary_offset: Some(BOUNDARY),
            sealed_prefix_end: None,
            quorum: vec![vtop_meta::QuorumAnswer {
                node_uuid: second,
                offset: BOUNDARY,
                lineage: Some(vtop_meta::AnswerLineage::Unknown),
            }],
            votes: 1,
            required: 1,
            attestation: live,
        },
    );
    (metadata, BOUNDARY)
}

/// A promotion for which an operator accepted a loss is where the range begins
/// again. What was published before it binds nobody. A plain one changes nothing.
#[tokio::test]
async fn an_accepted_loss_is_a_new_start_of_what_was_published() {
    for (lost, floor) in [(Some(place(50, 1)), 30), (None, 50)] {
        let (metadata, _) = a_loss_was_accepted_for_the_second(lost);
        metadata.lease(3, ME);
        let source = floor_source(&metadata);
        assert_eq!(source.read(3, None, &[]).await, Ok(Some(floor)));
    }
}

/// Another replica led for long, perhaps from less than was published, if an operator
/// accepted a loss. What refused this node before then says nothing any more.
#[tokio::test(start_paused = true)]
async fn what_was_recorded_before_a_long_leadership_is_forgotten() {
    let metadata = reported(place(50, 1), 1, &[2]);
    let positions = metadata
        .read_range_replica_positions(MetadataOf::TOPIC, MetadataOf::RANGE)
        .await
        .unwrap();
    assert!(positions.is_some());
    let config = LeaseAgentConfig::default();
    let mut agent = LeaseAgent::over(
        metadata as Arc<dyn LeaseMetadata>,
        config,
        ME,
        MetadataOf::TOPIC,
        MetadataOf::RANGE,
        Arc::new(Recorder::default()),
        None,
    )
    .unwrap();
    agent.promoter.published_floor = Some(50);
    agent.promoter.recorded = recorded::Recorded::read_for(2, positions, LastBoundary::None);
    for (leases, floor) in [(0, Some(50)), (2, Some(50)), (2, None)] {
        tokio::time::advance(leases * config.lease_duration).await;
        agent.forget_refusals_under_a_leader(3);
        assert_eq!(agent.promoter.published_floor, floor);
        assert_eq!(agent.promoter.recorded.mark(), floor);
    }
}

struct OwnLog(u64, Vec<EpochStart>);

impl CandidateLocalView for OwnLog {
    fn local_committed_offset(&self) -> u64 {
        self.0
    }
    fn epoch_starts(&self) -> Vec<EpochStart> {
        self.1.clone()
    }
    fn highest_epoch(&self) -> Option<u64> {
        None
    }
    fn drop_refused_lineage(&self, _fencing_epoch: u64) -> Result<bool, String> {
        Ok(false)
    }
}

/// A range of one has nobody to ask. It compares its own log before it serves, and
/// where records are missing for certain it waits for the operator. Where that is
/// not certain it serves: nobody else could have them.
#[tokio::test]
async fn the_only_replica_compares_its_log_before_it_serves() {
    let below = PromotionRefusal::BelowPublished;
    let mark = place(50, 2);
    for (case, recorded, own, serves) in [
        ("nothing recorded", None, (10, vec![(1, 0)]), true),
        (
            "it holds the mark",
            Some((mark, 2)),
            (50, vec![(1, 0), (2, 20)]),
            true,
        ),
        (
            "it ends below",
            Some((mark, 2)),
            (49, vec![(1, 0), (2, 20)]),
            false,
        ),
        ("another record", Some((mark, 2)), (60, vec![(1, 0)]), false),
        // The replica's position cannot settle this case. Its history starts
        // after the last acknowledged record, so only the mark protects it.
        (
            "history begins after the record at the mark",
            Some((mark, 2)),
            (60, vec![(3, 50)]),
            false,
        ),
        (
            "another name",
            Some((place(50, 1), 2)),
            (60, vec![(2, 0)]),
            true,
        ),
        ("no history", Some((mark, 2)), (50, vec![]), true),
        ("no history, below", Some((mark, 2)), (49, vec![]), false),
    ] {
        let (metadata, epoch) = match recorded {
            Some((mark, under)) => (reported(mark, under, &[]), under + 1),
            None => {
                let level = vtop_meta::SUPPORTED_FEATURE_LEVEL;
                (Arc::new(MetadataOf::new(level, &uuids(&[1]))), 1)
            }
        };
        let (mut alone, recorder) = stands_at(epoch, &metadata, None);
        alone.local_view = Some(Arc::new(OwnLog(own.0, starts(&own.1))));
        assert_eq!(alone.ensure(epoch).await, serves, "{case}");
        assert_eq!(recorder.promoted.lock().unwrap().len(), usize::from(serves));
        if serves {
            continue;
        }
        assert_eq!(refused_for(&alone, below), 1, "{case}");
        metadata.attest(ME, None);
        let foreseen = alone.prospect(Some(epoch)).await;
        assert_eq!(foreseen, Prospect::Refusal(below), "{case}");
        metadata.lease(epoch + 1, ME);
        assert!(!alone.ensure(epoch + 1).await, "{case}");

        metadata.attest(ME, Some(mark));
        let foreseen = alone.prospect(Some(epoch + 1)).await;
        assert_eq!(foreseen, Prospect::Promising, "{case}");
        metadata.lease(epoch + 2, ME);
        assert!(alone.ensure(epoch + 2).await, "{case}");
    }
}

/// Nor does it serve while metadata does not say what was recorded.
#[tokio::test]
async fn the_only_replica_does_not_serve_before_the_mark_is_read() {
    use std::sync::atomic::Ordering::Relaxed;
    let metadata = reported(place(50, 1), 1, &[]);
    let (mut alone, recorder) = stands_at(2, &metadata, None);
    alone.local_view = Some(Arc::new(OwnLog(50, starts(&[(1, 0)]))));
    metadata.tells_no_positions.store(true, Relaxed);
    assert!(!alone.ensure(2).await);
    assert_eq!(recorder.reported_count(), 0);
    assert!(alone.take_quorum_miss() && !alone.take_stand_aside());
    metadata.tells_no_positions.store(false, Relaxed);
    assert!(alone.ensure(2).await);
}
