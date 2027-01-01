//! A replica that holds less than it confirmed at an earlier promotion (#727):
//! what the candidate does with its answer, from metadata's own state machine to
//! the verdict, the wait and the operator's override. `crate::confirmed` has the
//! rule.

use super::*;
use vtop_broker::fencing_epochs::EpochStart;

/// The fixed answers, with this node's own history.
struct WithOwnHistory(Arc<FixedProbe>, Vec<EpochStart>);

#[async_trait::async_trait]
impl QuorumProbe for WithOwnHistory {
    async fn probe(&self, fencing_epoch: u64) -> Vec<crate::promotion::ReplicaProbe> {
        self.0.probe(fencing_epoch).await
    }
    fn replication_factor(&self) -> usize {
        self.0.replication_factor()
    }
    fn histories(&self, fencing_epoch: u64) -> Vec<FencedHistory> {
        vec![FencedHistory {
            node_id: MetadataOf::NODE,
            fencing_epoch,
            epoch_starts: self.1.clone(),
            next_offset: 60,
        }]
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
}

/// Metadata of a range that replica 3 led at epoch 1, when `answered` all held 50.
fn led_by_3(answered: &[u128]) -> Arc<MetadataOf> {
    let metadata = MetadataOf::new(
        vtop_meta::SUPPORTED_FEATURE_LEVEL,
        &uuids(&[1, 2, 3, 4, 5, 6]),
    );
    metadata.grant(1, Uuid::from_u128(3));
    let quorum = uuids(answered).into_iter().map(|node_uuid| {
        let lineage = Some(vtop_meta::AnswerLineage::Agreed);
        vtop_meta::QuorumAnswer {
            node_uuid,
            offset: 50,
            lineage,
        }
    });
    metadata.report(
        1,
        Uuid::from_u128(3),
        vtop_meta::PromotionOutcome::Established {
            boundary_offset: Some(50),
            sealed_prefix_end: None,
            quorum: quorum.collect(),
            votes: answered.len() as u32,
            required: answered.len() as u32 / 2 + 1,
            attestation: None,
        },
    );
    Arc::new(metadata)
}

/// This node, over `probe` and the chain in `metadata`.
fn candidate(metadata: &Arc<MetadataOf>, probe: Arc<dyn QuorumProbe>) -> Promoter {
    let mut candidate = promoter(Arc::new(Recorder::default()), Some(probe));
    candidate.floor = Some(Arc::new(AdminFloorSource {
        admin: Arc::clone(metadata) as Arc<dyn LeaseMetadata>,
        node_uuid: MetadataOf::NODE,
        topic_uuid: MetadataOf::TOPIC,
        range_uuid: MetadataOf::RANGE,
        round: RoundClock::default(),
        rpc_deadline: Duration::from_secs(5),
        scan: std::sync::Mutex::new(None),
    }));
    candidate
}

fn provable(probes: Vec<crate::promotion::ReplicaProbe>, factor: usize) -> Arc<FixedProbe> {
    let probe = fixed(probes, factor);
    probe
        .history
        .store(true, std::sync::atomic::Ordering::SeqCst);
    probe
}

/// Replica 2 confirmed 50 and holds 40, and replica 3 is down. This node may
/// lack what those two acknowledged since, so it waits: the refusal is counted,
/// asking again finds the same, and a look at the replicas is no reason to
/// campaign. It ends when replica 3 is back with no more than this node holds,
/// when replica 2 has caught up, or when an operator names this node.
#[tokio::test]
async fn a_replica_that_lost_records_is_not_counted_until_it_has_caught_up() {
    let refused = || {
        let metadata = led_by_3(&[1, 2, 3]);
        metadata.grant(2, MetadataOf::NODE);
        let probe = provable(vec![at(1, Some(60)), at(2, Some(40)), at(3, None)], 3);
        let candidate = candidate(&metadata, Arc::clone(&probe) as Arc<dyn QuorumProbe>);
        (metadata, probe, candidate)
    };
    let unproven = vtop_meta::PromotionRefusal::LineageUnproven;
    for back in [
        // Replica 2 answers first and is no news. Everybody has to be asked.
        vec![at(1, Some(60)), at(2, Some(40)), at(3, Some(60))],
        vec![at(1, Some(60)), at(2, Some(50)), at(3, None)],
    ] {
        let (metadata, probe, mut candidate) = refused();
        assert!(!candidate.ensure(2).await);
        assert_eq!(refused_for(&candidate, unproven), 1);
        let found = Behind {
            node: Uuid::from_u128(2),
            holds: 40,
            confirmed: 50,
            epoch: 1,
        };
        assert_eq!(candidate.behind, vec![found]);
        assert!(candidate.behind_left_out);
        assert!(candidate.take_quorum_miss() && !candidate.take_stand_aside());
        assert_eq!(
            candidate.prospect(Some(2)).await,
            Prospect::Refusal(unproven)
        );

        // Its lease lapsed and another node's did after it: it may only look.
        let mut backoff = CampaignBackoff::default();
        for _ in 0..3 {
            let known = backoff.known.as_ref().map(|known| &known.replicas);
            let outlook = candidate.outlook(known, WARN_EVERY).await;
            assert!(!outlook.majority);
            assert!(!backoff.learn(&outlook, candidate.counted.as_deref()));
        }

        *probe.probes.lock().unwrap() = back;
        let known = backoff.known.as_ref().map(|known| &known.replicas);
        let outlook = candidate.outlook(known, WARN_EVERY).await;
        assert!(outlook.majority, "{outlook:?}");
        assert!(backoff.learn(&outlook, candidate.counted.as_deref()));
        assert_eq!(candidate.prospect(Some(2)).await, Prospect::Promising);
        metadata.grant(3, MetadataOf::NODE);
        assert!(candidate.ensure(3).await);
    }

    let (_, _, mut candidate) = refused();
    candidate.attestations = Some(Arc::new(FixedAttestation(Ok(Some(attestation_naming(1))))));
    assert!(candidate.ensure(2).await, "the operator's last resort");
}

/// With everybody up, the one that holds the most leads, and nobody else does.
/// That is so too if both others are behind and no count but theirs is left.
#[tokio::test]
async fn with_every_replica_up_only_the_one_that_holds_the_most_leads() {
    for (third, behind, leads) in [(60, 1, true), (61, 1, false), (45, 2, true)] {
        let metadata = led_by_3(&[1, 2, 3]);
        metadata.grant(2, MetadataOf::NODE);
        let answers = vec![at(1, Some(60)), at(2, Some(40)), at(3, Some(third))];
        let mut candidate = candidate(&metadata, provable(answers, 3));
        assert_eq!(candidate.ensure(2).await, leads, "replica 3 holds {third}");
        assert_eq!(candidate.behind.len(), behind);
        assert_eq!(candidate.behind_left_out, !leads);
    }
}

/// This node holds 40, below the 50 that the promotion at 1 published, and the
/// only other one that answers is behind as well. Nobody can make it lead, an
/// operator neither, and the refusal says so at once, so that nobody is told to
/// name it.
#[tokio::test]
async fn a_node_below_the_published_boundary_is_refused_for_that() {
    let below = vtop_meta::PromotionRefusal::BelowPublished;
    for named in [false, true] {
        let metadata = led_by_3(&[1, 2, 3]);
        metadata.grant(2, MetadataOf::NODE);
        let probe = provable(vec![at(1, Some(40)), at(2, Some(45)), at(3, None)], 3);
        let mut candidate = candidate(&metadata, probe);
        if named {
            let attestation = Ok(Some(attestation_naming(1)));
            candidate.attestations = Some(Arc::new(FixedAttestation(attestation)));
        }
        assert!(!candidate.ensure(2).await, "named: {named}");
        assert!(candidate.behind_left_out);
        assert_eq!(refused_for(&candidate, below), 1, "named: {named}");
        assert!(candidate.take_stand_aside() && !candidate.take_quorum_miss());
        if !named {
            let foreseen = candidate.prospect(Some(2)).await;
            assert_eq!(foreseen, Prospect::Refusal(below));
        }
    }
}

/// A replica that is behind does not vouch for an empty one either. In a set of
/// six whose newest member is empty, three that answered the last promotion before
/// it joined have to hold records and be at or below this node. Here the third is
/// the one that is behind.
#[tokio::test]
async fn a_replica_that_is_behind_does_not_vouch_for_an_empty_one() {
    for (second, counted) in [(50, vec![1, 2, 3, 4, 5]), (40, vec![1, 3, 4])] {
        let metadata = led_by_3(&[1, 2, 3]);
        metadata.grant(2, MetadataOf::NODE);
        let answers = vec![
            at(1, Some(60)),
            at(2, Some(second)),
            at(3, Some(50)),
            at(4, Some(50)),
            at(5, Some(0)),
            at(6, None),
        ];
        let probe = provable(answers.clone(), 6);
        let mut candidate = candidate(&metadata, Arc::clone(&probe) as Arc<dyn QuorumProbe>);
        // It reads what each replica confirmed.
        candidate.ensure(2).await;
        let beside = EmptyReplicas::OneCountedBeside {
            listed: uuids(&[1, 2, 3]),
            needed: 3,
        };
        let probe: Arc<dyn QuorumProbe> = probe;
        let weighed = candidate.weigh(&probe, &answers, beside);
        let counts = |answer: &&crate::promotion::ReplicaProbe| {
            answer.local_committed_offset.is_some() && answer.lineage.is_provable()
        };
        let found: Vec<Uuid> = weighed.iter().filter(counts).map(|a| a.node_id).collect();
        assert_eq!(found, uuids(&counted), "replica 2 holds {second}");
    }
}

/// Liveness: this node did not answer the promotion at 1, so its own fence may
/// have cut an intact replica since. It cuts where a stretch of its log begins. A
/// replica that ends there counts, and so does any if this node has no history to
/// tell.
#[tokio::test]
async fn a_replica_this_node_may_have_cut_itself_counts() {
    let starts = |offsets: &[u64]| -> Vec<EpochStart> {
        (1..)
            .zip(offsets)
            .map(|(epoch, start_offset)| EpochStart {
                epoch,
                start_offset: *start_offset,
            })
            .collect()
    };
    for (case, own, leads) in [
        ("cut at 40", starts(&[0, 40]), true),
        ("cut elsewhere", starts(&[0, 30]), false),
        ("no history", Vec::new(), true),
    ] {
        let metadata = led_by_3(&[2, 3]);
        metadata.grant(2, MetadataOf::NODE);
        let probe = provable(vec![at(1, Some(60)), at(2, Some(40)), at(3, None)], 3);
        let mut candidate = candidate(&metadata, Arc::new(WithOwnHistory(probe, own)));
        assert_eq!(candidate.ensure(2).await, leads, "{case}");
    }
}

/// The word of a replica that lost records rules no older epoch out. Replica 2
/// reports that it did not lead at 2, and answers. That is enough in a set of
/// five, unless it holds less than it once confirmed.
#[tokio::test]
async fn a_replica_that_lost_records_rules_no_older_epoch_out() {
    for (second, rival) in [(50, 1), (40, 2)] {
        let metadata = led_by_3(&[1, 2, 3, 4, 5]);
        metadata.grant(2, Uuid::from_u128(2));
        metadata.refuse(2, Uuid::from_u128(2));
        metadata.grant(3, MetadataOf::NODE);
        let mut answers = vec![at(1, Some(60)), at(2, Some(second))];
        answers.extend([3, 4, 5].map(|node| at(node, Some(50))));
        let mut candidate = candidate(&metadata, provable(answers, 5));
        assert!(candidate.ensure(3).await);
        let newest = candidate.rivals(3).first().copied();
        assert_eq!(newest.map(|rival| rival.epoch), Some(rival), "{second}");
    }
}
