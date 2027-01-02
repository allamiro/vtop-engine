//! A leader that reports its replicas' positions with its renewals. What is real:
//! the agent, round by round, and the metadata state machine. The replicas answer
//! what the test says. Time is the paused clock.

use super::*;
use crate::wedged_range::{node_id, Metadata, RANGE, TOPIC};
use std::collections::VecDeque;
use vtop_meta::transport::TransportError;
use vtop_meta::{ConfirmedOffset, FollowerPosition, MetadataError, RangeReplicaPositionsRecord};

const CONFIG: LeaseAgentConfig = LeaseAgentConfig {
    lease_duration: Duration::from_secs(15),
    renew_interval: Duration::from_secs(5),
    poll_interval: Duration::from_secs(2),
};

/// What becomes of a report on its way to metadata.
enum Report {
    Fails(TransportError),
    IsRejected(MetadataError),
    GetsNoAnswer,
    /// The lease is given up on its way, as when another node got it.
    ComesAfterTheLease,
}

/// Metadata, with a note of each lease request and a way to lose a report.
struct Listening {
    metadata: Arc<Metadata>,
    asked: std::sync::Mutex<Vec<&'static str>>,
    reports: std::sync::Mutex<VecDeque<Report>>,
}

#[async_trait::async_trait]
impl LeaseMetadata for Listening {
    async fn propose(
        &self,
        command: MetadataCommand,
    ) -> TransportResult<vtop_meta::AdminProposeResponse> {
        let asks = match &command {
            MetadataCommand::AcquireRangeLease { .. } => "acquire",
            MetadataCommand::ReportPromotionOutcome { .. } => "promoted",
            MetadataCommand::RenewRangeLease { .. } => "renew",
            MetadataCommand::RenewRangeLeaseWithPositions { .. } => "report",
            MetadataCommand::ReleaseRangeLeaseAsHolder { .. } => "release",
            other => panic!("{other:?}"),
        };
        self.asked.lock().unwrap().push(asks);
        let happens = match asks {
            "report" => self.reports.lock().unwrap().pop_front(),
            _ => None,
        };
        match happens {
            None => self.metadata.propose(command).await,
            Some(Report::Fails(error)) => Err(error),
            Some(Report::IsRejected(error)) => Ok(vtop_meta::AdminProposeResponse {
                log_id: vtop_meta::transport::WireLogId { term: 1, index: 1 },
                response: MetadataResponse::Rejected(error),
            }),
            Some(Report::GetsNoAnswer) => std::future::pending().await,
            Some(Report::ComesAfterTheLease) => {
                self.metadata.release();
                self.metadata.propose(command).await
            }
        }
    }
    async fn read_range_lease(
        &self,
        topic: Uuid,
        range: Uuid,
    ) -> TransportResult<vtop_meta::AdminReadRangeLeaseResponse> {
        self.metadata.read_range_lease(topic, range).await
    }
    async fn read_range_replica_set(
        &self,
        topic: Uuid,
        range: Uuid,
    ) -> TransportResult<Option<AdminReadRangeReplicaSetResponse>> {
        self.metadata.read_range_replica_set(topic, range).await
    }
    async fn read_promotion_attestation(
        &self,
        topic: Uuid,
        range: Uuid,
    ) -> TransportResult<AdminReadPromotionAttestationResponse> {
        self.metadata.read_promotion_attestation(topic, range).await
    }
    async fn read_range_replica_positions(
        &self,
        topic: Uuid,
        range: Uuid,
    ) -> TransportResult<Option<RangeReplicaPositionsRecord>> {
        self.metadata
            .read_range_replica_positions(topic, range)
            .await
    }
    async fn read_range_transitions(
        &self,
        topic: Uuid,
        range: Uuid,
        from_epoch: u64,
        limit: u16,
    ) -> TransportResult<vtop_meta::AdminReadRangeTransitionsResponse> {
        self.metadata
            .read_range_transitions(topic, range, from_epoch, limit)
            .await
    }
}

/// The fixed answers, and what the leader knows of its replicas.
struct Reporting {
    fixed: Arc<FixedProbe>,
    report: std::sync::Mutex<Option<PositionsReport>>,
    /// What came back of it: the epoch, and whether metadata took it.
    came_back: std::sync::Mutex<Vec<(u64, bool)>>,
}

#[async_trait::async_trait]
impl QuorumProbe for Reporting {
    async fn probe(&self, fencing_epoch: u64) -> Vec<crate::promotion::ReplicaProbe> {
        self.fixed.probe(fencing_epoch).await
    }
    fn replication_factor(&self) -> usize {
        self.fixed.replication_factor()
    }
    fn histories(&self, fencing_epoch: u64) -> Vec<FencedHistory> {
        self.fixed.histories(fencing_epoch)
    }
    fn positions_to_report(&self, _fencing_epoch: u64) -> Option<PositionsReport> {
        self.report.lock().unwrap().clone()
    }
    fn positions_reported(&self, fencing_epoch: u64, report: Option<&PositionsReport>) {
        let taken = (fencing_epoch, report.is_some());
        self.came_back.lock().unwrap().push(taken);
    }
    async fn known_epochs(&self, budget: Option<Duration>, enough: Enough<'_>) -> Vec<EpochAnswer> {
        self.fixed.known_epochs(budget, enough).await
    }
    fn drop_refused_lineage(&self, fencing_epoch: u64) -> Result<bool, String> {
        self.fixed.drop_refused_lineage(fencing_epoch)
    }
}

struct Leading {
    agent: LeaseAgent,
    metadata: Arc<Listening>,
    replicas: Arc<Reporting>,
    broker: Arc<Recorder>,
    epoch: u64,
}

/// Every replica holds the records below `offset`, all of them written at epoch 1.
fn all_hold(offset: u64) -> PositionsReport {
    let confirmed = ConfirmedOffset { offset, epoch: 1 };
    PositionsReport {
        log_end: offset,
        mark: confirmed,
        followers: [1, 2]
            .map(|node| FollowerPosition {
                node_uuid: node_id(node),
                confirmed,
            })
            .to_vec(),
    }
}

impl Leading {
    /// Node 0 after the round that got it the range, with something to report.
    async fn begun() -> Self {
        let metadata = Arc::new(Listening {
            metadata: Metadata::with_the_range(),
            asked: Default::default(),
            reports: Default::default(),
        });
        let answers = [0, 1, 2].map(|node| crate::promotion::ReplicaProbe {
            node_id: node_id(node),
            ..at(1, Some(500))
        });
        let replicas = Arc::new(Reporting {
            fixed: fixed(answers.to_vec(), 3),
            report: std::sync::Mutex::new(Some(all_hold(500))),
            came_back: Default::default(),
        });
        let broker = Arc::new(Recorder::default());
        let agent = LeaseAgent::over(
            Arc::clone(&metadata) as Arc<dyn LeaseMetadata>,
            CONFIG,
            node_id(0),
            TOPIC,
            RANGE,
            Arc::clone(&broker) as Arc<dyn LeasePublisher>,
            Some(Arc::clone(&replicas) as Arc<dyn QuorumProbe>),
        )
        .unwrap();
        let mut leading = Self {
            agent,
            metadata,
            replicas,
            broker,
            epoch: 0,
        };
        assert_eq!(leading.round().await, ["acquire", "promoted"]);
        let LeaseState::Held { fencing_epoch } = leading.agent.state else {
            panic!("{:?}", leading.agent.state);
        };
        leading.epoch = fencing_epoch;
        leading
    }

    /// One round, and the lease requests it made.
    async fn round(&mut self) -> Vec<&'static str> {
        self.agent.step().await.expect("metadata answers");
        std::mem::take(&mut self.metadata.asked.lock().unwrap())
    }

    fn holds(&self) -> bool {
        let fencing_epoch = self.epoch;
        self.agent.state == LeaseState::Held { fencing_epoch }
    }

    fn recorded(&self) -> Option<RangeReplicaPositionsRecord> {
        let state = &self.metadata.metadata;
        state.read(|state, _| state.range_replica_positions(TOPIC, RANGE).cloned())
    }

    fn came_back(&self) -> Vec<(u64, bool)> {
        std::mem::take(&mut self.replicas.came_back.lock().unwrap())
    }
}

#[tokio::test(start_paused = true)]
async fn a_leader_reports_once_its_promotion_is_recorded() {
    let _wall_time = virtual_clock::follow();
    let mut leading = Leading::begun().await;
    assert_eq!(leading.recorded(), None);

    tokio::time::sleep(CONFIG.renew_interval).await;
    assert_eq!(leading.round().await, ["report"]);
    assert!(leading.holds());
    let recorded = leading.recorded().expect("a record");
    assert_eq!((recorded.mark.offset, recorded.mark.epoch), (500, 1));
    for node in 0..3 {
        let position = recorded.position_of(node_id(node));
        assert_eq!(position.map(|position| position.offset), Some(500));
    }
    assert_eq!(leading.came_back(), [(leading.epoch, true)]);

    // With nothing to say it only renews.
    let report = leading.replicas.report.lock().unwrap().take();
    tokio::time::sleep(CONFIG.renew_interval).await;
    assert_eq!(leading.round().await, ["renew"]);
    *leading.replicas.report.lock().unwrap() = report;

    // It has to show again that it leads, and no replica answers. It keeps its
    // epoch and says nothing of the replicas.
    leading.agent.promoter.verified_epoch = None;
    let answers = std::mem::take(&mut *leading.replicas.fixed.probes.lock().unwrap());
    *leading.replicas.fixed.probes.lock().unwrap() = vec![answers[0]];
    tokio::time::sleep(CONFIG.renew_interval).await;
    assert_eq!(leading.round().await, ["promoted", "renew"]);
    assert!(!leading.holds());
    assert_eq!(leading.came_back(), []);
}

/// Whatever metadata has against a report, the lease is renewed in the same round.
#[tokio::test(start_paused = true)]
async fn a_report_that_is_not_taken_never_costs_the_lease() {
    let _wall_time = virtual_clock::follow();
    let below_the_level = vtop_meta::ConsensusError::FeatureNotEnabled {
        needed: vtop_meta::REPLICA_POSITIONS_FEATURE_LEVEL,
        enabled: 11,
    };
    let takes_none = super::super::positions::NOT_TAKEN_PAUSE;
    let next_time = CONFIG.renew_interval;
    for (name, happens, takes_it_later) in [
        (
            "below the level",
            Report::Fails(TransportError::Protocol(below_the_level.to_string())),
            takes_none,
        ),
        (
            "a release before the command",
            Report::Fails(TransportError::Protocol(
                "unknown command kind tag 42".to_owned(),
            )),
            takes_none,
        ),
        (
            "rejected",
            Report::IsRejected(MetadataError::invalid_transition("not now")),
            takes_none,
        ),
        (
            "an error nobody knows",
            Report::Fails(TransportError::Protocol("surprise".to_owned())),
            next_time,
        ),
        (
            "a connection that broke",
            Report::Fails(TransportError::Closed),
            next_time,
        ),
    ] {
        let mut leading = Leading::begun().await;
        leading.metadata.reports.lock().unwrap().push_back(happens);
        tokio::time::sleep(CONFIG.renew_interval).await;
        assert_eq!(leading.round().await, ["report", "renew"], "{name}");
        assert!(leading.holds(), "{name}");
        let told = match takes_it_later == takes_none {
            true => vec![(leading.epoch, false)],
            false => vec![],
        };
        assert_eq!(leading.came_back(), told, "{name}");

        // No report goes until then.
        let until = tokio::time::Instant::now() + takes_it_later;
        while tokio::time::Instant::now() + CONFIG.renew_interval < until {
            tokio::time::sleep(CONFIG.renew_interval).await;
            assert_eq!(leading.round().await, ["renew"], "{name}");
        }
        tokio::time::sleep(CONFIG.renew_interval).await;
        assert_eq!(leading.round().await, ["report"], "{name}");
        assert_eq!(leading.came_back(), [(leading.epoch, true)], "{name}");
        assert!(leading.holds(), "{name}");
    }
}

/// A report that gets no answer uses its round up, as any renewal does. The next
/// round is for the lease alone, so that metadata which is slow with reports does
/// not take it.
#[tokio::test(start_paused = true)]
async fn after_a_report_without_an_answer_the_lease_comes_first() {
    let _wall_time = virtual_clock::follow();
    let mut leading = Leading::begun().await;
    let lost = Report::GetsNoAnswer;
    leading.metadata.reports.lock().unwrap().push_back(lost);
    tokio::time::sleep(CONFIG.renew_interval).await;
    leading.agent.step().await.expect_err("no answer");
    assert!(leading.holds());
    leading.metadata.asked.lock().unwrap().clear();

    tokio::time::sleep(CONFIG.poll_interval).await;
    assert_eq!(leading.round().await, ["renew"]);
    assert!(leading.holds());
    assert_eq!(leading.came_back(), []);
    tokio::time::sleep(CONFIG.renew_interval).await;
    assert_eq!(leading.round().await, ["report"]);
}

/// Safety: a leader whose disk went back writes no more records in the place of
/// those it lost, and another replica gets the range.
#[tokio::test(start_paused = true)]
async fn a_leader_that_lacks_confirmed_records_hands_the_range_back() {
    let _wall_time = virtual_clock::follow();
    let mut leading = Leading::begun().await;
    tokio::time::sleep(CONFIG.renew_interval).await;
    assert_eq!(leading.round().await, ["report"]);

    *leading.replicas.report.lock().unwrap() = Some(all_hold(400));
    tokio::time::sleep(CONFIG.renew_interval).await;
    assert_eq!(leading.round().await, ["report", "release"]);
    assert_eq!(leading.agent.state, LeaseState::NotHeld);
    assert!(leading
        .broker
        .demoted
        .lock()
        .unwrap()
        .contains(&leading.epoch));
    let lease = leading.metadata.read_range_lease(TOPIC, RANGE).await;
    assert!(lease.unwrap().lease.is_none());
    assert_eq!(leading.recorded().map(|it| it.mark.offset), Some(500));

    // The others go first.
    let aside = tokio::time::Instant::now() + CONFIG.lease_duration;
    while tokio::time::Instant::now() < aside {
        tokio::time::sleep(CONFIG.poll_interval).await;
        assert_eq!(leading.round().await, [] as [&str; 0]);
    }
}

/// A follower that lost records waits for the next renewal, so that one comes
/// early. Never sooner than a round that failed would, and only from a leader.
#[tokio::test(start_paused = true)]
async fn a_renewal_that_is_asked_for_comes_early() {
    let _wall_time = virtual_clock::follow();
    let view = vtop_broker::MetaFencingEpoch::new(1);
    let mut leading = Leading::begun().await;
    leading.agent = leading.agent.with_early_renewals(view.clone());
    async fn waited(agent: &mut LeaseAgent) -> Duration {
        let began = tokio::time::Instant::now();
        agent.wait_for_next_round(CONFIG.renew_interval).await;
        began.elapsed()
    }
    assert_eq!(waited(&mut leading.agent).await, CONFIG.renew_interval);
    view.ask_for_a_renewal();
    view.ask_for_a_renewal();
    assert_eq!(waited(&mut leading.agent).await, CONFIG.poll_interval);
    assert_eq!(waited(&mut leading.agent).await, CONFIG.renew_interval);

    view.ask_for_a_renewal();
    leading.agent.state = LeaseState::NotHeld;
    assert_eq!(waited(&mut leading.agent).await, CONFIG.renew_interval);
}

/// A follower that lost records is sent nothing until its position is recorded. A
/// report that fails again and again, for a reason nobody knows, must not keep it
/// out for good while the lease is renewed: with another replica down the range
/// would have no majority.
#[tokio::test(start_paused = true)]
async fn after_three_reports_that_fail_no_follower_waits_any_more() {
    let _wall_time = virtual_clock::follow();
    let fails = || Report::Fails(TransportError::Protocol("surprise".to_owned()));
    let mut leading = Leading::begun().await;
    let report = |leading: &Leading, happens| {
        leading.metadata.reports.lock().unwrap().push_back(happens);
    };
    // Two, and then one that is taken: it begins anew.
    for _ in 0..2 {
        report(&leading, fails());
        tokio::time::sleep(CONFIG.renew_interval).await;
        assert_eq!(leading.round().await, ["report", "renew"]);
    }
    tokio::time::sleep(CONFIG.renew_interval).await;
    assert_eq!(leading.round().await, ["report"]);
    assert_eq!(leading.came_back(), [(leading.epoch, true)]);

    // Of these one gets no answer at all.
    report(&leading, fails());
    tokio::time::sleep(CONFIG.renew_interval).await;
    assert_eq!(leading.round().await, ["report", "renew"]);
    report(&leading, Report::GetsNoAnswer);
    tokio::time::sleep(CONFIG.renew_interval).await;
    leading.agent.step().await.expect_err("no answer");
    leading.metadata.asked.lock().unwrap().clear();
    tokio::time::sleep(CONFIG.poll_interval).await;
    assert_eq!(leading.round().await, ["renew"]);
    assert_eq!(leading.came_back(), []);
    report(&leading, fails());
    tokio::time::sleep(CONFIG.renew_interval).await;
    assert_eq!(leading.round().await, ["report", "renew"]);
    assert_eq!(leading.came_back(), [(leading.epoch, false)]);
    assert!(leading.holds());

    // It is tried again later, and once more is enough then.
    for (happens, asked, told) in [
        (Some(fails()), vec!["report", "renew"], false),
        (None, vec!["report"], true),
    ] {
        leading.metadata.reports.lock().unwrap().extend(happens);
        let until = tokio::time::Instant::now() + super::super::positions::NOT_TAKEN_PAUSE;
        while tokio::time::Instant::now() + CONFIG.renew_interval < until {
            tokio::time::sleep(CONFIG.renew_interval).await;
            assert_eq!(leading.round().await, ["renew"]);
            assert_eq!(leading.came_back(), []);
        }
        tokio::time::sleep(CONFIG.renew_interval).await;
        assert_eq!(leading.round().await, asked);
        assert_eq!(leading.came_back(), [(leading.epoch, told)]);
    }
}

/// A refusal that is about the lease is no word on reports, and what was said of
/// reports under one grant is asked again under the next. Its first report does
/// not wait for an ordinary renewal.
#[tokio::test(start_paused = true)]
async fn a_new_grant_reports_soon_whatever_became_of_the_last_report() {
    let _wall_time = virtual_clock::follow();
    let not_now = MetadataError::invalid_transition("not now");
    for (happens, asked, came_back) in [
        (Report::ComesAfterTheLease, vec!["report", "renew"], vec![]),
        (
            Report::IsRejected(not_now),
            vec!["report", "renew"],
            vec![false],
        ),
    ] {
        let mut leading = Leading::begun().await;
        leading.metadata.reports.lock().unwrap().push_back(happens);
        tokio::time::sleep(CONFIG.renew_interval).await;
        assert_eq!(leading.round().await, asked);
        let told: Vec<bool> = leading
            .came_back()
            .iter()
            .map(|(_, taken)| *taken)
            .collect();
        assert_eq!(told, came_back);

        let old = leading.epoch;
        leading.metadata.metadata.release();
        tokio::time::sleep(CONFIG.poll_interval).await;
        let next_round = leading.agent.step().await.expect("metadata answers");
        let LeaseState::Held { fencing_epoch } = leading.agent.state else {
            panic!("{:?}", leading.agent.state);
        };
        assert!(fencing_epoch > old);
        assert_eq!(next_round, CONFIG.poll_interval);
        leading.epoch = fencing_epoch;
        leading.metadata.asked.lock().unwrap().clear();
        tokio::time::sleep(next_round).await;
        assert_eq!(leading.round().await, ["report"]);
        assert_eq!(leading.came_back(), [(fencing_epoch, true)]);
    }
}
