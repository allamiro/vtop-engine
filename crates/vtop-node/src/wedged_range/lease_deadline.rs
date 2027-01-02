//! A leader stops at the deadline of its lease, also when its agent stands
//! still (#727).
//!
//! The agent, the metadata state machine and the broker are the real ones, on
//! the virtual clock. The broker's lease view reads the same clock. What
//! happens to the answer of each request for the lease is set by the test, and
//! an agent stands still by not being polled.
//!
//! The lease is the default one: 15 s, renewed every 5 s, a failed round tried
//! again after 2 s. The leader refuses from 13 s after the last granted request
//! was made.

use super::*;
use crate::lease_agent::BrokerLeasePublisher;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use vtop_broker::LocalBroker;
use vtop_protocol::{ErrorCode, FetchRequest, Message, Role, WireFrame};

const ME: usize = 0;
const RIVAL: usize = 1;

const DEFAULTS: LeaseAgentConfig = LeaseAgentConfig {
    lease_duration: Duration::from_secs(15),
    renew_interval: Duration::from_secs(5),
    poll_interval: Duration::from_secs(2),
};

/// The last moment, near enough, at which the leader still serves, and the
/// first at which it refuses.
const SERVES: Duration = Duration::from_millis(12_990);
const REFUSES: Duration = Duration::from_millis(13_010);
const SOON: Duration = Duration::from_millis(10);

/// What happens to one request for the lease.
#[derive(Clone, Copy, Debug)]
enum Answer {
    AtOnce,
    /// It is applied at once, and the answer takes this long.
    After(Duration),
    /// It is applied, and the answer does not arrive.
    Lost,
    /// Metadata has no leader: it is not applied.
    Never,
    /// It is not applied, and refused as too old after this long.
    TooLate(Duration),
}

struct Answers {
    metadata: Arc<Metadata>,
    next: Mutex<VecDeque<Answer>>,
    /// What happens to every request after those.
    then: Answer,
    /// When each request was made.
    asked: Mutex<Vec<Instant>>,
    /// How many answers the agent has read.
    read: Mutex<usize>,
}

impl Answers {
    fn new(next: impl IntoIterator<Item = Answer>, then: Answer) -> Arc<Self> {
        Arc::new(Self {
            metadata: Metadata::with_the_range(),
            next: Mutex::new(next.into_iter().collect()),
            then,
            asked: Mutex::default(),
            read: Mutex::default(),
        })
    }

    fn asked(&self) -> Vec<Instant> {
        self.asked.lock().unwrap().clone()
    }

    fn epoch(&self) -> u64 {
        self.metadata.range().fencing_epoch
    }

    /// An operator grants the range, which never runs out.
    fn operator_grants(&self, holder: usize) {
        let (_, answer) = self.metadata.apply(&MetadataCommand::GrantRangeLease {
            env: envelope(),
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: node_id(holder),
            expected_range_generation: self.metadata.range().generation,
        });
        assert!(
            matches!(answer, MetadataResponse::LeaseGranted { .. }),
            "{answer:?}"
        );
    }

    /// Metadata grants the range on a request that has the time of one made at
    /// `made`, so that both would set the same deadline.
    fn granted_as_if_asked_at(&self, made: Instant, holder: usize) -> u64 {
        let mut env = envelope();
        env.issued_at_ms -= made.elapsed().as_millis() as i64;
        let (_, answer) = self.metadata.apply(&MetadataCommand::AcquireRangeLease {
            env,
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: node_id(holder),
            expected_range_generation: self.metadata.range().generation,
            lease_duration_ms: DEFAULTS.lease_duration.as_millis() as u64,
        });
        match answer {
            MetadataResponse::LeaseGranted { fencing_epoch } => fencing_epoch,
            other => panic!("the range was released: {other:?}"),
        }
    }

    fn operator_releases(&self) {
        let (_, answer) = self.metadata.apply(&MetadataCommand::ReleaseRangeLease {
            env: envelope(),
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            expected_fencing_epoch: self.epoch(),
        });
        assert!(
            !matches!(answer, MetadataResponse::Rejected(_)),
            "{answer:?}"
        );
    }
}

fn envelope() -> CommandEnvelope {
    CommandEnvelope {
        request_id: Uuid::new_v4(),
        issued_at_ms: wall_ms(),
    }
}

#[async_trait::async_trait]
impl LeaseMetadata for Answers {
    async fn propose(&self, command: MetadataCommand) -> TransportResult<AdminProposeResponse> {
        let for_the_lease = matches!(
            command,
            MetadataCommand::AcquireRangeLease { .. } | MetadataCommand::RenewRangeLease { .. }
        );
        if !for_the_lease {
            return self.metadata.propose(command).await;
        }
        self.asked.lock().unwrap().push(Instant::now());
        let next = self.next.lock().unwrap().pop_front();
        let answer = match next.unwrap_or(self.then) {
            Answer::AtOnce => self.metadata.propose(command).await,
            Answer::After(time) => {
                let answer = self.metadata.propose(command).await;
                tokio::time::sleep(time).await;
                answer
            }
            Answer::Lost => {
                self.metadata.propose(command).await?;
                std::future::pending().await
            }
            Answer::Never => std::future::pending().await,
            Answer::TooLate(time) => {
                tokio::time::sleep(time).await;
                Err(TransportError::TooLate("make it again".to_owned()))
            }
        };
        *self.read.lock().unwrap() += 1;
        answer
    }

    async fn read_range_lease(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<AdminReadRangeLeaseResponse> {
        self.metadata.read_range_lease(topic_uuid, range_uuid).await
    }

    async fn read_range_replica_set(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<Option<AdminReadRangeReplicaSetResponse>> {
        self.metadata
            .read_range_replica_set(topic_uuid, range_uuid)
            .await
    }

    async fn read_promotion_attestation(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<AdminReadPromotionAttestationResponse> {
        self.metadata
            .read_promotion_attestation(topic_uuid, range_uuid)
            .await
    }

    async fn read_range_replica_positions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<Option<RangeReplicaPositionsRecord>> {
        self.metadata
            .read_range_replica_positions(topic_uuid, range_uuid)
            .await
    }

    async fn read_range_transitions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        from_epoch: u64,
        limit: u16,
    ) -> TransportResult<AdminReadRangeTransitionsResponse> {
        self.metadata
            .read_range_transitions(topic_uuid, range_uuid, from_epoch, limit)
            .await
    }
}

/// A node with `role: leader` and a lease: its broker, and its agent, which
/// runs only while the test lets it.
struct Leader {
    broker: Arc<LocalBroker>,
    agent: Pin<Box<dyn Future<Output = ()>>>,
    _release: tokio::sync::watch::Sender<bool>,
    _dir: tempfile::TempDir,
}

impl Leader {
    /// It starts, and knows nothing about the lease yet.
    fn start(metadata: &Arc<Answers>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let log = SegmentSet::create_in(
            &Env::real(),
            dir.path(),
            SegmentDescriptor {
                segment_id: Uuid::from_u128(0xD1),
                topic: range().topic,
                topic_epoch: range().topic_epoch,
                lineage: RangeLineage {
                    range_id: RANGE,
                    generation: 0,
                    key_range: KeyRange::full(),
                    parents: Vec::new(),
                },
                base_offset: 0,
            },
            SegmentConfig::default(),
        )
        .unwrap();
        let broker = Arc::new(
            LocalBroker::with_meta_fencing_epoch(
                log,
                ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
                range(),
                0,
                MetaFencingEpoch::new_inactive(0).on_clock(virtual_clock::of_the_lease()),
            )
            .unwrap(),
        );
        let agent = LeaseAgent::over(
            Arc::clone(metadata) as Arc<dyn LeaseMetadata>,
            DEFAULTS,
            node_id(ME),
            TOPIC,
            RANGE,
            Arc::new(BrokerLeasePublisher::new(Arc::clone(&broker))) as Arc<dyn LeasePublisher>,
            None,
        )
        .expect("a valid lease configuration");
        let (release, released) = tokio::sync::watch::channel(false);
        Self {
            broker,
            agent: Box::pin(agent.run(released)),
            _release: release,
            _dir: dir,
        }
    }

    async fn runs_until(&mut self, at: Instant) {
        tokio::select! {
            biased;
            () = &mut self.agent => panic!("the agent ended"),
            () = tokio::time::sleep_until(at) => {}
        }
    }

    async fn runs_for(&mut self, time: Duration) {
        self.runs_until(Instant::now() + time).await;
    }

    /// Runs until it has made `count` requests for the lease, and returns when
    /// the last one was made.
    async fn asks(&mut self, metadata: &Answers, count: usize) -> Instant {
        let give_up = Instant::now() + Duration::from_secs(120);
        while metadata.asked().len() < count {
            assert!(Instant::now() < give_up, "{:?}", metadata.asked());
            self.runs_for(SOON).await;
        }
        metadata.asked()[count - 1]
    }

    fn epoch(&self) -> u64 {
        self.broker.held_fencing_epoch()
    }

    /// Whether it answers a consumer that names its own epoch.
    fn serves(&self) -> bool {
        let answer = self.broker.handle(
            Role::Consumer,
            WireFrame {
                request_id: 1,
                stream_id: 1,
                message: Message::FetchRequest(FetchRequest {
                    range: range(),
                    fencing_epoch: self.epoch(),
                    start_offset: 0,
                    max_bytes: 1 << 20,
                    max_records: 1,
                }),
            },
        );
        let serves = match answer.message {
            Message::FetchResponse(_) => true,
            Message::Error(refused) if refused.code == ErrorCode::Fenced => false,
            other => panic!("a fetch was answered with {other:?}"),
        };
        assert_eq!(self.broker.published_lease().1, serves, "the gauge");
        serves
    }
}

/// A node that was granted the lease and never read that, started again.
async fn restarted_before_it_led(metadata: &Arc<Answers>) -> Leader {
    let mut before = Leader::start(metadata);
    before.asks(metadata, 1).await;
    before.runs_for(SOON).await;
    assert!(!before.serves());
    drop(before);
    Leader::start(metadata)
}

/// The agent is held, as in a process that is paused, and is not told anything.
/// Nobody but the broker is left to look at the clock.
#[tokio::test(start_paused = true)]
async fn a_leader_whose_agent_stands_still_stops_by_itself() {
    let _clock = virtual_clock::follow();
    let metadata = Answers::new([], Answer::AtOnce);
    let mut leader = Leader::start(&metadata);
    let asked = leader.asks(&metadata, 1).await;
    leader.runs_until(asked + Duration::from_secs(1)).await;
    let epoch = leader.epoch();
    assert!(leader.serves());

    tokio::time::sleep_until(asked + SERVES).await;
    assert!(leader.serves(), "refused before its time");
    tokio::time::sleep_until(asked + REFUSES).await;
    assert!(!leader.serves(), "served although a rival may lead soon");
    tokio::time::sleep_until(asked + DEFAULTS.lease_duration).await;
    let rival = metadata.metadata.grant(node_id(RIVAL));
    assert!(rival > epoch && !leader.serves());

    // It runs again and learns it.
    leader.runs_for(Duration::from_secs(1)).await;
    assert!(!leader.serves());
    let view = leader.broker.meta_fencing_epoch();
    assert!(view.published() != (epoch, true), "demoted, not only late");
}

/// Metadata has no leader for one round, and the next round is slow. The lease
/// is still this node's: no new epoch, and no second promotion.
#[tokio::test(start_paused = true)]
async fn a_renewal_that_lands_past_the_deadline_goes_on_at_the_same_epoch() {
    let _clock = virtual_clock::follow();
    let slow = Duration::from_secs(2);
    let answers = [Answer::AtOnce, Answer::Never, Answer::After(slow)];
    let metadata = Answers::new(answers, Answer::AtOnce);
    let mut leader = Leader::start(&metadata);
    let granted = leader.asks(&metadata, 1).await;
    leader.runs_until(granted + SERVES).await;
    let epoch = leader.epoch();
    assert!(leader.serves());
    leader.runs_until(granted + REFUSES).await;
    assert!(!leader.serves());

    let lands = leader.asks(&metadata, 3).await + slow;
    assert!(
        lands > granted + REFUSES,
        "the case has no pause: {lands:?}"
    );
    leader.runs_until(lands - SOON).await;
    assert!(!leader.serves());
    assert!(leader.broker.meta_fencing_epoch().lease_active(), "paused");
    leader.runs_until(lands + SOON).await;
    assert!(leader.serves(), "the renewal was granted");
    leader.runs_for(Duration::from_secs(60)).await;
    assert!(leader.serves());
    assert_eq!((leader.epoch(), metadata.epoch()), (epoch, epoch));
}

/// The process is stopped after it sent a renewal, and reads "granted" a minute
/// later. The lease counts from the request, not from the answer.
#[tokio::test(start_paused = true)]
async fn a_granted_that_is_read_late_opens_nothing() {
    let _clock = virtual_clock::follow();
    let slow = Duration::from_secs(1);
    let metadata = Answers::new([Answer::AtOnce, Answer::After(slow)], Answer::Never);
    let mut leader = Leader::start(&metadata);
    let sent = leader.asks(&metadata, 2).await;
    let epoch = leader.epoch();
    assert!(leader.serves());

    tokio::time::sleep_until(sent + Duration::from_secs(20)).await;
    let rival = metadata.metadata.grant(node_id(RIVAL));
    assert!(rival > epoch);
    tokio::time::sleep_until(sent + Duration::from_secs(60)).await;
    assert_eq!(*metadata.read.lock().unwrap(), 1);
    for _ in 0..100 {
        leader.runs_for(SOON).await;
        assert!(!leader.serves(), "opened by an answer of a minute ago");
    }
    assert_eq!(*metadata.read.lock().unwrap(), 2, "it was read");
}

/// The voter that was asked first held the request until it was too old, and
/// the agent made a new one. The lease counts from the second.
#[tokio::test(start_paused = true)]
async fn a_request_that_was_made_again_counts_from_the_second_time() {
    let _clock = virtual_clock::follow();
    let held = Duration::from_secs(3);
    let answers = [Answer::AtOnce, Answer::TooLate(held), Answer::AtOnce];
    let metadata = Answers::new(answers, Answer::Never);
    let mut leader = Leader::start(&metadata);
    let again = leader.asks(&metadata, 3).await;
    assert!(again >= metadata.asked()[1] + held);
    leader.runs_until(again + SERVES).await;
    assert!(leader.serves());
    leader.runs_until(again + REFUSES).await;
    assert!(!leader.serves());
}

/// The node was granted the lease and restarted before it had led. It reads that
/// it holds it, and not how long it still runs by its own clocks, so it refuses
/// until a renewal is granted, and then leads at that epoch.
#[tokio::test(start_paused = true)]
async fn a_lease_that_was_only_read_opens_with_its_first_renewal() {
    let _clock = virtual_clock::follow();
    let slow = Duration::from_secs(3);
    let metadata = Answers::new([Answer::Lost, Answer::After(slow)], Answer::AtOnce);
    let mut leader = restarted_before_it_led(&metadata).await;
    let asked = leader.asks(&metadata, 2).await;
    leader.runs_until(asked + slow - SOON).await;
    let view = leader.broker.meta_fencing_epoch();
    assert_eq!(view.published(), (metadata.epoch(), true));
    assert!(!leader.serves(), "nobody renewed it");
    leader.runs_until(asked + slow + SOON).await;
    assert!(leader.serves());
    assert_eq!((leader.epoch(), metadata.epoch()), (1, 1));
}

/// The answer to the first request, or to a renewal, is lost. The next read shows
/// the deadline that request set, and so is its answer. The lease counts from the
/// request, and not from the read.
#[tokio::test(start_paused = true)]
async fn a_read_is_the_answer_that_was_lost() {
    let _clock = virtual_clock::follow();
    for before in [vec![], vec![Answer::AtOnce]] {
        let lost = before.len() + 1;
        let answers = before.into_iter().chain([Answer::Lost]);
        let metadata = Answers::new(answers, Answer::Never);
        let mut leader = Leader::start(&metadata);
        let made = leader.asks(&metadata, lost).await;
        // The read of the next round.
        let read = leader.asks(&metadata, lost + 1).await;
        leader.runs_until(read + SOON).await;
        assert!(leader.serves(), "{lost}: no renewal was answered since");
        assert!(read > made + DEFAULTS.renew_interval, "{lost}");
        leader.runs_until(made + SERVES).await;
        assert!(leader.serves(), "{lost}");
        leader.runs_until(made + REFUSES).await;
        assert!(!leader.serves(), "{lost}: counted from the read");
        assert_eq!((leader.epoch(), metadata.epoch()), (1, 1), "{lost}");
    }
}

/// A renewal was not applied, and the next read shows another node, or this one at
/// a higher epoch, with the very deadline that renewal would have set. That is not
/// its answer, and opens nothing. This node stops at the read. At a higher epoch
/// of its own it waits for a renewal, as for every lease it has only read.
#[tokio::test(start_paused = true)]
async fn a_read_of_another_grant_is_not_the_answer_that_was_lost() {
    let _clock = virtual_clock::follow();
    for holder in [RIVAL, ME] {
        let metadata = Answers::new([Answer::AtOnce], Answer::Never);
        let mut leader = Leader::start(&metadata);
        let made = leader.asks(&metadata, 2).await;
        assert!(leader.serves() && leader.epoch() == 1, "{holder}");
        metadata.operator_releases();
        assert_eq!(metadata.granted_as_if_asked_at(made, holder), 2);

        let round = DEFAULTS.renew_interval + DEFAULTS.poll_interval;
        leader.runs_until(made + round + SOON * 2).await;
        assert!(!leader.serves(), "{holder}: opened by another grant");
        assert!(
            Instant::now() < metadata.asked()[0] + SERVES,
            "{holder}: it has to refuse for the read, not for its own deadline"
        );
        let leads = leader.broker.meta_fencing_epoch().published();
        assert_eq!(leads, (2, holder == ME), "{holder}");
        for _ in 0..600 {
            leader.runs_for(Duration::from_millis(100)).await;
            assert!(!leader.serves(), "{holder}: nothing was granted to it");
        }
    }
}

/// Metadata applies every renewal, and two in a row take longer to answer than a
/// round lasts. The leader refuses for a moment and keeps its epoch.
#[tokio::test(start_paused = true)]
async fn two_lost_answers_in_a_row_do_not_end_a_leader() {
    let _clock = virtual_clock::follow();
    let answers = [Answer::AtOnce, Answer::Lost, Answer::Lost];
    let metadata = Answers::new(answers, Answer::AtOnce);
    let mut leader = Leader::start(&metadata);
    let granted = leader.asks(&metadata, 1).await;
    leader.runs_for(SOON).await;
    let mut refused = Duration::ZERO;
    while Instant::now() < granted + Duration::from_secs(60) {
        assert!(leader.broker.meta_fencing_epoch().lease_active());
        if !leader.serves() {
            refused += SOON;
        }
        leader.runs_for(SOON).await;
    }
    println!("two lost answers: refused for {refused:?}");
    assert!(refused < Duration::from_secs(2), "{refused:?}");
    assert!(leader.serves());
    assert_eq!((leader.epoch(), metadata.epoch()), (1, 1));
}

/// The same, and no renewal is ever answered.
#[tokio::test(start_paused = true)]
async fn a_lease_that_was_only_read_is_never_served_without_a_renewal() {
    let _clock = virtual_clock::follow();
    let metadata = Answers::new([Answer::Lost], Answer::Never);
    let mut leader = restarted_before_it_led(&metadata).await;
    let mut led = false;
    for _ in 0..600 {
        leader.runs_for(Duration::from_millis(100)).await;
        led |= leader.broker.meta_fencing_epoch().lease_active();
        assert!(!leader.serves(), "served on the strength of a read");
    }
    assert!(led, "it did read that it holds the lease");
    assert!(
        !leader.broker.meta_fencing_epoch().lease_active(),
        "and gave up when that ran out"
    );
}

/// The node was granted the lease and restarted before it led, and metadata has
/// no leader when the node wants to renew. It refuses until metadata answers
/// again, and no longer: then it leads at that epoch if the lease still runs,
/// and at a new one if not.
#[tokio::test(start_paused = true)]
async fn a_lease_that_was_only_read_opens_when_metadata_answers_again() {
    let _clock = virtual_clock::follow();
    for (unanswered, epoch) in [(1, 1), (3, 2)] {
        let mut answers = vec![Answer::Lost];
        answers.resize(1 + unanswered, Answer::Never);
        let metadata = Answers::new(answers, Answer::AtOnce);
        let mut leader = restarted_before_it_led(&metadata).await;
        let give_up = Instant::now() + Duration::from_secs(60);
        while metadata.asked().len() < unanswered + 2 {
            assert!(!leader.serves(), "{unanswered}: nobody renewed it");
            assert!(Instant::now() < give_up, "{:?}", metadata.asked());
            leader.runs_for(SOON).await;
        }
        let asked = metadata.asked();
        let round = DEFAULTS.renew_interval + DEFAULTS.poll_interval;
        for pair in asked[1..].windows(2) {
            assert!(pair[1] - pair[0] <= round + SOON, "{asked:?}");
        }
        leader.runs_for(SOON).await;
        assert!(leader.serves(), "{unanswered}");
        assert_eq!((leader.epoch(), metadata.epoch()), (epoch, epoch));
    }
}

/// A leader that is restarted within its lease does not lead on at that epoch,
/// with a deadline or without one: metadata has the outcome of the promotion and
/// takes no second one. It holds the lease for one length, lets it run out, stands
/// back for three rounds, and leads with a new epoch. That one was granted to it,
/// so it knows how long it runs, and nobody waits for a renewal on top.
#[tokio::test(start_paused = true)]
async fn a_leader_that_is_restarted_serves_as_soon_as_it_leads_again() {
    let _clock = virtual_clock::follow();
    let metadata = Answers::new([], Answer::AtOnce);
    let mut before = Leader::start(&metadata);
    before.runs_for(Duration::from_secs(1)).await;
    assert!(before.serves() && before.epoch() == 1);
    drop(before);
    let mut leader = Leader::start(&metadata);
    let restarted = Instant::now();
    let give_up = restarted + Duration::from_secs(60);
    while !leader.serves() {
        let leads = leader.broker.meta_fencing_epoch().published().1;
        assert!(!leads, "it leads and waits for a renewal");
        assert!(Instant::now() < give_up, "it never leads again");
        leader.runs_for(SOON).await;
    }
    assert_eq!((leader.epoch(), metadata.epoch()), (2, 2));
    // About two lease lengths, as the docs say, and the three rounds.
    let shut = restarted.elapsed().as_secs();
    println!("restarted within its lease, it serves again after {shut} s");
    assert!((25..=40).contains(&shut), "{shut} s");
}

/// A range with one replica has nobody who would refuse the process before this one,
/// should that be frozen and not gone. So the node never leads before its old lease has
/// run out, however old the grant is.
#[tokio::test(start_paused = true)]
async fn a_restarted_leader_of_one_replica_waits_for_the_end_of_its_old_lease() {
    let _clock = virtual_clock::follow();
    for led_for_s in [1, 40] {
        let metadata = Answers::new([], Answer::AtOnce);
        let mut before = Leader::start(&metadata);
        before.runs_for(Duration::from_secs(led_for_s)).await;
        assert!(before.serves() && before.epoch() == 1);
        drop(before);
        let lease = metadata.metadata.range().lease.expect("a lease");
        let old_lease_ends_ms = lease.expires_at_ms.expect("not an operator's");
        let mut leader = Leader::start(&metadata);
        while wall_ms() < old_lease_ends_ms {
            let leads = leader.broker.meta_fencing_epoch().published().1;
            assert!(
                !leads && !leader.serves(),
                "led for {led_for_s} s: too early"
            );
            assert_eq!(metadata.epoch(), 1, "led for {led_for_s} s: too early");
            leader.runs_for(SOON).await;
        }
        let give_up = Instant::now() + Duration::from_secs(60);
        while !leader.serves() {
            assert!(Instant::now() < give_up, "it never leads again");
            leader.runs_for(SOON).await;
        }
        assert_eq!((leader.epoch(), metadata.epoch()), (2, 2));
    }
}

/// An operator's grant has no deadline, also when metadata is gone for hours.
/// Whether it comes after a lease that ends or before one makes no difference:
/// each epoch has its own.
#[tokio::test(start_paused = true)]
async fn an_operators_grant_never_runs_out() {
    let _clock = virtual_clock::follow();
    for after_a_lease in [false, true] {
        let metadata = Answers::new([], Answer::AtOnce);
        let mut leader = Leader::start(&metadata);
        if after_a_lease {
            leader.runs_for(Duration::from_secs(1)).await;
            assert!(leader.serves());
        }
        metadata.operator_grants(ME);
        let epoch = metadata.epoch();
        leader.runs_for(Duration::from_secs(10)).await;
        assert!(leader.serves() && leader.epoch() == epoch);
        metadata.metadata.cut_off(true);
        leader.runs_for(Duration::from_secs(3 * 3_600)).await;
        assert!(leader.serves(), "after a lease: {after_a_lease}");

        metadata.operator_releases();
        metadata.metadata.cut_off(false);
        leader.runs_for(Duration::from_secs(60)).await;
        assert!(leader.serves() && leader.epoch() > epoch, "a lease again");
        metadata.metadata.cut_off(true);
        let last = *metadata.asked().last().unwrap();
        leader.runs_until(last + SERVES).await;
        assert!(leader.serves());
        leader.runs_until(last + REFUSES).await;
        assert!(!leader.serves(), "after a lease: {after_a_lease}");
    }
}
