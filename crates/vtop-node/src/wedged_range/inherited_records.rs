//! What a leader does with the records it inherited (#727), on whole nodes: a
//! promotion, the leader it makes, and the next promotion after it.
//!
//! Safety: every record a producer was told is stored is there under every
//! later leader, and a reader is shown no record that can still be cut.
//! Liveness: a range nobody writes to can be read to its end after any leader
//! change, unless a node that led in between is away, and then until one new
//! record is written.
//!
//! What is real, beyond the cluster of the parent module: the brokers that
//! lead, behind the publisher the node uses, over the logs, histories and
//! marks the disks hold. What is not: a leader's sessions are calls. They keep
//! the order of the real ones: a follower is fenced first, once per session,
//! and takes records and marks only after that. A crash loses what was not
//! synced; no disk is lost.

use super::*;
use crate::lease_agent::BrokerLeasePublisher;
use std::collections::HashMap;
use std::sync::Weak;
use vtop_broker::committed_floor::CommittedFloorFile;
use vtop_broker::replication::{ReplicaQuorumResult, ReplicaSet};
use vtop_broker::LocalBroker;
use vtop_log::{SegmentConfigV2, SegmentDescriptorV2};
use vtop_protocol::{
    CommittedHwmUpdate, Durability, ErrorCode, FetchRequest, Message, ProduceRequest, Role,
    WireFrame,
};

const A: usize = 0;
const B: usize = 1;
const C: usize = 2;
const PRODUCER: Uuid = Uuid::from_u128(0xB1);
const OTHER_PRODUCER: Uuid = Uuid::from_u128(0xB2);
const THIRD_PRODUCER: Uuid = Uuid::from_u128(0xB3);
/// How long a session takes to open, at most, and an announced mark to arrive.
const SESSION: Duration = Duration::from_millis(500);

/// What of a leader's records reaches its followers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Records {
    Arrive,
    /// They are stored, and the answers are lost.
    AnswersLost,
    Lost,
}

type Refusal = (ErrorCode, String);

/// A leader's sessions to its followers, by call.
struct Sessions {
    me: usize,
    replicas: Replicas,
    records: Arc<Mutex<Records>>,
    leader: Mutex<Weak<LocalBroker>>,
    /// By node: the process the session goes to, and what it returned from the
    /// fence that opened it.
    open: Mutex<HashMap<usize, (Weak<InProcessFollower>, FencedHistory)>>,
    announced: Mutex<Option<CommittedHwmUpdate>>,
}

impl Sessions {
    /// The followers whose session is open and fenced at `epoch`.
    fn fenced_at(&self, epoch: u64) -> Vec<Arc<InProcessFollower>> {
        let open = self.open.lock().unwrap();
        open.iter()
            .filter(|(_, (_, history))| history.fencing_epoch == epoch)
            .filter_map(|(node, (process, _))| {
                let now = up(&self.replicas, *node)?;
                std::ptr::eq(Arc::as_ptr(&now), process.as_ptr()).then_some(now)
            })
            .collect()
    }

    /// Open the sessions there are none of, and send the announced mark: what
    /// the drivers of the replica plane do by themselves.
    fn drive(&self) {
        let Some(leader) = self.leader.lock().unwrap().upgrade() else {
            return;
        };
        let epoch = leader.held_fencing_epoch();
        if !leader.meta_fencing_epoch().lease_active() {
            return;
        }
        let connected = self.fenced_at(epoch);
        for node in (0..3).filter(|node| *node != self.me) {
            let Some(follower) = up(&self.replicas, node) else {
                continue;
            };
            if connected.iter().any(|open| Arc::ptr_eq(open, &follower)) {
                continue;
            }
            let fenced =
                follower.fence_sent_by(Some(node_id(self.me)), epoch, &leader.epoch_starts());
            if let Ok(answer) = fenced {
                let history = FencedHistory {
                    node_id: node_id(node),
                    fencing_epoch: epoch,
                    epoch_starts: answer.epoch_starts,
                    next_offset: answer.next_offset,
                };
                let mut open = self.open.lock().unwrap();
                open.insert(node, (Arc::downgrade(&follower), history));
            }
        }
        let announced = self.announced.lock().unwrap().clone();
        if let Some(mark) = announced {
            for follower in self.fenced_at(mark.fencing_epoch) {
                // One that refuses it is told again at the next pass.
                let _ = follower.observe_hwm_sent_by(Some(node_id(self.me)), &mark);
            }
        }
    }
}

impl ReplicaSet for Sessions {
    fn replication_factor(&self) -> usize {
        3
    }

    fn replicate_append_batch(
        &self,
        requests: &[ReplicaAppendRequest],
        leader_committed_offset: u64,
    ) -> ReplicaQuorumResult {
        let reach = *self.records.lock().unwrap();
        let mut follower_acks = 0;
        for follower in self.fenced_at(requests[0].fencing_epoch) {
            if reach == Records::Lost {
                break;
            }
            let stored = follower
                .apply_append_batch_sent_by(Some(node_id(self.me)), requests)
                .is_ok_and(|answer| answer.local_committed_offset >= leader_committed_offset);
            follower_acks += usize::from(stored && reach == Records::Arrive);
        }
        ReplicaQuorumResult {
            follower_acks,
            replication_factor: 3,
        }
    }

    fn propagate_committed_hwm(&self, update: &CommittedHwmUpdate) {
        for follower in self.fenced_at(update.fencing_epoch) {
            let _ = follower.observe_hwm_sent_by(Some(node_id(self.me)), update);
        }
    }

    fn announce_mark(&self, update: &CommittedHwmUpdate, start: u64) {
        *self.announced.lock().unwrap() = Some(CommittedHwmUpdate {
            committed_high_watermark: update.committed_high_watermark.min(start),
            ..update.clone()
        });
    }

    fn follower_histories(&self) -> Vec<FencedHistory> {
        let open = self.open.lock().unwrap();
        open.values().map(|(_, history)| history.clone()).collect()
    }
}

/// The role of a node that leads.
#[derive(Clone)]
struct Leading {
    broker: Arc<LocalBroker>,
    publisher: Arc<BrokerLeasePublisher>,
}

/// One node's process, in whichever role: a candidate stops following, opens a
/// broker over the same directory and publishes through it, and the reverse
/// when it is deposed. As `run_candidate` has it.
struct Process {
    node: usize,
    v2: bool,
    env: Env,
    meta: MetaFencingEpoch,
    replicas: Replicas,
    records: Arc<Mutex<Records>>,
    leading: Mutex<Option<Leading>>,
    led: Arc<Mutex<Vec<Led>>>,
}

fn path(file: &str) -> String {
    format!("{DATA_DIR}/{file}")
}

impl Process {
    fn log(&self) -> SegmentSet {
        if let Some(set) = SegmentSet::open_in(&self.env, DATA_DIR).expect("the log opens") {
            return set;
        }
        let lineage = RangeLineage {
            range_id: RANGE,
            generation: 0,
            key_range: KeyRange::full(),
            parents: Vec::new(),
        };
        let segment_id = Uuid::from_u128(0xE1);
        if self.v2 {
            SegmentSet::create_v2_in(
                &self.env,
                DATA_DIR,
                SegmentDescriptorV2 {
                    segment_id,
                    topic: range().topic,
                    topic_epoch: range().topic_epoch,
                    lineage,
                    base_offset: 0,
                    segment_generation: 0,
                    creation_node_id: node_id(A),
                    creation_fencing_epoch: 1,
                },
                SegmentConfigV2::default(),
            )
        } else {
            SegmentSet::create_in(
                &self.env,
                DATA_DIR,
                SegmentDescriptor {
                    segment_id,
                    topic: range().topic,
                    topic_epoch: range().topic_epoch,
                    lineage,
                    base_offset: 0,
                },
                SegmentConfig::default(),
            )
        }
        .expect("a new log")
    }

    fn epochs(&self) -> ProducerEpochJournal {
        ProducerEpochJournal::open_in(&self.env, path("epochs")).expect("the producer epochs open")
    }

    fn history(&self) -> FencingEpochJournal {
        FencingEpochJournal::open_in(&self.env, path("fencing-epochs"))
            .expect("the epoch history opens")
    }

    fn mark(&self) -> CommittedFloorFile {
        CommittedFloorFile::open_in(&self.env, path("committed-floor")).unwrap()
    }

    fn follow(&self) {
        self.follow_at(0);
    }

    /// With `epoch` in the configuration.
    fn follow_at(&self, epoch: u64) {
        let mark = self.mark();
        let replica = InProcessFollower::new(
            node_id(self.node),
            self.log(),
            self.epochs(),
            range(),
            epoch,
            self.meta.clone(),
            ClusterCommittedOffset::new(mark.floor()),
        )
        .expect("the replica opens");
        replica.set_fencing_epoch_journal(self.history());
        replica.set_committed_floor(mark);
        self.replicas.lock().unwrap()[self.node] = Some(Arc::new(replica));
    }

    fn stop_following(&self) {
        let follower = self.replicas.lock().unwrap()[self.node].take();
        if let Some(follower) = follower {
            follower.quiesce().expect("the follower stops");
        }
    }

    fn lead(&self) -> Leading {
        self.stop_following();
        let sessions = Arc::new(Sessions {
            me: self.node,
            replicas: Arc::clone(&self.replicas),
            records: Arc::clone(&self.records),
            leader: Mutex::new(Weak::new()),
            open: Mutex::default(),
            announced: Mutex::default(),
        });
        let mark = self.mark();
        let broker = LocalBroker::with_replication(
            self.log(),
            self.epochs(),
            range(),
            0,
            self.meta.clone(),
            node_id(self.node),
            Some(ClusterCommittedOffset::new(mark.floor())),
            Some(Arc::clone(&sessions) as Arc<dyn ReplicaSet>),
        )
        .expect("the broker opens");
        broker.set_committed_floor(mark);
        broker.set_fencing_epoch_journal(self.history());
        let broker = Arc::new(broker);
        let served = Arc::downgrade(&broker);
        *sessions.leader.lock().unwrap() = served.clone();
        crate::data_node::tend_leader(&broker);
        // The drivers of the replica plane.
        tokio::spawn(async move {
            while served.strong_count() > 0 {
                sessions.drive();
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
        Leading {
            publisher: Arc::new(BrokerLeasePublisher::new(Arc::clone(&broker))),
            broker,
        }
    }

    fn leading(&self) -> Option<Leading> {
        self.leading.lock().unwrap().clone()
    }

    /// An orderly end of whichever role it has.
    fn quiesce(&self) {
        if let Some(leading) = self.leading.lock().unwrap().take() {
            leading.broker.quiesce().expect("the leader stops");
        }
        self.stop_following();
    }

    fn observe(&self, fencing_epoch: u64) {
        if let Some(follower) = up(&self.replicas, self.node) {
            follower.adopt_fencing_epoch(fencing_epoch);
        }
        self.meta.set(fencing_epoch);
    }
}

impl LeasePublisher for Process {
    fn promote(&self, fencing_epoch: u64, committed_offset: Option<u64>, rivals: &[Rival]) {
        let mut leading = self.leading.lock().unwrap();
        let role = leading.get_or_insert_with(|| self.lead());
        role.publisher
            .promote(fencing_epoch, committed_offset, rivals);
        drop(leading);
        self.led.lock().unwrap().push(Led {
            node: self.node,
            fencing_epoch,
            committed_offset,
        });
    }

    fn demote(&self, fencing_epoch: u64) {
        let deposed = self.leading.lock().unwrap().take();
        match deposed {
            Some(leading) => {
                leading.publisher.demote(fencing_epoch);
                leading.broker.quiesce().expect("the leader stops");
                drop(leading);
                self.follow();
            }
            None => self.observe(fencing_epoch),
        }
    }

    fn observe_holder(&self, fencing_epoch: u64, holder: Uuid) {
        self.meta.observe_holder(fencing_epoch, holder);
    }

    fn observe_term(&self, fencing_epoch: u64, term: LeaseTerm) {
        self.meta.observe_term(fencing_epoch, term);
    }

    fn suspend(&self, fencing_epoch: u64) {
        match self.leading() {
            Some(leading) => leading.publisher.suspend(fencing_epoch),
            None => self.meta.suspend(fencing_epoch),
        }
    }
}

struct Nodes {
    cluster: Cluster,
    v2: bool,
    records: Arc<Mutex<Records>>,
    processes: [Option<Arc<Process>>; 3],
    releases: [Option<tokio::sync::watch::Sender<bool>>; 3],
}

impl Nodes {
    fn new(v2: bool) -> Self {
        Self {
            cluster: Cluster::new(),
            v2,
            records: Arc::new(Mutex::new(Records::Arrive)),
            processes: [None, None, None],
            releases: [None, None, None],
        }
    }

    fn open(&mut self, node: usize) -> Arc<Process> {
        assert!(self.processes[node].is_none(), "node {node} is up");
        let process = Arc::new(Process {
            node,
            v2: self.v2,
            env: self.cluster.disks[node].env(SEED),
            meta: MetaFencingEpoch::new_inactive(0).on_clock(virtual_clock::of_the_lease()),
            replicas: Arc::clone(&self.cluster.replicas),
            records: Arc::clone(&self.records),
            leading: Mutex::default(),
            led: Arc::clone(&self.cluster.led),
        });
        process.follow();
        self.processes[node] = Some(Arc::clone(&process));
        process
    }

    /// Start `node` as a candidate.
    fn start(&mut self, node: usize) {
        let process = self.open(node);
        let probe = Arc::new(Plane {
            me: node,
            members: self.cluster.members.clone(),
            replicas: Arc::clone(&self.cluster.replicas),
            hosts_drop: Arc::clone(&self.cluster.hosts_drop),
            says: Arc::clone(&self.cluster.says),
            unheard: Arc::clone(&self.cluster.unheard),
            slow: Arc::clone(&self.cluster.slow),
            questions: AtomicU64::default(),
            meanwhile: Arc::clone(&self.cluster.meanwhile),
            histories: Mutex::default(),
        });
        let agent = LeaseAgent::over(
            Arc::clone(&self.cluster.metadata) as Arc<dyn LeaseMetadata>,
            CONFIG,
            node_id(node),
            TOPIC,
            RANGE,
            process,
            Some(probe),
        )
        .expect("a valid lease configuration")
        .with_refusal_counters(Arc::clone(&self.cluster.refusals[node]));
        let (release, released) = tokio::sync::watch::channel(false);
        self.releases[node] = Some(release);
        self.cluster.agents[node] = Some(tokio::spawn(agent.run(released)));
    }

    /// Start `node` as a replica that never campaigns, so that the other one
    /// that is up leads.
    fn start_voter(&mut self, node: usize) {
        let process = self.open(node);
        let metadata = Arc::clone(&self.cluster.metadata);
        self.cluster.agents[node] = Some(tokio::spawn(async move {
            loop {
                let range = metadata.range();
                if let Some(lease) = range.lease {
                    process.observe_holder(lease.fencing_epoch, lease.holder_node_uuid);
                }
                if range.fencing_epoch > 0 {
                    process.observe(range.fencing_epoch);
                }
                tokio::time::sleep(CONFIG.poll_interval).await;
            }
        }));
    }

    /// `kill -9`.
    async fn kill(&mut self, node: usize) {
        self.processes[node] = None;
        self.releases[node] = None;
        self.cluster.kill(node).await;
    }

    /// An orderly stop: the lease is given back and the role ends.
    async fn stop(&mut self, node: usize) {
        match self.releases[node].take() {
            Some(release) => {
                release.send(true).expect("the agent runs");
                let agent = self.cluster.agents[node].take().expect("the agent runs");
                agent.await.expect("the agent stops");
            }
            None => {
                let watcher = self.cluster.agents[node].take().expect("the node runs");
                watcher.abort();
                let _ = watcher.await;
            }
        }
        let process = self.processes[node].take().expect("the node runs");
        process.quiesce();
        drop(process);
        self.kill(node).await;
    }

    /// Wait for the next leader, and for its sessions.
    async fn next_leader(&self, last: Option<Led>) -> Led {
        let last = last.map_or(0, |led| led.fencing_epoch);
        let led = self
            .cluster
            .leader_after(last, 8 * CONFIG.lease_duration)
            .await
            .unwrap_or_else(|| panic!("nobody leads after epoch {last}"));
        tokio::time::sleep(SESSION).await;
        led
    }

    fn records(&self, reach: Records) {
        *self.records.lock().unwrap() = reach;
    }

    fn leader(&self, led: Led) -> Leading {
        let process = self.processes[led.node].as_ref();
        process
            .and_then(|process| process.leading())
            .unwrap_or_else(|| panic!("{led:?} does not lead any more"))
    }

    fn produce(
        &self,
        led: Led,
        producer_id: Uuid,
        first_sequence: u64,
        value: &str,
    ) -> Result<u64, Refusal> {
        let request = Message::ProduceRequest(ProduceRequest {
            range: range(),
            fencing_epoch: led.fencing_epoch,
            producer_id,
            producer_epoch: 1,
            first_sequence,
            durability: Durability::Quorum,
            records: vec![ProduceRecord {
                timestamp_millis: 1_000,
                key: b"k".to_vec(),
                value: value.as_bytes().to_vec(),
            }],
        });
        match self.ask(led, Role::Producer, request) {
            Message::ProduceResponse(response) => Ok(response.outcomes[0].offset),
            Message::Error(refused) => Err((refused.code, refused.message)),
            other => panic!("a produce was answered with {other:?}"),
        }
    }

    fn ask(&self, led: Led, role: Role, message: Message) -> Message {
        let frame = WireFrame {
            request_id: 1,
            stream_id: 1,
            message,
        };
        self.leader(led).broker.handle(role, frame).message
    }

    /// What a consumer that starts at the beginning is given, up to the mark,
    /// and the refusal it meets there, if any.
    fn read(&self, led: Led) -> (Vec<String>, Option<ErrorCode>) {
        let mut values = Vec::new();
        let mut start_offset = 0;
        loop {
            let request = Message::FetchRequest(FetchRequest {
                range: range(),
                fencing_epoch: led.fencing_epoch,
                start_offset,
                max_bytes: 1 << 20,
                max_records: 1_000,
            });
            match self.ask(led, Role::Consumer, request) {
                Message::FetchResponse(response) if response.records.is_empty() => {
                    return (values, None);
                }
                Message::FetchResponse(response) => {
                    for record in response.records {
                        start_offset = record.offset + 1;
                        values.push(String::from_utf8(record.value).unwrap());
                    }
                }
                Message::Error(refused) => return (values, Some(refused.code)),
                other => panic!("a fetch was answered with {other:?}"),
            }
        }
    }

    /// The pending marker of a v2 leader, once.
    fn publish_the_marker(&self, led: Led) -> Result<Option<u64>, String> {
        self.leader(led).publisher.try_publish_pending_boundary()
    }

    fn end(&self, node: usize) -> u64 {
        self.cluster.replica(node).next_offset()
    }
}

/// Where the two failovers of the bug leave the cluster.
struct Contested {
    nodes: Nodes,
    /// A, at the third epoch, with C. `first` is acknowledged, `r` is on A
    /// alone, and B is down with a record of its own in the place of `r`.
    third: Led,
}

/// How B came to write a record at the second epoch.
#[derive(Clone, Copy, PartialEq, Eq)]
enum BLed {
    /// It was promoted before A was elected again.
    First,
    /// Its report reached metadata only after A was elected at the third epoch:
    /// a process that was slow, not dead.
    Late,
    /// It was promoted before A, and then metadata was restored from a copy that
    /// lacks its epoch. Nobody leads, and an operator names A. It is granted that
    /// epoch and passes it over, so metadata names A for it.
    AndIsForgotten,
}

async fn contested(v2: bool, b_led: BLed) -> Contested {
    let mut nodes = Nodes::new(v2);
    nodes.start(A);
    nodes.start_voter(B);
    nodes.start_voter(C);
    let first = nodes.next_leader(None).await;
    if v2 {
        nodes
            .publish_the_marker(first)
            .expect("three replicas are up");
    }
    nodes
        .produce(first, PRODUCER, 0, "first")
        .expect("three replicas are up");
    let before = nodes.end(C);
    let copy = nodes.cluster.metadata.copy();
    nodes.records(Records::Lost);
    nodes.produce(first, PRODUCER, 1, "r").unwrap_err();
    nodes.kill(A).await;
    nodes.kill(B).await;

    let second = if b_led != BLed::Late {
        nodes.start(B);
        let second = nodes.next_leader(Some(first)).await;
        if v2 {
            nodes.publish_the_marker(second).unwrap_err();
        } else {
            nodes.produce(second, OTHER_PRODUCER, 0, "x").unwrap_err();
        }
        nodes.kill(B).await;
        if b_led == BLed::AndIsForgotten {
            nodes.cluster.metadata.restore(&copy);
        }
        second.fencing_epoch
    } else {
        tokio::time::sleep(2 * CONFIG.lease_duration).await;
        nodes.cluster.grant_to_the_unreachable(B)
    };

    nodes.start(A);
    if b_led == BLed::AndIsForgotten {
        // It has asked C and leaves the free lease alone. For longer than it would give way
        // to another replica, so it waits for an operator.
        let refusals = Arc::clone(&nodes.cluster.refusals[A]);
        let until = Instant::now() + 2 * CONFIG.lease_duration;
        while !refusals.campaign_withheld() {
            assert!(Instant::now() < until, "A did not ask");
            tokio::time::sleep(CONFIG.poll_interval / 10).await;
        }
        tokio::time::sleep(CONFIG.lease_duration).await;
        assert!(refusals.campaign_withheld());
        let granted = nodes.cluster.metadata.range().fencing_epoch;
        assert_eq!(granted, first.fencing_epoch, "C knows a later one");
        nodes.cluster.attest(A);
    }
    let last = Led {
        fencing_epoch: second,
        ..first
    };
    let third = nodes.next_leader(Some(last)).await;
    if b_led == BLed::Late {
        b_serves_late(&mut nodes, second, before).await;
    }
    assert_eq!(third.node, A);
    if b_led == BLed::AndIsForgotten {
        let grants = nodes.cluster.metadata.grants_from(second);
        assert_eq!(
            (grants[0].epoch_to, grants[0].holder_to),
            (second, node_id(A)),
            "the case is gone, A took no epoch that B had: {grants:?}"
        );
    }
    assert_eq!(
        nodes.end(C),
        before,
        "the case is gone: C has a record of its own"
    );
    nodes.records(Records::Arrive);
    Contested { nodes, third }
}

/// B, promoted at `epoch` and slow, hears nothing of A's election: metadata
/// takes its report, and it writes `x` to its own disk.
async fn b_serves_late(nodes: &mut Nodes, epoch: u64, at: u64) {
    let (_, answer) = nodes
        .cluster
        .metadata
        .apply(&MetadataCommand::ReportPromotionOutcome {
            env: CommandEnvelope {
                request_id: Uuid::new_v4(),
                issued_at_ms: wall_ms(),
            },
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: node_id(B),
            fencing_epoch: epoch,
            outcome: vtop_meta::PromotionOutcome::Established {
                boundary_offset: Some(at),
                sealed_prefix_end: None,
                quorum: Vec::new(),
                votes: 2,
                required: 2,
                attestation: None,
            },
        });
    assert!(
        !matches!(answer, MetadataResponse::Rejected(_)),
        "the case is gone, metadata refuses a late report: {answer:?}"
    );
    let process = nodes.open(B);
    process.observe_holder(epoch, node_id(B));
    process.observe(epoch);
    let own = nodes.cluster.replica(B);
    own.apply_append(&ReplicaAppendRequest {
        producer_id: OTHER_PRODUCER,
        first_sequence: 0,
        ..append(epoch, B, at)
    })
    .expect("its own log takes it");
    drop((own, process));
    nodes.kill(B).await;
}

/// #727, the lost record. `r` is resent to the leader of the third epoch, and B
/// leads once more, or tries to. A producer that was told `r` is stored finds
/// it under whoever leads then.
async fn an_acknowledged_record_survives(v2: bool, b_led: BLed) {
    let _clock = virtual_clock::follow();
    let Contested { mut nodes, third } = contested(v2, b_led).await;
    let mut acknowledged = vec!["first"];
    if let Err((code, why)) = nodes.produce(third, PRODUCER, 1, "r") {
        assert_eq!(code, ErrorCode::Overloaded, "not retryable: {why}");
        if v2 {
            nodes.publish_the_marker(third).expect("a majority is up");
        } else {
            nodes
                .produce(third, PRODUCER, 2, "next")
                .expect("a majority is up");
            acknowledged.push("next");
        }
        nodes
            .produce(third, PRODUCER, 1, "r")
            .expect("a record of the leader's own epoch is on a majority");
    }
    acknowledged.push("r");

    nodes.kill(A).await;
    nodes.kill(C).await;
    nodes.start(B);
    nodes.start(C);
    // B's record is of an epoch between those of C's last two, so neither may
    // cut the other. Then nobody leads before A is back, which hides nothing.
    let without_a = nodes
        .cluster
        .leader_after(third.fencing_epoch, 8 * CONFIG.lease_duration);
    let last = match without_a.await {
        Some(led) => {
            tokio::time::sleep(SESSION).await;
            led
        }
        None => {
            nodes.start(A);
            nodes.next_leader(Some(third)).await
        }
    };
    let written = if v2 {
        nodes.publish_the_marker(last)
    } else {
        let last = nodes.produce(last, THIRD_PRODUCER, 0, "last");
        last.map(Some).map_err(|refused| format!("{refused:?}"))
    };
    let (held, _) = nodes.read(last);
    for value in acknowledged.into_iter().rev() {
        assert!(
            held.iter().any(|record| record == value),
            "{value:?} was acknowledged, and {last:?} does not show it: {held:?}. Its first \
             write: {written:?}"
        );
    }
    written.expect("a majority is up");
}

/// A range before it has a lease: each node has its epoch from its own
/// configuration, and the roles are fixed.
///
/// A node of an older release that starts at a raised epoch does not write it
/// down, and its records do not name it either. So one that still runs at the
/// first epoch leaves the same on its disk, and names the same in its fences,
/// and stands in for it.
struct WithoutALease<'a> {
    nodes: &'a Nodes,
    /// Whether the leader's mark reaches the followers.
    marks: bool,
    /// What the leader's log holds, by offset, as it is sent.
    held: Mutex<Vec<ReplicaAppendRequest>>,
}

impl<'a> WithoutALease<'a> {
    fn new(nodes: &'a Nodes, marks: bool) -> Self {
        Self {
            nodes,
            marks,
            held: Mutex::default(),
        }
    }

    fn process(&self, node: usize, epoch: u64) -> Process {
        Process {
            node,
            v2: self.nodes.v2,
            env: self.nodes.cluster.disks[node].env(SEED),
            meta: MetaFencingEpoch::new(epoch),
            replicas: Arc::clone(&self.nodes.cluster.replicas),
            records: Arc::clone(&self.nodes.records),
            leading: Mutex::default(),
            led: Arc::clone(&self.nodes.cluster.led),
        }
    }

    /// (Re)start `node` as a follower.
    fn follower(&self, node: usize, epoch: u64) {
        let process = self.process(node, epoch);
        process.stop_following();
        process.follow_at(epoch);
    }

    /// (Re)start `node` as the leader.
    fn leader(&self, node: usize, epoch: u64) -> LocalBroker {
        let process = self.process(node, epoch);
        process.stop_following();
        let broker = LocalBroker::with_meta_fencing_epoch(
            process.log(),
            process.epochs(),
            range(),
            epoch,
            process.meta.clone(),
        )
        .expect("the broker opens");
        broker.set_fencing_epoch_journal(process.history());
        broker
    }

    /// `leader` opens a session to each of `followers`, as over TLS, and
    /// stores `values`. They are sent what they lack, and hear the mark last.
    fn write(&self, leader: &LocalBroker, followers: &[usize], values: &[&str]) {
        let followers = followers
            .iter()
            .map(|node| self.nodes.cluster.replica(*node));
        let followers: Vec<_> = followers.collect();
        for follower in &followers {
            let fenced = follower.fence(follower.held_fencing_epoch(), &leader.epoch_starts());
            assert_eq!(fenced.expect("a session").truncated_records, 0);
        }
        let mut held = self.held.lock().unwrap();
        held.truncate(leader.local_offsets().1 as usize);
        for value in values {
            held.push(store(leader, value));
        }
        for follower in &followers {
            let epoch = follower.held_fencing_epoch();
            for request in &held[follower.next_offset() as usize..] {
                let request = ReplicaAppendRequest {
                    fencing_epoch: epoch,
                    ..request.clone()
                };
                follower.apply_append(&request).expect("the log takes it");
            }
            if self.marks {
                let mark = CommittedHwmUpdate {
                    range: range(),
                    fencing_epoch: epoch,
                    committed_high_watermark: held.len() as u64,
                };
                follower.observe_hwm(&mark).expect("the leader's mark");
            }
        }
    }

    /// Every node stops in order.
    fn stop(&self, leader: LocalBroker) {
        leader.quiesce().expect("the leader stops");
        drop(leader);
        (0..3).for_each(|node| self.process(node, 0).stop_following());
    }
}

/// Store `value` on `leader`, and return it as the followers are sent it.
fn store(leader: &LocalBroker, value: &str) -> ReplicaAppendRequest {
    let epoch = leader.held_fencing_epoch();
    let mut request = append(epoch, A, leader.local_offsets().1);
    // Each its own producer: a leader that never heard of the others.
    let writer = value
        .bytes()
        .fold(0xF00, |id, byte| id * 256 + u128::from(byte));
    request.producer_id = Uuid::from_u128(writer);
    request.first_sequence = 0;
    request.records[0].value = value.as_bytes().to_vec();
    let frame = WireFrame {
        request_id: 1,
        stream_id: 1,
        message: Message::ProduceRequest(ProduceRequest {
            range: request.range.clone(),
            fencing_epoch: epoch,
            producer_id: request.producer_id,
            producer_epoch: request.producer_epoch,
            first_sequence: request.first_sequence,
            durability: Durability::LocalFsync,
            records: request.records.clone(),
        }),
    };
    let answer = leader.handle(Role::Producer, frame).message;
    assert!(matches!(answer, Message::ProduceResponse(_)), "{answer:?}");
    request
}

/// The range gets a lease, whose epochs go on above the configured ones, up to
/// `epoch` so far.
async fn it_gets_a_lease(nodes: &Nodes, epoch: u64) {
    while nodes.cluster.grant_to_the_unreachable(B) < epoch {
        tokio::time::sleep(2 * CONFIG.lease_duration).await;
    }
    tokio::time::sleep(2 * CONFIG.lease_duration).await;
}

/// The range got its lease late. Before that its epoch came from the
/// configuration, where it was raised once: A led at the first epoch and stored
/// two records that reached nobody, then B led at the second one, and it and C
/// stored two others there, which were acknowledged. With B down, C must not
/// vote for A as if they held the same records.
async fn an_epoch_raised_before_the_lease_counts_in_an_election(v2: bool) {
    let _clock = virtual_clock::follow();
    let mut nodes = Nodes::new(v2);
    let before = WithoutALease::new(&nodes, true);
    let leader = before.leader(A, 1);
    before.follower(B, 1);
    before.follower(C, 1);
    before.write(&leader, &[B, C], &["first", "second"]);
    before.write(&leader, &[], &["x", "y"]);
    before.stop(leader);
    let leader = before.leader(B, 2);
    before.follower(C, 2);
    before.write(&leader, &[C], &["s", "t"]);
    before.stop(leader);
    it_gets_a_lease(&nodes, 2).await;

    nodes.start(A);
    nodes.start_voter(C);
    let within = 8 * CONFIG.lease_duration;
    if let Some(led) = nodes.cluster.leader_after(2, within).await {
        tokio::time::sleep(SESSION).await;
        let shown = nodes.read(led).0;
        let held = nodes.cluster.replica(C).epoch_starts();
        panic!(
            "LOST: {led:?} leads without \"s\" and \"t\", which were acknowledged. It shows \
             {shown:?}, and C's history is {held:?}"
        );
    }
    nodes.kill(C).await;
    nodes.start(C);
    nodes.start_voter(B);
    let led = nodes.next_leader(None).await;
    assert_eq!(led.node, C);
    assert_eq!(
        read_after_a_write(&nodes, led)[..4],
        ["first", "second", "s", "t"]
    );
}

/// What `led` shows once a record of its own epoch is on a majority.
fn read_after_a_write(nodes: &Nodes, led: Led) -> Vec<String> {
    if nodes.v2 {
        nodes.publish_the_marker(led).expect("a majority is up");
    } else {
        let written = nodes.produce(led, THIRD_PRODUCER, 0, "last");
        written.expect("a majority is up");
    }
    nodes.read(led).0
}

/// In which order the nodes of a range without a lease get the release that
/// writes the epoch down.
#[derive(Clone, Copy, Debug)]
enum Upgrade {
    /// The leader stops for good once it has started again: no fence of it
    /// reaches a follower.
    FollowersFirstThenTheLeaderIsGone,
    /// As docs/PRODUCTION_HA.md says. The leader opens its sessions after it.
    FollowersFirst,
    LeaderFirst,
    AllStopped,
}

/// The epoch was raised with an older release, so no history names it, and
/// records were written at it. Then the nodes are upgraded in `order`, with
/// writes in between, and the range gets a lease. Whichever node is down, the
/// other two still elect a leader, and it has every record.
async fn an_upgrade_leaves_histories_that_agree(
    order: Upgrade,
    v2: bool,
    down: usize,
    marks: bool,
) {
    let context = format!("{order:?}, v2: {v2}, {down} is down, marks: {marks}");
    let _clock = virtual_clock::follow();
    let mut nodes = Nodes::new(v2);
    let before = WithoutALease::new(&nodes, marks);
    let old = before.leader(A, 1);
    before.follower(B, 1);
    before.follower(C, 1);
    before.write(&old, &[B, C], &["a", "b", "c"]);
    before.write(&old, &[B], &["d"]);

    let new = match order {
        Upgrade::FollowersFirst | Upgrade::FollowersFirstThenTheLeaderIsGone => {
            before.follower(B, 2);
            before.write(&old, &[B, C], &["e", "f"]);
            before.follower(C, 2);
            before.write(&old, &[B, C], &["g", "h"]);
            old.quiesce().expect("the leader stops");
            drop(old);
            let new = before.leader(A, 2);
            if matches!(order, Upgrade::FollowersFirst) {
                before.write(&new, &[B, C], &["i", "j"]);
            }
            new
        }
        Upgrade::LeaderFirst => {
            old.quiesce().expect("the leader stops");
            drop(old);
            let new = before.leader(A, 2);
            before.follower(B, 2);
            before.write(&new, &[B], &["e", "f"]);
            before.follower(C, 2);
            before.write(&new, &[B, C], &["g", "h"]);
            new
        }
        Upgrade::AllStopped => {
            before.stop(old);
            let new = before.leader(A, 2);
            before.follower(B, 2);
            before.follower(C, 2);
            before.write(&new, &[B, C], &["e", "f"]);
            new
        }
    };
    let written = new.local_offsets().1 as usize;
    before.stop(new);
    it_gets_a_lease(&nodes, 2).await;

    for node in (0..3).filter(|node| *node != down) {
        nodes.start(node);
    }
    let within = 8 * CONFIG.lease_duration;
    let Some(led) = nodes.cluster.leader_after(2, within).await else {
        let histories: Vec<_> = (0..3)
            .filter(|node| *node != down)
            .map(|node| nodes.cluster.replica(node).epoch_starts())
            .collect();
        panic!("NOBODY LEADS ({context}): {histories:?}");
    };
    tokio::time::sleep(SESSION).await;
    let shown = read_after_a_write(&nodes, led);
    let all = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"];
    assert_eq!(shown[..written], all[..written], "{context}");
}

#[tokio::test(start_paused = true)]
async fn an_upgrade_of_a_range_without_a_lease_leaves_it_able_to_elect() {
    for order in [
        Upgrade::FollowersFirstThenTheLeaderIsGone,
        Upgrade::FollowersFirst,
        Upgrade::LeaderFirst,
        Upgrade::AllStopped,
    ] {
        for v2 in [false, true] {
            for down in [A, B, C] {
                for marks in [true, false] {
                    an_upgrade_leaves_histories_that_agree(order, v2, down, marks).await;
                }
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn an_epoch_raised_before_the_lease_counts_in_an_election_v1() {
    an_epoch_raised_before_the_lease_counts_in_an_election(false).await;
}

#[tokio::test(start_paused = true)]
async fn an_epoch_raised_before_the_lease_counts_in_an_election_v2() {
    an_epoch_raised_before_the_lease_counts_in_an_election(true).await;
}

#[tokio::test(start_paused = true)]
async fn an_acknowledged_record_survives_two_failovers_v1() {
    an_acknowledged_record_survives(false, BLed::First).await;
}

#[tokio::test(start_paused = true)]
async fn an_acknowledged_record_survives_two_failovers_v2() {
    an_acknowledged_record_survives(true, BLed::First).await;
}

/// The chain A read had no promotion at the second epoch.
#[tokio::test(start_paused = true)]
async fn an_acknowledged_record_survives_a_leader_whose_report_came_late() {
    an_acknowledged_record_survives(false, BLed::Late).await;
}

/// Nothing in metadata says that B led at the second epoch, and it names A as the
/// holder. A's own history does not speak for B.
#[tokio::test(start_paused = true)]
async fn an_acknowledged_record_survives_a_leader_that_metadata_forgot_v1() {
    an_acknowledged_record_survives(false, BLed::AndIsForgotten).await;
}

#[tokio::test(start_paused = true)]
async fn an_acknowledged_record_survives_a_leader_that_metadata_forgot_v2() {
    an_acknowledged_record_survives(true, BLed::AndIsForgotten).await;
}

/// A v1 leader that inherits a record it cannot vouch for, with nobody writing:
/// it serves up to the mark and refuses there, in a way a consumer retries.
/// The wait ends when the node that led in between is back without a record of
/// its own, without anybody asking for it, or with one new record.
#[tokio::test(start_paused = true)]
async fn an_idle_v1_range_serves_up_to_the_mark_and_then_waits() {
    let _clock = virtual_clock::follow();
    for b_returns in [true, false] {
        let mut nodes = Nodes::new(false);
        nodes.start(A);
        nodes.start_voter(B);
        nodes.start_voter(C);
        let first = nodes.next_leader(None).await;
        nodes.produce(first, PRODUCER, 0, "first").unwrap();
        nodes.records(Records::AnswersLost);
        nodes.produce(first, PRODUCER, 1, "r").unwrap_err();
        nodes.kill(A).await;
        nodes.kill(B).await;
        nodes.start(B);
        let second = nodes.next_leader(Some(first)).await;
        nodes.kill(B).await;
        nodes.start(A);
        let third = nodes.next_leader(Some(second)).await;
        nodes.records(Records::Arrive);

        let up_to_the_mark = nodes.read(third);
        assert!(
            !up_to_the_mark.0.contains(&"r".to_owned()),
            "shown, although B may hold another record there: {up_to_the_mark:?}"
        );
        assert_eq!(up_to_the_mark.1, Some(ErrorCode::Overloaded));

        let all = if b_returns {
            assert!(nodes.leader(third).broker.mark_waits());
            nodes.start_voter(B);
            tokio::time::sleep(6 * SESSION).await;
            assert!(
                !nodes.leader(third).broker.mark_waits(),
                "it waits for a request"
            );
            vec!["first", "r"]
        } else {
            nodes.produce(third, PRODUCER, 2, "next").unwrap();
            vec!["first", "r", "next"]
        };
        let (held, refused) = nodes.read(third);
        assert_eq!(
            (held, refused),
            (all.into_iter().map(str::to_owned).collect(), None)
        );
    }
}

/// Three records everybody holds, written by A, which led since the range was
/// made and so never followed anyone: its mark is in memory only.
async fn three_records(nodes: &mut Nodes) -> Led {
    nodes.start(A);
    nodes.start_voter(B);
    nodes.start_voter(C);
    let first = nodes.next_leader(None).await;
    for sequence in 0..3 {
        nodes.produce(first, PRODUCER, sequence, "record").unwrap();
    }
    first
}

fn assert_reads_to_the_end(nodes: &Nodes, led: Led, case: &str) {
    let (held, refused) = nodes.read(led);
    assert_eq!(
        (held.len(), refused),
        (3, None),
        "{case}: a reader is given {held:?} by {led:?}, then {refused:?}"
    );
}

/// Every node of an idle range is restarted in turn, twice, whoever leads. A
/// reader is given every record at each step, while the restarted node is
/// still away.
#[tokio::test(start_paused = true)]
async fn a_rolling_restart_of_an_idle_v1_range_never_hides_a_record() {
    let _clock = virtual_clock::follow();
    for others_first in [[B, C], [C, B]] {
        let mut nodes = Nodes::new(false);
        let mut led = three_records(&mut nodes).await;
        // From here on every node may lead.
        for node in [B, C] {
            nodes.stop(node).await;
            nodes.start(node);
            tokio::time::sleep(SESSION).await;
        }
        for node in [A, others_first[0], others_first[1]].repeat(2) {
            nodes.stop(node).await;
            if node == led.node {
                led = nodes.next_leader(Some(led)).await;
            }
            assert_reads_to_the_end(&nodes, led, &format!("node {node} is away"));
            nodes.start(node);
            tokio::time::sleep(2 * SESSION).await;
            assert_reads_to_the_end(&nodes, led, &format!("node {node} is back"));
        }
    }
}

/// A stops in order, B leads and dies before A is back, and A leads again. It
/// wrote every record itself and knew they were acknowledged when it stopped.
#[tokio::test(start_paused = true)]
async fn a_leader_that_stopped_in_order_shows_its_records_when_it_leads_again() {
    let _clock = virtual_clock::follow();
    let mut nodes = Nodes::new(false);
    let first = three_records(&mut nodes).await;
    nodes.stop(A).await;
    nodes.kill(B).await;
    nodes.start(B);
    let second = nodes.next_leader(Some(first)).await;
    nodes.kill(B).await;
    nodes.start(A);
    let third = nodes.next_leader(Some(second)).await;
    assert_eq!((second.node, third.node), (B, A));
    assert_reads_to_the_end(&nodes, third, "B is down");
}

/// The same with a leader that was killed, so its disk has no mark. The leader
/// after it tells it, though nobody writes.
#[tokio::test(start_paused = true)]
async fn a_killed_leader_that_returned_shows_its_records_when_it_leads_again() {
    let _clock = virtual_clock::follow();
    let mut nodes = Nodes::new(false);
    let first = three_records(&mut nodes).await;
    nodes.kill(A).await;
    nodes.kill(B).await;
    nodes.start(B);
    let second = nodes.next_leader(Some(first)).await;
    nodes.start_voter(A);
    tokio::time::sleep(2 * SESSION).await;
    nodes.stop(A).await;
    nodes.kill(B).await;
    nodes.start(A);
    let third = nodes.next_leader(Some(second)).await;
    assert_eq!((second.node, third.node), (B, A));
    assert_reads_to_the_end(&nodes, third, "B is down");
}

/// Liveness: A led at every epoch before, once with a record it put on nobody
/// else's disk. It is not its own rival, so the resend of the record before
/// that needs nothing new.
#[tokio::test(start_paused = true)]
async fn a_leader_does_not_wait_for_itself() {
    let _clock = virtual_clock::follow();
    let mut nodes = Nodes::new(false);
    nodes.start(A);
    nodes.start_voter(B);
    nodes.start_voter(C);
    let mut led = nodes.next_leader(None).await;
    nodes.records(Records::Lost);
    for (sequence, value) in [(0, "r"), (1, "y")] {
        nodes.produce(led, PRODUCER, sequence, value).unwrap_err();
        nodes.kill(A).await;
        nodes.start(A);
        led = nodes.next_leader(Some(led)).await;
    }
    nodes.records(Records::Arrive);
    // A v1 leader has the followers' copies of `r` and `y` from the resends
    // alone, and acknowledges neither before a follower has both.
    let (code, why) = nodes.produce(led, PRODUCER, 0, "r").unwrap_err();
    assert!(
        code == ErrorCode::Overloaded && why.starts_with("quorum not reached"),
        "{why}"
    );
    assert_eq!(nodes.produce(led, PRODUCER, 1, "y"), Ok(1));
    assert_eq!(nodes.produce(led, PRODUCER, 0, "r"), Ok(0));
}
