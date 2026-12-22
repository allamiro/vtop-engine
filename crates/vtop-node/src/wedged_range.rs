//! The seven-day soak's wedge (#727), start to finish, in one process.
//!
//! One replica of three is lost, another has lost its epoch history to a full
//! disk, and the third is healthy. Nobody can lead: the healthy one can prove
//! its own records, but neither the lost replica's nor the broken one's. In
//! the soak the two that were up took the lease in turn for 6.5 days, 87,000
//! epochs, until the healthy replica's own history ran out of entries too.
//!
//! What is real: the lease agents and their loop, the metadata state machine,
//! and the three replicas with their logs and epoch journals, on simulated
//! disks (`vtop_log::sim`), one of which fills up. What is not: no Raft and no
//! sockets, so a command is applied the moment it is proposed, and a fence is
//! a call. The same sequence on real processes is live-chaos scenario 35.
//!
//! Time is tokio's paused clock, which the agents' wall time follows
//! (`lease_agent::virtual_clock`), so 300 lease lifetimes take seconds.
//!
//! In `src`, not `tests/`: vtop-node is a binary, and an integration test
//! could not reach the agent.

use crate::lease_agent::{
    virtual_clock, CandidateLocalView, LeaseAgent, LeaseAgentConfig, LeaseMetadata, LeasePublisher,
    PeekedReplica, PromotionRefusals, QuorumProbe, ReplicaPeek,
};
use crate::promotion::{fenced_lineage, ReplicaProbe};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;
use vtop_broker::fencing_epochs::FencingEpochJournal;
use vtop_broker::replication::{ClusterCommittedOffset, InProcessFollower};
use vtop_broker::{MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::sim::{FaultPlan, SimStorage};
use vtop_log::{KeyRange, RangeLineage, SegmentConfig, SegmentDescriptor, SegmentSet};
use vtop_meta::command::CommandEnvelope;
use vtop_meta::transport::{
    AdminReadPromotionAttestationResponse, AdminReadRangeReplicaSetResponse,
};
use vtop_meta::{
    AdminLeaseView, AdminProposeResponse, AdminReadRangeLeaseResponse,
    AdminReadRangeTransitionsResponse, AdminTransitionView, AnswerLineage, MetaKey,
    MetaStateMachine, MetaValue, MetadataCommand, MetadataResponse, RangeRecord, TransportResult,
    WireLogId, SUPPORTED_FEATURE_LEVEL,
};
use vtop_protocol::{ProduceRecord, RangeIdentity, ReplicaAppendRequest, MAX_REPLICA_EPOCH_STARTS};

const SEED: u64 = 0x5eed_0727;
const DATA_DIR: &str = "/node";
const TOPIC: Uuid = Uuid::from_u128(0x70);
const RANGE: Uuid = Uuid::from_u128(0x71);
/// Records every replica holds before the first failure.
const RECORDS: u64 = 5;

/// The replica that is lost, and returns at the end.
const LOST: usize = 0;
/// The replica that can still prove its records.
const HEALTHY: usize = 1;
/// The replica whose disk fills.
const BROKEN: usize = 2;

const CONFIG: LeaseAgentConfig = LeaseAgentConfig {
    lease_duration: Duration::from_secs(3),
    renew_interval: Duration::from_millis(800),
    poll_interval: Duration::from_millis(100),
};

fn node_id(node: usize) -> Uuid {
    Uuid::from_u128(0xA0 + node as u128)
}

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "telemetry".to_owned(),
        topic_epoch: 1,
        range_id: RANGE,
        range_generation: 0,
    }
}

/// The metadata plane: the state machine every voter applies, without the
/// Raft group in front of it.
struct Metadata(Mutex<Applied>);

#[derive(Default)]
struct Applied {
    state: MetaStateMachine,
    index: u64,
}

impl Metadata {
    fn apply(&self, command: &MetadataCommand) -> (u64, MetadataResponse) {
        let mut applied = self.0.lock().unwrap();
        applied.index += 1;
        let index = applied.index;
        (index, applied.state.apply(index, command))
    }

    fn read<T>(&self, read: impl FnOnce(&MetaStateMachine, u64) -> T) -> T {
        let applied = self.0.lock().unwrap();
        read(&applied.state, applied.index)
    }

    fn range(&self) -> RangeRecord {
        let key = MetaKey::Range {
            topic_uuid: TOPIC,
            range_uuid: RANGE,
        };
        self.read(|state, _| match state.record(&key) {
            Some(MetaValue::Range(range)) => range.clone(),
            other => panic!("the range is in metadata: {other:?}"),
        })
    }
}

#[async_trait::async_trait]
impl LeaseMetadata for Metadata {
    async fn propose(&self, command: MetadataCommand) -> TransportResult<AdminProposeResponse> {
        let (index, response) = self.apply(&command);
        Ok(AdminProposeResponse {
            log_id: WireLogId { term: 1, index },
            response,
        })
    }

    async fn read_range_lease(
        &self,
        _topic_uuid: Uuid,
        _range_uuid: Uuid,
    ) -> TransportResult<AdminReadRangeLeaseResponse> {
        let range = self.range();
        Ok(AdminReadRangeLeaseResponse {
            found: true,
            range_generation: range.generation,
            fencing_epoch: range.fencing_epoch,
            lease: range.lease.map(|lease| AdminLeaseView {
                holder_node_uuid: lease.holder_node_uuid,
                fencing_epoch: lease.fencing_epoch,
                expires_at_ms: lease.expires_at_ms,
            }),
            read_at_applied_index: self.read(|_, index| index),
        })
    }

    async fn read_range_replica_set(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<Option<AdminReadRangeReplicaSetResponse>> {
        Ok(Some(self.read(|state, read_at_applied_index| {
            AdminReadRangeReplicaSetResponse {
                range_found: true,
                replica_set: state
                    .range_replica_set(topic_uuid, range_uuid)
                    .map(Into::into),
                read_at_applied_index,
            }
        })))
    }

    async fn read_promotion_attestation(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<AdminReadPromotionAttestationResponse> {
        Ok(self.read(
            |state, read_at_applied_index| AdminReadPromotionAttestationResponse {
                range_found: true,
                attestation: state.promotion_attestation(topic_uuid, range_uuid).cloned(),
                read_at_applied_index,
            },
        ))
    }

    async fn read_range_transitions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        from_epoch: u64,
        limit: u16,
    ) -> TransportResult<AdminReadRangeTransitionsResponse> {
        Ok(self.read(
            |state, read_at_applied_index| AdminReadRangeTransitionsResponse {
                found: true,
                transitions: state
                    .range_transitions(topic_uuid, range_uuid, from_epoch, usize::from(limit))
                    .into_iter()
                    .map(AdminTransitionView::from)
                    .collect(),
                read_at_applied_index,
            },
        ))
    }
}

/// The three replica processes; `None` is one that is down.
type Replicas = Arc<Mutex<[Option<Arc<InProcessFollower>>; 3]>>;

fn up(replicas: &Replicas, node: usize) -> Option<Arc<InProcessFollower>> {
    replicas.lock().unwrap()[node].clone()
}

/// The replica plane, by call: what `ReplicaPlaneProbe` asks over the wire,
/// judged as it judges it.
struct Plane {
    me: usize,
    replicas: Replicas,
}

impl Plane {
    fn peers(&self) -> impl Iterator<Item = usize> {
        let me = self.me;
        (0..3).filter(move |node| *node != me)
    }
}

#[async_trait::async_trait]
impl QuorumProbe for Plane {
    async fn probe(&self, fencing_epoch: u64) -> Vec<ReplicaProbe> {
        let absent = |node: usize| ReplicaProbe {
            node_id: node_id(node),
            local_committed_offset: None,
            lineage: AnswerLineage::Unknown,
        };
        let Some(own) = up(&self.replicas, self.me) else {
            return (0..3).map(absent).collect();
        };
        let vote = own.fence_for_probe(fencing_epoch).ok();
        let history = own.epoch_starts();
        let tail = match vote {
            Some(committed) => own.next_offset().max(committed),
            None => u64::MAX,
        };
        let mut answers = vec![ReplicaProbe {
            node_id: node_id(self.me),
            local_committed_offset: vote,
            lineage: if history.is_empty() && vote != Some(0) {
                AnswerLineage::Unknown
            } else {
                AnswerLineage::Agreed
            },
        }];
        for node in self.peers() {
            let fenced = up(&self.replicas, node)
                .and_then(|replica| replica.fence(fencing_epoch, &history).ok());
            answers.push(match fenced {
                Some(outcome) => ReplicaProbe {
                    node_id: node_id(node),
                    local_committed_offset: Some(outcome.local_committed_offset),
                    lineage: fenced_lineage(
                        &history,
                        &outcome.epoch_starts,
                        outcome.next_offset,
                        outcome.truncated_records,
                        tail,
                    ),
                },
                None => absent(node),
            });
        }
        answers
    }

    fn replication_factor(&self) -> usize {
        3
    }

    fn members(&self) -> Option<Vec<Uuid>> {
        Some((0..3).map(node_id).collect())
    }

    fn candidate_history_is_provable(&self) -> bool {
        up(&self.replicas, self.me)
            .is_some_and(|own| !own.epoch_starts().is_empty() || own.local_committed_offset() == 0)
    }

    async fn peek(&self, _budget: Option<Duration>) -> Option<Vec<ReplicaPeek>> {
        let own = up(&self.replicas, self.me)?;
        let history = own.epoch_starts();
        let mut peeked = vec![ReplicaPeek {
            node_uuid: node_id(self.me),
            answer: Some(PeekedReplica {
                provable: self.candidate_history_is_provable(),
                next_offset: Some(own.next_offset()),
            }),
        }];
        for node in self.peers() {
            peeked.push(ReplicaPeek {
                node_uuid: node_id(node),
                answer: up(&self.replicas, node).map(|replica| {
                    let next_offset = replica.next_offset();
                    let lineage = fenced_lineage(
                        &history,
                        &replica.epoch_starts(),
                        next_offset,
                        0,
                        own.next_offset(),
                    );
                    PeekedReplica {
                        provable: lineage.is_provable(),
                        next_offset: Some(next_offset),
                    }
                }),
            });
        }
        Some(peeked)
    }
}

/// A promotion a candidate completed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Led {
    node: usize,
    fencing_epoch: u64,
    committed_offset: Option<u64>,
}

/// A candidate's publisher: another node's grant is an epoch to follow, as
/// `FollowerObservationAdapter` has it, and its own is noted.
struct Publisher {
    node: usize,
    replica: Arc<InProcessFollower>,
    led: Arc<Mutex<Vec<Led>>>,
}

impl Publisher {
    fn follow(&self, fencing_epoch: u64) {
        self.replica.adopt_fencing_epoch(fencing_epoch);
        self.replica.meta_fencing_epoch().set(fencing_epoch);
    }
}

impl LeasePublisher for Publisher {
    fn promote(&self, fencing_epoch: u64, committed_offset: Option<u64>) {
        self.follow(fencing_epoch);
        self.led.lock().unwrap().push(Led {
            node: self.node,
            fencing_epoch,
            committed_offset,
        });
    }

    fn demote(&self, fencing_epoch: u64) {
        self.follow(fencing_epoch);
    }

    fn suspend(&self, fencing_epoch: u64) {
        self.replica.meta_fencing_epoch().suspend(fencing_epoch);
    }
}

struct Cluster {
    metadata: Arc<Metadata>,
    disks: [SimStorage; 3],
    replicas: Replicas,
    agents: [Option<tokio::task::JoinHandle<()>>; 3],
    /// Keeps the agents' release channels open.
    releases: Vec<tokio::sync::watch::Sender<bool>>,
    refusals: Arc<PromotionRefusals>,
    led: Arc<Mutex<Vec<Led>>>,
}

impl Cluster {
    fn new() -> Self {
        let metadata = Arc::new(Metadata(Mutex::default()));
        let env = |request| CommandEnvelope {
            request_id: Uuid::from_u128(request),
            issued_at_ms: 0,
        };
        // The level first: a registered node that has reported no version
        // would hold it back.
        let mut commands = vec![MetadataCommand::SetFeatureLevel {
            env: env(1),
            feature_level: SUPPORTED_FEATURE_LEVEL,
        }];
        for node in 0..3 {
            commands.push(MetadataCommand::RegisterNode {
                env: env(2 + node as u128),
                node_uuid: node_id(node),
                addr: format!("10.0.0.{node}:9400"),
                expected_generation: None,
            });
        }
        commands.push(MetadataCommand::CreateTopic {
            env: env(5),
            name: range().topic,
            topic_uuid: TOPIC,
            root_range_uuid: RANGE,
        });
        for command in &commands {
            let (_, answer) = metadata.apply(command);
            assert!(
                !matches!(answer, MetadataResponse::Rejected(_)),
                "{command:?}: {answer:?}"
            );
        }
        let disks = std::array::from_fn(|_| {
            let disk = SimStorage::new();
            disk.create_dir_all(std::path::Path::new(DATA_DIR));
            disk
        });
        Self {
            metadata,
            disks,
            replicas: Arc::default(),
            agents: [None, None, None],
            releases: Vec::new(),
            refusals: Arc::default(),
            led: Arc::default(),
        }
    }

    /// Start `node`'s process on what its disk holds.
    fn start(&mut self, node: usize) {
        let env = self.disks[node].env(SEED);
        let path = |file: &str| format!("{DATA_DIR}/{file}");
        let set = match SegmentSet::open_in(&env, DATA_DIR).expect("the log opens") {
            Some(set) => set,
            None => SegmentSet::create_in(
                &env,
                DATA_DIR,
                SegmentDescriptor {
                    segment_id: Uuid::from_u128(0xE1),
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
            .expect("a new log"),
        };
        let replica = InProcessFollower::new(
            node_id(node),
            set,
            ProducerEpochJournal::open_in(&env, path("epochs")).expect("the producer epochs open"),
            range(),
            0,
            MetaFencingEpoch::new_inactive(0),
            ClusterCommittedOffset::new(0),
        )
        .expect("the replica opens");
        replica.set_fencing_epoch_journal(
            FencingEpochJournal::open_in(&env, path("fencing-epochs"))
                .expect("the epoch history opens"),
        );
        let replica = Arc::new(replica);
        self.replicas.lock().unwrap()[node] = Some(Arc::clone(&replica));
        let agent = LeaseAgent::over(
            Arc::clone(&self.metadata) as Arc<dyn LeaseMetadata>,
            CONFIG,
            node_id(node),
            TOPIC,
            RANGE,
            Arc::new(Publisher {
                node,
                replica,
                led: Arc::clone(&self.led),
            }),
            Some(Arc::new(Plane {
                me: node,
                replicas: Arc::clone(&self.replicas),
            })),
        )
        .expect("a valid lease configuration")
        .with_refusal_counters(Arc::clone(&self.refusals));
        let (release, released) = tokio::sync::watch::channel(false);
        self.releases.push(release);
        self.agents[node] = Some(tokio::spawn(agent.run(released)));
    }

    /// `kill -9`, with what the disk had not synced lost.
    async fn kill(&mut self, node: usize) {
        if let Some(agent) = self.agents[node].take() {
            agent.abort();
            let _ = agent.await;
        }
        self.replicas.lock().unwrap()[node] = None;
        self.disks[node].crash();
        self.disks[node].reboot();
    }

    fn replica(&self, node: usize) -> Arc<InProcessFollower> {
        up(&self.replicas, node).expect("the replica is up")
    }

    /// Wait until a candidate is promoted above `epoch`.
    async fn leader_after(&self, epoch: u64, within: Duration) -> Option<Led> {
        let until = Instant::now() + within;
        loop {
            let led = self.led.lock().unwrap().last().copied();
            if let Some(led) = led.filter(|led| led.fencing_epoch > epoch) {
                return Some(led);
            }
            if Instant::now() >= until {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn refused(&self) -> u64 {
        self.refusals
            .snapshot()
            .iter()
            .map(|(_, count)| count)
            .sum()
    }
}

/// `offset`'s record, as the leader at `epoch` sends it.
fn append(epoch: u64, leader: usize, offset: u64) -> ReplicaAppendRequest {
    ReplicaAppendRequest {
        range: range(),
        fencing_epoch: epoch,
        leader_node_id: node_id(leader),
        expected_base_offset: offset,
        producer_id: Uuid::from_u128(0xB0),
        producer_epoch: 1,
        first_sequence: offset,
        records: vec![ProduceRecord {
            timestamp_millis: 1_000,
            key: b"k".to_vec(),
            value: format!("record-{offset}").into_bytes(),
        }],
    }
}

/// Acceptance for #727's wedge. 300 lease lifetimes with nobody able to lead
/// cost the cluster nothing it cannot get back: the epoch stands still, so do
/// metadata's transition records and the healthy replica's epoch history, and
/// an alert on refused promotions keeps firing. And the wedge ends when its
/// cause does: the lost replica returns, and the range has a leader, with
/// every record, within two lease lifetimes.
#[tokio::test(start_paused = true)]
async fn a_wedged_range_costs_nothing_and_recovers_when_the_lost_replica_returns() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::new();
    // The one to be lost takes the lease first; it is promoted once another
    // replica answers.
    cluster.start(LOST);
    tokio::time::sleep(CONFIG.poll_interval / 2).await;
    cluster.start(HEALTHY);
    cluster.start(BROKEN);
    let first = cluster
        .leader_after(0, 2 * CONFIG.lease_duration)
        .await
        .expect("a fresh range with every replica up has a leader");
    assert_eq!((first.node, first.fencing_epoch), (LOST, 1));
    for offset in 0..RECORDS {
        for node in [LOST, HEALTHY, BROKEN] {
            cluster
                .replica(node)
                .apply_append(&append(first.fencing_epoch, LOST, offset))
                .unwrap_or_else(|refusal| panic!("record {offset} at {node}: {refusal:?}"));
        }
    }

    // One disk fills, then the leader is lost.
    cluster.disks[BROKEN].set_fault(FaultPlan::FailOpsFrom {
        op: cluster.disks[BROKEN].op_count(),
        kind: std::io::ErrorKind::StorageFull,
    });
    cluster.kill(LOST).await;
    tokio::time::sleep(4 * CONFIG.lease_duration).await;
    assert!(
        cluster.replica(BROKEN).epoch_history_broken(),
        "precondition: the next epoch could not be journaled"
    );
    // The disk has room again; the history does not come back with it.
    cluster.disks[BROKEN].set_fault(FaultPlan::None);

    tokio::time::sleep(150 * CONFIG.lease_duration).await;
    let refused_by_half = cluster.refused();
    tokio::time::sleep(150 * CONFIG.lease_duration).await;

    let epoch = cluster.metadata.range().fencing_epoch;
    assert!(
        epoch <= 4,
        "300 lease lifetimes with nobody able to lead took the range to epoch {epoch}"
    );
    assert_eq!(
        cluster.led.lock().unwrap().last(),
        Some(&first),
        "nobody could prove a majority, so nobody led"
    );
    let healthy = cluster.replica(HEALTHY);
    assert!(!healthy.epoch_history_broken());
    let entries = healthy.epoch_starts().len();
    assert!(
        entries as u64 <= epoch && entries < MAX_REPLICA_EPOCH_STARTS / 100,
        "the healthy replica's history has {entries} entries at epoch {epoch}"
    );
    let (transitions, snapshot) = cluster.metadata.read(|state, _| {
        (
            state.range_transitions(TOPIC, RANGE, 0, usize::MAX).len(),
            state.encode_snapshot().expect("a snapshot").len(),
        )
    });
    assert!(transitions as u64 <= epoch, "{transitions} transitions");
    assert!(snapshot < 1 << 20, "the snapshot is {snapshot} bytes");
    assert!(
        cluster.refused() > refused_by_half,
        "a range without a leader must keep counting refusals, or its alert clears"
    );

    cluster.start(LOST);
    let led = cluster
        .leader_after(epoch, 2 * CONFIG.lease_duration)
        .await
        .expect("a leader within two lease lifetimes of the lost replica's return");
    assert_ne!(led.node, BROKEN);
    assert_eq!(led.committed_offset, Some(RECORDS), "{led:?}");
    assert_eq!(cluster.replica(led.node).next_offset(), RECORDS);
    let lease = cluster.metadata.range().lease.expect("the leader's lease");
    assert_eq!(
        (lease.holder_node_uuid, lease.fencing_epoch),
        (node_id(led.node), led.fencing_epoch)
    );
}
