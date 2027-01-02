//! The seven-day soak's wedge (#727), start to finish, in one process.
//!
//! One replica of three is lost, another has lost its epoch history (to a full
//! disk, in the soak), and the third is healthy. Nobody can lead: the healthy
//! one can prove its own records, but neither the lost replica's nor the broken
//! one's. In the soak the two that were up took the lease in turn for 6.5 days,
//! 87,000 epochs, until the healthy replica's own history ran out of entries
//! too.
//!
//! What is real: the lease agents and their loop, the metadata state machine,
//! and the three replicas with their logs and epoch journals, on simulated
//! disks (`vtop_log::sim`). What is not: no Raft and no sockets, so a command
//! is applied the moment it is proposed, and a fence is a call. The same
//! sequence on real processes is live-chaos scenario 35.
//!
//! Time is tokio's paused clock, which the agents' wall time follows
//! (`lease_agent::virtual_clock`), so 300 lease lifetimes take seconds.
//!
//! The other tests here use the same cluster for what else can hold a range
//! without a leader: how long a refused candidate waits, and what ends that.
//!
//! In `src`, not `tests/`: vtop-node is a binary, and an integration test
//! could not reach the agent.

use crate::lease_agent::{
    virtual_clock, CandidateLocalView, Enough, EpochAnswer, KnownReplicas, LeaseAgent,
    LeaseAgentConfig, LeaseMetadata, LeasePublisher, LedGrant, MayCut, MetadataBehind, OwnEpochs,
    PeekedReplica, PromotionRefusals, QuorumProbe, ReplicaPeek, StandDownSignal,
    BLIND_CAMPAIGN_FIRST,
};
use crate::lease_watcher::{FollowerLeasePublisher, LeaseWatcher, LeaseWatcherConfig};
use crate::promotion::{fenced_lineage, ReplicaProbe};
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;
use vtop_broker::fencing_epochs::{end_on_disk, EpochStart, FencingEpochJournal};
use vtop_broker::inherited::{FencedHistory, Rival};
use vtop_broker::lease_term::LeaseTerm;
use vtop_broker::missing_records::MissingRecords;
use vtop_broker::replication::{
    held_epoch_in, ClusterCommittedOffset, HighestEpoch, InProcessFollower,
};
use vtop_broker::{MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::env::{Env, OpenMode};
use vtop_log::sim::SimStorage;
use vtop_log::{KeyRange, RangeLineage, SegmentConfig, SegmentDescriptor, SegmentSet};
use vtop_meta::command::CommandEnvelope;
use vtop_meta::transport::{
    AdminReadPromotionAttestationResponse, AdminReadRangeReplicaSetResponse, TransportError,
};
use vtop_meta::{
    AdminLeaseView, AdminProposeResponse, AdminReadRangeLeaseResponse,
    AdminReadRangeTransitionsResponse, AdminTransitionView, AnswerLineage, MetaKey,
    MetaStateMachine, MetaValue, MetadataCommand, MetadataResponse, PromotionOutcome, RangeRecord,
    RangeReplicaPositionsRecord, TransitionOutcome, TransportResult, WireLogId,
    SUPPORTED_FEATURE_LEVEL,
};
use vtop_protocol::{ProduceRecord, RangeIdentity, ReplicaAppendRequest, MAX_REPLICA_EPOCH_STARTS};

mod five_replicas;
mod full_history;
mod inherited_records;
mod lease_deadline;
mod missing_records;
mod recorded_mark;
mod restored_disk;
mod used_epochs;

const SEED: u64 = 0x5eed_0727;
const DATA_DIR: &str = "/node";
const BOOT: Uuid = Uuid::from_u128(0xB0);
pub(crate) const TOPIC: Uuid = Uuid::from_u128(0x70);
pub(crate) const RANGE: Uuid = Uuid::from_u128(0x71);
/// Records every replica holds before the first failure.
const RECORDS: u64 = 5;

/// The replica that is lost, and returns at the end.
const LOST: usize = 0;
/// The replica that can still prove its records.
const HEALTHY: usize = 1;
/// The replica that has lost its epoch history.
const BROKEN: usize = 2;

const CONFIG: LeaseAgentConfig = LeaseAgentConfig {
    lease_duration: Duration::from_secs(3),
    renew_interval: Duration::from_millis(800),
    poll_interval: Duration::from_millis(100),
};

/// Longer leases and fewer polls, for a test that lasts a week.
const WEEKLONG: LeaseAgentConfig = LeaseAgentConfig {
    lease_duration: Duration::from_secs(60),
    renew_interval: Duration::from_secs(16),
    poll_interval: Duration::from_secs(10),
};

pub(crate) fn node_id(node: usize) -> Uuid {
    Uuid::from_u128(0xA0 + node as u128)
}

pub(crate) fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "telemetry".to_owned(),
        topic_epoch: 1,
        range_id: RANGE,
        range_generation: 0,
    }
}

/// The metadata plane: the state machine every voter applies, without the
/// Raft group in front of it.
pub(crate) struct Metadata {
    applied: Mutex<Applied>,
    /// Whether the agents cannot reach it.
    cut_off: AtomicBool,
    /// Whether promotions cannot be recorded, though leases are granted.
    records_nothing: AtomicBool,
    /// Whether it answers no question about the grants it has made.
    tells_no_grants: AtomicBool,
    /// How often it still tells which replica an operator named.
    tells_attestations: AtomicU64,
    /// Whether the next grant is applied and its answer lost, and the client
    /// tells the agent to make the request again.
    loses_a_grant: AtomicBool,
    /// The node whose requests for a grant do not reach it yet.
    holds_back: tokio::sync::watch::Sender<Option<Uuid>>,
    /// Every request for a grant: its id, and when it was made.
    grants_asked: Mutex<Vec<(Uuid, i64)>>,
    asked: Mutex<Asked>,
}

/// How often metadata was asked what.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Asked {
    leases: u32,
    attestations: u32,
    grants: u32,
    /// The most grants that one answer may have.
    grants_at_once: u16,
}

#[derive(Default)]
struct Applied {
    state: MetaStateMachine,
    index: u64,
}

impl Metadata {
    /// With three nodes and the range, whose lease is free.
    pub(crate) fn with_the_range() -> Arc<Self> {
        let metadata = Arc::new(Self {
            applied: Mutex::default(),
            cut_off: AtomicBool::default(),
            records_nothing: AtomicBool::default(),
            tells_no_grants: AtomicBool::default(),
            tells_attestations: AtomicU64::new(u64::MAX),
            loses_a_grant: AtomicBool::default(),
            holds_back: tokio::sync::watch::Sender::new(None),
            grants_asked: Mutex::default(),
            asked: Mutex::default(),
        });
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
        metadata
    }

    /// Grant the free lease to `holder`, whether or not it is there to serve it.
    pub(crate) fn grant(&self, holder: Uuid) -> u64 {
        self.grant_by_a_clock_ahead(holder, Duration::ZERO)
    }

    /// The same, asked for by a node whose clock is `ahead`.
    fn grant_by_a_clock_ahead(&self, holder: Uuid, ahead: Duration) -> u64 {
        let (_, answer) = self.apply(&MetadataCommand::AcquireRangeLease {
            env: CommandEnvelope {
                request_id: Uuid::new_v4(),
                issued_at_ms: wall_ms() + ahead.as_millis() as i64,
            },
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: holder,
            expected_range_generation: self.range().generation,
            lease_duration_ms: CONFIG.lease_duration.as_millis() as u64,
        });
        match answer {
            MetadataResponse::LeaseGranted { fencing_epoch } => fencing_epoch,
            other => panic!("the lease was free: {other:?}"),
        }
    }

    /// Renew the lease that `node` holds at `epoch` for a lease length, by a clock that
    /// jumps ahead. Step by step: metadata renews no lease that has run out.
    fn renewed_by_a_clock_ahead(&self, node: usize, epoch: u64) {
        let lease = CONFIG.lease_duration;
        for ahead in [lease / 2, lease, 3 * lease / 2] {
            let (_, answer) = self.apply(&MetadataCommand::RenewRangeLease {
                env: CommandEnvelope {
                    request_id: Uuid::new_v4(),
                    issued_at_ms: wall_ms() + ahead.as_millis() as i64,
                },
                topic_uuid: TOPIC,
                range_uuid: RANGE,
                holder_node_uuid: node_id(node),
                expected_fencing_epoch: epoch,
                lease_duration_ms: lease.as_millis() as u64,
            });
            assert!(
                matches!(answer, MetadataResponse::LeaseGranted { .. }),
                "{answer:?}"
            );
        }
    }

    /// The lease is given up, whoever holds it. Nothing if nobody does.
    pub(crate) fn release(&self) {
        self.apply(&MetadataCommand::ReleaseRangeLease {
            env: CommandEnvelope {
                request_id: Uuid::new_v4(),
                issued_at_ms: wall_ms(),
            },
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            expected_fencing_epoch: self.range().fencing_epoch,
        });
    }

    pub(crate) fn cut_off(&self, cut_off: bool) {
        self.cut_off.store(cut_off, Ordering::SeqCst);
    }

    fn reached(&self) -> TransportResult<()> {
        if self.cut_off.load(Ordering::SeqCst) {
            return Err(TransportError::Closed);
        }
        Ok(())
    }

    fn apply(&self, command: &MetadataCommand) -> (u64, MetadataResponse) {
        let mut applied = self.applied.lock().unwrap();
        applied.index += 1;
        let index = applied.index;
        (index, applied.state.apply(index, command))
    }

    pub(crate) fn read<T>(&self, read: impl FnOnce(&MetaStateMachine, u64) -> T) -> T {
        let applied = self.applied.lock().unwrap();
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
        self.reached()?;
        if self.records_nothing.load(Ordering::SeqCst)
            && matches!(command, MetadataCommand::ReportPromotionOutcome { .. })
        {
            return Err(TransportError::Closed);
        }
        if let MetadataCommand::AcquireRangeLease {
            holder_node_uuid, ..
        } = &command
        {
            let mut held_back = self.holds_back.subscribe();
            let arrives = |held_back: &Option<Uuid>| *held_back != Some(*holder_node_uuid);
            drop(held_back.wait_for(arrives).await);
        }
        let (index, response) = self.apply(&command);
        if let MetadataCommand::AcquireRangeLease { env, .. } = &command {
            let asked = (env.request_id, env.issued_at_ms);
            self.grants_asked.lock().unwrap().push(asked);
            if self.loses_a_grant.swap(false, Ordering::SeqCst) {
                // What waiting for the voter that hangs costs.
                tokio::time::sleep(Duration::from_millis(200)).await;
                return Err(TransportError::TooLate("make it again".to_owned()));
            }
        }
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
        self.reached()?;
        self.asked.lock().unwrap().leases += 1;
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
        self.asked.lock().unwrap().attestations += 1;
        let left = self.tells_attestations.load(Ordering::SeqCst);
        if left == 0 {
            return Err(TransportError::Closed);
        }
        self.tells_attestations.store(left - 1, Ordering::SeqCst);
        Ok(self.read(
            |state, read_at_applied_index| AdminReadPromotionAttestationResponse {
                range_found: true,
                attestation: state.promotion_attestation(topic_uuid, range_uuid).cloned(),
                read_at_applied_index,
            },
        ))
    }

    async fn read_range_replica_positions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<Option<RangeReplicaPositionsRecord>> {
        self.reached()?;
        Ok(self.read(|state, _| {
            state
                .range_replica_positions(topic_uuid, range_uuid)
                .cloned()
        }))
    }

    async fn read_range_transitions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        from_epoch: u64,
        limit: u16,
    ) -> TransportResult<AdminReadRangeTransitionsResponse> {
        {
            let mut asked = self.asked.lock().unwrap();
            asked.grants += 1;
            asked.grants_at_once = asked.grants_at_once.max(limit);
        }
        if self.tells_no_grants.load(Ordering::SeqCst) {
            return Err(TransportError::Closed);
        }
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

/// What a replica says when it is asked which epochs it knows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Says {
    #[default]
    Everything,
    /// Its history and no number, as a release before the number does.
    NoNumber,
    /// That it cannot tell, as a node between two roles does.
    CannotTell,
    /// Nothing in time, though it takes a fence.
    Nothing,
    /// Everything, but only to every second question of a node: to its first and
    /// third if `first`, or else to its second and fourth.
    EverySecondTime { first: bool },
}

/// The replica plane, by call: what `ReplicaPlaneProbe` asks over the wire,
/// judged as it judges it.
struct Plane {
    me: usize,
    /// The replica set this node is configured with.
    members: Vec<usize>,
    replicas: Replicas,
    /// Whether the host of a replica that is down drops packets, so asking
    /// it takes all the time there is, instead of refusing the connection.
    hosts_drop: Arc<AtomicBool>,
    says: Arc<Mutex<[Says; 3]>>,
    /// Who cannot hear which epochs whom knows: the one that asks first.
    unheard: Arc<Mutex<Vec<(usize, usize)>>>,
    /// The replica whose answer comes when those that had enough no longer wait.
    slow: Arc<Mutex<Option<usize>>>,
    /// How often this node has asked which epochs are known.
    questions: AtomicU64,
    /// What happens once, after the next node has read the lease and before it is
    /// told any epoch.
    meanwhile: Meanwhile,
    /// What the last probe's fences brought back.
    histories: Mutex<Vec<FencedHistory>>,
}

type Meanwhile = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

impl Plane {
    fn peers(&self) -> impl Iterator<Item = usize> + '_ {
        let members = self.members.iter().copied();
        members.filter(move |node| *node != self.me)
    }

    fn asked<'a>(&'a self, only: Option<&'a [Uuid]>) -> impl Iterator<Item = usize> + 'a {
        let is_asked = move |node: &usize| only.is_none_or(|only| only.contains(&node_id(*node)));
        self.peers().filter(is_asked)
    }

    /// What asking a replica that is down costs.
    async fn wait_for_the_lost(&self, budget: Duration, only: Option<&[Uuid]>) {
        let lost = self
            .asked(only)
            .any(|node| up(&self.replicas, node).is_none());
        if lost && self.hosts_drop.load(Ordering::SeqCst) {
            tokio::time::sleep(budget).await;
        }
    }

    fn fence_all(
        &self,
        fencing_epoch: u64,
        may_cut: MayCut<'_>,
        only: Option<&[Uuid]>,
    ) -> Vec<ReplicaProbe> {
        let absent = |node: usize, holds: Option<u64>| ReplicaProbe {
            node_id: node_id(node),
            local_committed_offset: None,
            lineage: AnswerLineage::Unknown,
            holds,
        };
        let Some(own) = up(&self.replicas, self.me) else {
            return self
                .members
                .iter()
                .map(|node| absent(*node, None))
                .collect();
        };
        let stopped = own.fence_for_probe(fencing_epoch);
        let own_holds = stopped
            .as_ref()
            .err()
            .and_then(|refusal| held_epoch_in(refusal));
        let vote = stopped.ok();
        let history = own.epoch_starts();
        let tail = match vote {
            Some(committed) => own.next_offset().max(committed),
            None => u64::MAX,
        };
        let brought = |node: usize, epoch_starts: &[EpochStart], next_offset: u64| FencedHistory {
            node_id: node_id(node),
            fencing_epoch,
            epoch_starts: epoch_starts.to_vec(),
            next_offset,
        };
        let mut histories = Vec::new();
        if vote.is_some() {
            histories.push(brought(self.me, &history, own.next_offset()));
        }
        let mut answers = vec![ReplicaProbe {
            node_id: node_id(self.me),
            local_committed_offset: vote,
            lineage: if history.is_empty() && vote != Some(0) {
                AnswerLineage::Unknown
            } else {
                AnswerLineage::Agreed
            },
            holds: own_holds,
        }];
        let may_cut = vote.is_some_and(|log_end| may_cut(log_end, &history));
        let sent: &[EpochStart] = if may_cut { &history } else { &[] };
        for node in self.asked(only) {
            let fenced = up(&self.replicas, node)
                .map(|replica| replica.fence_sent_by(Some(node_id(self.me)), fencing_epoch, sent));
            if let Some(Ok(outcome)) = &fenced {
                histories.push(brought(node, &outcome.epoch_starts, outcome.next_offset));
            }
            answers.push(match fenced {
                Some(Ok(outcome)) => ReplicaProbe {
                    node_id: node_id(node),
                    local_committed_offset: Some(outcome.local_committed_offset),
                    lineage: fenced_lineage(
                        &history,
                        &outcome.epoch_starts,
                        outcome.next_offset,
                        outcome.truncated_records,
                        tail,
                    ),
                    holds: None,
                },
                Some(Err((_, refusal))) => absent(node, held_epoch_in(&refusal)),
                None => absent(node, None),
            });
        }
        *self.histories.lock().unwrap() = histories;
        answers
    }
}

#[async_trait::async_trait]
impl QuorumProbe for Plane {
    async fn probe(&self, fencing_epoch: u64) -> Vec<ReplicaProbe> {
        self.fence_all(fencing_epoch, &|_, _| true, None)
    }

    fn histories(&self, _fencing_epoch: u64) -> Vec<FencedHistory> {
        self.histories.lock().unwrap().clone()
    }

    async fn probe_within(
        &self,
        fencing_epoch: u64,
        budget: Option<Duration>,
        may_cut: MayCut<'_>,
        only: Option<&[Uuid]>,
    ) -> Vec<ReplicaProbe> {
        let answers = self.fence_all(fencing_epoch, may_cut, only);
        if let Some(budget) = budget {
            self.wait_for_the_lost(budget, only).await;
        }
        answers
    }

    fn replication_factor(&self) -> usize {
        self.members.len()
    }

    fn members(&self) -> Option<Vec<Uuid>> {
        Some(self.members.iter().copied().map(node_id).collect())
    }

    fn candidate_history_is_provable(&self) -> bool {
        up(&self.replicas, self.me)
            .is_some_and(|own| !own.epoch_starts().is_empty() || own.local_committed_offset() == 0)
    }

    fn adopt_attested_history(&self, fencing_epoch: u64) -> Result<bool, String> {
        let own = up(&self.replicas, self.me).ok_or("the replica is down")?;
        own.adopt_attested_history(fencing_epoch)
            .map_err(|error| error.to_string())
    }

    fn candidate_mark(&self) -> Option<u64> {
        up(&self.replicas, self.me).and_then(|own| own.seen_mark())
    }

    fn waits_for_missing_records(&self) -> Option<(MissingRecords, Duration)> {
        up(&self.replicas, self.me).and_then(|own| own.waits_for_missing_records())
    }

    async fn known_epochs(&self, budget: Option<Duration>, enough: Enough<'_>) -> Vec<EpochAnswer> {
        let meanwhile = self.meanwhile.lock().unwrap().take();
        if let Some(happens) = meanwhile {
            happens();
        }
        let says = *self.says.lock().unwrap();
        let is_first_of_two = self.questions.fetch_add(1, Ordering::SeqCst) % 2 == 0;
        let mut answers = Vec::new();
        let mut is_enough = false;
        let slow = *self.slow.lock().unwrap();
        let unheard = self.unheard.lock().unwrap().clone();
        let mut asked: Vec<usize> = std::iter::once(self.me).chain(self.peers()).collect();
        asked.sort_by_key(|node| slow == Some(*node));
        for node in asked {
            if unheard.contains(&(self.me, node)) || (is_enough && slow == Some(node)) {
                continue;
            }
            let Some(replica) = up(&self.replicas, node) else {
                continue;
            };
            let known = replica.known_epochs();
            let highest = known.highest_epoch;
            let highest = match says[node] {
                Says::EverySecondTime { first } if first != is_first_of_two => continue,
                Says::Everything | Says::EverySecondTime { .. } => {
                    highest.map_or(HighestEpoch::Unknown, HighestEpoch::AtLeast)
                }
                Says::NoNumber => HighestEpoch::NotTold,
                Says::CannotTell => HighestEpoch::Unknown,
                Says::Nothing => continue,
            };
            answers.push(EpochAnswer {
                node_uuid: node_id(node),
                next_offset: Some(replica.next_offset()),
                last_epoch: known.epoch_starts.last().map(|last| last.epoch),
                highest,
            });
            is_enough = is_enough || enough(&answers);
        }
        // Those that are up are heard all the same. As in the real probe.
        if !is_enough {
            self.wait_for_the_lost(budget.unwrap_or_default(), None)
                .await;
        }
        answers
    }

    fn drop_refused_lineage(&self, fencing_epoch: u64) -> Result<bool, String> {
        let own = up(&self.replicas, self.me).ok_or("the replica is down")?;
        own.drop_refused_lineage(fencing_epoch)
            .map_err(|error| error.to_string())
    }

    async fn peek(
        &self,
        budget: Option<Duration>,
        known: Option<&KnownReplicas>,
    ) -> Vec<ReplicaPeek> {
        let Some(own) = up(&self.replicas, self.me) else {
            return Vec::new();
        };
        let history = own.epoch_starts();
        let mut peeked = vec![ReplicaPeek {
            node_uuid: node_id(self.me),
            answer: Some(PeekedReplica {
                provable: self.candidate_history_is_provable(),
                next_offset: Some(own.next_offset()),
            }),
            epoch_starts: history.clone(),
        }];
        for node in self.peers() {
            let answered = up(&self.replicas, node).map(|replica| {
                // It leaves disputed records out of its status, as the real one does.
                let (_, says) = replica.replication_status();
                let theirs = replica.epoch_starts();
                let next_offset = end_on_disk(says, theirs.last().map(|last| last.start_offset));
                let lineage = fenced_lineage(&history, &theirs, next_offset, 0, own.next_offset());
                let answer = PeekedReplica {
                    provable: lineage.is_provable(),
                    next_offset: Some(next_offset),
                };
                (answer, theirs)
            });
            let (answer, epoch_starts) = answered.unzip();
            peeked.push(ReplicaPeek {
                node_uuid: node_id(node),
                answer,
                epoch_starts: epoch_starts.unwrap_or_default(),
            });
        }
        let known = known.map(|known| known.past_longer_answers(Some(own.next_offset())));
        // The first answer that is news ends the look, this node's own first,
        // and what comes after it is not seen: as in the real probe.
        let news = known.and_then(|known| peeked.iter().position(|peek| known.is_news(peek)));
        match news {
            Some(news) => peeked.truncate(news + 1),
            None => {
                self.wait_for_the_lost(budget.unwrap_or_default(), None)
                    .await
            }
        }
        peeked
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
    fn promote(&self, fencing_epoch: u64, committed_offset: Option<u64>, _: &[Rival]) {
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

    /// So every write in these clusters is judged by who sent it (R8).
    fn observe_holder(&self, fencing_epoch: u64, holder: Uuid) {
        self.replica
            .meta_fencing_epoch()
            .observe_holder(fencing_epoch, holder);
    }

    fn suspend(&self, fencing_epoch: u64) {
        self.replica.meta_fencing_epoch().suspend(fencing_epoch);
    }

    /// None of these leads with a broker.
    fn observe_term(&self, _: u64, _: LeaseTerm) {}
}

struct Cluster {
    config: LeaseAgentConfig,
    /// The replica set a node is configured with when it starts.
    members: Vec<usize>,
    /// The `fencing_epoch` a node is configured with when it starts.
    configured_epoch: u64,
    /// Where a node that starts writes down which grant it leads under. `None` if it
    /// cannot lock its data directory.
    led_grant_in: Option<&'static str>,
    /// The boot id of the machine that a node starts on.
    boot: Option<Uuid>,
    metadata: Arc<Metadata>,
    disks: [SimStorage; 3],
    replicas: Replicas,
    agents: [Option<tokio::task::JoinHandle<()>>; 3],
    /// Keeps the agents' release channels open.
    releases: Vec<tokio::sync::watch::Sender<bool>>,
    /// See [`Plane::hosts_drop`].
    hosts_drop: Arc<AtomicBool>,
    /// What each replica says when it is asked which epochs it knows.
    says: Arc<Mutex<[Says; 3]>>,
    /// See [`Plane::unheard`] and [`Plane::slow`].
    unheard: Arc<Mutex<Vec<(usize, usize)>>>,
    slow: Arc<Mutex<Option<usize>>>,
    /// See [`Plane::meanwhile`].
    meanwhile: Meanwhile,
    refusals: [Arc<PromotionRefusals>; 3],
    /// Whether each node says that metadata is behind.
    behind: [Arc<MetadataBehind>; 3],
    led: Arc<Mutex<Vec<Led>>>,
}

/// `node`'s replica on what the disk of `env` holds.
fn replica_on(env: &Env, node: usize, configured_epoch: u64) -> Arc<InProcessFollower> {
    let path = |file: &str| format!("{DATA_DIR}/{file}");
    let set = match SegmentSet::open_in(env, DATA_DIR).expect("the log opens") {
        Some(set) => set,
        None => SegmentSet::create_in(
            env,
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
        ProducerEpochJournal::open_in(env, path("epochs")).expect("the producer epochs open"),
        range(),
        configured_epoch,
        MetaFencingEpoch::new_inactive(configured_epoch),
        ClusterCommittedOffset::new(0),
    )
    .expect("the replica opens");
    replica.set_fencing_epoch_journal(
        FencingEpochJournal::open_in(env, path("fencing-epochs")).expect("the epoch history opens"),
    );
    Arc::new(replica)
}

impl Cluster {
    fn new() -> Self {
        Self::paced(CONFIG)
    }

    fn paced(config: LeaseAgentConfig) -> Self {
        let disks = std::array::from_fn(|_| {
            let disk = SimStorage::new();
            disk.create_dir_all(std::path::Path::new(DATA_DIR));
            disk
        });
        Self {
            config,
            members: (0..3).collect(),
            configured_epoch: 0,
            led_grant_in: Some(DATA_DIR),
            boot: Some(BOOT),
            metadata: Metadata::with_the_range(),
            disks,
            replicas: Arc::default(),
            agents: [None, None, None],
            releases: Vec::new(),
            hosts_drop: Arc::default(),
            says: Arc::default(),
            unheard: Arc::default(),
            slow: Arc::default(),
            meanwhile: Arc::default(),
            refusals: Default::default(),
            behind: Default::default(),
            led: Arc::default(),
        }
    }

    /// Open `node`'s replica on what its disk holds.
    fn open_replica(&mut self, node: usize) -> Arc<InProcessFollower> {
        let env = self.disks[node].env(SEED);
        let replica = replica_on(&env, node, self.configured_epoch);
        self.replicas.lock().unwrap()[node] = Some(Arc::clone(&replica));
        replica
    }

    /// Start `node` as a candidate.
    fn start(&mut self, node: usize) {
        let probe = Plane {
            me: node,
            members: self.members.clone(),
            replicas: Arc::clone(&self.replicas),
            hosts_drop: Arc::clone(&self.hosts_drop),
            says: Arc::clone(&self.says),
            unheard: Arc::clone(&self.unheard),
            slow: Arc::clone(&self.slow),
            questions: AtomicU64::default(),
            meanwhile: Arc::clone(&self.meanwhile),
            histories: Mutex::default(),
        };
        self.start_agent(node, Some(Arc::new(probe)));
    }

    fn start_agent(&mut self, node: usize, probe: Option<Arc<dyn QuorumProbe>>) {
        let replica = self.open_replica(node);
        let own_epochs = self.own_epochs(node, &replica);
        // As `data_node` has it.
        let view = replica.meta_fencing_epoch().clone();
        view.another_node_can_lead();
        let stand_down = Arc::new(StandDownSignal::new());
        // Ends with the agent, as its owner.
        let mut beside_it = tokio::task::JoinSet::new();
        beside_it.spawn(Arc::clone(&stand_down).raise_when_it_gives_way(view.clone()));
        let agent = LeaseAgent::over(
            Arc::clone(&self.metadata) as Arc<dyn LeaseMetadata>,
            self.config,
            node_id(node),
            TOPIC,
            RANGE,
            Arc::new(Publisher {
                node,
                replica,
                led: Arc::clone(&self.led),
            }),
            probe,
        )
        .expect("a valid lease configuration")
        .with_lease_view(view)
        .with_stand_down(stand_down)
        .with_refusal_counters(Arc::clone(&self.refusals[node]))
        .with_own_epochs(own_epochs)
        .with_led_grant(self.led_grant_in.map(|dir| {
            let env = self.disks[node].env(SEED);
            LedGrant::in_locked(&env, std::path::Path::new(dir), self.boot)
        }));
        let (release, released) = tokio::sync::watch::channel(false);
        self.releases.push(release);
        self.agents[node] = Some(tokio::spawn(async move {
            let _beside_it = beside_it;
            agent.run(released).await
        }));
    }

    /// What `node` holds metadata against, over its `replica`.
    fn own_epochs(&self, node: usize, replica: &Arc<InProcessFollower>) -> OwnEpochs {
        // As a process that starts.
        self.behind[node].set(false);
        OwnEpochs::new(
            node_id(node),
            Arc::clone(replica) as Arc<dyn CandidateLocalView>,
            self.configured_epoch,
            Arc::clone(&self.behind[node]),
        )
    }

    /// Start `node` as a follower with the real watcher, which never campaigns.
    fn start_watcher(&mut self, node: usize) {
        let replica = self.open_replica(node);
        let own_epochs = self.own_epochs(node, &replica);
        let watcher = LeaseWatcher::over(
            Arc::clone(&self.metadata) as Arc<dyn LeaseMetadata>,
            TOPIC,
            RANGE,
            LeaseWatcherConfig {
                poll_interval: self.config.poll_interval,
                request_timeout: self.config.renew_interval,
            },
            Arc::new(FollowerLeasePublisher::new(replica)),
            None,
        )
        .expect("a valid watcher configuration")
        .with_own_epochs(own_epochs);
        let (release, released) = tokio::sync::watch::channel(false);
        self.releases.push(release);
        self.agents[node] = Some(tokio::spawn(watcher.run(released)));
    }

    /// Start `node` as a follower: it adopts every epoch metadata grants, as
    /// the lease watcher has it, and never campaigns. One that `holds` an
    /// epoch already keeps to it until metadata passes it.
    fn start_follower(&mut self, node: usize, holds: u64) {
        let replica = self.open_replica(node);
        let metadata = Arc::clone(&self.metadata);
        self.agents[node] = Some(tokio::spawn(async move {
            loop {
                let range = metadata.range();
                let epoch = range.fencing_epoch.max(holds);
                if let Some(lease) = range.lease {
                    replica
                        .meta_fencing_epoch()
                        .observe_holder(lease.fencing_epoch, lease.holder_node_uuid);
                }
                if epoch > 0 {
                    replica.adopt_fencing_epoch(epoch);
                    replica.meta_fencing_epoch().set(epoch);
                }
                tokio::time::sleep(CONFIG.poll_interval).await;
            }
        }));
    }

    /// Have `first` lead the fresh range, and then run the others as candidates
    /// too. A head start alone would not do: a node that hears nobody does not
    /// campaign, so until `first` leads the others follow.
    async fn led_first_by(&mut self, first: usize) -> Led {
        let led = self.led_by(first, 0).await;
        assert_eq!((led.node, led.fencing_epoch), (first, 1), "precondition");
        led
    }

    /// The same for a range that was led at `epoch`, with every replica down.
    async fn led_by(&mut self, first: usize, epoch: u64) -> Led {
        let others = (0..3).filter(|node| *node != first);
        for node in others.clone() {
            self.start_follower(node, 0);
        }
        self.start(first);
        let led = self
            .leader_after(epoch, 2 * self.config.lease_duration)
            .await
            .expect("a range with every replica up has a leader");
        for node in others {
            self.kill(node).await;
            self.start(node);
        }
        // They read who leads, and take its records.
        tokio::time::sleep(2 * self.config.poll_interval).await;
        assert_eq!(led.node, first, "precondition");
        led
    }

    /// Start `node` as a follower that sees metadata as it is now and never
    /// again: it can be read, and refuses the fence at every later epoch. While
    /// an epoch is held it starts one behind, or its holder could be promoted.
    fn start_cut_off_follower(&mut self, node: usize) {
        let replica = self.open_replica(node);
        let range = self.metadata.range();
        let held = range
            .lease
            .is_some_and(|lease| lease.expires_at_ms.is_none_or(|at| at > wall_ms()));
        let epoch = range.fencing_epoch - u64::from(held);
        replica.adopt_fencing_epoch(epoch);
        replica.meta_fencing_epoch().set(epoch);
    }

    /// Start [`HEALTHY`] and have it refused `times`, each time after an epoch
    /// of the unreachable [`BROKEN`]'s, and name the last of those. A node that
    /// hears nobody does not campaign, so until then `BROKEN` can be read, and
    /// refuses every fence.
    async fn refuse_the_healthy_one(&mut self, times: usize) -> u64 {
        self.start_cut_off_follower(BROKEN);
        self.start(HEALTHY);
        let mut epoch = 0;
        for _ in 0..times {
            self.lapsed_above(epoch, HEALTHY).await;
            epoch = self.grant_to_the_unreachable(BROKEN);
        }
        self.kill(BROKEN).await;
        epoch
    }

    /// Start `node` as a follower that dies as soon as a candidate has campaigned
    /// on its answers, and name the epoch that cost.
    async fn crash_once_campaigned_on(&mut self, node: usize) -> u64 {
        let before = self.metadata.range().fencing_epoch;
        self.start_follower(node, 0);
        let until = Instant::now() + BLIND_CAMPAIGN_FIRST;
        while self.metadata.range().fencing_epoch == before {
            assert!(Instant::now() < until, "nobody campaigned on its answers");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        self.kill(node).await;
        self.metadata.range().fencing_epoch
    }

    /// Wait until `node` has let an epoch above `epoch` lapse, and name it.
    async fn lapsed_above(&self, epoch: u64, node: usize) -> u64 {
        let until = Instant::now() + 2 * BLIND_CAMPAIGN_FIRST;
        while Instant::now() < until {
            let lapsed = self.metadata.range().lease.filter(|lease| {
                lease.fencing_epoch > epoch
                    && lease.holder_node_uuid == node_id(node)
                    && lease.expires_at_ms.is_some_and(|at| at <= wall_ms())
            });
            if let Some(lease) = lapsed {
                return lease.fencing_epoch;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("node {node} took no epoch above {epoch} and let it lapse");
    }

    /// Grant the free lease to `node`, which is not there to serve it: a
    /// candidate that cannot be reached, as another sees it.
    fn grant_to_the_unreachable(&self, node: usize) -> u64 {
        self.metadata.grant(node_id(node))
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

    /// [`Self::kill`], and its disk is lost with it.
    async fn kill_and_replace_the_disk(&mut self, node: usize) {
        self.kill(node).await;
        self.disks[node] = SimStorage::new();
        self.disks[node].create_dir_all(std::path::Path::new(DATA_DIR));
    }

    /// `leader`'s records at `offsets`, sent to `node`.
    fn send(&self, leader: Led, node: usize, offsets: std::ops::Range<u64>) {
        for offset in offsets {
            self.replica(node)
                .apply_append(&append(leader.fencing_epoch, leader.node, offset))
                .unwrap_or_else(|refusal| panic!("record {offset} at {node}: {refusal:?}"));
        }
    }

    /// Record `members` as the range's replica set and configure every node
    /// that starts from now on with it.
    fn record_set(&mut self, members: std::ops::Range<usize>, expected_generation: u64) {
        self.members = members.collect();
        let (_, answer) = self.metadata.apply(&MetadataCommand::SetRangeReplicaSet {
            env: CommandEnvelope {
                request_id: Uuid::new_v4(),
                issued_at_ms: wall_ms(),
            },
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            members: self.members.iter().copied().map(node_id).collect(),
            expected_generation,
        });
        assert!(
            !matches!(answer, MetadataResponse::Rejected(_)),
            "{answer:?}"
        );
    }

    /// Stop the leader until its lease has lapsed, start it again, and wait for
    /// a leader.
    async fn restart_the_leader(&mut self, led: Led) -> Led {
        self.kill(led.node).await;
        tokio::time::sleep(2 * self.config.lease_duration).await;
        self.start(led.node);
        self.leader_after(led.fencing_epoch, 4 * self.config.lease_duration)
            .await
            .expect("a leader soon after the last one is back")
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
            .iter()
            .flat_map(|node| node.snapshot())
            .map(|(_, count)| count)
            .sum()
    }

    /// Whether `node` says, within its longest hold of an epoch it cannot
    /// serve, that it is sitting a free lease out.
    async fn says_it_waits(&self, node: usize) -> bool {
        let until = Instant::now() + 4 * CONFIG.lease_duration;
        while Instant::now() < until {
            if self.refusals[node].campaign_withheld() {
                return true;
            }
            tokio::time::sleep(CONFIG.poll_interval).await;
        }
        false
    }
}

/// The wall clock the agents read.
fn wall_ms() -> i64 {
    virtual_clock::now_ms().expect("the test follows the virtual clock")
}

/// `offset`'s record, as the leader at `epoch` sends it.
pub(crate) fn append(epoch: u64, leader: usize, offset: u64) -> ReplicaAppendRequest {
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

/// Leave the mark of a broken epoch history on a replica's disk, durably, as
/// scenario 35 does: it is in force from the next time the replica opens, and
/// only a repair takes it away.
pub(crate) fn break_the_epoch_history(env: &Env) {
    let mark = format!("{DATA_DIR}/fencing-epochs.broken");
    let mut file = env
        .storage
        .open(std::path::Path::new(&mark), OpenMode::CreateNew)
        .expect("the mark is new");
    file.write_all(b"planted by a test")
        .and_then(|()| file.sync_data())
        .and_then(|()| env.storage.sync_dir(std::path::Path::new(DATA_DIR)))
        .expect("the mark is durable");
}

/// The soak's wedge: a cluster whose leader is lost after one follower lost
/// its epoch history, and the promotion that was the leader's last.
async fn wedged(config: LeaseAgentConfig) -> (Cluster, Led) {
    let mut cluster = Cluster::paced(config);
    let first = cluster.led_first_by(LOST).await;
    for offset in 0..RECORDS {
        for node in [LOST, HEALTHY, BROKEN] {
            cluster
                .replica(node)
                .apply_append(&append(first.fencing_epoch, LOST, offset))
                .unwrap_or_else(|refusal| panic!("record {offset} at {node}: {refusal:?}"));
        }
    }

    // One follower loses its history, then the leader is lost.
    cluster.kill(BROKEN).await;
    break_the_epoch_history(&cluster.disks[BROKEN].env(SEED));
    cluster.start(BROKEN);
    cluster.kill(LOST).await;
    tokio::time::sleep(4 * config.lease_duration).await;
    let broken = cluster.replica(BROKEN);
    assert!(
        broken.epoch_history_broken() && broken.epoch_starts().is_empty(),
        "precondition: a history that cannot be compared"
    );
    assert_eq!(broken.next_offset(), RECORDS, "precondition: with records");
    (cluster, first)
}

/// Acceptance for #727's wedge. 300 lease lifetimes with nobody able to lead
/// cost the cluster nothing it cannot get back: a few epochs, and then one per
/// candidate after 5 minutes and one after 10 more, where the loop took one for
/// every two lease lifetimes. Metadata's transition records and the healthy
/// replica's epoch history keep to that, and an alert on refused promotions
/// keeps firing. And the wedge ends when its cause does: the lost replica
/// returns, and the range has a leader, with every record, within three lease
/// lifetimes (two, unless a candidate holds an epoch it is about to give up).
#[tokio::test(start_paused = true)]
async fn a_wedged_range_costs_little_and_recovers_when_the_lost_replica_returns() {
    let _clock = virtual_clock::follow();
    let (mut cluster, first) = wedged(CONFIG).await;

    tokio::time::sleep(150 * CONFIG.lease_duration).await;
    let refused_by_half = cluster.refused();
    tokio::time::sleep(150 * CONFIG.lease_duration).await;

    let epoch = cluster.metadata.range().fencing_epoch;
    println!("the wedge took the range to epoch {epoch}");
    assert!(
        epoch <= 4 + 2 * 2,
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
    for node in [HEALTHY, BROKEN] {
        assert!(cluster.says_it_waits(node).await, "node {node}");
    }

    cluster.start(LOST);
    let led = cluster
        .leader_after(epoch, 3 * CONFIG.lease_duration)
        .await
        .expect("a leader within three lease lifetimes of the lost replica's return");
    assert_ne!(led.node, BROKEN);
    assert_eq!(led.committed_offset, Some(RECORDS), "{led:?}");
    assert_eq!(cluster.replica(led.node).next_offset(), RECORDS);
    let lease = cluster.metadata.range().lease.expect("the leader's lease");
    assert_eq!(
        (lease.holder_node_uuid, lease.fencing_epoch),
        (node_id(led.node), led.fencing_epoch)
    );
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    assert!(!cluster.refusals[HEALTHY].campaign_withheld());
}

/// #727: a week of the wedge, with the agents' own loop. The epochs come to one
/// an hour for each node that campaigns, after the few it takes their waits to
/// reach that, so the healthy replica's history has room for months of it. The
/// broken one campaigns, since it can prove no answer and so asks nobody. The
/// healthy one campaigns only when it hears another replica that could vote for
/// it: here a third that comes and goes, and never lets anyone promote. That
/// adds the few epochs it takes to stop believing it.
#[tokio::test(start_paused = true)]
async fn a_week_of_the_wedge_takes_an_epoch_an_hour_for_each_node_that_campaigns() {
    let _clock = virtual_clock::follow();
    const HOURS: u64 = 7 * 24;
    for (waiting, flaps) in [(1, false), (2, false), (1, true), (2, true)] {
        let (mut cluster, _) = wedged(WEEKLONG).await;
        if waiting == 1 {
            cluster.kill(BROKEN).await;
        }
        let before = cluster.metadata.range().fencing_epoch;
        let until = Instant::now() + Duration::from_secs(HOURS * 3_600);
        while flaps && Instant::now() < until {
            // Up for longer than a lease lifetime, and gone again.
            cluster.start_cut_off_follower(LOST);
            tokio::time::sleep(4 * WEEKLONG.lease_duration).await;
            cluster.kill(LOST).await;
            tokio::time::sleep(WEEKLONG.lease_duration).await;
        }
        tokio::time::sleep_until(until).await;
        let epochs = cluster.metadata.range().fencing_epoch - before;
        let entries = cluster.replica(HEALTHY).epoch_starts().len();
        println!(
            "{waiting} waiting, flapping {flaps}: {epochs} epochs in a week, {entries} in the \
             history"
        );
        // Below an hour each: 1, 2, 4, 5, 10, 20 and 40 minutes, and none.
        // One more such climb if the third flaps.
        let campaigning = u64::from(waiting == 2) + u64::from(flaps);
        let most = campaigning * (HOURS + if flaps { 16 } else { 8 });
        assert!(
            (most * 8 / 10..=most).contains(&epochs),
            "{waiting} waiting, flapping {flaps}: {epochs} epochs in a week, where {most} is the most"
        );
        assert!(entries < MAX_REPLICA_EPOCH_STARTS / 10);
        assert!(!cluster.replica(HEALTHY).epoch_history_broken());
        for node in 0..3 {
            cluster.kill(node).await;
        }
    }
}

/// #727, the wait that had no end. Two followers hold epoch 7 from before the
/// range's metadata was made, so they refuse every fence below it, and another
/// leader may have used it. They say so before the candidate campaigns, so it
/// takes the epochs up to theirs at once and leads at the next, as fast as in a
/// range where nobody holds an epoch.
#[tokio::test(start_paused = true)]
async fn followers_above_metadatas_epoch_do_not_keep_the_range_without_a_leader() {
    const THEIRS: u64 = 7;
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::new();
    cluster.start_follower(HEALTHY, THEIRS);
    cluster.start_follower(BROKEN, THEIRS);
    cluster.start(LOST);
    let started = Instant::now();
    let led = cluster
        .leader_after(0, 2 * CONFIG.lease_duration)
        .await
        .expect("the candidate gets above the followers' epoch");
    println!("led after {:?}", started.elapsed());
    assert_eq!((led.node, led.fencing_epoch), (LOST, THEIRS + 1));
    assert_eq!(cluster.refusals[LOST].unused_epochs(), THEIRS);
}

/// #727: followers a thousand epochs above metadata are not climbed to. That is
/// metadata that does not belong to these replicas, and climbing would spend a
/// quarter of their histories on it. The candidate knows it before it campaigns,
/// so it takes no epoch at all, and says what is wrong.
#[tokio::test(start_paused = true)]
async fn an_epoch_far_above_metadatas_is_not_climbed_to() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::new();
    cluster.start_follower(HEALTHY, 1_000);
    cluster.start_follower(BROKEN, 1_000);
    cluster.start(LOST);
    tokio::time::sleep(Duration::from_secs(2 * 3_600)).await;
    let epoch = cluster.metadata.range().fencing_epoch;
    println!("two hours took the range to epoch {epoch}");
    assert_eq!(epoch, 0, "after two hours");
    assert!(cluster.led.lock().unwrap().is_empty());
    assert!(cluster.refused() > 0, "an alert has something to fire on");
    assert!(cluster.says_it_waits(LOST).await);
}

/// #727: the wait of a candidate that cannot ask, because the lapsed epoch is
/// another node's, ends on the poll that finds a replica it can count, with
/// most of a minute still to go. The replica that returns is a follower, so
/// nobody but the waiting candidate can take the range.
#[tokio::test(start_paused = true)]
async fn a_waiting_candidate_takes_the_range_when_a_look_finds_a_replica_back() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::new();
    // Six times in a row: the first look, after two, finds BROKEN's answer to be
    // news, and the count starts again.
    let epoch = cluster.refuse_the_healthy_one(2 + 6).await;
    cluster.lapsed_above(epoch - 1, BROKEN).await;
    tokio::time::sleep(CONFIG.lease_duration).await;
    assert_eq!(cluster.metadata.range().fencing_epoch, epoch, "it waits");
    assert!(cluster.refusals[HEALTHY].campaign_withheld());

    cluster.start_follower(LOST, 0);
    let led = cluster
        .leader_after(epoch, Duration::from_secs(1))
        .await
        .expect("a leader within a second of the replica's return");
    assert_eq!((led.node, led.fencing_epoch), (HEALTHY, epoch + 1));
}

/// #727, the soak's own wedge: the replica that comes back is one the waiting
/// candidate knows from before, unchanged, after hours without a leader. The
/// candidate may only look, since another node's epoch lapsed last. It leads
/// once the answers have lasted a lease lifetime, not when its hour is over.
///
/// A third replica can be read during those hours and refuses every fence, so
/// that the candidate campaigns and its waits grow. It is down whenever the
/// candidate looks, so the one that comes back is the only one it knows.
#[tokio::test(start_paused = true)]
async fn a_replica_that_comes_back_as_it_was_is_not_ignored_until_the_wait_ends() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::new();
    let epoch = cluster.refuse_the_healthy_one(2).await;
    cluster.lapsed_above(epoch - 1, BROKEN).await;
    cluster.crash_once_campaigned_on(LOST).await;
    cluster.start_cut_off_follower(BROKEN);
    tokio::time::sleep(Duration::from_secs(3 * 3_600)).await;
    cluster.kill(BROKEN).await;
    let epoch = cluster.grant_to_the_unreachable(BROKEN);
    tokio::time::sleep(2 * CONFIG.lease_duration).await;
    assert_eq!(cluster.metadata.range().fencing_epoch, epoch, "it waits");

    let back = Instant::now();
    cluster.start_follower(LOST, 0);
    let led = cluster
        .leader_after(epoch, 2 * CONFIG.lease_duration)
        .await
        .expect("a leader within two lease lifetimes of the replica's return");
    println!("led {:?} after the known replica came back", back.elapsed());
    assert!(
        back.elapsed() >= CONFIG.lease_duration,
        "precondition: it still waited, and what it saw was no news"
    );
    assert_eq!((led.node, led.fencing_epoch), (HEALTHY, epoch + 1));
}

/// #727: a replica that crashed three times just as a candidate campaigned on
/// its answers, and then twice more within a second of starting. The short
/// crashes cost nothing. When it stays up, the range has a leader once its
/// answers have lasted four lease lifetimes, twice as long for each of the
/// three promises after the first.
#[tokio::test(start_paused = true)]
async fn a_replica_that_crashed_several_times_and_stays_up_gives_the_range_a_leader() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::new();
    // Alone it would not have campaigned at all.
    cluster.start_cut_off_follower(BROKEN);
    cluster.start(HEALTHY);
    let mut epoch = cluster.lapsed_above(0, HEALTHY).await;
    cluster.kill(BROKEN).await;
    for _ in 0..3 {
        epoch = cluster.crash_once_campaigned_on(LOST).await;
        // The candidate gives up the epoch it could not serve.
        cluster.lapsed_above(epoch - 1, HEALTHY).await;
        tokio::time::sleep(CONFIG.lease_duration).await;
    }
    for _ in 0..2 {
        cluster.start_follower(LOST, 0);
        tokio::time::sleep(Duration::from_secs(1)).await;
        cluster.kill(LOST).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert_eq!(cluster.metadata.range().fencing_epoch, epoch);
    assert!(cluster.led.lock().unwrap().is_empty(), "precondition");

    let back = Instant::now();
    cluster.start_follower(LOST, 0);
    let led = cluster
        .leader_after(epoch, 5 * CONFIG.lease_duration)
        .await
        .expect("a leader within five lease lifetimes");
    println!(
        "led {:?} after the replica stopped crashing",
        back.elapsed()
    );
    assert_eq!((led.node, led.fencing_epoch), (HEALTHY, epoch + 1));
}

/// #727: metadata grants the lease and then does not record the promotion, for
/// an hour. The first campaigns are not held back, since the replicas are fine;
/// after them the waits grow to five minutes. They stop there because nothing
/// ends them early, so the range has a leader that soon after the fault.
#[tokio::test(start_paused = true)]
async fn promotions_that_metadata_does_not_record_do_not_mint_epochs_without_end() {
    let _clock = virtual_clock::follow();
    let hour = Duration::from_secs(3_600);
    let mut cluster = Cluster::new();
    cluster
        .metadata
        .records_nothing
        .store(true, Ordering::SeqCst);
    cluster.start_follower(LOST, 0);
    cluster.start(HEALTHY);
    tokio::time::sleep(hour).await;
    let epoch = cluster.metadata.range().fencing_epoch;
    println!("an hour of unrecorded promotions took the range to epoch {epoch}");
    // Three at once, then after 3, 6, 12 seconds and so on to 192, and then
    // every five minutes.
    assert!((16..=24).contains(&epoch), "epoch {epoch} after an hour");
    assert!(cluster.led.lock().unwrap().is_empty());
    assert!(cluster.says_it_waits(HEALTHY).await);

    cluster
        .metadata
        .records_nothing
        .store(false, Ordering::SeqCst);
    let healed = Instant::now();
    let led = cluster
        .leader_after(0, BLIND_CAMPAIGN_FIRST + CONFIG.lease_duration)
        .await
        .expect("a leader within the longest wait, once promotions are recorded");
    println!("led {:?} after the fault", healed.elapsed());
    assert_eq!(led.node, HEALTHY);
}

/// #727: metadata applied a grant after the node had given up on that copy of
/// the request and made another. The other copy is refused, so the node learns
/// from its next read that it holds the range, and must then do all that its
/// own answered grant asks of it: fence the replicas at that epoch, have the
/// promotion recorded with the quorum that proved it, and lead.
#[tokio::test(start_paused = true)]
async fn a_node_whose_first_request_won_after_all_is_promoted_at_that_epoch() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::new();
    cluster.metadata.loses_a_grant.store(true, Ordering::SeqCst);
    cluster.start_follower(LOST, 0);
    cluster.start_follower(BROKEN, 0);
    cluster.start(HEALTHY);
    let led = cluster
        .leader_after(0, CONFIG.renew_interval)
        .await
        .expect("the holder leads within a round");
    assert_eq!((led.node, led.fencing_epoch), (HEALTHY, 1));

    let asked = cluster.metadata.grants_asked.lock().unwrap().clone();
    let [(first, first_ms), (second, second_ms)] = asked[..] else {
        panic!("one request, made again once: {asked:?}");
    };
    assert_ne!(first, second, "a new request has an id of its own");
    assert!(second_ms >= first_ms + 200, "and its own time: {asked:?}");

    let recorded = cluster
        .metadata
        .read(|state, _| state.range_transitions(TOPIC, RANGE, 0, 16));
    let [transition] = &recorded[..] else {
        panic!("one epoch was minted: {recorded:?}");
    };
    match &transition.outcome {
        TransitionOutcome::Reported {
            outcome:
                PromotionOutcome::Established {
                    votes, required, ..
                },
            ..
        } => assert!(votes >= required && *required == 2, "{transition:?}"),
        other => panic!("the promotion is on record: {other:?}"),
    }
    // It leads: the replicas take its records at that epoch.
    for node in [LOST, HEALTHY, BROKEN] {
        cluster.send(led, node, 0..RECORDS);
    }
    // And it goes on holding the range as any leader does.
    tokio::time::sleep(4 * CONFIG.lease_duration).await;
    let range = cluster.metadata.range();
    assert_eq!(range.fencing_epoch, 1);
    assert!(range
        .lease
        .is_some_and(|lease| lease.expires_at_ms.is_some_and(|at| at > wall_ms())));
    assert_eq!(cluster.led.lock().unwrap().len(), 1, "promoted once");
}

/// How long after the leader's lease lapsed the other candidate took it, the
/// leader's host having stopped answering altogether.
async fn takeover_from_a_silent_host(refused_before: bool) -> Duration {
    let mut cluster = Cluster::new();
    let half_a_poll = CONFIG.poll_interval / 2;
    if refused_before {
        // It can be read and refuses every fence. Alone the other would not
        // campaign.
        cluster.start_cut_off_follower(BROKEN);
        cluster.start(HEALTHY);
        // Long enough that its next campaign is 15 minutes away.
        tokio::time::sleep(Duration::from_secs(20 * 60) + half_a_poll).await;
        assert!(cluster.metadata.range().fencing_epoch >= 3, "precondition");
        cluster.kill(BROKEN).await;
    }
    cluster.start(LOST);
    cluster.start_follower(BROKEN, 0);
    if !refused_before {
        tokio::time::sleep(half_a_poll).await;
        cluster.start(HEALTHY);
    }
    let first = cluster
        .leader_after(0, 4 * CONFIG.lease_duration)
        .await
        .expect("three replicas are up");
    assert_eq!(first.node, LOST, "precondition");
    // A replica without records may have lost some, so a candidate that hears
    // one gives the others half a round to answer.
    for node in 0..3 {
        cluster.send(first, node, 0..RECORDS);
    }
    tokio::time::sleep(5 * CONFIG.lease_duration).await;

    cluster.hosts_drop.store(true, Ordering::SeqCst);
    cluster.kill(LOST).await;
    let lapses_at = cluster
        .metadata
        .range()
        .lease
        .and_then(|lease| lease.expires_at_ms)
        .expect("the leader's lease has a deadline");
    while cluster.metadata.range().fencing_epoch == first.fencing_epoch {
        assert!(wall_ms() < lapses_at + 60_000, "nobody took the range");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let taken = Duration::from_millis((wall_ms() - lapses_at) as u64);
    let led = cluster
        .leader_after(first.fencing_epoch, 2 * CONFIG.lease_duration)
        .await
        .expect("the candidate and the follower are a majority");
    assert_eq!(led.node, HEALTHY);
    taken
}

/// #727: a candidate that was refused for 20 minutes before the range had its
/// leader takes it over as fast as one that never was. The leader's host drops
/// packets, so asking it anything before the campaign would take half a round.
#[tokio::test(start_paused = true)]
async fn an_old_refusal_does_not_slow_the_takeover_from_a_silent_host() {
    let _clock = virtual_clock::follow();
    let never_refused = takeover_from_a_silent_host(false).await;
    let refused_before = takeover_from_a_silent_host(true).await;
    println!(
        "taken {never_refused:?} after the lapse, and {refused_before:?} with old refusals; half \
         a round is {:?}",
        CONFIG.renew_interval / 2
    );
    // The next poll after the lapse, and a little for this test's own.
    let next_poll = CONFIG.poll_interval + Duration::from_millis(10);
    assert!(never_refused <= next_poll && refused_before <= next_poll);
}

/// #727: a standalone node on a range whose recorded set is not itself alone
/// is refused for that alone, asks nobody, and took an epoch every three lease
/// lifetimes for as long as the range was free. It waits like any other.
#[tokio::test(start_paused = true)]
async fn a_standalone_node_off_the_recorded_set_waits_between_campaigns() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::new();
    let (_, answer) = cluster
        .metadata
        .apply(&MetadataCommand::SetRangeReplicaSet {
            env: CommandEnvelope {
                request_id: Uuid::from_u128(6),
                issued_at_ms: 0,
            },
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            members: (0..3).map(node_id).collect(),
            expected_generation: 0,
        });
    assert!(
        !matches!(answer, MetadataResponse::Rejected(_)),
        "{answer:?}"
    );
    cluster.start_agent(LOST, None);
    tokio::time::sleep(Duration::from_secs(3_600)).await;
    let epoch = cluster.metadata.range().fencing_epoch;
    println!("an hour took the range to epoch {epoch}");
    // Nine while the wait doubles from nothing to 192 s, then after 5, 10 and
    // 20 minutes.
    assert!((2..=9 + 3).contains(&epoch), "epoch {epoch} after an hour");
    assert!(cluster.led.lock().unwrap().is_empty());
    assert_eq!(cluster.refused(), 0, "a mismatch has no reason to count");
    assert!(cluster.says_it_waits(LOST).await, "the gauge shows it");
}

/// #727: A leads, and A and B acknowledged every record while C is behind. B's
/// disk is replaced, and A goes down. B says it holds nothing, which agrees with
/// any candidate, so C and B were a majority and C led without the records it
/// lacks. Now nobody leads: the refusals go on being counted, C says it waits,
/// and the epochs do not run away. When A returns it leads with every record.
/// Once it has filled B again, B counts: A can go down and a replica with every
/// record leads.
#[tokio::test(start_paused = true)]
async fn a_replaced_disk_does_not_elect_a_replica_that_is_behind() {
    const A: usize = LOST;
    const B: usize = BROKEN;
    const C: usize = HEALTHY;
    const HAS: u64 = 3;
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    let first = cluster.led_first_by(A).await;
    cluster.send(first, A, 0..RECORDS);
    cluster.send(first, B, 0..RECORDS);
    cluster.send(first, C, 0..HAS);
    cluster.replica(C).cluster_committed().advance_to(HAS);

    cluster.kill_and_replace_the_disk(B).await;
    cluster.start(B);
    cluster.kill(A).await;
    tokio::time::sleep(150 * lease).await;
    let refused_by_half = cluster.refused();
    tokio::time::sleep(150 * lease).await;
    let epoch = cluster.metadata.range().fencing_epoch;
    println!("300 lease lifetimes took the range to epoch {epoch}");
    assert_eq!(cluster.led.lock().unwrap().last(), Some(&first));
    assert!(cluster.refused() > refused_by_half);
    assert!(cluster.says_it_waits(C).await);
    assert!(epoch <= 24, "epoch {epoch} with nobody able to lead");

    // All three poll at the same millisecond, and A started last. The two that
    // cannot lead would each take the lease before it, several times.
    cluster.start(A);
    let back = cluster
        .leader_after(epoch, 4 * lease)
        .await
        .expect("a leader soon after a replica with every record is back");
    assert_eq!(back.node, A);
    assert_eq!(back.fencing_epoch, epoch + 1, "nobody else took a turn");
    assert_eq!(cluster.replica(A).next_offset(), RECORDS);

    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    cluster.send(back, B, 0..RECORDS);
    cluster.send(back, C, HAS..RECORDS);
    cluster.kill(A).await;
    let next = cluster
        .leader_after(back.fencing_epoch, 4 * lease)
        .await
        .expect("B holds records again, so it and C are a majority");
    assert_eq!(cluster.replica(next.node).next_offset(), RECORDS);
    assert_eq!(next.committed_offset, Some(RECORDS));
}

/// #727: C holds every acknowledged record and nobody takes its fence, so it is
/// refused, and after a while it campaigns only every quarter of an hour. The last epoch was
/// another node's, so meanwhile it may only look at the replicas. A follower
/// that comes back is what it waits for: C leads soon after. What C itself holds
/// must not pass for news, or it would look no further than itself.
#[tokio::test(start_paused = true)]
async fn a_waiting_candidate_with_records_leads_soon_after_a_follower_is_back() {
    const A: usize = LOST;
    const B: usize = BROKEN;
    const C: usize = HEALTHY;
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    let first = cluster.led_first_by(A).await;
    for node in [A, B, C] {
        cluster.send(first, node, 0..RECORDS);
    }
    cluster.replica(C).cluster_committed().advance_to(RECORDS);
    cluster.kill(A).await;
    cluster.kill(B).await;
    tokio::time::sleep(2 * lease).await;
    // B can be read again, and refuses every fence. Alone C would not campaign.
    cluster.start_cut_off_follower(B);
    tokio::time::sleep(Duration::from_secs(20 * 60)).await;
    cluster.lapsed_above(first.fencing_epoch, C).await;
    cluster.kill(B).await;
    let epoch = cluster.grant_to_the_unreachable(A);
    tokio::time::sleep(2 * lease).await;
    assert_eq!(
        cluster.metadata.range().fencing_epoch,
        epoch,
        "precondition: C waits"
    );

    cluster.start_follower(B, 0);
    let led = cluster
        .leader_after(epoch, 4 * lease)
        .await
        .expect("C and B are a majority, and both hold every record");
    assert_eq!((led.node, led.committed_offset), (C, Some(RECORDS)));
}

/// #727: what the rule must not stop. In a recorded pair one replica's disk is
/// replaced and the other restarts: it holds every acknowledged record, and
/// leads again.
#[tokio::test(start_paused = true)]
async fn a_recorded_pair_outlives_a_replaced_disk() {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    cluster.record_set(0..2, 0);
    cluster.start(0);
    cluster.start(1);
    let first = cluster.leader_after(0, 2 * lease).await.expect("a leader");
    cluster.send(first, 0, 0..RECORDS);
    cluster.send(first, 1, 0..RECORDS);
    // Led once more, so that metadata knows of the records.
    let led = cluster.restart_the_leader(first).await;
    assert_eq!(led.committed_offset, Some(RECORDS), "precondition");

    let (kept, replaced) = (led.node, 1 - led.node);
    cluster.kill_and_replace_the_disk(replaced).await;
    cluster.start(replaced);
    let led = cluster.restart_the_leader(led).await;
    assert_eq!((led.node, led.committed_offset), (kept, Some(RECORDS)));
}

/// #727: a range grows from one replica to two and to three, step by step as
/// docs/PRODUCTION_HA.md has it: record the set it runs with, start the new
/// replica, restart the followers, record the new set, restart the old leader.
/// The new replica is empty each time. The range has a leader after each step
/// that lets it have one, and that leader has every record.
#[tokio::test(start_paused = true)]
async fn a_range_grows_from_one_replica_to_two_and_to_three_as_documented() {
    grow_to_three(false).await;
}

/// The same under load: when the third replica is added, the leader of the two
/// holds a record its follower has not received, so nobody acknowledged it. The
/// follower has one vote of the two it needs, the empty replica's does not
/// count, and the old leader is not configured with the new set. Restarting the
/// old leader with it, the step the documentation gives, ends that.
#[tokio::test(start_paused = true)]
async fn a_pair_that_grows_under_load_waits_for_its_old_leader_and_loses_nothing() {
    grow_to_three(true).await;
}

async fn grow_to_three(under_load: bool) {
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    // One replica, and no set recorded.
    cluster.start_agent(0, None);
    let alone = cluster.leader_after(0, lease).await.expect("it is alone");
    cluster.send(alone, 0, 0..RECORDS);

    // 1. The set it runs with.
    cluster.record_set(0..1, 0);
    let alone = cluster
        .leader_after(alone.fencing_epoch, lease)
        .await
        .expect("re-won under the record");

    // 2. One more, which cannot lead: it is empty, and says so.
    cluster.members = vec![0, 1];
    cluster.start(1);
    cluster.record_set(0..2, 1);
    let nobody = cluster.leader_after(alone.fencing_epoch, 3 * lease).await;
    assert_eq!(nobody, None, "the old leader is still configured alone");
    cluster.kill(0).await;
    cluster.start(0);
    // It has seen that the range has records, so the empty one counts only
    // because the chain shows that it was added.
    cluster.replica(0).cluster_committed().advance_to(RECORDS);
    let two = cluster
        .leader_after(alone.fencing_epoch, 4 * lease)
        .await
        .expect("the old leader, configured with the new set");
    assert_eq!(two.node, 0);
    assert_eq!(cluster.replica(0).next_offset(), RECORDS);

    // The next change waits until the leader's whole log is on both.
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    cluster.send(two, 1, 0..RECORDS);
    let two = cluster.restart_the_leader(two).await;
    assert_eq!(two.committed_offset, Some(RECORDS));

    // 3. And one more: the follower is restarted first, and takes over.
    let follower = 1 - two.node;
    cluster.members = vec![0, 1, 2];
    cluster.start(2);
    cluster.kill(follower).await;
    cluster.start(follower);
    if under_load {
        cluster.send(two, two.node, RECORDS..RECORDS + 1);
    }
    cluster.record_set(0..3, 2);
    if under_load {
        let refused = cluster.refused();
        let nobody = cluster.leader_after(two.fencing_epoch, 20 * lease).await;
        assert_eq!(
            nobody, None,
            "the follower lacks a record of the old leader"
        );
        assert!(cluster.refused() > refused, "and says so");
        cluster.kill(two.node).await;
        cluster.start(two.node);
        let three = cluster
            .leader_after(two.fencing_epoch, 4 * lease)
            .await
            .expect("the old leader, configured with the new set");
        assert_eq!(three.node, two.node);
        assert_eq!(cluster.replica(two.node).next_offset(), RECORDS + 1);
        assert_eq!(three.committed_offset, Some(RECORDS));
        return;
    }
    let three = cluster
        .leader_after(two.fencing_epoch, 4 * lease)
        .await
        .expect("the follower, with the old leader's answer");
    assert_eq!(three.node, follower);
    assert_eq!(cluster.replica(follower).next_offset(), RECORDS);
    assert_eq!(three.committed_offset, Some(RECORDS));
}
