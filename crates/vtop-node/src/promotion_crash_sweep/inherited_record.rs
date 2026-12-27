//! The shape "resend after two failovers" (#727): a record an earlier leader
//! left behind, acknowledged by a later one, and a leader in between that wrote
//! another record in its place.
//!
//! Safety, after a crash of any node at any step: a record whose producer was
//! answered, and a record a reader was given, is at its offset on the final
//! leader. Liveness: once every node is up again, a leader takes a new record.
//!
//! The parent module's leader is the replica that won, taking its own appends.
//! Here the leader is the node's broker, opened over the directory of the
//! replica that won and promoted by the publisher the node uses, with the
//! rivals the chain and the fences name. The rest is the parent's model.
//!
//! 1. A leads and acknowledges `first`; every replica holds it (setup).
//! 2. A writes `r` and dies. Nobody else has it.
//! 3. B leads with C's vote, writes `x` where A has `r`, and dies. Nobody else
//!    has it.
//! 4. A leads with C's vote. `r` is resent until it is acknowledged, with a new
//!    record (v1) or the epoch's marker (v2) after each refusal.
//! 5. A dies, C restarts, B returns. If the two elect nobody, A returns too.
//! 6. Everybody is up; the leader takes one more record.
//!
//! A second shape has one step more. After step 3 metadata is restored from a
//! copy taken before it, so nothing there says that B led. Step 4's leader is
//! granted B's epoch, passes it over as `lease_agent/used_epochs.rs` has it, and
//! leads under the next one.
//!
//! The third shape is the second, and a candidate that died between a grant and its
//! promotion finds that lease still running. It asks, and goes on under the grant if
//! nobody can have followed its epoch.

use super::*;
use crate::lease_agent::{used_epoch, BrokerLeasePublisher, EpochAnswer, LeasePublisher};
use crate::rivals::{rivals, CountedSet, GrantHistory};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use vtop_broker::inherited::FencedHistory;
use vtop_broker::lease_term::LeaseTerm;
use vtop_broker::replication::network::{CatchUpRead, LeaderLineage};
use vtop_broker::replication::{HighestEpoch, ReplicaQuorumResult, ReplicaSet};
use vtop_broker::LocalBroker;
use vtop_log::{SegmentConfigV2, SegmentDescriptorV2};
use vtop_meta::{PromotionOutcome, PromotionRefusal};
use vtop_protocol::{Durability, FetchRequest, Message, ProduceRequest, Role, WireFrame};

const A: usize = 0;
const B: usize = 1;
const CATCH_UP_BYTES: usize = 1 << 20;

type Followers = Arc<Mutex<[Option<Arc<InProcessFollower>>; 3]>>;

/// The leader's sessions: a follower takes nothing before it was fenced, and
/// the session ends with either process.
struct Sessions {
    followers: Followers,
    disks: Vec<SimStorage>,
    cut: Arc<AtomicBool>,
    open: Mutex<[Option<Arc<InProcessFollower>>; 3]>,
    histories: Mutex<Vec<FencedHistory>>,
}

impl Sessions {
    fn connected(&self) -> Vec<(usize, Arc<InProcessFollower>)> {
        let up = self.followers.lock().unwrap();
        let open = self.open.lock().unwrap();
        (0..3)
            .filter_map(|node| {
                let (now, session) = (up[node].as_ref()?, open[node].as_ref()?);
                Arc::ptr_eq(now, session).then(|| (node, Arc::clone(now)))
            })
            .collect()
    }
}

impl ReplicaSet for Sessions {
    fn replication_factor(&self) -> usize {
        REPLICATION_FACTOR
    }

    fn replicate_append_batch(
        &self,
        requests: &[ReplicaAppendRequest],
        leader_committed_offset: u64,
    ) -> ReplicaQuorumResult {
        let mut follower_acks = 0;
        for (node, follower) in self.connected() {
            if self.cut.load(Ordering::SeqCst) {
                break;
            }
            let answer = follower.apply_append_batch(requests);
            let stored =
                answer.is_ok_and(|answer| answer.local_committed_offset >= leader_committed_offset);
            // A process that died while it was asked did not answer.
            follower_acks += usize::from(stored && !self.disks[node].has_crashed());
        }
        ReplicaQuorumResult {
            follower_acks,
            replication_factor: REPLICATION_FACTOR,
        }
    }

    fn propagate_committed_hwm(&self, update: &CommittedHwmUpdate) {
        for (_, follower) in self.connected() {
            let _ = follower.observe_hwm(update);
        }
    }

    fn follower_histories(&self) -> Vec<FencedHistory> {
        self.histories.lock().unwrap().clone()
    }
}

struct Leader {
    node: usize,
    epoch: u64,
    broker: Arc<LocalBroker>,
    publisher: BrokerLeasePublisher,
    sessions: Arc<Sessions>,
}

/// What either role opens in a node's directory.
struct Files {
    set: SegmentSet,
    epochs: ProducerEpochJournal,
    history: FencingEpochJournal,
    mark: CommittedFloorFile,
}

struct World {
    v2: bool,
    fault: Fault,
    disks: Vec<SimStorage>,
    metas: Vec<MetaFencingEpoch>,
    followers: Followers,
    leader: Option<Leader>,
    held_down: [bool; 3],
    /// Whether no record reaches a follower.
    cut: Arc<AtomicBool>,
    epoch: u64,
    /// The transition chain, one grant per epoch from 1 on.
    chain: Vec<vtop_meta::AdminTransitionView>,
    published: u64,
    /// Whether a candidate can find a grant from before it died.
    finds_its_grant: bool,
    producers: HashMap<String, Uuid>,
    /// What a producer was told, and what a reader was given, by offset.
    promised: Vec<(&'static str, u64, String)>,
    history: ClientHistory,
    violations: Vec<Violation>,
    log: Vec<String>,
    steps: u64,
}

/// Whether metadata keeps the epoch of the leader in between.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Shape {
    TwoFailovers,
    /// It is restored from a copy that lacks it.
    MetadataForgets,
    /// The same, and a candidate that died finds its own grant when it is back.
    OwnGrantStillRuns,
}

/// One run: what broke, and what the sweep derives its faults from.
struct Finding {
    violations: Vec<Violation>,
    log: Vec<String>,
    history: ClientHistory,
    traces: Vec<Vec<vtop_log::sim::TraceEntry>>,
    first_op: [u64; 3],
    first_step: u64,
    steps: u64,
}

impl World {
    fn new(v2: bool) -> Self {
        let disks: Vec<SimStorage> = (0..3).map(|_| empty_disk()).collect();
        let mut world = Self {
            v2,
            fault: Fault::None,
            disks,
            metas: (0..3).map(|_| MetaFencingEpoch::new_inactive(0)).collect(),
            followers: Arc::default(),
            leader: None,
            held_down: [false; 3],
            cut: Arc::default(),
            epoch: 0,
            chain: Vec::new(),
            published: 0,
            finds_its_grant: false,
            producers: HashMap::new(),
            promised: Vec::new(),
            history: ClientHistory::default(),
            violations: Vec::new(),
            log: Vec::new(),
            steps: 0,
        };
        for node in 0..3 {
            world.start(node);
        }
        world
    }

    fn note(&mut self, line: String) {
        self.log.push(format!("[step {}] {line}", self.steps));
    }

    fn first_segment(&self) -> FirstSegment {
        let v1 = descriptor();
        if !self.v2 {
            return FirstSegment::V1(v1, SegmentConfig::default());
        }
        FirstSegment::V2(
            SegmentDescriptorV2 {
                segment_id: v1.segment_id,
                topic: v1.topic,
                topic_epoch: v1.topic_epoch,
                lineage: v1.lineage,
                base_offset: v1.base_offset,
                segment_generation: 0,
                creation_node_id: node_id(A),
                creation_fencing_epoch: 1,
            },
            SegmentConfigV2::default(),
        )
    }

    fn files(&self, node: usize) -> Result<Files, String> {
        let env = self.disks[node].env(SEED);
        let (set, _) = open_segments(&env, Path::new(DATA_DIR), self.first_segment(), &range())?;
        let text = |error: vtop_broker::BrokerError| error.to_string();
        Ok(Files {
            set,
            epochs: ProducerEpochJournal::open_in(&env, PRODUCER_EPOCHS).map_err(text)?,
            history: FencingEpochJournal::open_in(&env, FENCING_EPOCHS).map_err(text)?,
            mark: CommittedFloorFile::open_in(&env, COMMITTED_FLOOR).map_err(text)?,
        })
    }

    fn follow(&self, node: usize) -> Result<Arc<InProcessFollower>, String> {
        let files = self.files(node)?;
        let follower = InProcessFollower::new(
            node_id(node),
            files.set,
            files.epochs,
            range(),
            0,
            self.metas[node].clone(),
            ClusterCommittedOffset::new(files.mark.floor()),
        )
        .map_err(|error| error.to_string())?;
        follower.set_fencing_epoch_journal(files.history);
        follower.set_committed_floor(files.mark);
        Ok(Arc::new(follower))
    }

    fn up(&self, node: usize) -> Option<Arc<InProcessFollower>> {
        self.followers.lock().unwrap()[node].clone()
    }

    /// Start `node` as a follower of the newest grant. A fault fires once, so
    /// a start whose own storage crashed is retried once.
    fn start(&mut self, node: usize) {
        for _ in 0..2 {
            self.metas[node] = MetaFencingEpoch::new_inactive(0);
            let opened = self.follow(node);
            // It judges a grant of its own before it goes on under it.
            let own_grant = |grant: &&vtop_meta::AdminTransitionView| {
                self.finds_its_grant
                    && grant.holder_to == node_id(node)
                    && matches!(grant.outcome, vtop_meta::TransitionOutcome::Pending)
            };
            let newest = self.chain.last().filter(|grant| !own_grant(grant));
            if let (Ok(follower), Some(grant)) = (&opened, newest) {
                self.metas[node].observe_holder(grant.epoch_to, grant.holder_to);
                follower.adopt_fencing_epoch(grant.epoch_to);
                self.metas[node].set(grant.epoch_to);
            }
            if self.disks[node].has_crashed() {
                self.disks[node].reboot();
                continue;
            }
            match opened {
                Ok(follower) => {
                    self.note(format!("node {node} starts at {}", follower.next_offset()));
                    self.followers.lock().unwrap()[node] = Some(follower);
                }
                Err(error) => self.violations.push(Violation::Liveness(format!(
                    "node {node} refuses to open after the fault: {error}"
                ))),
            }
            return;
        }
        self.violations.push(Violation::Liveness(format!(
            "node {node} could not be started"
        )));
    }

    /// `kill -9` with power loss.
    fn kill(&mut self, node: usize) {
        self.followers.lock().unwrap()[node] = None;
        if self.leads() == Some(node) {
            self.leader = None;
        }
        self.disks[node].crash();
        self.disks[node].reboot();
    }

    fn kill_and_hold(&mut self, node: usize) {
        self.note(format!("node {node} dies"));
        self.kill(node);
        self.held_down[node] = true;
    }

    fn release(&mut self, node: usize) {
        if std::mem::take(&mut self.held_down[node]) {
            self.start(node);
            self.step();
        }
    }

    fn leads(&self) -> Option<usize> {
        self.leader.as_ref().map(|leader| leader.node)
    }

    /// Count the step that just ran, kill the node a fault names after it, and
    /// restart every node whose disk crashed in it.
    fn step(&mut self) {
        self.steps += 1;
        if let Fault::ProcessDeath { node, step } = self.fault {
            if step == self.steps && !self.held_down[node] {
                self.note(format!("node {node} is killed (fault)"));
                self.kill(node);
                self.start(node);
            }
        }
        for node in 0..3 {
            if self.disks[node].has_crashed() {
                self.note(format!("node {node}'s disk crashed (fault)"));
                self.kill(node);
                if !self.held_down[node] {
                    self.start(node);
                }
            }
        }
    }

    /// The next epoch, which nobody has seen yet but the node that asked for it.
    fn next_epoch(&mut self, candidate: usize) -> u64 {
        self.epoch += 1;
        let epoch = self.epoch;
        self.chain.push(vtop_meta::AdminTransitionView {
            epoch_from: epoch - 1,
            epoch_to: epoch,
            holder_from: None,
            holder_to: node_id(candidate),
            grant: vtop_meta::GrantKind::Election,
            granted_at_ms: 0,
            granted_apply_index: epoch,
            outcome: vtop_meta::TransitionOutcome::Pending,
            mac: None,
        });
        epoch
    }

    /// What the candidate finds when it asks the replicas which epochs were used.
    /// `None` if too few can say.
    fn used_epoch(&self, candidate: usize) -> Option<u64> {
        let answers: Vec<EpochAnswer> = (0..3)
            .filter_map(|node| Some((node, self.up(node)?)))
            .map(|(node, replica)| {
                let known = replica.known_epochs();
                EpochAnswer {
                    node_uuid: node_id(node),
                    next_offset: Some(replica.next_offset()),
                    last_epoch: known.epoch_starts.last().map(|last| last.epoch),
                    highest: known
                        .highest_epoch
                        .map_or(HighestEpoch::Unknown, HighestEpoch::AtLeast),
                }
            })
            .collect();
        used_epoch(&answers, REPLICATION_FACTOR, node_id(candidate))
    }

    /// The epoch of the newest grant, if it is the candidate's, nobody led under it,
    /// and nobody can have followed it.
    fn own_grant(&self, candidate: usize, used: u64) -> Option<u64> {
        let grant = self.chain.last().filter(|_| self.finds_its_grant)?;
        let is_open = matches!(grant.outcome, vtop_meta::TransitionOutcome::Pending);
        (is_open && grant.holder_to == node_id(candidate) && grant.epoch_to > used)
            .then_some(grant.epoch_to)
    }

    /// Everybody who is up hears of the candidate's grant, one after the other. If a
    /// candidate that can find its grant again dies meanwhile, the rest has not heard
    /// of it yet when it is back.
    fn announce(&mut self, candidate: usize, epoch: u64) {
        let own = self.up(candidate);
        for node in 0..3 {
            let Some(follower) = self.up(node) else {
                continue;
            };
            self.metas[node].observe_holder(epoch, node_id(candidate));
            if node != candidate {
                follower.adopt_fencing_epoch(epoch);
            }
            self.metas[node].observe_term(epoch, LeaseTerm::NeverLapses);
            self.metas[node].set(epoch);
            self.step();
            let is_there = |own| self.still_follows(candidate, own);
            if self.finds_its_grant && !own.as_ref().is_some_and(is_there) {
                return;
            }
        }
    }

    fn process(&self, node: usize) -> Option<std::sync::Weak<InProcessFollower>> {
        self.up(node).map(|process| Arc::downgrade(&process))
    }

    fn still_follows(&self, node: usize, process: &Arc<InProcessFollower>) -> bool {
        self.up(node).is_some_and(|now| Arc::ptr_eq(&now, process))
    }

    /// An election, and the leader it makes. False if nobody leads after it. If the
    /// candidate died in it and its lease still runs, nobody else has a turn first.
    fn elect(&mut self, candidate: usize) -> bool {
        let before = self.process(candidate);
        if self.elect_once(candidate) {
            return true;
        }
        let is_back = match (before, self.process(candidate)) {
            (Some(before), Some(now)) => !before.ptr_eq(&now),
            _ => false,
        };
        self.finds_its_grant && is_back && self.elect_once(candidate)
    }

    fn elect_once(&mut self, candidate: usize) -> bool {
        let Some(used) = self.used_epoch(candidate) else {
            self.note(format!("node {candidate} does not campaign"));
            return false;
        };
        let own_grant = self.own_grant(candidate, used);
        let asked = self.up(candidate);
        while self.epoch < used {
            let epoch = self.next_epoch(candidate);
            self.note(format!("node {candidate} passes over {epoch}"));
            self.step();
            if !asked
                .as_ref()
                .is_some_and(|own| self.still_follows(candidate, own))
            {
                return false;
            }
        }
        let asked = asked.filter(|_| self.finds_its_grant);
        let epoch = match own_grant {
            Some(epoch) => {
                self.note(format!("node {candidate} goes on under its grant {epoch}"));
                epoch
            }
            None => self.next_epoch(candidate),
        };
        self.announce(candidate, epoch);
        if asked.is_some_and(|own| !self.still_follows(candidate, &own)) {
            return false;
        }
        let Some(own) = self.up(candidate) else {
            return false;
        };
        let vote = own.fence_locally(epoch).ok();
        let lineage = own.epoch_starts();
        let tail = vote.map_or(u64::MAX, |committed| own.next_offset().max(committed));
        let mut histories = vec![FencedHistory {
            node_id: node_id(candidate),
            fencing_epoch: epoch,
            epoch_starts: lineage.clone(),
            next_offset: own.next_offset(),
        }];
        self.step();
        let mut probes = vec![ReplicaProbe {
            local_committed_offset: vote,
            lineage: if lineage.is_empty() && vote != Some(0) {
                AnswerLineage::Unknown
            } else {
                AnswerLineage::Agreed
            },
            ..absent(candidate)
        }];
        for node in (0..3).filter(|node| *node != candidate) {
            let answer = self
                .up(node)
                .and_then(|follower| follower.fence(epoch, &lineage).ok())
                .filter(|_| !self.disks[node].has_crashed());
            probes.push(match answer {
                None => absent(node),
                Some(answer) => {
                    histories.push(FencedHistory {
                        node_id: node_id(node),
                        fencing_epoch: epoch,
                        epoch_starts: answer.epoch_starts.clone(),
                        next_offset: answer.next_offset,
                    });
                    ReplicaProbe {
                        local_committed_offset: Some(answer.local_committed_offset),
                        lineage: fenced_lineage(
                            &lineage,
                            &answer.epoch_starts,
                            answer.next_offset,
                            answer.truncated_records,
                            tail,
                        ),
                        ..absent(node)
                    }
                }
            });
            self.step();
        }
        if !self.still_follows(candidate, &own) {
            return false;
        }
        let promotion = establish(
            &probes,
            REPLICATION_FACTOR,
            node_id(candidate),
            Some(self.published),
        );
        self.note(format!("node {candidate} at {epoch}: {promotion:?}"));
        let committed_offset = match promotion {
            Promotion::Established {
                committed_offset, ..
            } => committed_offset,
            refused => {
                self.report(PromotionOutcome::Refused {
                    reason: match refused {
                        Promotion::LineageUnproven { .. } => PromotionRefusal::LineageUnproven,
                        _ => PromotionRefusal::CandidateBehindVoters,
                    },
                });
                return false;
            }
        };
        let answered: Vec<Uuid> = histories.iter().map(|history| history.node_id).collect();
        let mut chain = GrantHistory::new(&answered);
        self.chain.iter().for_each(|grant| chain.note(grant));
        let three = CountedSet {
            configured_size: REPLICATION_FACTOR,
            recorded: None,
        };
        let rivals = rivals(node_id(candidate), epoch, three, Some(&chain), &histories);
        self.published = self.published.max(committed_offset);
        self.report(PromotionOutcome::Established {
            boundary_offset: Some(committed_offset),
            sealed_prefix_end: None,
            quorum: Vec::new(),
            votes: 2,
            required: 2,
            attestation: None,
        });

        let _ = own.quiesce();
        self.step();
        if !self.still_follows(candidate, &own) {
            return false;
        }
        self.followers.lock().unwrap()[candidate] = None;
        drop(own);
        let opened = self.lead(candidate, epoch);
        self.note(format!(
            "node {candidate} leads at {epoch}: {}, rivals {rivals:?}",
            opened.is_some()
        ));
        if let Some(leader) = &opened {
            leader
                .publisher
                .promote(epoch, Some(committed_offset), &rivals);
            // The renewal. A node that was restarted since the grant has
            // forgotten its term, and refuses until it is told again: the lease
            // agent renews in the round in which it promotes.
            self.metas[candidate].observe_term(epoch, LeaseTerm::NeverLapses);
        } else if !self.disks[candidate].has_crashed() {
            self.violations.push(Violation::Liveness(format!(
                "node {candidate} could not open its broker"
            )));
        }
        self.leader = opened;
        self.step();
        self.connect();
        if self.v2 {
            self.publish_the_marker();
        }
        self.read();
        self.leads() == Some(candidate)
    }

    fn report(&mut self, outcome: PromotionOutcome) {
        let grant = self.chain.last_mut().expect("this epoch's grant");
        grant.outcome = vtop_meta::TransitionOutcome::Reported {
            outcome,
            reported_at_ms: 0,
            reported_apply_index: grant.epoch_to,
        };
    }

    fn lead(&self, node: usize, epoch: u64) -> Option<Leader> {
        let files = self.files(node).ok()?;
        let sessions = Arc::new(Sessions {
            followers: Arc::clone(&self.followers),
            disks: self.disks.clone(),
            cut: Arc::clone(&self.cut),
            open: Mutex::default(),
            histories: Mutex::default(),
        });
        let broker = LocalBroker::with_replication(
            files.set,
            files.epochs,
            range(),
            0,
            self.metas[node].clone(),
            node_id(node),
            Some(ClusterCommittedOffset::new(files.mark.floor())),
            Some(Arc::clone(&sessions) as Arc<dyn ReplicaSet>),
        )
        .ok()?;
        broker.set_committed_floor(files.mark);
        broker.set_fencing_epoch_journal(files.history);
        let broker = Arc::new(broker);
        Some(Leader {
            node,
            epoch,
            publisher: BrokerLeasePublisher::new(Arc::clone(&broker)),
            broker,
            sessions,
        })
    }

    /// Open the sessions there are none of, each with its fence, and bring its
    /// follower up to the leader's log.
    fn connect(&mut self) {
        for node in 0..3 {
            let (Some(leader), Some(follower)) = (&self.leader, self.up(node)) else {
                continue;
            };
            let sessions = Arc::clone(&leader.sessions);
            let (epoch, broker) = (leader.epoch, Arc::clone(&leader.broker));
            if !sessions.connected().iter().any(|(open, _)| *open == node) {
                match follower.fence(epoch, &broker.epoch_starts()) {
                    Ok(answer) => {
                        let mut histories = sessions.histories.lock().unwrap();
                        histories.retain(|history| history.node_id != node_id(node));
                        histories.push(FencedHistory {
                            node_id: node_id(node),
                            fencing_epoch: epoch,
                            epoch_starts: answer.epoch_starts,
                            next_offset: answer.next_offset,
                        });
                        drop(histories);
                        sessions.open.lock().unwrap()[node] = Some(Arc::clone(&follower));
                    }
                    Err((_, why)) => self.note(format!("node {node} refuses a session: {why}")),
                }
                self.step();
            }
            if !self.cut.load(Ordering::SeqCst) && self.still_follows(node, &follower) {
                self.catch_up(&broker, epoch, node, &follower);
            }
        }
    }

    fn catch_up(
        &mut self,
        broker: &Arc<LocalBroker>,
        epoch: u64,
        node: usize,
        follower: &Arc<InProcessFollower>,
    ) {
        let (_, from) = follower.replication_status();
        for request in self.missing(broker, epoch, from) {
            let answer = follower.apply_append(&request);
            self.step();
            if answer.is_err() || !self.still_follows(node, follower) {
                return;
            }
        }
    }

    /// The leader's records from `from` on. A v1 leader does not read its log
    /// for this, so the requests they were first sent in are sent again, as in
    /// the parent module.
    fn missing(
        &self,
        broker: &Arc<LocalBroker>,
        epoch: u64,
        from: u64,
    ) -> Vec<ReplicaAppendRequest> {
        if self.v2 {
            return match broker.read_catch_up(from, CATCH_UP_BYTES) {
                CatchUpRead::Appends(appends) => appends,
                _ => Vec::new(),
            };
        }
        let Some(leader) = self.leads() else {
            return Vec::new();
        };
        durable_records(&self.disks[leader])
            .range(from..)
            .map(|(offset, value)| ReplicaAppendRequest {
                range: range(),
                fencing_epoch: epoch,
                leader_node_id: node_id(leader),
                expected_base_offset: *offset,
                producer_id: self.producers[value],
                producer_epoch: 1,
                first_sequence: 0,
                records: vec![record(value)],
            })
            .collect()
    }

    fn publish_the_marker(&mut self) {
        if let Some(leader) = &self.leader {
            let published = leader.publisher.try_publish_pending_boundary();
            self.note(format!("marker: {published:?}"));
            self.step();
        }
    }

    /// Send `value` to the leader. True if it is acknowledged. One producer per
    /// record, as in the parent module.
    fn produce(&mut self, value: &str) -> bool {
        self.connect();
        let next = Uuid::from_u128(0xB000_0000 + self.producers.len() as u128);
        let producer_id = *self.producers.entry(value.to_owned()).or_insert(next);
        self.history.sent(value);
        let Some(leader) = &self.leader else {
            return false;
        };
        let node = leader.node;
        let request = Message::ProduceRequest(ProduceRequest {
            range: range(),
            fencing_epoch: leader.epoch,
            producer_id,
            producer_epoch: 1,
            first_sequence: 0,
            durability: Durability::Quorum,
            records: vec![record(value)],
        });
        let answer = ask(&leader.broker, Role::Producer, request);
        // A leader whose disk crashed under the request sent no answer.
        let answered = !self.disks[node].has_crashed();
        let acknowledged = match answer {
            Message::ProduceResponse(response) if answered => {
                let offset = response.outcomes[0].offset;
                self.note(format!("acknowledged {value} at {offset}"));
                self.history.acknowledged(value, offset);
                self.promise("acknowledged", offset, value.to_owned());
                true
            }
            Message::Error(refused) => {
                self.note(format!("{value} refused: {}", refused.message));
                false
            }
            _ => false,
        };
        self.step();
        self.read();
        acknowledged
    }

    /// Read what the leader shows, from the beginning to the mark.
    fn read(&mut self) {
        let Some(leader) = &self.leader else {
            return;
        };
        let (broker, epoch) = (Arc::clone(&leader.broker), leader.epoch);
        let mut start_offset = 0;
        loop {
            let request = Message::FetchRequest(FetchRequest {
                range: range(),
                fencing_epoch: epoch,
                start_offset,
                max_bytes: 1 << 20,
                max_records: 1_000,
            });
            let Message::FetchResponse(response) = ask(&broker, Role::Consumer, request) else {
                return;
            };
            if response.records.is_empty() {
                return;
            }
            for shown in response.records {
                start_offset = shown.offset + 1;
                let value = String::from_utf8_lossy(&shown.value).into_owned();
                self.promise("shown", shown.offset, value);
            }
        }
    }

    fn promise(&mut self, how: &'static str, offset: u64, value: String) {
        let promise = (how, offset, value);
        if !self.promised.contains(&promise) {
            self.promised.push(promise);
        }
    }

    fn lead_one_of(&mut self, order: &[usize]) {
        for _ in 0..3 {
            for candidate in order {
                if self.leader.is_some() {
                    return;
                }
                if self.up(*candidate).is_some() && self.elect(*candidate) {
                    return;
                }
            }
        }
    }

    fn kill_the_leader(&mut self, or: usize) {
        let node = self.leads().unwrap_or(or);
        self.kill_and_hold(node);
        self.step();
    }

    /// Steps 2 to 6.
    fn run(&mut self, shape: Shape) {
        self.cut.store(true, Ordering::SeqCst);
        self.produce("r");
        self.kill_the_leader(A);
        let copy = (self.epoch, self.chain.clone(), self.published);
        self.lead_one_of(&[B, C]);
        self.produce("x");
        self.kill_the_leader(B);
        self.finds_its_grant = shape == Shape::OwnGrantStillRuns;
        if shape != Shape::TwoFailovers {
            (self.epoch, self.chain, self.published) = copy;
            self.note(format!("metadata is restored, and ends at {}", self.epoch));
        }
        self.cut.store(false, Ordering::SeqCst);
        self.release(A);

        self.lead_one_of(&[A, C]);
        for attempt in 0..3 {
            if self.produce("r") {
                break;
            }
            if self.v2 {
                self.publish_the_marker();
            } else {
                self.produce(&format!("next-{attempt}"));
            }
        }
        self.kill_the_leader(A);
        if !self.held_down[C] {
            self.kill_and_hold(C);
        }
        self.release(B);
        self.release(C);
        self.lead_one_of(&[B, C]);
        self.finish();
    }

    /// Everybody is up, and the leader takes one more record.
    fn finish(&mut self) {
        for attempt in 0..3 {
            for node in 0..3 {
                self.release(node);
            }
            self.lead_one_of(&[A, B, C]);
            if self.produce(&format!("last-{attempt}")) {
                self.check();
                return;
            }
            if self.v2 {
                self.publish_the_marker();
            }
        }
        self.history.unserved = true;
        self.violations.push(Violation::Liveness(
            "every node is up and no leader takes a record".to_owned(),
        ));
    }

    fn check(&mut self) {
        let Some(leader) = &self.leader else {
            return;
        };
        let node = leader.node;
        let mark = leader
            .broker
            .cluster_committed()
            .map_or(0, |mark| mark.get());
        let held = durable_records(&self.disks[node]);
        for (how, offset, value) in &self.promised {
            if held.get(offset) != Some(value) {
                self.violations.push(Violation::AckedRecordLost {
                    offset: *offset,
                    expected: format!("{value} ({how})"),
                    found: held.get(offset).cloned(),
                });
            }
        }
        // A marker is no producer's record, and no client is given it.
        let of_producers = held
            .into_iter()
            .filter(|(_, value)| self.producers.contains_key(value))
            .collect();
        self.history.reads.push((node, of_producers, mark));
    }
}

fn empty_disk() -> SimStorage {
    let disk = SimStorage::new();
    disk.create_dir_all(Path::new(DATA_DIR));
    disk
}

fn absent(node: usize) -> ReplicaProbe {
    ReplicaProbe {
        node_id: node_id(node),
        local_committed_offset: None,
        lineage: AnswerLineage::Unknown,
        holds: None,
    }
}

fn record(value: &str) -> ProduceRecord {
    ProduceRecord {
        timestamp_millis: 1_000,
        key: b"k".to_vec(),
        value: value.as_bytes().to_vec(),
    }
}

fn ask(broker: &LocalBroker, role: Role, message: Message) -> Message {
    let frame = WireFrame {
        request_id: 1,
        stream_id: 1,
        message,
    };
    broker.handle(role, frame).message
}

fn run_with(shape: Shape, v2: bool, fault: Fault) -> Finding {
    let mut world = World::new(v2);
    assert!(
        world.elect(A) && world.produce("first"),
        "setup: {:#?}",
        world.log
    );
    let first_op = std::array::from_fn(|node| world.disks[node].op_count());
    let first_step = world.steps;
    if let Fault::Storage { node, plan } = fault {
        world.disks[node].set_fault(plan);
    }
    world.fault = fault;
    world.run(shape);
    Finding {
        violations: world.violations,
        log: world.log,
        history: world.history,
        traces: world.disks.iter().map(SimStorage::trace).collect(),
        first_op,
        first_step,
        steps: world.steps,
    }
}

impl Finding {
    fn report(&self, fault: &Fault) -> String {
        format!("{fault}: {:#?}\n{}", self.violations, self.log.join("\n"))
    }

    fn assert_logged(&self, part: &str, without: &str) {
        assert!(
            self.log.iter().any(|line| line.contains(part)),
            "the case is gone, {without}:\n{}",
            self.log.join("\n")
        );
    }
}

fn format_name(v2: bool) -> &'static str {
    if v2 {
        "v2"
    } else {
        "v1"
    }
}

/// The shape with no fault, with its client history written first, so that a
/// build with the bug leaves it for the checker.
pub(super) fn assert_reproduction(v2: bool) {
    let clean = run_with(Shape::TwoFailovers, v2, Fault::None);
    let name = format!("promotion-sweep-reproduction-727-{}", format_name(v2));
    write_rendered(&clean.history, &name);
    assert!(
        clean.violations.is_empty(),
        "{}",
        clean.report(&Fault::None)
    );
    clean.assert_logged("x refused", "B wrote nothing alone");
}

/// The shape under a crash before every storage operation of every node, during
/// every write, and after every step.
pub(super) fn assert_sweep(shape: Shape, v2: bool) {
    let clean = run_with(shape, v2, Fault::None);
    clean.assert_logged("x refused", "B wrote nothing alone");
    if shape != Shape::TwoFailovers {
        clean.assert_logged("passes over 2", "no epoch was granted twice");
    }
    let deaths = (clean.first_step + 1..=clean.steps)
        .flat_map(|step| (0..3).map(move |node| Fault::ProcessDeath { node, step }));
    let faults = storage_faults(&clean.traces, clean.first_op);
    let mut runs = 0;
    let mut went_on = 0;
    let mut failures = Vec::new();
    for fault in [Fault::None].into_iter().chain(faults).chain(deaths) {
        let found = run_with(shape, v2, fault);
        runs += 1;
        let goes_on = |line: &String| line.contains("goes on under its grant");
        went_on += u32::from(found.log.iter().any(goes_on));
        if found.violations.is_empty() {
            continue;
        }
        if failures.len() < failing_histories_per_shape() {
            let number = failures.len() + 1;
            let format = format_name(v2);
            write_rendered(
                &found.history,
                &format!("promotion-sweep-InheritedRecord-{shape:?}-{format}-failing-{number}"),
            );
        }
        failures.push(found.report(&fault));
    }
    eprintln!(
        "InheritedRecord {shape:?} {}: {runs} runs, {} failed, {went_on} with a grant found",
        format_name(v2),
        failures.len()
    );
    assert_eq!(
        went_on > 0,
        shape == Shape::OwnGrantStillRuns,
        "the case is gone: {went_on} runs went on under a grant from before the crash"
    );
    assert!(
        failures.is_empty(),
        "{} of {runs} runs broke the sequence. First: {}",
        failures.len(),
        failures[0]
    );
}

/// The limit of the rule, not a wish: a holder is believed about its own disk.
/// B stored `x` on itself and C, and its disk then went back to an older copy.
/// That one shows no record of 2, so `r` is acknowledged at once, and C cuts it
/// later. Returns what was promised and is gone, with the log of the run.
pub(super) fn a_restored_disk_hides_a_rival() -> (Vec<Violation>, Vec<String>) {
    let mut world = World::new(false);
    assert!(world.elect(A) && world.produce("first"), "{:#?}", world.log);
    world.kill_and_hold(B);
    let older_copy = world.disks[B].snapshot();
    world.cut.store(true, Ordering::SeqCst);
    assert!(!world.produce("r"));
    world.kill_and_hold(A);

    // `x` reaches C. The answer is lost with B.
    world.release(B);
    assert!(world.elect(B), "{:#?}", world.log);
    world
        .producers
        .insert("x".to_owned(), Uuid::from_u128(0xB1));
    world.history.sent("x");
    let x = ReplicaAppendRequest {
        range: range(),
        fencing_epoch: world.epoch,
        leader_node_id: node_id(B),
        expected_base_offset: 1,
        producer_id: Uuid::from_u128(0xB1),
        producer_epoch: 1,
        first_sequence: 0,
        records: vec![record("x")],
    };
    let c = world.up(C).expect("C is up");
    c.apply_append(&x).expect("C takes the leader's record");
    drop(c);
    world.kill_and_hold(B);
    world.kill_and_hold(C);
    world.disks[B].restore(&older_copy);

    world.cut.store(false, Ordering::SeqCst);
    world.release(A);
    world.release(B);
    world.lead_one_of(&[A]);
    assert!(
        world.produce("r"),
        "the limit is gone: say so in docs/reference/limitations.md\n{:#?}",
        world.log
    );
    // Both, since B knows in memory that `r` is committed.
    world.kill_and_hold(A);
    world.kill_and_hold(B);
    world.release(B);
    world.release(C);
    world.lead_one_of(&[C]);
    world.finish();
    (world.violations, world.log)
}
