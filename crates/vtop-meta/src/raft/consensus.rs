//! VTOP-owned [`Consensus`] façade over openraft.
//!
//! Application code (admin transport, `vtopctl meta`, future broker fencing)
//! talks only to this trait. Openraft request/response types stay inside
//! `raft/`; status and propose results are VTOP wire types.

#![allow(clippy::result_large_err)]

use crate::command::{MetadataCommand, MetadataResponse};
use crate::keys::MetaKey;
use crate::keys::MetaNodeId;
use crate::raft::backups::Backups;
use crate::raft::convert::{membership_to_meta, to_meta_index, vote_to_hard_state};
use crate::raft::group_room::{GroupRoom, Refused};
use crate::raft::observation::{MetaStateSize, RaftObservation, RaftServerState};
use crate::raft::store::MetaRaftStore;
use crate::raft::type_config::{MetaRaftTypeConfig, NodeId};
use crate::state::MetaValue;
use crate::transport::admin::{
    AdminHandler, ClusterChangeDone, ClusterChangeFailed, ProposalCaller,
};
use crate::transport::wire::{
    AdminBackupResponse, AdminClusterChange, AdminMembershipResponse, AdminProposeResponse,
    AdminStatusResponse, TransportError, TransportResult, WireLogId,
};
use crate::transport::wire::{
    AdminGroupCursorView, AdminLeaseView, AdminRangeReplicaSetView, AdminReadGroupCursorResponse,
    AdminReadPromotionAttestationResponse, AdminReadRangeLeaseResponse,
    AdminReadRangeReplicaPositionsResponse, AdminReadRangeReplicaSetResponse,
    AdminReadRangeTransitionsResponse, AdminReadSegmentPlacementResponse, AdminRebalanceIntentView,
    AdminSegmentView, AdminTransitionView, MAX_TRANSITIONS_PER_READ,
};
use async_trait::async_trait;
use openraft::Raft;
use openraft::ServerState;
use thiserror::Error;
use uuid::Uuid;

type MemRaft = Raft<MetaRaftTypeConfig>;

/// Receipt returned after a command is committed and applied.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitReceipt {
    pub log_id: WireLogId,
    pub response: MetadataResponse,
}

/// Linearizable read fence (stage-5 foundation: leader check + metrics cursor).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadFence {
    pub term: u64,
    pub last_applied: Option<WireLogId>,
}

#[derive(Debug, Error)]
pub enum ConsensusError {
    #[error("{0}")]
    Message(String),
    /// This node is not the leader, so it cannot serve the request; ask the
    /// node named here instead.
    ///
    /// TYPED, rather than folded into [`ConsensusError::Message`] with every
    /// other failure. Reads and writes on this plane must reach the Raft
    /// leader, and a non-leader has always refused them — but it refused with
    /// openraft's Display text, so a caller could only recognise the condition
    /// by matching English. Nothing did, and the consequence was that a
    /// co-located deployment worked on exactly one node: the lease watcher on
    /// every other replica asked its own local metadata node forever, failed
    /// closed, and never became ready (#292).
    ///
    /// `leader` is an id and not an address on purpose — that is all Raft
    /// knows. Openraft's own node metadata here is `EmptyNode`, so resolving
    /// the id to an endpoint is the caller's job, from the peer list it was
    /// configured with.
    #[error("not the metadata leader{}", match .leader {
        Some(id) => format!("; ask node {id}"),
        None => "; no leader is known yet".to_owned(),
    })]
    NotLeader { leader: Option<MetaNodeId> },
    /// The command's kind is newer than the cluster's metadata feature level
    /// (#554): refused before it reaches the log, where a voter running an
    /// older release could not decode it - and could then append nothing
    /// after it. Raised with `SetFeatureLevel` once every voter is upgraded.
    #[error(
        "this command needs metadata feature level {needed} and the cluster runs at \
         {enabled}; finish upgrading every metadata voter, then raise the level \
         (vtopctl meta enable-features --level {needed})"
    )]
    FeatureNotEnabled { needed: u32, enabled: u32 },
    /// A lease request was refused because its proposer's clock is further
    /// from the metadata leader's than the leader tolerates (#555).
    ///
    /// TYPED so a caller can say what is wrong (fix the proposer's NTP) rather
    /// than retry as though the leader were merely busy. Nothing was
    /// replicated: the request never reached the log.
    #[error(
        "lease request refused: this node's clock is {} ms {} the metadata leader's, more than the \
         {bound_ms} ms tolerated for this lease; fix the node's clock (NTP) before it can hold a range",
        .skew_ms.unsigned_abs(),
        if *.skew_ms >= 0 { "ahead of" } else { "behind" }
    )]
    ClockSkew { skew_ms: i64, bound_ms: u64 },
    /// The same for the acceptance of a loss, which comes from an operator's machine.
    #[error(
        "acceptance refused: the clock of the machine that sent the acceptance is {} ms {} the \
         metadata leader's, more than the {bound_ms} ms tolerated. Metadata judges by it whether \
         the range is led, so nothing was recorded. Set that clock right (NTP), and run the \
         command again",
        .skew_ms.unsigned_abs(),
        if *.skew_ms >= 0 { "ahead of" } else { "behind" }
    )]
    AcceptanceClockSkew { skew_ms: i64, bound_ms: u64 },
    /// A raise to a level every metadata member must implement was refused because
    /// a metadata member did not show it supports the level (#706). Nothing
    /// was proposed. The message names each member and what it answered.
    #[error("{}", crate::versions::describe_member_blockers(*.level, *.enabled, .blockers))]
    MembersNotReady {
        level: u32,
        enabled: u32,
        blockers: Vec<crate::versions::MemberBlocker>,
    },
    /// Refused before anything was proposed, for a reason the message
    /// states with what to do.
    #[error("{0}")]
    Refused(String),
}

pub type ConsensusResult<T> = Result<T, ConsensusError>;

/// Asks a metadata member what it runs (#706): its release and the highest
/// feature level it implements.
///
/// A trait so the leader's judgement can be tested without sockets; the
/// live node asks over the peer plane ([`crate::raft::network`]).
#[async_trait]
pub trait MemberVersionProbe: Send + Sync {
    async fn ask(&self, member: MetaNodeId) -> crate::versions::MemberVersion;
}

/// How long the leader waits for one member's answer before a raise counts
/// it as unreachable. Members are asked at once, so a raise waits at most
/// this long however many there are.
pub const MEMBER_VERSION_ASK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// How long the leader keeps trying to confirm that it is current before it
/// refuses a membership change or a backup, and the pause between two tries. One try is
/// one round of heartbeats with the heartbeat interval as its deadline (60 ms
/// by default), which a healthy but busy cluster misses now and then.
const MEMBERSHIP_FENCE_PATIENCE: std::time::Duration = std::time::Duration::from_secs(5);
const MEMBERSHIP_FENCE_RETRY: std::time::Duration = std::time::Duration::from_millis(50);

/// The redirect a non-leader answers a WRITE with.
///
/// Every Raft call site used to be `error.to_string()`, which is why the
/// distinction was invisible: openraft carries the redirect as a structured
/// `ForwardToLeader` and that threw it away, leaving a caller nothing to act
/// on but prose.
///
/// Matched on the concrete variant rather than through openraft's generic
/// `forward_to_leader` helper, whose `TryAsRef` bound is a private trait — so
/// the generic form does not compile outside the crate. Two small functions
/// that name the variant are also plainer to read than a bound nobody can
/// satisfy.
pub(crate) fn classify_write_error(
    error: openraft::error::RaftError<
        NodeId,
        openraft::error::ClientWriteError<NodeId, openraft::EmptyNode>,
    >,
) -> ConsensusError {
    match &error {
        openraft::error::RaftError::APIError(
            openraft::error::ClientWriteError::ForwardToLeader(forward),
        ) => not_leader(forward),
        _ => ConsensusError::Message(error.to_string()),
    }
}

/// The same redirect, for a linearizable READ.
pub(crate) fn classify_read_error(
    error: openraft::error::RaftError<
        NodeId,
        openraft::error::CheckIsLeaderError<NodeId, openraft::EmptyNode>,
    >,
) -> ConsensusError {
    match &error {
        openraft::error::RaftError::APIError(
            openraft::error::CheckIsLeaderError::ForwardToLeader(forward),
        ) => not_leader(forward),
        _ => ConsensusError::Message(error.to_string()),
    }
}

/// Whether an error is openraft's way to say that the node cannot serve
/// anything: its core has stopped (a storage error, a panic, a shutdown), or it
/// leads and cannot reach a quorum. The two functions above pass both on as
/// text, and the admin wire carries nothing else, also from servers already
/// released, so a client can tell only by the words (#727). A test here holds
/// them to what openraft really says.
pub(crate) fn stopped_or_without_quorum(message: &str) -> bool {
    matches!(message, "panicked" | "raft stopped")
        || message.starts_with("not enough for a quorum")
        || message.contains("' violates: '")
        || ["when Read ", "when Write ", "when Seek ", "when Delete "]
            .iter()
            .any(|verb| message.starts_with(verb))
}

/// Whether an error is [`ConsensusError::ClockSkew`], or the same of an acceptance, for
/// a request that is too OLD: the only kind that waiting on the way can cause. By its
/// text, the same since v0.10.4. A server that words it differently is taken at its word,
/// and the caller gets its refusal.
pub(crate) fn refused_as_behind(message: &str) -> bool {
    let is_judged_by_its_clock = [
        "lease request refused: this node's clock is ",
        "acceptance refused: the clock of the machine that sent the acceptance is ",
    ];
    let is_one = is_judged_by_its_clock
        .iter()
        .any(|begins| message.starts_with(begins));
    is_one && message.contains(" ms behind the metadata leader's")
}

/// The id, deliberately, and not `leader_node`: this type config uses
/// `EmptyNode`, so Raft holds no address for a peer and reporting one would be
/// an invention. Resolving the id to an endpoint belongs to the caller, which
/// has the configured peer list.
fn not_leader(
    forward: &openraft::error::ForwardToLeader<NodeId, openraft::EmptyNode>,
) -> ConsensusError {
    ConsensusError::NotLeader {
        leader: forward.leader_id.map(MetaNodeId),
    }
}

/// Narrow consensus interface from the native broker architecture.
#[async_trait]
pub trait Consensus: Send + Sync {
    async fn propose(&self, command: MetadataCommand) -> ConsensusResult<CommitReceipt>;
    async fn status(&self) -> ConsensusResult<AdminStatusResponse>;
    async fn read_index(&self) -> ConsensusResult<ReadFence>;
}

/// How long a command for a consumer group waits for the state above a mark
/// before the caller is told to try again.
const GROUP_ROOM_WAIT: std::time::Duration = std::time::Duration::from_secs(3);

/// Openraft-backed [`Consensus`].
pub struct OpenraftConsensus {
    raft: MemRaft,
    /// Applied state, for linearizable reads (#223). Optional so the existing
    /// harnesses that construct a consensus façade from a bare Raft handle
    /// keep working; a read against one of those reports the store as
    /// unavailable rather than inventing an answer.
    store: Option<MetaRaftStore>,
    /// The key transition statements are signed with when served (#240 item
    /// 5). `None` serves them unsigned — stated on the wire as an absent
    /// MAC, never as a MAC of nothing. Installed after construction because
    /// the node resolves it from its environment once the store is open.
    transition_mac_key: std::sync::RwLock<Option<[u8; 32]>>,
    /// The leader's clock a lease request's `issued_at_ms` is checked against
    /// (#555). `None` reads the wall clock; tests install a fixed one.
    leader_clock: std::sync::RwLock<Option<LeaderClock>>,
    /// How this node asks the other metadata members what they run before
    /// it raises a level they must all implement (#706). `None` cannot ask,
    /// so such a raise is refused rather than taken on trust.
    member_probe: std::sync::RwLock<Option<std::sync::Arc<dyn MemberVersionProbe>>>,
    /// The leader term in which an audited command was last proposed bare
    /// because the cluster is below level 9 (#706): the operator is told
    /// once per term, not once per command.
    unattributed_noted_term: std::sync::atomic::AtomicU64,
    /// How large the state may be for a new consumer group.
    group_room: GroupRoom,
    backups: Backups,
}

/// Milliseconds since the Unix epoch, as the metadata leader sees them.
type LeaderClock = std::sync::Arc<dyn Fn() -> i64 + Send + Sync>;

fn wall_clock_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .unwrap_or(0)
}

impl OpenraftConsensus {
    pub fn new(raft: MemRaft) -> Self {
        Self {
            raft,
            store: None,
            transition_mac_key: std::sync::RwLock::new(None),
            leader_clock: std::sync::RwLock::new(None),
            member_probe: std::sync::RwLock::new(None),
            unattributed_noted_term: std::sync::atomic::AtomicU64::new(0),
            group_room: GroupRoom::default(),
            backups: Backups::default(),
        }
    }

    /// The command to replicate for `command` asked by `caller` (#706): the
    /// command wrapped in its actor when this node is the leader, the
    /// cluster's applied level is at least
    /// [`crate::command::ATTRIBUTED_COMMANDS_FEATURE_LEVEL`], and the command
    /// is one the log attributes ([`crate::audit::is_attributed_when_audited`]);
    /// otherwise the command exactly as it was, which is every proposal below
    /// that level.
    ///
    /// The applied level is a lower bound on the true level, so a leader that
    /// lags can only leave a command bare, never wrap one early; and only a
    /// leader wraps, because only a leader's word that it verified the
    /// certificate counts. A follower that sees the level in force sends the
    /// client to the leader ([`ConsensusError::NotLeader`]), which presents
    /// its certificate there.
    fn attribute(
        &self,
        command: MetadataCommand,
        caller: &ProposalCaller,
    ) -> ConsensusResult<MetadataCommand> {
        use crate::command::ATTRIBUTED_COMMANDS_FEATURE_LEVEL;
        if !crate::audit::is_attributed_when_audited(&caller.identity, &command) {
            return Ok(command);
        }
        let Some(store) = self.store.as_ref() else {
            return Ok(command);
        };
        let metrics = self.raft.metrics().borrow().clone();
        let enabled = store.with_storage(|storage| storage.state().feature_level());
        // A follower that sees the level in force redirects instead of
        // passing the command on bare. A role read before the write is a
        // race: if this node won an election between the read and
        // `client_write`, the bare command would commit with no actor (review
        // of #850). The client asks the leader, which wraps it. Below the
        // level there is nothing to wrap, so the redirect is `client_write`'s.
        if metrics.state != ServerState::Leader {
            if enabled >= ATTRIBUTED_COMMANDS_FEATURE_LEVEL {
                return Err(ConsensusError::NotLeader {
                    leader: metrics.current_leader.map(MetaNodeId),
                });
            }
            return Ok(command);
        }
        if enabled < ATTRIBUTED_COMMANDS_FEATURE_LEVEL {
            let term = metrics.current_term;
            if self
                .unattributed_noted_term
                .swap(term, std::sync::atomic::Ordering::Relaxed)
                != term
            {
                crate::stderr_line!(
                    "audit: the cluster runs at feature level {enabled}, so the actor of an \
                     operator command is recorded at the admin endpoint but not in the \
                     replicated log. To record it durably, upgrade every metadata voter and \
                     data node, then run vtopctl meta enable-features --level \
                     {ATTRIBUTED_COMMANDS_FEATURE_LEVEL}"
                );
            }
            return Ok(command);
        }
        Ok(MetadataCommand::Attributed {
            attribution: self.attribution_of(caller, metrics.id)?,
            subject: Box::new(command),
        })
    }

    /// What the leader `vouched_by` records about `caller` (#706): the
    /// verified identity, the address the connection came from, itself, and
    /// its own clock. A certificate name the record cannot hold is refused,
    /// not truncated: a record that names someone else is worse than none,
    /// and nothing is run unrecorded.
    fn attribution_of(
        &self,
        caller: &ProposalCaller,
        vouched_by: u64,
    ) -> ConsensusResult<crate::command::Attribution> {
        use crate::command::{Attribution, CommandActor, MAX_ACTOR_NAME_BYTES};
        use crate::transport::authz::AdminIdentity;
        let actor = match &caller.identity {
            AdminIdentity::Named(name) if name.is_empty() || name.len() > MAX_ACTOR_NAME_BYTES => {
                return Err(ConsensusError::Refused(format!(
                    "refused: the certificate's common name is {} bytes and the replicated \
                     audit record holds 1 to {MAX_ACTOR_NAME_BYTES}. Nothing was proposed and \
                     the cluster is unchanged. Reissue the operator certificate with a \
                     common name of that length",
                    name.len()
                )));
            }
            AdminIdentity::Named(name) => CommandActor::Named(name.clone()),
            AdminIdentity::Node(node_uuid) => CommandActor::Node(*node_uuid),
            AdminIdentity::MetaNode(id) => CommandActor::MetaNode(*id),
            AdminIdentity::Anonymous => CommandActor::Anonymous,
        };
        Ok(Attribution {
            actor,
            peer: caller.peer,
            vouched_by,
            recorded_at_ms: self.leader_now_ms(),
        })
    }

    /// The read fence a membership change or a backup starts behind, tried again
    /// until [`MEMBERSHIP_FENCE_PATIENCE`] is over: a missed heartbeat round is
    /// no reason to refuse an operator, and nothing has been written yet.
    async fn membership_fence(&self) -> ConsensusResult<()> {
        let deadline = tokio::time::Instant::now() + MEMBERSHIP_FENCE_PATIENCE;
        loop {
            let error = match tokio::time::timeout_at(deadline, Consensus::read_index(self)).await {
                Ok(Ok(_)) => return Ok(()),
                Ok(Err(error @ ConsensusError::NotLeader { .. })) => return Err(error),
                Ok(Err(error)) => error,
                Err(_) => ConsensusError::Message(
                    "what was committed before it is still being applied".to_owned(),
                ),
            };
            if tokio::time::Instant::now() + MEMBERSHIP_FENCE_RETRY >= deadline {
                return Err(error);
            }
            tokio::time::sleep(MEMBERSHIP_FENCE_RETRY).await;
        }
    }

    /// Before a learner is added or the voters changed, commit who asked
    /// (#706, feature level 10): an attributed membership intent with the
    /// client's request id (a fresh one for the older frames), and only once
    /// it is committed may the change start. Returns the log index the
    /// intent is recorded at (for a retry, the first attempt's); `None`
    /// below the level, where the actor stays in the endpoint's
    /// record only, and for a façade without applied state.
    ///
    /// Only a leader records it, as only a leader wraps a command: a
    /// follower at the level sends the client to the leader. Below the level
    /// nothing is written, so a voter that predates subject 2 is never sent
    /// one (the raise to 10 waits for every member, #758).
    ///
    /// Two entries, not one: openraft commits a membership change as an
    /// entry of its own, which carries no actor. If the intent cannot be
    /// committed the change is not started and the membership is unchanged.
    /// If the intent commits and the change then fails (or this leader loses
    /// office in between), the tail holds an intent with no membership entry
    /// after it: who asked is still true, and the endpoint's record and the
    /// absence of the entry say the change did not happen.
    ///
    /// A retry (the same request id, actor and change, with no later intent)
    /// starts the change again under the intent already recorded, and any
    /// other use of a used id is refused, before anything is proposed when
    /// this leader can see it and by the state machine when it cannot
    /// ([`MetaStateMachine::membership_intent_retry`]).
    ///
    /// The level and the recorded intents are read behind a read fence: a
    /// leader that has not yet applied what was committed before its term
    /// could still read 9 after the raise to 10, and would run a change that
    /// names nobody. Without a quorum there is no fence and the change is
    /// refused; it could not have committed either (review of #1014).
    ///
    /// [`MetaStateMachine::membership_intent_retry`]: crate::state::MetaStateMachine::membership_intent_retry
    async fn record_membership_intent(
        &self,
        change: crate::command::MembershipChange,
        request_id: Option<Uuid>,
        caller: &ProposalCaller,
    ) -> TransportResult<Option<u64>> {
        use crate::command::{CommandEnvelope, MEMBERSHIP_INTENT_FEATURE_LEVEL};
        let Some(store) = self.store.as_ref() else {
            return Ok(None);
        };
        let operation = change.operation_name();
        match self.membership_fence().await {
            Ok(()) => {}
            Err(error @ ConsensusError::NotLeader { .. }) => return Err(to_transport_error(error)),
            Err(error) => {
                return Err(TransportError::Refused(format!(
                    "{operation} was not started: this leader could not confirm within {}s that \
                     it has applied everything committed before it ({error}). Membership is \
                     unchanged. Retry once a majority of the metadata voters is reachable",
                    MEMBERSHIP_FENCE_PATIENCE.as_secs()
                )))
            }
        }
        let enabled = store.with_storage(|storage| storage.state().feature_level());
        if enabled < MEMBERSHIP_INTENT_FEATURE_LEVEL {
            return Ok(None);
        }
        let metrics = self.raft.metrics().borrow().clone();
        if metrics.state != ServerState::Leader {
            return Err(to_transport_error(ConsensusError::NotLeader {
                leader: metrics.current_leader.map(MetaNodeId),
            }));
        }
        let attribution = self
            .attribution_of(caller, metrics.id)
            .map_err(to_transport_error)?;
        // A used request id is judged here first, so a refused one writes no
        // entry and no applied record on any replica, and a retry writes no
        // second intent. Apply judges again: a use that is in flight now is
        // not visible here.
        if let Some(id) = request_id {
            let used = store.with_storage(|storage| {
                storage
                    .state()
                    .membership_intent_retry(id, &attribution.actor, &change)
            });
            match used {
                None => {}
                Some(Ok(recorded)) => return Ok(Some(recorded)),
                Some(Err(why)) => {
                    return Err(TransportError::Refused(format!(
                        "{operation} was not started: {why}. Membership is unchanged"
                    )))
                }
            }
        }
        let intent = MetadataCommand::Attributed {
            attribution,
            subject: Box::new(MetadataCommand::MembershipIntent {
                env: CommandEnvelope {
                    request_id: request_id.unwrap_or_else(Uuid::new_v4),
                    issued_at_ms: self.leader_now_ms(),
                },
                change,
            }),
        };
        let the_request = request_id
            .map(|id| format!("; request {id} is in the endpoint's audit record"))
            .unwrap_or_default();
        match Consensus::propose(self, intent).await {
            Ok(receipt) => match receipt.response {
                MetadataResponse::Rejected(error) => Err(TransportError::Refused(format!(
                    "{operation} was not started: the state machine rejected its audit entry \
                     at log index {} ({error}). Membership is unchanged{the_request}",
                    receipt.log_id.index
                ))),
                // The state machine answers an intent with the index it is
                // recorded at. For a retry that raced its first attempt here
                // that is the FIRST intent's index, not this entry's, which
                // records nothing: the endpoint must name the recorded one,
                // or its record joins no replica's (review of #1014).
                MetadataResponse::Ack {
                    generation: recorded,
                } => Ok(Some(recorded)),
                other => Err(TransportError::Refused(format!(
                    "{operation} was not started: its audit entry at log index {} was \
                     answered with {other:?}, not with the index it was recorded at. \
                     Membership is unchanged{the_request}",
                    receipt.log_id.index
                ))),
            },
            // The client asks the leader, which records the intent there.
            Err(error @ ConsensusError::NotLeader { .. }) => Err(to_transport_error(error)),
            // The request itself is at fault, so retrying it changes nothing.
            Err(ConsensusError::Refused(why)) => Err(TransportError::Refused(format!(
                "{operation} was not started: {why}. Membership is unchanged{the_request}"
            ))),
            Err(error) => Err(TransportError::Refused(format!(
                "{operation} was not started: its audit entry was not confirmed committed \
                 ({error}). Membership is unchanged. Retry once a leader is reachable\
                 {the_request}"
            ))),
        }
    }

    /// Ask the metadata members through `probe` before a raise to a level
    /// they must all implement (#706).
    pub fn with_member_probe(self, probe: std::sync::Arc<dyn MemberVersionProbe>) -> Self {
        *self
            .member_probe
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(probe);
        self
    }

    /// Before a raise to `level`, ask every metadata member - voters and
    /// learners - what it runs, and refuse unless each shows it implements
    /// `level` (#706).
    ///
    /// Data nodes are judged by the state machine from their replicated
    /// reports (#634). The members cannot be: a v0.9.0 voter has no way to
    /// report, and its state machine rejects a level it does not know
    /// deterministically, so its view of the level diverges for good and
    /// the first command of that level stalls it. So the leader asks them
    /// over the peer plane, here, before anything is proposed.
    ///
    /// Only a leader judges, as with lease commands: a follower that judged
    /// and then won an election between the judgement and `client_write`
    /// would append a raise nobody checked. A leader that loses office
    /// after judging is refused by `client_write`.
    ///
    /// Not judged again at apply: what a member answers over the network is
    /// not replicated state, so no replica could repeat the judgement. A
    /// member added between this check and the raise is the gap, and the
    /// operator adding it is the one person who knows it is on the way.
    async fn judge_members_for(&self, level: u32) -> ConsensusResult<()> {
        use crate::versions::{member_blockers, MemberVersion, FIRST_MEMBER_CHECKED_FEATURE_LEVEL};
        if level < FIRST_MEMBER_CHECKED_FEATURE_LEVEL {
            return Ok(());
        }
        let Some(store) = self.store.as_ref() else {
            return Err(ConsensusError::Refused(format!(
                "this node was built without applied state, so it cannot tell which feature \
                 level is in force; the raise to {level} is refused and nothing was proposed"
            )));
        };
        let enabled = store.with_storage(|storage| storage.state().feature_level());
        // Already in force: the raise is an idempotent no-op the state
        // machine answers, and nothing new reaches any member.
        if level <= enabled {
            return Ok(());
        }
        let metrics = self.raft.metrics().borrow().clone();
        if metrics.state != ServerState::Leader {
            return Err(ConsensusError::NotLeader {
                leader: metrics.current_leader.map(MetaNodeId),
            });
        }
        let local = MetaNodeId(metrics.id);
        // Judged against one term and one membership: re-read once the
        // members have answered (review of #758).
        let judged_term = metrics.current_term;
        let judged_membership = *metrics.membership_config.log_id();
        let membership = metrics.membership_config.membership();
        let members: std::collections::BTreeSet<NodeId> = membership
            .voter_ids()
            .chain(membership.learner_ids())
            .collect();
        let probe = self
            .member_probe
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let mut asked = tokio::task::JoinSet::new();
        let mut answers = Vec::with_capacity(members.len());
        for member in members.into_iter().map(MetaNodeId) {
            if member == local {
                let mine = crate::transport::peer::local_version(local);
                answers.push((
                    member,
                    MemberVersion::Reported {
                        node_id: mine.node_id,
                        release: mine.release,
                        supported_feature_level: mine.supported_feature_level,
                    },
                ));
                continue;
            }
            let Some(probe) = probe.clone() else {
                answers.push((
                    member,
                    MemberVersion::Unreachable(
                        "this node has no way to ask the metadata members".to_owned(),
                    ),
                ));
                continue;
            };
            asked.spawn(async move {
                let answer = tokio::time::timeout(MEMBER_VERSION_ASK_TIMEOUT, probe.ask(member))
                    .await
                    .unwrap_or_else(|_| {
                        MemberVersion::Unreachable(format!(
                            "no answer within {}s",
                            MEMBER_VERSION_ASK_TIMEOUT.as_secs()
                        ))
                    });
                (member, answer)
            });
        }
        while let Some(joined) = asked.join_next().await {
            match joined {
                Ok(answer) => answers.push(answer),
                // A probe that panicked answered nothing, and the member it
                // was asking would drop out of the judgement: refuse the
                // raise rather than judge without it.
                Err(error) => {
                    let why = crate::task_ended(error.is_panic(), &error);
                    return Err(ConsensusError::Refused(format!(
                        "asking the metadata members what they run failed ({why}); the \
                         raise to {level} is refused and nothing was proposed"
                    )));
                }
            }
        }
        // The answers hold only for the term and the membership they were
        // asked under (review of #758). A leader that lost office and won it
        // back, or a member added while they were asked, would otherwise
        // carry a judgement about a different group into `client_write`.
        let now = self.raft.metrics().borrow().clone();
        if now.state != ServerState::Leader || now.current_term != judged_term {
            return Err(ConsensusError::NotLeader {
                leader: now.current_leader.map(MetaNodeId),
            });
        }
        if *now.membership_config.log_id() != judged_membership {
            return Err(ConsensusError::Refused(format!(
                "feature level {level} not raised: the metadata membership changed while its \
                 members were asked what they run. Nothing was proposed; the level stays \
                 {enabled}. Raise again"
            )));
        }
        let blockers = member_blockers(level, &answers);
        if blockers.is_empty() {
            Ok(())
        } else {
            Err(ConsensusError::MembersNotReady {
                level,
                enabled,
                blockers,
            })
        }
    }

    /// Check lease requests against `clock` instead of the wall clock. For
    /// tests that need a leader whose time they control.
    pub fn set_leader_clock(&self, clock: impl Fn() -> i64 + Send + Sync + 'static) {
        *self
            .leader_clock
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(std::sync::Arc::new(clock));
    }

    /// Refuse new consumer groups, and new positions of known ones, above these
    /// snapshot sizes instead of the ones a release has. For tests, which
    /// cannot fill hundreds of megabytes.
    pub fn set_group_marks(&self, new_group_bytes: u64, new_position_bytes: u64) {
        self.group_room
            .set_marks(new_group_bytes, new_position_bytes);
    }

    /// The answer to a command that would add a consumer group, or a position
    /// of one, to a state that is large already ([`GroupRoom`]). `None`: it may
    /// be proposed.
    ///
    /// The answer has the shape of one from the state machine, because gateways
    /// of every release know that one: they tell the client that the group
    /// cannot be used, and the client does not try again. Nothing was written,
    /// so the receipt names the entry applied last, the one the state was
    /// judged at.
    ///
    /// Judged in every role, like the feature gate, for the same reason: a
    /// follower that did not look could be the leader when it writes. It does
    /// not refuse: its snapshot is its own, and the leader may see it
    /// otherwise.
    ///
    /// The size is read without the storage lock. A snapshot holds that lock
    /// while the state is encoded, about half a second for 255 MiB, and an
    /// install holds it for all of its work. Above a mark the state has to be
    /// read as well, and then the caller waits for the lock and not a thread of
    /// the runtime.
    ///
    /// Before it refuses, a leader asks the voters whether it still leads, as
    /// for a linearizable read. All of that takes [`GROUP_ROOM_WAIT`] at most.
    async fn judge_group_room(
        &self,
        command: &MetadataCommand,
    ) -> ConsensusResult<Option<CommitReceipt>> {
        let Some(store) = self.store.as_ref().filter(|_| GroupRoom::concerns(command)) else {
            return Ok(None);
        };
        if !self.group_room.is_tight(store.newest_snapshot_bytes()) {
            return Ok(None);
        }
        let deadline = tokio::time::Instant::now() + GROUP_ROOM_WAIT;
        let judged = tokio::time::timeout_at(deadline, self.judge_by_state(command, store)).await;
        if matches!(judged, Ok(None)) {
            return Ok(None);
        }
        let metrics = self.raft.metrics().borrow().clone();
        if metrics.state != ServerState::Leader {
            return Err(ConsensusError::NotLeader {
                leader: metrics.current_leader.map(MetaNodeId),
            });
        }
        let not_read = || {
            ConsensusError::Refused(format!(
                "this metadata leader could not read its state within {GROUP_ROOM_WAIT:?}, \
                 because it encodes or installs a snapshot; nothing was proposed. Try again"
            ))
        };
        let Ok(Some((_, log_id))) = judged else {
            return Err(not_read());
        };
        // The group can be in an entry of an earlier term that this leader has
        // not applied yet, and the answer below is final for the client.
        if log_id.term < metrics.current_term {
            return Err(ConsensusError::Refused(
                "this metadata leader is new and has not applied the log of the one before it; \
                 nothing was proposed. Try again"
                    .to_owned(),
            ));
        }
        // Another node can lead by now without this one knowing, and the group
        // can be in what that one wrote.
        let leads = tokio::time::timeout_at(deadline, self.raft.ensure_linearizable()).await;
        if !matches!(leads, Ok(Ok(_))) {
            return Err(ConsensusError::Refused(
                "this metadata leader could not confirm that it still leads; nothing was \
                 proposed. Try again"
                    .to_owned(),
            ));
        }
        // Again, now that everything committed before is applied here.
        let judged = tokio::time::timeout_at(deadline, self.judge_by_state(command, store)).await;
        let Some((refused, log_id)) = judged.map_err(|_| not_read())? else {
            return Ok(None);
        };
        self.group_room.refused(&refused);
        Ok(Some(CommitReceipt {
            log_id,
            response: MetadataResponse::Rejected(refused.error),
        }))
    }

    /// Why the state has no room for `command`, if it has none, and the entry it
    /// was judged at. Waits until the storage lock is free.
    async fn judge_by_state(
        &self,
        command: &MetadataCommand,
        store: &MetaRaftStore,
    ) -> Option<(Refused, WireLogId)> {
        loop {
            let judged = store.try_with_storage(|storage| {
                let refused = self.group_room.refuse(command, storage)?;
                let judged_at = WireLogId {
                    term: storage.last_applied_term(),
                    index: storage.last_applied(),
                };
                Some((refused, judged_at))
            });
            match judged {
                Some(judged) => return judged,
                None => tokio::time::sleep(std::time::Duration::from_millis(5)).await,
            }
        }
    }

    /// The receipt for a request this node already applied, answered from
    /// its dedup table: the original response, as of the applied index it
    /// was read at. `None` when the table no longer remembers it, or the node
    /// has no applied state to ask (a bare-Raft harness) - the caller then
    /// judges the request as new.
    fn applied_receipt(&self, request_id: uuid::Uuid) -> Option<CommitReceipt> {
        // The response and the applied position are read under ONE storage
        // lock (review): the metrics snapshot is published after apply and
        // can lag it, so pairing the two could name a log id from before
        // the entry that produced the response.
        self.store.as_ref()?.with_storage(|storage| {
            let response = storage.state().applied_response(request_id).cloned()?;
            Some(CommitReceipt {
                log_id: WireLogId {
                    term: storage.last_applied_term(),
                    index: storage.last_applied(),
                },
                response,
            })
        })
    }

    fn leader_now_ms(&self) -> i64 {
        match self
            .leader_clock
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
        {
            Some(clock) => clock(),
            None => wall_clock_ms(),
        }
    }

    /// Sign served transition statements with `key` from now on.
    pub fn set_transition_mac_key(&self, key: [u8; 32]) {
        *self
            .transition_mac_key
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(key);
    }

    /// Write backups into `dir` from now on, when this node leads.
    pub fn set_backup_dir(&self, dir: crate::storage::backup::BackupDir) {
        self.backups.set_dir(dir);
    }

    /// Refuse every backup, for this reason, until a directory is set.
    pub fn refuse_backups(&self, why: String) {
        self.backups.refuse(why);
    }

    /// Attach the applied state so this node can serve linearizable reads.
    pub fn with_store(mut self, store: MetaRaftStore) -> Self {
        self.store = Some(store);
        self
    }

    pub fn raft(&self) -> &MemRaft {
        &self.raft
    }

    /// What this replica's applied-audit delivery has done (#706), for the
    /// node's metrics. `None` on a façade built without applied state.
    pub fn audit_progress(&self) -> Option<crate::raft::AuditProgressSnapshot> {
        self.store.as_ref().map(MetaRaftStore::audit_progress)
    }

    /// Where every consumer group's durable cursor stands (#571), from this
    /// node's APPLIED state, without waiting: `None` while the state machine
    /// is busy, or on a node built without applied state.
    ///
    /// Only the LEADER answers; any other node answers with no cursors
    /// (review of #574). Cursors are not monotonic - an unpinned cursor may
    /// be committed backwards - so a lagging follower's copy can hold a
    /// cursor ABOVE where the group now stands, and an aggregate across
    /// nodes could report a group safe that is already below the log start.
    /// The leader's applied state is the newest any node has.
    ///
    /// And only a leader that still HAS its quorum (review of #574): a
    /// former leader cut off from the voters keeps reporting itself Leader,
    /// and if the new leader commits a cursor backwards, both would export
    /// the same series and an aggregate could pick the stale, higher copy.
    /// A leader whose last quorum acknowledgement is older than an election
    /// timeout - by when the others may have elected someone else - exports
    /// nothing.
    pub fn group_cursor_positions(
        &self,
        limit: usize,
    ) -> Option<(Vec<crate::state::GroupCursorPosition>, bool)> {
        let store = self.store.as_ref()?;
        let metrics = self.raft.metrics().borrow().clone();
        if !exports_cursors(
            metrics.state,
            metrics.millis_since_quorum_ack,
            self.raft.config().election_timeout_min,
        ) {
            return Some((Vec::new(), false));
        }
        store.try_with_storage(|storage| storage.state().group_cursor_positions(limit))
    }

    /// How big this node's applied state is (#727), without waiting: `None`
    /// while the state machine is busy, or on a node built without applied
    /// state.
    pub fn state_size(&self) -> Option<MetaStateSize> {
        let (groups_refused, positions_refused) = self.group_room.refusals();
        self.store
            .as_ref()?
            .try_with_storage(|storage| MetaStateSize {
                records: storage.state().record_count() as u64,
                newest_snapshot_bytes: storage.snapshots().newest().map(|meta| meta.bytes),
                groups_refused,
                positions_refused,
            })
    }

    /// Resolves once this node's Raft core has stopped, with why (#727).
    ///
    /// openraft ends the core on the first storage error it is given - a full
    /// disk, a failed fsync - and nothing restarts it: every later call on
    /// this node returns the same fatal error. Only a stopped core counts. A
    /// node that is not initialised yet, one that has no quorum and one that
    /// was removed from the membership all keep a running core.
    pub async fn stopped(&self) -> String {
        let mut metrics = self.raft.metrics();
        loop {
            let stopped = metrics
                .borrow_and_update()
                .running_state
                .as_ref()
                .err()
                .map(ToString::to_string);
            if let Some(why) = stopped {
                return why;
            }
            // The core's task owns the sender: it reports how it stopped
            // before it ends, unless it panicked.
            if metrics.changed().await.is_err() {
                return "the Raft task ended without giving a reason; if it panicked, the log \
                        line with the target vtop::panic says where"
                    .to_owned();
            }
        }
    }

    /// Non-blocking snapshot of this node's Raft state for the operational
    /// surface (#224).
    ///
    /// Reads the latest published metrics without messaging the Raft core, so
    /// a `/metrics` scrape can never queue behind consensus work — least of all
    /// on the struggling node whose numbers are being asked for. Indices are
    /// translated to the 1-based VTOP index space, matching what
    /// `vtopctl meta status` prints; a metric and a CLI that disagree about
    /// what "index 7" means is a bug waiting for an incident.
    pub fn observe(&self) -> RaftObservation {
        let metrics = self.raft.metrics().borrow().clone();
        let membership = metrics.membership_config.membership();
        RaftObservation {
            node_id: MetaNodeId(metrics.id),
            running: metrics.running_state.is_ok(),
            current_term: metrics.current_term,
            server_state: match metrics.state {
                ServerState::Learner => RaftServerState::Learner,
                ServerState::Follower => RaftServerState::Follower,
                ServerState::Candidate => RaftServerState::Candidate,
                ServerState::Leader => RaftServerState::Leader,
                ServerState::Shutdown => RaftServerState::Shutdown,
            },
            current_leader: metrics.current_leader.map(MetaNodeId),
            last_log_index: metrics.last_log_index.map(to_meta_index),
            last_applied_index: metrics.last_applied.map(|id| to_meta_index(id.index)),
            snapshot_index: metrics.snapshot.map(|id| to_meta_index(id.index)),
            purged_index: metrics.purged.map(|id| to_meta_index(id.index)),
            voters: membership.voter_ids().count(),
            learners: membership.learner_ids().count(),
            millis_since_quorum_ack: metrics.millis_since_quorum_ack,
            peer_matched_index: metrics
                .replication
                .as_ref()
                .map(|replication| {
                    replication
                        .iter()
                        .map(|(peer, matched)| {
                            (MetaNodeId(*peer), matched.map(|id| to_meta_index(id.index)))
                        })
                        .collect()
                })
                .unwrap_or_default(),
        }
    }
}

#[async_trait]
impl AdminReadRangeLease for OpenraftConsensus {
    async fn read_range_lease(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> ConsensusResult<AdminReadRangeLeaseResponse> {
        let Some(store) = self.store.as_ref() else {
            return Err(ConsensusError::Message(
                "this node was built without applied state and cannot serve reads".to_owned(),
            ));
        };
        // Fence FIRST. Reading applied state without establishing that this
        // node is still the leader would let a deposed node answer from its
        // own lagging copy — and a candidate acting on that would fence a
        // leader that is perfectly healthy.
        self.raft
            .ensure_linearizable()
            .await
            .map_err(classify_read_error)?;
        let key = MetaKey::Range {
            topic_uuid,
            range_uuid,
        };
        Ok(store.with_storage(|storage| {
            let read_at_applied_index = storage.last_applied();
            match storage.state().record(&key) {
                Some(MetaValue::Range(range)) => AdminReadRangeLeaseResponse {
                    found: true,
                    range_generation: range.generation,
                    fencing_epoch: range.fencing_epoch,
                    lease: range.lease.as_ref().map(|lease| AdminLeaseView {
                        holder_node_uuid: lease.holder_node_uuid,
                        fencing_epoch: lease.fencing_epoch,
                        expires_at_ms: lease.expires_at_ms,
                    }),
                    read_at_applied_index,
                },
                // Absent and lease-less are different answers: one means the
                // range does not exist, the other means nobody leads it.
                _ => AdminReadRangeLeaseResponse {
                    found: false,
                    range_generation: 0,
                    fencing_epoch: 0,
                    lease: None,
                    read_at_applied_index,
                },
            }
        }))
    }
}

/// Linearizable transition-chain read (#240 item 5), its own trait for the
/// same reason the lease read is.
#[async_trait]
pub trait AdminReadRangeTransitions: Send + Sync {
    async fn read_range_transitions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        from_epoch: u64,
        limit: u16,
    ) -> ConsensusResult<AdminReadRangeTransitionsResponse>;
}

#[async_trait]
impl AdminReadRangeTransitions for OpenraftConsensus {
    async fn read_range_transitions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        from_epoch: u64,
        limit: u16,
    ) -> ConsensusResult<AdminReadRangeTransitionsResponse> {
        let Some(store) = self.store.as_ref() else {
            return Err(ConsensusError::Message(
                "this node was built without applied state and cannot serve reads".to_owned(),
            ));
        };
        // Fence FIRST, as every admin read does: a chain served from a
        // lagging copy could be missing its newest link, and "the record is
        // not there" is exactly the observation this evidence exists to make
        // meaningful.
        self.raft
            .ensure_linearizable()
            .await
            .map_err(classify_read_error)?;
        // The caller's maximum, capped at the page bound; zero is zero
        // (review) — a maximum is not a hint.
        let limit = usize::from(limit).min(MAX_TRANSITIONS_PER_READ);
        let key = *self
            .transition_mac_key
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        store.with_storage(|storage| {
            let read_at_applied_index = storage.last_applied();
            let state = storage.state();
            let found = matches!(
                state.record(&MetaKey::Range {
                    topic_uuid,
                    range_uuid,
                }),
                Some(MetaValue::Range(_))
            );
            let mut transitions = Vec::new();
            for record in state.range_transitions(topic_uuid, range_uuid, from_epoch, limit) {
                // Signed HERE, at the serving path, over the key the read
                // was for plus the canonical bytes the snapshot carries —
                // see RangeTransitionRecord::mac for why not in apply.
                let mac = match key {
                    Some(key) => {
                        Some(record.mac(&key, topic_uuid, range_uuid).map_err(|error| {
                            ConsensusError::Message(format!("sign transition: {error}"))
                        })?)
                    }
                    None => None,
                };
                let mut view = AdminTransitionView::from(record);
                view.mac = mac;
                transitions.push(view);
            }
            Ok(AdminReadRangeTransitionsResponse {
                found,
                transitions,
                read_at_applied_index,
            })
        })
    }
}

/// Linearizable read of a group's committed cursor on a range (#457 slice
/// 2b), its own trait for the same reason the lease and transition reads
/// are.
#[async_trait]
pub trait AdminReadGroupCursor: Send + Sync {
    async fn read_group_cursor(
        &self,
        group_uuid: Uuid,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> ConsensusResult<AdminReadGroupCursorResponse>;
}

#[async_trait]
impl AdminReadGroupCursor for OpenraftConsensus {
    async fn read_group_cursor(
        &self,
        group_uuid: Uuid,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> ConsensusResult<AdminReadGroupCursorResponse> {
        let Some(store) = self.store.as_ref() else {
            return Err(ConsensusError::Message(
                "this node was built without applied state and cannot serve reads".to_owned(),
            ));
        };
        // Fence FIRST, as every admin read does: a committed offset served
        // from a lagging copy could be behind what the group was told it
        // committed, and a consumer resuming there would replay.
        self.raft
            .ensure_linearizable()
            .await
            .map_err(classify_read_error)?;
        store.with_storage(|storage| {
            let read_at_applied_index = storage.last_applied();
            let state = storage.state();
            let group_found = matches!(
                state.record(&MetaKey::Group { group_uuid }),
                Some(MetaValue::Group(_))
            );
            let cursor = match state.record(&MetaKey::GroupCursor {
                group_uuid,
                topic_uuid,
                range_uuid,
            }) {
                Some(MetaValue::GroupCursor(record)) => Some(AdminGroupCursorView::from(record)),
                _ => None,
            };
            Ok(AdminReadGroupCursorResponse {
                group_found,
                cursor,
                read_at_applied_index,
            })
        })
    }
}

/// Linearizable read of the cluster's feature level and what each node
/// reported it runs (#634), its own trait as the other reads are.
#[async_trait]
pub trait AdminReadClusterVersions: Send + Sync {
    async fn read_cluster_versions(
        &self,
        include_nodes: bool,
    ) -> ConsensusResult<crate::transport::wire::AdminReadClusterVersionsResponse>;
}

#[async_trait]
impl AdminReadClusterVersions for OpenraftConsensus {
    async fn read_cluster_versions(
        &self,
        include_nodes: bool,
    ) -> ConsensusResult<crate::transport::wire::AdminReadClusterVersionsResponse> {
        let Some(store) = self.store.as_ref() else {
            return Err(ConsensusError::Message(
                "this node was built without applied state and cannot serve reads".to_owned(),
            ));
        };
        // Fence FIRST, as every admin read does: a raise judged on a lagging
        // copy could miss the member that joined, or the report that lags.
        self.raft
            .ensure_linearizable()
            .await
            .map_err(classify_read_error)?;
        Ok(store.with_storage(|storage| {
            let read_at_applied_index = storage.last_applied();
            let state = storage.state();
            let (versions, truncated) = if include_nodes {
                let mut versions = state.cluster_versions();
                let truncated =
                    versions.nodes.len() > crate::transport::wire::MAX_CLUSTER_VERSION_NODES;
                versions
                    .nodes
                    .truncate(crate::transport::wire::MAX_CLUSTER_VERSION_NODES);
                (versions, truncated)
            } else {
                (
                    crate::versions::ClusterVersions {
                        feature_level: state.feature_level(),
                        nodes: Vec::new(),
                    },
                    false,
                )
            };
            crate::transport::wire::AdminReadClusterVersionsResponse {
                versions,
                truncated,
                read_at_applied_index,
            }
        }))
    }
}

/// Linearizable read of the tail of attributed commands (#706), its own
/// trait as the other reads are.
#[async_trait]
pub trait AdminReadAuditTail: Send + Sync {
    async fn read_audit_tail(
        &self,
        after_index: u64,
        limit: u32,
    ) -> ConsensusResult<crate::transport::wire::AdminReadAuditTailResponse>;
}

#[async_trait]
impl AdminReadAuditTail for OpenraftConsensus {
    async fn read_audit_tail(
        &self,
        after_index: u64,
        limit: u32,
    ) -> ConsensusResult<crate::transport::wire::AdminReadAuditTailResponse> {
        let Some(store) = self.store.as_ref() else {
            return Err(ConsensusError::Message(
                "this node was built without applied state and cannot serve reads".to_owned(),
            ));
        };
        // Fence FIRST, as every admin read does: an export from a lagging
        // copy would end before the newest entries, and the next export,
        // starting where this one ended, would never ask for them again.
        self.raft
            .ensure_linearizable()
            .await
            .map_err(classify_read_error)?;
        let served_by = self.raft.metrics().borrow().id;
        // The caller's maximum, capped at the page bound; zero is zero, as
        // for the transition read.
        let limit = usize::try_from(limit)
            .unwrap_or(usize::MAX)
            .min(crate::transport::wire::MAX_AUDIT_TAIL_PER_READ);
        Ok(store.with_storage(|storage| {
            let read_at_applied_index = storage.last_applied();
            let state = storage.state();
            let mut held = 0u32;
            let mut oldest_index = None;
            for (index, _) in state.audit_tail() {
                held = held.saturating_add(1);
                oldest_index.get_or_insert(index);
            }
            let mut above = state.audit_tail_after(after_index);
            let entries = above
                .by_ref()
                .take(limit)
                .map(
                    |(apply_index, record)| crate::transport::wire::AdminAuditTailEntry::Known {
                        apply_index,
                        record: record.clone(),
                    },
                )
                .collect();
            crate::transport::wire::AdminReadAuditTailResponse {
                feature_level: state.feature_level(),
                served_by,
                held,
                oldest_index,
                truncated: above.next().is_some(),
                read_at_applied_index,
                entries,
            }
        }))
    }
}

/// Linearizable read of a range's recorded replica set (#553), its own
/// trait as the other reads are.
#[async_trait]
pub trait AdminReadRangeReplicaSet: Send + Sync {
    async fn read_range_replica_set(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> ConsensusResult<AdminReadRangeReplicaSetResponse>;
}

#[async_trait]
impl AdminReadRangeReplicaSet for OpenraftConsensus {
    async fn read_range_replica_set(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> ConsensusResult<AdminReadRangeReplicaSetResponse> {
        let Some(store) = self.store.as_ref() else {
            return Err(ConsensusError::Message(
                "this node was built without applied state and cannot serve reads".to_owned(),
            ));
        };
        // Fence FIRST, as every admin read does: a candidate checking its
        // configured set against a lagging copy could miss the change that
        // replaced it, and promote counting a majority of the old set.
        self.raft
            .ensure_linearizable()
            .await
            .map_err(classify_read_error)?;
        store.with_storage(|storage| {
            let read_at_applied_index = storage.last_applied();
            let state = storage.state();
            let range_found = matches!(
                state.record(&MetaKey::Range {
                    topic_uuid,
                    range_uuid,
                }),
                Some(MetaValue::Range(_))
            );
            Ok(AdminReadRangeReplicaSetResponse {
                range_found,
                replica_set: state
                    .range_replica_set(topic_uuid, range_uuid)
                    .map(AdminRangeReplicaSetView::from),
                read_at_applied_index,
            })
        })
    }
}

/// Linearizable read of a range's live promotion attestation (#636), its
/// own trait as the other reads are.
#[async_trait]
pub trait AdminReadPromotionAttestation: Send + Sync {
    async fn read_promotion_attestation(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> ConsensusResult<AdminReadPromotionAttestationResponse>;
}

#[async_trait]
impl AdminReadPromotionAttestation for OpenraftConsensus {
    async fn read_promotion_attestation(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> ConsensusResult<AdminReadPromotionAttestationResponse> {
        let Some(store) = self.store.as_ref() else {
            return Err(ConsensusError::Message(
                "this node was built without applied state and cannot serve reads".to_owned(),
            ));
        };
        // Fence FIRST, as every admin read does. A stale copy could still
        // show an attestation a promotion has already used; metadata would
        // refuse that promotion's report (the use is checked in apply), but
        // the candidate should not get that far on a lagging view.
        self.raft
            .ensure_linearizable()
            .await
            .map_err(classify_read_error)?;
        store.with_storage(|storage| {
            let read_at_applied_index = storage.last_applied();
            let state = storage.state();
            let range_found = matches!(
                state.record(&MetaKey::Range {
                    topic_uuid,
                    range_uuid,
                }),
                Some(MetaValue::Range(_))
            );
            Ok(AdminReadPromotionAttestationResponse {
                range_found,
                attestation: state.promotion_attestation(topic_uuid, range_uuid).cloned(),
                read_at_applied_index,
            })
        })
    }
}

/// Linearizable read of what a range's replicas confirmed, its own trait as
/// the other reads are.
#[async_trait]
pub trait AdminReadRangeReplicaPositions: Send + Sync {
    async fn read_range_replica_positions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> ConsensusResult<AdminReadRangeReplicaPositionsResponse>;
}

#[async_trait]
impl AdminReadRangeReplicaPositions for OpenraftConsensus {
    async fn read_range_replica_positions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> ConsensusResult<AdminReadRangeReplicaPositionsResponse> {
        let Some(store) = self.store.as_ref() else {
            return Err(ConsensusError::Message(
                "this node was built without applied state and cannot serve reads".to_owned(),
            ));
        };
        // Fence FIRST, as every admin read does. A lagging copy has a lower
        // mark, and a candidate that compares itself with that one could miss
        // records that were acknowledged.
        self.raft
            .ensure_linearizable()
            .await
            .map_err(classify_read_error)?;
        store.with_storage(|storage| {
            let read_at_applied_index = storage.last_applied();
            let state = storage.state();
            let range_found = matches!(
                state.record(&MetaKey::Range {
                    topic_uuid,
                    range_uuid,
                }),
                Some(MetaValue::Range(_))
            );
            Ok(AdminReadRangeReplicaPositionsResponse {
                range_found,
                feature_level: state.feature_level(),
                positions: state
                    .range_replica_positions(topic_uuid, range_uuid)
                    .cloned(),
                read_at_applied_index,
            })
        })
    }
}

/// Linearizable range-lease read, kept as its own trait so the consensus
/// façade stays the narrow propose/status interface it was.
#[async_trait]
pub trait AdminReadRangeLease: Send + Sync {
    async fn read_range_lease(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> ConsensusResult<AdminReadRangeLeaseResponse>;
}

#[async_trait]
impl AdminReadSegmentPlacement for OpenraftConsensus {
    async fn read_segment_placement(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        segment_uuid: Uuid,
        for_replication_factor: u8,
    ) -> ConsensusResult<AdminReadSegmentPlacementResponse> {
        let Some(store) = self.store.as_ref() else {
            return Err(ConsensusError::Message(
                "this node was built without applied state and cannot serve reads".to_owned(),
            ));
        };
        // Fence FIRST, exactly as the lease read does. A placement read that
        // can lag is worse than none: every command in the replacement flow is
        // a compare-and-swap against the generation this returns, so a stale
        // answer fails in a way indistinguishable from somebody else's
        // concurrent write — and the operator's correct response to those two
        // is opposite.
        self.raft
            .ensure_linearizable()
            .await
            .map_err(classify_read_error)?;
        let placement_key = MetaKey::SegmentPlacement {
            topic_uuid,
            range_uuid,
            segment_uuid,
        };
        let intent_key = MetaKey::SegmentRebalanceIntent {
            topic_uuid,
            range_uuid,
            segment_uuid,
        };
        // THE THIRD RECORD, read under the same fence as the other two. All
        // four replacement commands take `--expected-segment-generation` as
        // well as the placement generation, and returning only the placement
        // left the caller exactly where they started for the other half.
        let segment_key = MetaKey::Segment {
            topic_uuid,
            range_uuid,
            segment_uuid,
        };
        Ok(store.with_storage(|storage| {
            // BOTH under one fence. Read separately they could straddle an
            // apply, and the pairing is the whole point: a generation without
            // the intent that blocks it describes a segment that will reject
            // the very command the generation was fetched for.
            // COMPUTED HERE, under the same fence as the records. A proposal
            // derived from a different snapshot of the node set than the
            // generation it is paired with would be a placement the state
            // machine no longer agrees with — refused, and for a reason
            // nothing in the answer would explain.
            let proposal = (for_replication_factor > 0).then(|| {
                let candidates = storage.state().active_placement_candidates();
                crate::placement::select_replicas(
                    segment_uuid,
                    &candidates,
                    usize::from(for_replication_factor),
                    // The same rule `commit_segment_placement` applies, not a
                    // guess at it: distinctness is required above RF 1.
                    for_replication_factor > 1,
                )
                .map_err(|error| refusal_with_remedy(&error, &candidates, for_replication_factor))
            });
            placement_view(
                storage.state().record(&placement_key),
                storage.state().record(&intent_key),
                storage.state().record(&segment_key),
                proposal,
                storage.last_applied(),
            )
        }))
    }
}

/// The algorithm's refusal, plus the remedy for THIS refusal.
///
/// Written here rather than in the CLI because only this side knows why the
/// selection failed. The error crosses the wire as text, so a client can do no
/// better than print one remedy for every failure — and it did: it advised
/// setting failure domains even when the factor was out of range, or when
/// there were simply too few nodes. Advice that cannot work, printed
/// immediately after the real reason, is worse than no advice, because an
/// operator will try it before doubting it.
fn refusal_with_remedy(
    error: &crate::placement::PlacementError,
    candidates: &[crate::placement::PlacementCandidate],
    for_replication_factor: u8,
) -> String {
    use crate::placement::PlacementError;
    let remedy = match error {
        // Nothing about the cluster can make an out-of-range factor work.
        PlacementError::InvalidReplicationFactor(_) => {
            "Choose a replication factor within the supported range.".to_owned()
        }
        PlacementError::InsufficientEligibleNodes { requested, .. } => {
            let distinct: std::collections::BTreeSet<&str> = candidates
                .iter()
                .map(|candidate| candidate.failure_domain.as_str())
                .collect();
            // THE TWO CASES LOOK THE SAME in the error and want different
            // actions. Enough nodes but too few distinct domains is the one an
            // operator hits after building a cluster through the CLI, where
            // `register-node` leaves the domain empty — and no amount of
            // adding nodes fixes it.
            if candidates.len() >= *requested && distinct.len() < *requested {
                let blank = candidates
                    .iter()
                    .filter(|candidate| candidate.failure_domain.trim().is_empty())
                    .count();
                format!(
                    "There are {} eligible node(s) but only {} distinct failure domain(s), and a \
                     placement above RF 1 needs one per replica. {} node(s) have no domain set at \
                     all — `register-node` leaves it empty. Set one on each with \
                     `set-node-placement-attrs`, then ask again.",
                    candidates.len(),
                    distinct.len(),
                    blank
                )
            } else {
                format!(
                    "Only {} node(s) are eligible for placement — Active, with a placement weight \
                     above zero. Register or reactivate enough nodes to satisfy a factor of {}.",
                    candidates.len(),
                    for_replication_factor
                )
            }
        }
    };
    format!("{error}. {remedy}")
}

/// Shape two metadata records into the answer an operator acts on.
///
/// A free function so the mapping can be tested without standing up a Raft
/// cluster. It is small, but three of its decisions are load-bearing and none
/// is visible in the types: absent is distinct from empty, the intent is
/// reported even with no placement, and the replica order is passed through
/// untouched.
fn placement_view(
    placement: Option<&MetaValue>,
    intent: Option<&MetaValue>,
    segment: Option<&MetaValue>,
    proposal: Option<Result<Vec<Uuid>, String>>,
    read_at_applied_index: u64,
) -> AdminReadSegmentPlacementResponse {
    let segment = match segment {
        Some(MetaValue::Segment(segment)) => Some(AdminSegmentView {
            segment_generation: segment.segment_generation,
            base_offset: segment.base_offset,
            next_offset: segment.next_offset,
            content_root: segment.content_root,
            // The durable tags, not a parallel numbering — a second mapping
            // would be free to drift from the one on disk.
            state_tag: match segment.state {
                crate::state::SegmentState::SealedUnverified => 1,
                crate::state::SegmentState::Verified => 2,
                crate::state::SegmentState::Repairing => 3,
                crate::state::SegmentState::RetirePlanned => 4,
                crate::state::SegmentState::Retired => 5,
                crate::state::SegmentState::Quarantined => 6,
                crate::state::SegmentState::RetentionPlanned => 7,
                crate::state::SegmentState::RetentionExpired => 8,
            },
            sealed_by_epoch: segment.sealed_by_epoch,
        }),
        _ => None,
    };
    let rebalance_intent = match intent {
        Some(MetaValue::RebalanceIntent(intent)) => Some(AdminRebalanceIntentView {
            from_node_uuid: intent.from_node_uuid,
            to_node_uuid: intent.to_node_uuid,
            placement_generation_at_proposal: intent.placement_generation_at_proposal,
        }),
        _ => None,
    };
    match placement {
        Some(MetaValue::SegmentPlacement(placement)) => AdminReadSegmentPlacementResponse {
            found: true,
            generation: placement.generation,
            declared_replication_factor: placement.declared_replication_factor,
            // NOT sorted, NOT deduplicated. `commit_segment_placement` compares
            // proposals positionally against the rendezvous result, so any
            // tidying here would hand back a list that cannot be resubmitted.
            replica_nodes: placement.replica_nodes.clone(),
            rebalance_intent,
            segment,
            proposal,
            read_at_applied_index,
        },
        // Absent is not "committed but empty". A caller proposing a FIRST
        // placement passes no expected generation at all, and reporting 0 for
        // both cases would leave them unable to tell which they are looking at
        // — the two need different commands.
        _ => AdminReadSegmentPlacementResponse {
            found: false,
            generation: 0,
            declared_replication_factor: 0,
            replica_nodes: Vec::new(),
            // Reported even with no placement. An intent without one is a
            // segment that will refuse the first placement proposal, and an
            // operator told only "not found" would retry it forever.
            rebalance_intent,
            segment,
            proposal,
            read_at_applied_index,
        },
    }
}

/// Linearizable segment-placement read, kept as its own trait for the same
/// reason as the lease read: the consensus facade stays a narrow
/// propose/status interface.
#[async_trait]
pub trait AdminReadSegmentPlacement: Send + Sync {
    async fn read_segment_placement(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        segment_uuid: Uuid,
        for_replication_factor: u8,
    ) -> ConsensusResult<AdminReadSegmentPlacementResponse>;
}

#[async_trait]
impl Consensus for OpenraftConsensus {
    async fn propose(&self, command: MetadataCommand) -> ConsensusResult<CommitReceipt> {
        // A raise the metadata members must all implement is judged on
        // their own answers first (#706).
        //
        // Looked at through the wrapper (#706): from level 9 an operator's
        // later raise is attributed like any audited command, and must be
        // judged on the members exactly as a bare one is.
        if let MetadataCommand::SetFeatureLevel { feature_level, .. } = command.subject() {
            // A level above this build's is never proposed (#743). In the
            // log it would be applied by this leader as a refusal to
            // continue: the entry would stop this node's own Raft engine,
            // and every voter on this release with it.
            if *feature_level > crate::command::SUPPORTED_FEATURE_LEVEL {
                return Err(ConsensusError::Refused(format!(
                    "feature level {feature_level} is above the highest level this node \
                     supports ({}); nothing was proposed and the log is unchanged. Run \
                     the metadata tier on a release that supports level {feature_level}, \
                     then raise it",
                    crate::command::SUPPORTED_FEATURE_LEVEL
                )));
            }
            self.judge_members_for(*feature_level).await?;
        }
        // The feature gate (#554), judged before the command is replicated.
        // `SetFeatureLevel` is the one command not held back, because it is
        // how the gate opens.
        //
        // Judged in EVERY role, not only the leader's (review): a role read
        // before `client_write` is a race - a follower that skipped the gate
        // can be elected before the write lands and append the command
        // unchecked. What makes any role safe is that the level only rises,
        // so every applied view is a lower bound on it: a view at or above
        // `needed` proves the command enabled whoever this node is by the
        // time it writes, and nothing short of that reaches `client_write`.
        // Below it, a leader refuses; a follower, whose view may simply lag,
        // sends the caller to the leader to be judged there.
        if !matches!(command, MetadataCommand::SetFeatureLevel { .. }) {
            let needed = command.feature_level();
            if needed > crate::command::BASELINE_FEATURE_LEVEL {
                // A façade without applied state cannot see the level, and
                // a gate it cannot judge is closed (review).
                let Some(store) = self.store.as_ref() else {
                    return Err(ConsensusError::Message(format!(
                        "this node was built without applied state, so it cannot tell whether \
                         feature level {needed} is enabled; the command is refused"
                    )));
                };
                let enabled = store.with_storage(|storage| storage.state().feature_level());
                if needed > enabled {
                    let metrics = self.raft.metrics().borrow().clone();
                    if metrics.state == ServerState::Leader {
                        return Err(ConsensusError::FeatureNotEnabled { needed, enabled });
                    }
                    return Err(ConsensusError::NotLeader {
                        leader: metrics.current_leader.map(MetaNodeId),
                    });
                }
            }
        }
        // A lease longer than the ceiling is refused first: the clock-skew
        // tolerance below grows with the lease asked for, so an unbounded
        // lease would make that tolerance unbounded too.
        if let Some(why) = command.lease_duration_refusal() {
            return Err(ConsensusError::Refused(why));
        }
        // A lease deadline is built from the proposer's clock, and the lease
        // agent compares it with its own: a proposer whose clock is far from
        // the leader's would steal or poison a lease. Refuse it BEFORE it is
        // replicated, so it never reaches the log (#555).
        //
        // Only the LEADER judges. A follower's clock may differ from the
        // proposer's by more than the bound while the leader's does not, and a
        // `ClockSkew` from a follower is not a redirect: the client would keep
        // retrying the follower instead of reaching the leader.
        //
        // And a lease command reaches `client_write` ONLY through a node that
        // judged it as leader. A follower used to pass it on to
        // `client_write` unjudged, trusting that call to redirect - but if
        // the follower won an election in between, `client_write` accepted it
        // as the new leader, and an hour-skewed proposer that hit that window
        // could steal or poison a lease (review of #566). A non-leader now
        // redirects lease commands itself; a leader that loses office after
        // judging is refused by `client_write`, which cannot append once it
        // is not the leader.
        //
        // And only a NEW request is judged. A retry whose timestamp has aged
        // past the bound since the original committed must still get the
        // original's answer, not a skew error about a request that succeeded
        // - and it gets it HERE, read from the dedup table and returned,
        // never passed on to `client_write` (review of #566): between a
        // check that found it and the write, other commands can evict it
        // from the full table, and the stale command would then be applied
        // as new, past the very bound this exists to enforce.
        if let Some(skew) = command.lease_clock_skew(self.leader_now_ms()) {
            let metrics = self.raft.metrics().borrow().clone();
            if metrics.state != ServerState::Leader {
                return Err(ConsensusError::NotLeader {
                    leader: metrics.current_leader.map(MetaNodeId),
                });
            }
            if !skew.is_within_bound() {
                if let Some(receipt) = self.applied_receipt(skew.request_id) {
                    return Ok(receipt);
                }
                let (skew_ms, bound_ms) = (skew.skew_ms, skew.bound_ms);
                return Err(match skew.accepts_a_loss {
                    true => ConsensusError::AcceptanceClockSkew { skew_ms, bound_ms },
                    false => ConsensusError::ClockSkew { skew_ms, bound_ms },
                });
            }
        }
        if let Some(refusal) = self.judge_group_room(&command).await? {
            return Ok(refusal);
        }
        // The last check before the log, whatever built the command: one the
        // log cannot encode is a refused request. Past this point the same
        // encode error is a failed append, which stops this node's Raft
        // engine and leaves the cluster to elect another leader (review of
        // #1014).
        if let Err(error) = crate::storage::log::check_command_fits(&command) {
            return Err(ConsensusError::Refused(format!(
                "the request cannot be written to the metadata log ({error}); nothing was \
                 proposed"
            )));
        }
        let response = self
            .raft
            .client_write(command)
            .await
            .map_err(classify_write_error)?;
        let log_id = response.log_id;
        let meta_index = to_meta_index(log_id.index);
        let bytes = response.data;
        let decoded = MetadataResponse::decode(&bytes)
            .map_err(|error| ConsensusError::Message(error.to_string()))?;
        Ok(CommitReceipt {
            log_id: WireLogId {
                term: log_id.leader_id.term,
                index: meta_index,
            },
            response: decoded,
        })
    }

    async fn status(&self) -> ConsensusResult<AdminStatusResponse> {
        let metrics = self.raft.metrics().borrow().clone();
        let membership = membership_to_meta(metrics.membership_config.membership())
            .map_err(|error| ConsensusError::Message(error.to_string()))?;
        let last_applied = metrics.last_applied.map(|id| WireLogId {
            term: id.leader_id.term,
            index: to_meta_index(id.index),
        });
        Ok(AdminStatusResponse {
            node_id: MetaNodeId(metrics.id),
            current_term: metrics.current_term,
            vote: vote_to_hard_state(&metrics.vote),
            current_leader: metrics.current_leader.map(MetaNodeId),
            server_state: format!("{:?}", metrics.state),
            last_applied,
            membership,
        })
    }

    async fn read_index(&self) -> ConsensusResult<ReadFence> {
        self.raft
            .ensure_linearizable()
            .await
            .map_err(classify_read_error)?;
        let metrics = self.raft.metrics().borrow().clone();
        Ok(ReadFence {
            term: metrics.current_term,
            last_applied: metrics.last_applied.map(|id| WireLogId {
                term: id.leader_id.term,
                index: to_meta_index(id.index),
            }),
        })
    }
}

/// Whether a node exports group cursors (#571, review of #574): a leader
/// whose quorum acknowledged it within an election timeout. A leader past
/// that may already have been replaced while it still reports itself
/// Leader; a follower's copy may stand above a cursor committed backwards.
fn exports_cursors(
    state: ServerState,
    millis_since_quorum_ack: Option<u64>,
    election_timeout_min_ms: u64,
) -> bool {
    state == ServerState::Leader
        && millis_since_quorum_ack.is_some_and(|ms| ms <= election_timeout_min_ms)
}

/// Carry [`ConsensusError::NotLeader`] across into the transport layer instead
/// of flattening it to prose.
///
/// This is the second place the redirect used to be lost. Classifying the
/// openraft error correctly is useless if the very next `map_err` turns it back
/// into a string, which is what `TransportError::Protocol(error.to_string())`
/// did at every one of these call sites.
fn to_transport_error(error: ConsensusError) -> TransportError {
    match error {
        ConsensusError::NotLeader { leader } => TransportError::NotLeader {
            message: ConsensusError::NotLeader { leader }.to_string(),
            leader,
        },
        // Refused before anything was proposed: the edge record says
        // "refused", not "outcome unknown".
        refused @ (ConsensusError::MembersNotReady { .. } | ConsensusError::Refused(_)) => {
            TransportError::Refused(refused.to_string())
        }
        other => TransportError::Protocol(other.to_string()),
    }
}

#[async_trait]
impl AdminHandler for OpenraftConsensus {
    async fn read_range_lease(
        &self,
        request: crate::transport::wire::AdminReadRangeLeaseRequest,
    ) -> TransportResult<AdminReadRangeLeaseResponse> {
        AdminReadRangeLease::read_range_lease(self, request.topic_uuid, request.range_uuid)
            .await
            .map_err(to_transport_error)
    }

    async fn read_range_transitions(
        &self,
        request: crate::transport::wire::AdminReadRangeTransitionsRequest,
    ) -> TransportResult<AdminReadRangeTransitionsResponse> {
        AdminReadRangeTransitions::read_range_transitions(
            self,
            request.topic_uuid,
            request.range_uuid,
            request.from_epoch,
            request.limit,
        )
        .await
        .map_err(to_transport_error)
    }

    async fn read_group_cursor(
        &self,
        request: crate::transport::wire::AdminReadGroupCursorRequest,
    ) -> TransportResult<AdminReadGroupCursorResponse> {
        AdminReadGroupCursor::read_group_cursor(
            self,
            request.group_uuid,
            request.topic_uuid,
            request.range_uuid,
        )
        .await
        .map_err(to_transport_error)
    }

    async fn read_range_replica_set(
        &self,
        request: crate::transport::wire::AdminReadRangeReplicaSetRequest,
    ) -> TransportResult<AdminReadRangeReplicaSetResponse> {
        AdminReadRangeReplicaSet::read_range_replica_set(
            self,
            request.topic_uuid,
            request.range_uuid,
        )
        .await
        .map_err(to_transport_error)
    }

    async fn read_promotion_attestation(
        &self,
        request: crate::transport::wire::AdminReadPromotionAttestationRequest,
    ) -> TransportResult<AdminReadPromotionAttestationResponse> {
        AdminReadPromotionAttestation::read_promotion_attestation(
            self,
            request.topic_uuid,
            request.range_uuid,
        )
        .await
        .map_err(to_transport_error)
    }

    async fn read_range_replica_positions(
        &self,
        request: crate::transport::wire::AdminReadRangeReplicaPositionsRequest,
    ) -> TransportResult<AdminReadRangeReplicaPositionsResponse> {
        AdminReadRangeReplicaPositions::read_range_replica_positions(
            self,
            request.topic_uuid,
            request.range_uuid,
        )
        .await
        .map_err(to_transport_error)
    }

    async fn read_cluster_versions(
        &self,
        request: crate::transport::wire::AdminReadClusterVersionsRequest,
    ) -> TransportResult<crate::transport::wire::AdminReadClusterVersionsResponse> {
        AdminReadClusterVersions::read_cluster_versions(self, request.include_nodes)
            .await
            .map_err(to_transport_error)
    }

    async fn read_audit_tail(
        &self,
        request: crate::transport::wire::AdminReadAuditTailRequest,
    ) -> TransportResult<crate::transport::wire::AdminReadAuditTailResponse> {
        AdminReadAuditTail::read_audit_tail(self, request.after_index, request.limit)
            .await
            .map_err(to_transport_error)
    }

    async fn read_segment_placement(
        &self,
        request: crate::transport::wire::AdminReadSegmentPlacementRequest,
    ) -> TransportResult<AdminReadSegmentPlacementResponse> {
        AdminReadSegmentPlacement::read_segment_placement(
            self,
            request.topic_uuid,
            request.range_uuid,
            request.segment_uuid,
            request.for_replication_factor,
        )
        .await
        .map_err(to_transport_error)
    }

    async fn backup(&self) -> TransportResult<AdminBackupResponse> {
        let Some(store) = self.store.clone() else {
            return Err(TransportError::Refused(
                "this node was built without applied state and has nothing to back up".to_owned(),
            ));
        };
        // Before anything else, so that a node that does not lead sends the
        // client on, whatever is configured there. And a former leader that
        // has not heard of the next one finds no majority: it must not call
        // what it has the state of now.
        self.membership_fence()
            .await
            .map_err(|error| match error {
                redirect @ ConsensusError::NotLeader { .. } => redirect,
                error => ConsensusError::Refused(format!(
                    "this node could not make sure that it still leads, so no backup was \
                     written: {error}"
                )),
            })
            .map_err(to_transport_error)?;
        let node_id = self.raft.metrics().borrow().id;
        self.backups
            .take(store, node_id)
            .await
            .map_err(to_transport_error)
    }

    async fn status(&self) -> TransportResult<AdminStatusResponse> {
        Consensus::status(self).await.map_err(to_transport_error)
    }

    async fn propose_as(
        &self,
        command: MetadataCommand,
        caller: &ProposalCaller,
    ) -> TransportResult<AdminProposeResponse> {
        let command = self
            .attribute(command, caller)
            .map_err(to_transport_error)?;
        AdminHandler::propose(self, command).await
    }

    async fn propose(&self, command: MetadataCommand) -> TransportResult<AdminProposeResponse> {
        let receipt = Consensus::propose(self, command)
            .await
            .map_err(to_transport_error)?;
        Ok(AdminProposeResponse {
            log_id: receipt.log_id,
            response: receipt.response,
        })
    }

    async fn init(&self, members: Vec<u64>) -> TransportResult<AdminMembershipResponse> {
        let members: std::collections::BTreeSet<u64> = members.into_iter().collect();
        // NOT classified as a possible redirect, and that is correct rather
        // than an oversight: `InitializeError` has only `NotAllowed` and
        // `NotInMembers`. Bootstrap is valid solely on an uninitialised node,
        // so there is no leader for it to be forwarded to — a redirect here
        // would be an invented answer.
        self.raft
            .initialize(members)
            .await
            .map_err(|error| TransportError::Protocol(error.to_string()))?;
        // `initialize` returns once the membership is accepted by the engine,
        // but metrics are published to their watch channel asynchronously —
        // so reading them immediately can still observe the pre-init state, in
        // which a node has NO membership at all. Answering a successful init
        // with "voters: []" tells the operator their bootstrap did nothing.
        //
        // The race is wide open on a single-node group, where `initialize`
        // needs no peer round trip and returns almost instantly; it is why the
        // co-located scenario (#215), the only one that bootstraps one member,
        // was the one that failed.
        self.awaited_membership().await
    }

    async fn add_learner(&self, node_id: u64) -> TransportResult<AdminMembershipResponse> {
        Ok(self.add_learner_logged(node_id).await?.response)
    }

    async fn change_membership(
        &self,
        voters: Vec<u64>,
        retain_removed_as_learners: bool,
    ) -> TransportResult<AdminMembershipResponse> {
        Ok(self
            .change_membership_logged(voters, retain_removed_as_learners)
            .await?
            .response)
    }

    async fn cluster_change_as(
        &self,
        change: AdminClusterChange,
        request_id: Option<Uuid>,
        caller: &ProposalCaller,
    ) -> Result<ClusterChangeDone, ClusterChangeFailed> {
        use crate::command::MembershipChange;
        match &change {
            AdminClusterChange::Init(_) => {}
            AdminClusterChange::AddLearner(request) => {
                self.refuse_learner_past_the_bound(request.node_id)?;
            }
            AdminClusterChange::ChangeMembership(request) => {
                let voters = request.voters.iter().copied().collect();
                self.refuse_learners_past_the_entry(&voters, request.retain_removed_as_learners)?;
            }
        }
        // Who asked is committed before the change starts (#706, level 10).
        // A bootstrap has none: it runs before any level exists.
        let intent = match &change {
            AdminClusterChange::Init(_) => None,
            AdminClusterChange::AddLearner(request) => Some(MembershipChange::AddLearner {
                node_id: request.node_id,
            }),
            // The voters as Raft will apply them, a sorted set: recorded in
            // the client's order, a retry that orders them differently would
            // read as a different change (review of #1014).
            AdminClusterChange::ChangeMembership(request) => {
                let voters: std::collections::BTreeSet<u64> =
                    request.voters.iter().copied().collect();
                Some(MembershipChange::ChangeMembership {
                    voters: voters.into_iter().collect(),
                    retain_removed_as_learners: request.retain_removed_as_learners,
                })
            }
        };
        let intent_log_index = match intent {
            Some(intent) => {
                self.record_membership_intent(intent, request_id, caller)
                    .await?
            }
            None => None,
        };
        match AdminHandler::cluster_change(self, change).await {
            Ok(mut done) => {
                done.intent_log_index = intent_log_index;
                Ok(done)
            }
            // The intent stays in the log: the endpoint's record of the
            // failure names it, or nothing joins the two (review of #1014).
            Err(error) => Err(ClusterChangeFailed {
                error,
                intent_log_index,
            }),
        }
    }

    async fn cluster_change(
        &self,
        change: AdminClusterChange,
    ) -> TransportResult<ClusterChangeDone> {
        match change {
            AdminClusterChange::Init(request) => {
                let response = self.init(request.members).await?;
                // `initialize` answers with no log id, but the entry it
                // appends always has the default one (term 0, index 0):
                // named directly, not read back from the metrics, where a
                // membership change committed since would show instead
                // (review of #998).
                Ok(ClusterChangeDone {
                    response,
                    log_id: Some(audit_log_id(openraft::LogId::default())),
                    intent_log_index: None,
                })
            }
            AdminClusterChange::AddLearner(request) => {
                self.add_learner_logged(request.node_id).await
            }
            AdminClusterChange::ChangeMembership(request) => {
                self.change_membership_logged(request.voters, request.retain_removed_as_learners)
                    .await
            }
        }
    }
}

/// A Raft log id as the audit records name it (#706): the metadata log index
/// (openraft's plus one, as the applied records count it) and the term.
fn audit_log_id(log_id: openraft::LogId<NodeId>) -> WireLogId {
    WireLogId {
        term: log_id.leader_id.term,
        index: to_meta_index(log_id.index),
    }
}

/// The most metadata members (voters and learners) `add-learner` grows the
/// group to. A membership entry holds [`MAX_MEMBERSHIP_NODES`]; one more is an
/// encode error inside the append, which stops the leader's Raft engine
/// (review of #1014). Half of it, because requests that arrive together are
/// each judged on the membership before any of them commits.
///
/// [`MAX_MEMBERSHIP_NODES`]: crate::storage::log::MAX_MEMBERSHIP_NODES
const MAX_METADATA_MEMBERS: usize = crate::storage::log::MAX_MEMBERSHIP_NODES / 2;

/// Why learner `node_id` is not added to a group of `members`, if it is not.
/// A node that is already a member adds nothing, so it is never refused.
fn learner_past_the_bound(
    node_id: NodeId,
    members: &std::collections::BTreeSet<NodeId>,
) -> Option<String> {
    (members.len() >= MAX_METADATA_MEMBERS && !members.contains(&node_id)).then(|| {
        format!(
            "add_learner was not started: the group has {} members and takes no new one from {} \
             on. Membership is unchanged. Make room for node {node_id}: vtopctl meta \
             change-membership drops a voter its list leaves out; make a learner a voter first",
            members.len(),
            MAX_METADATA_MEMBERS
        )
    })
}

/// Why the voters of a group of `members` are not changed to `voters` with the
/// removed ones kept as learners, if they are not. A membership entry holds
/// [`MAX_MEMBERSHIP_NODES`] learners. A change adds no member, so it may use all
/// of that.
///
/// [`MAX_MEMBERSHIP_NODES`]: crate::storage::log::MAX_MEMBERSHIP_NODES
fn learners_past_the_entry(
    voters: &std::collections::BTreeSet<NodeId>,
    members: &std::collections::BTreeSet<NodeId>,
) -> Option<String> {
    let most = crate::storage::log::MAX_MEMBERSHIP_NODES;
    let learners = members.difference(voters).count();
    (learners > most).then(|| {
        format!(
            "change_membership was not started: it would leave {learners} learners, and a \
             membership entry holds {most}. Membership is unchanged. Without \
             --retain-removed-as-learners the removed voters leave the group"
        )
    })
}

impl OpenraftConsensus {
    /// Refuse what `judge` has a reason against, with the members of the group.
    /// Only the leader judges: a follower redirects the request.
    fn refuse_by_the_members(
        &self,
        judge: impl FnOnce(&std::collections::BTreeSet<NodeId>) -> Option<String>,
    ) -> TransportResult<()> {
        let metrics = self.raft.metrics().borrow().clone();
        if metrics.state != ServerState::Leader {
            return Ok(());
        }
        let membership = metrics.membership_config.membership();
        let members = membership
            .voter_ids()
            .chain(membership.learner_ids())
            .collect();
        match judge(&members) {
            Some(why) => Err(TransportError::Refused(why)),
            None => Ok(()),
        }
    }

    /// Refuse a learner the membership entry may have no room for.
    fn refuse_learner_past_the_bound(&self, node_id: NodeId) -> TransportResult<()> {
        self.refuse_by_the_members(|members| learner_past_the_bound(node_id, members))
    }

    /// Refuse a change that keeps more learners than the membership entry holds.
    fn refuse_learners_past_the_entry(
        &self,
        voters: &std::collections::BTreeSet<NodeId>,
        retain_removed_as_learners: bool,
    ) -> TransportResult<()> {
        if !retain_removed_as_learners {
            return Ok(());
        }
        self.refuse_by_the_members(|members| learners_past_the_entry(voters, members))
    }

    /// Add a learner, and say which membership entry did it (#706).
    async fn add_learner_logged(&self, node_id: u64) -> TransportResult<ClusterChangeDone> {
        self.refuse_learner_past_the_bound(node_id)?;
        // A membership change is a WRITE and redirects like any other. This
        // flattened to a protocol error until now, so `vtopctl meta add-learner`
        // against a follower failed outright while `propose` against the same
        // node was quietly redirected — the inconsistency being invisible
        // because both look like "the command failed" from the outside.
        let written = self
            .raft
            .add_learner(node_id, openraft::EmptyNode {}, true)
            .await
            .map_err(|error| to_transport_error(classify_write_error(error)))?;
        Ok(ClusterChangeDone {
            response: self.current_membership()?,
            log_id: Some(audit_log_id(written.log_id)),
            intent_log_index: None,
        })
    }

    /// Change the voters, and say which membership entry did it (#706): the
    /// last one, which holds the new voter set alone; a joint change writes
    /// the joint configuration before it.
    async fn change_membership_logged(
        &self,
        voters: Vec<u64>,
        retain_removed_as_learners: bool,
    ) -> TransportResult<ClusterChangeDone> {
        let voters: std::collections::BTreeSet<u64> = voters.into_iter().collect();
        self.refuse_learners_past_the_entry(&voters, retain_removed_as_learners)?;
        // Same as `add_learner`: a write, and a redirect is the answer a
        // follower owes the caller.
        let written = self
            .raft
            .change_membership(voters, retain_removed_as_learners)
            .await
            .map_err(|error| to_transport_error(classify_write_error(error)))?;
        Ok(ClusterChangeDone {
            response: self.current_membership()?,
            log_id: Some(audit_log_id(written.log_id)),
            intent_log_index: None,
        })
    }
}

impl OpenraftConsensus {
    fn current_membership(&self) -> TransportResult<AdminMembershipResponse> {
        let metrics = self.raft.metrics().borrow().clone();
        let membership = membership_to_meta(metrics.membership_config.membership())
            .map_err(|error| TransportError::Protocol(error.to_string()))?;
        Ok(AdminMembershipResponse { membership })
    }

    /// [`Self::current_membership`], but waits for the metrics watch to publish
    /// a membership that has voters.
    ///
    /// Bounded, and on expiry it returns whatever it last saw rather than
    /// failing: the caller's operation already succeeded, so turning a slow
    /// metrics publish into an error would report a failure that did not
    /// happen. An empty answer after the wait is still truthful — it says the
    /// node has not published a membership yet.
    async fn awaited_membership(&self) -> TransportResult<AdminMembershipResponse> {
        let mut metrics = self.raft.metrics();
        let deadline =
            tokio::time::Instant::now() + std::time::Duration::from_millis(MEMBERSHIP_PUBLISH_MS);
        loop {
            let current = self.current_membership()?;
            if !current.membership.voters.is_empty() {
                return Ok(current);
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Ok(current);
            }
            match tokio::time::timeout(remaining, metrics.changed()).await {
                // A new value was published — re-read it.
                Ok(Ok(())) => continue,
                // Channel closed (the raft core is gone) or the wait expired.
                // Either way, report what we last saw rather than inventing an
                // error for an operation that already succeeded.
                Ok(Err(_)) | Err(_) => return Ok(current),
            }
        }
    }
}

/// How long an admin `init` waits for the metrics watch to publish the
/// membership it just established. Generous relative to a local watch send
/// (microseconds) and short relative to any admin RPC timeout.
const MEMBERSHIP_PUBLISH_MS: u64 = 2_000;

#[cfg(test)]
mod tests {
    use super::*;

    /// Review of #1014: a membership entry that does not encode stops the
    /// leader's Raft engine, so `add-learner` stops well below what the entry
    /// holds, and re-adding a member is never refused for room.
    #[test]
    fn a_learner_past_the_member_bound_is_refused_and_a_known_one_is_not() {
        let members = |count: u64| (1..=count).collect::<std::collections::BTreeSet<NodeId>>();
        let bound = MAX_METADATA_MEMBERS as u64;
        assert_eq!(learner_past_the_bound(9_999, &members(3)), None);
        assert_eq!(learner_past_the_bound(9_999, &members(bound - 1)), None);
        let why = learner_past_the_bound(9_999, &members(bound)).expect("refused at the bound");
        assert!(why.contains("Membership is unchanged"), "{why}");
        assert!(why.contains("node 9999"), "{why}");
        assert_eq!(learner_past_the_bound(1, &members(bound)), None);
        // With the largest numbers it reaches the operator whole.
        let why = learner_past_the_bound(u64::MAX, &members(9_999)).expect("far too many");
        assert!(why.len() <= crate::command::MAX_ERROR_DETAIL_BYTES, "{why}");

        let entry = |learners: usize| crate::storage::log::MetaMembership {
            voters: vec![MetaNodeId(1)],
            learners: (0..learners as u64)
                .map(|id| (MetaNodeId(id + 2), String::new()))
                .collect(),
            joint_outgoing: None,
        };
        assert!(entry(MAX_METADATA_MEMBERS).encode().is_ok());
        assert!(
            entry(crate::storage::log::MAX_MEMBERSHIP_NODES + 1)
                .encode()
                .is_err(),
            "the entry has a bound this one must stay under"
        );
    }

    /// Removed voters that are kept become learners, and the entry holds only so
    /// many of them.
    #[test]
    fn a_change_that_keeps_more_learners_than_the_entry_holds_is_refused() {
        let most = crate::storage::log::MAX_MEMBERSHIP_NODES as u64;
        let ids = |count: u64| (1..=count).collect::<std::collections::BTreeSet<NodeId>>();
        assert_eq!(learners_past_the_entry(&ids(1), &ids(3)), None);
        assert_eq!(learners_past_the_entry(&ids(2), &ids(most + 2)), None);
        let why = learners_past_the_entry(&ids(2), &ids(most + 3)).expect("one too many");
        assert!(why.contains("1025 learners"), "{why}");
        assert!(why.contains("Membership is unchanged"), "{why}");
        let why = learners_past_the_entry(&ids(1), &ids(9_999)).expect("far too many");
        assert!(why.len() <= crate::command::MAX_ERROR_DETAIL_BYTES, "{why}");
    }

    fn forward_to(node: u64) -> openraft::error::ForwardToLeader<NodeId, openraft::EmptyNode> {
        openraft::error::ForwardToLeader {
            leader_id: Some(node),
            leader_node: Some(openraft::EmptyNode {}),
        }
    }

    /// A write refused for want of leadership classifies as a REDIRECT, not as
    /// a generic protocol failure.
    ///
    /// This is the server half of #292, and the half a transport test cannot
    /// see: those drive a stub handler, so flattening the classification here
    /// leaves them passing while every real membership change against a
    /// follower fails. `add_learner` and `change_membership` both route through
    /// this function, and both flattened until now — so `meta add-learner`
    /// against a follower failed outright while `propose` against the same node
    /// was quietly redirected.
    /// Review of #574: only a leader in recent contact with its quorum
    /// exports cursors - not a follower, and not a former leader cut off
    /// past an election timeout, which still reports itself Leader.
    #[test]
    fn only_a_leader_with_its_quorum_exports_cursors() {
        assert!(exports_cursors(ServerState::Leader, Some(50), 300));
        assert!(!exports_cursors(ServerState::Leader, Some(301), 300));
        assert!(!exports_cursors(ServerState::Leader, None, 300));
        assert!(!exports_cursors(ServerState::Follower, Some(0), 300));
    }

    #[test]
    fn a_write_refused_for_leadership_classifies_as_a_redirect() {
        let error = openraft::error::RaftError::APIError(
            openraft::error::ClientWriteError::ForwardToLeader(forward_to(7)),
        );
        match classify_write_error(error) {
            ConsensusError::NotLeader { leader } => assert_eq!(leader, Some(MetaNodeId(7))),
            other => panic!("expected a redirect, got {other:?}"),
        }
    }

    /// A linearizable READ refused for the same reason classifies the same way.
    #[test]
    fn a_read_refused_for_leadership_classifies_as_a_redirect() {
        let error = openraft::error::RaftError::APIError(
            openraft::error::CheckIsLeaderError::ForwardToLeader(forward_to(3)),
        );
        match classify_read_error(error) {
            ConsensusError::NotLeader { leader } => assert_eq!(leader, Some(MetaNodeId(3))),
            other => panic!("expected a redirect, got {other:?}"),
        }
    }

    /// Everything else stays a plain message.
    ///
    /// The classifier must not turn unrelated failures into redirects: a client
    /// told to ask someone else about a problem that is not about leadership
    /// would rotate through every candidate collecting the same error, and
    /// report the last one instead of the real first one.
    #[test]
    fn an_unrelated_failure_is_not_reported_as_a_redirect() {
        let error: openraft::error::RaftError<
            NodeId,
            openraft::error::ClientWriteError<NodeId, openraft::EmptyNode>,
        > = openraft::error::RaftError::APIError(
            openraft::error::ClientWriteError::ChangeMembershipError(
                openraft::error::ChangeMembershipError::EmptyMembership(
                    openraft::error::EmptyMembership {},
                ),
            ),
        );
        assert!(matches!(
            classify_write_error(error),
            ConsensusError::Message(_)
        ));
    }

    /// A client goes to another voter when this one's core has stopped or has
    /// no quorum, and can tell only by the text (#727): openraft's words, as
    /// they leave this node. A refusal that every voter would give is not
    /// one of them.
    #[test]
    fn a_node_that_cannot_serve_is_recognized_by_what_it_says() {
        use openraft::error::{CheckIsLeaderError, Fatal, QuorumNotEnough, RaftError};
        use openraft::{AnyError, StorageError, StorageIOError};

        type ReadError = RaftError<NodeId, CheckIsLeaderError<NodeId, openraft::EmptyNode>>;
        let disk = || AnyError::error("no space left on device");
        let storage = [
            StorageIOError::write_logs(disk()),
            StorageIOError::write_vote(disk()),
            StorageIOError::read_logs(disk()),
            StorageIOError::write_snapshot(None, disk()),
        ]
        .map(|source| Fatal::StorageError(StorageError::IO { source }));
        let mut unable: Vec<ReadError> = storage.map(RaftError::Fatal).into();
        unable.push(RaftError::Fatal(Fatal::Panicked));
        unable.push(RaftError::Fatal(Fatal::Stopped));
        unable.push(RaftError::APIError(CheckIsLeaderError::QuorumNotEnough(
            QuorumNotEnough {
                cluster: "voters:[{1,2,3}]".to_owned(),
                got: [1].into(),
            },
        )));
        for error in unable {
            let said = to_transport_error(classify_read_error(error)).to_string();
            assert!(stopped_or_without_quorum(&said), "{said}");
        }
        for refusal in [
            ConsensusError::FeatureNotEnabled {
                needed: 9,
                enabled: 8,
            },
            ConsensusError::ClockSkew {
                skew_ms: 9_000,
                bound_ms: 1_000,
            },
            ConsensusError::AcceptanceClockSkew {
                skew_ms: 9_000,
                bound_ms: 6_000,
            },
            ConsensusError::Refused("the lease is too long".to_owned()),
        ] {
            let said = to_transport_error(refusal).to_string();
            assert!(!stopped_or_without_quorum(&said), "{said}");
        }
    }

    /// #727: only a request that is too old may be made again by itself. A
    /// clock that is ahead does not come right by waiting, and no other refusal
    /// may be taken for age, also not one worded differently by another
    /// release: the caller then gets the refusal, as it did before.
    #[test]
    fn only_a_request_from_the_past_is_told_apart_as_too_old() {
        let skewed = |skew_ms| ConsensusError::ClockSkew {
            skew_ms,
            bound_ms: 1_000,
        };
        let said = |refusal| to_transport_error(refusal).to_string();
        assert!(refused_as_behind(&said(skewed(-1_001))));
        let acceptance = |skew_ms| ConsensusError::AcceptanceClockSkew {
            skew_ms,
            bound_ms: 6_000,
        };
        assert!(refused_as_behind(&said(acceptance(-6_001))));
        // What v0.10.4 to v0.12.5 send, word for word.
        assert!(refused_as_behind(
            "lease request refused: this node's clock is 1001 ms behind the metadata leader's, \
             more than the 1000 ms tolerated for this lease; fix the node's clock (NTP) before \
             it can hold a range"
        ));
        for other in [
            said(skewed(1_001)),
            said(acceptance(6_001)),
            said(ConsensusError::Refused("the lease is too long".to_owned())),
            said(ConsensusError::FeatureNotEnabled {
                needed: 9,
                enabled: 8,
            }),
            "refused: the clock of this node is 1001 ms behind the metadata leader's".to_owned(),
            String::new(),
        ] {
            assert!(!refused_as_behind(&other), "{other}");
        }
    }

    /// The redirect survives the hop into the transport layer.
    ///
    /// Classifying correctly and then rebuilding the error as a generic
    /// protocol failure one line later is exactly how this was lost the first
    /// time, so the conversion is pinned separately from the classification.
    #[test]
    fn the_redirect_survives_conversion_into_a_transport_error() {
        let converted = to_transport_error(ConsensusError::NotLeader {
            leader: Some(MetaNodeId(5)),
        });
        match converted {
            TransportError::NotLeader { leader, .. } => assert_eq!(leader, Some(MetaNodeId(5))),
            other => panic!("expected a transport-level redirect, got {other}"),
        }
    }

    /// A committed placement is reported with its order and its declared
    /// factor intact, and the factor is NOT inferred from the list length.
    ///
    /// Those two differ on purpose during a move — the list runs at RF + 1
    /// while a rebalance is open — so a view that derived one from the other
    /// would report the target as 3 mid-move and send an operator to
    /// commit-segment-placement with the wrong number.
    #[test]
    fn a_committed_placement_reports_its_order_and_its_declared_factor() {
        let placement = MetaValue::SegmentPlacement(crate::state::SegmentPlacementRecord {
            generation: 7,
            declared_replication_factor: 2,
            // Three nodes at a declared factor of two: a move is in flight.
            replica_nodes: vec![node(3), node(1), node(2)],
            committed_apply_index: 40,
        });
        let view = placement_view(Some(&placement), None, None, None, 99);

        assert!(view.found);
        assert_eq!(view.generation, 7);
        assert_eq!(
            view.declared_replication_factor, 2,
            "the declared target must survive a list that is temporarily longer than it"
        );
        assert_eq!(
            view.replica_nodes,
            vec![node(3), node(1), node(2)],
            "order is compared positionally by the state machine, so it must be returned as-is"
        );
        assert_eq!(view.read_at_applied_index, 99);
    }

    /// No placement is not the same answer as a placement at generation 0.
    #[test]
    fn an_absent_placement_is_distinguishable_from_one_at_generation_zero() {
        let view = placement_view(None, None, None, None, 12);
        assert!(
            !view.found,
            "a first placement takes no expected generation at all, so the caller has to be able \
             to tell this case from a committed one"
        );
        assert_eq!(view.generation, 0);
        assert!(view.replica_nodes.is_empty());
    }

    /// An open rebalance is reported even when no placement exists.
    ///
    /// That pairing is the reason the two records are read together. An intent
    /// standing over an uncommitted placement blocks the very proposal an
    /// operator would make next, and "not found" alone would send them round
    /// that loop indefinitely.
    #[test]
    fn an_open_rebalance_is_reported_even_with_no_placement() {
        let intent = MetaValue::RebalanceIntent(crate::state::RebalanceIntentRecord {
            from_node_uuid: node(1),
            to_node_uuid: node(4),
            proposed_at_apply_index: 30,
            placement_generation_at_proposal: 6,
        });
        let view = placement_view(None, Some(&intent), None, None, 31);

        assert!(!view.found);
        let reported = view
            .rebalance_intent
            .expect("the intent blocks the next proposal, so it must be reported regardless");
        assert_eq!(reported.from_node_uuid, node(1));
        assert_eq!(reported.to_node_uuid, node(4));
        assert_eq!(reported.placement_generation_at_proposal, 6);
    }

    /// The proposal is what makes a FIRST placement possible, so it is
    /// reported alongside "not found" rather than instead of it.
    ///
    /// Both halves matter and they say different things: `found: false` tells
    /// the operator to omit `--expected-placement-generation` entirely, and
    /// the proposal tells them which nodes to name and in what order. Either
    /// alone leaves the command unbuildable.
    #[test]
    fn a_proposal_accompanies_a_not_found_placement() {
        let view = placement_view(None, None, None, Some(Ok(vec![node(2), node(1)])), 5);
        assert!(!view.found);
        assert_eq!(
            view.proposal,
            Some(Ok(vec![node(2), node(1)])),
            "the order is the answer; a set would not be usable"
        );
    }

    /// A refusal from the algorithm is carried through rather than flattened
    /// into an absent proposal.
    ///
    /// "No proposal" and "a proposal is impossible because no node has a
    /// failure domain" want completely different actions, and the second is
    /// the one an operator hits after building a cluster through the CLI,
    /// where `register-node` leaves the domain empty.
    #[test]
    fn a_refused_proposal_carries_its_reason() {
        let view = placement_view(
            None,
            None,
            None,
            Some(Err(
                "only 1 distinct failure domain for 3 replicas".to_owned()
            )),
            5,
        );
        match view.proposal {
            Some(Err(reason)) => assert!(reason.contains("failure domain"), "{reason}"),
            other => panic!("the reason must survive, got {other:?}"),
        }
    }

    fn node(n: u8) -> Uuid {
        Uuid::from_bytes([n; 16])
    }
}
