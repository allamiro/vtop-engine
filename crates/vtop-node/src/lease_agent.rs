//! The loop that makes range leadership live (#223).
//!
//! The metadata plane already knew how to grant, expire, and renew a range
//! lease, and the broker already refused any request whose fencing epoch did
//! not match its own. What was missing was the thing in between: a process that
//! actually asks for the lease, keeps it, notices when it has lost it, and
//! tells its broker. Until this existed, `MetaFencingEpoch` was a value nobody
//! ever published to — which is why #224's readiness probe shipped with a
//! caveat saying its fenced branch could not fire.
//!
//! # What the agent guarantees, and what it does not
//!
//! It guarantees that this process's broker only believes it holds epoch `E`
//! while metadata says so. It does **not** guarantee that exactly one process
//! is trying at a time — that is Raft's job, and acquisition is a single
//! linearizable proposal, so exactly one candidate can win a given round.
//!
//! Safety never rests on the timers here. Acquisition always mints
//! `fencing_epoch + 1`, so a slow, skewed, or paused agent that acquires late
//! still fences whoever held the range before it. The intervals below are a
//! liveness tuning knob: too long and failover is slow, too short and the
//! metadata group carries needless proposals. Neither setting can produce two
//! brokers that both believe they may write.
//!
//! # Why renewal failure is not retried in place
//!
//! When a renewal is refused the agent does not try again with a fresh epoch —
//! it publishes the loss to the broker first and only then re-enters the
//! acquisition path. A broker that keeps serving during that window is a broker
//! serving under an epoch metadata has already given away.
//!
//! # The local deadline
//!
//! An unreachable metadata plane is not proof the lease is gone — but past the
//! deadline of the last lease metadata actually confirmed, it is no longer
//! proof of anything, and a rival may already have been granted the range. The
//! agent therefore tracks that deadline locally and demotes the broker once it
//! passes without a successful renewal, instead of relying on a future read to
//! deliver the news. The tracked value is always at or before the deadline
//! metadata recorded (it is taken from the read view, or stamped before a
//! proposal is sent), so the local demotion always precedes the earliest
//! instant a rival could legally acquire. Administrative grants have no
//! deadline and are exempt: an operator's pin outlives any partition.

use crate::confirmed::{listed, Behind, ConfirmedPositions, BEHIND_REMEDY, BELOW_PUBLISHED_REMEDY};
use crate::promotion::{
    EmptyReplicas, HeldBy, SetHistory, EMPTY_PAIR_REMEDY, EMPTY_REPLICA_REMEDY,
};
use crate::rivals::{rivals, CountedSet, GrantHistory};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;
use vtop_broker::confirmed_positions::PositionsReport;
use vtop_broker::fencing_epochs::{end_on_disk, EpochStart};
use vtop_broker::inherited::{FencedHistory, Rival};
use vtop_broker::lease_term::{LeaseExpiry, LeaseTerm, Moment};
use vtop_broker::missing_records::MissingRecords;
use vtop_broker::replication::beside_the_runtime;
use vtop_broker::LocalBroker;
use vtop_meta::command::CommandEnvelope;
use vtop_meta::transport::{
    AdminRangeReplicaSetView, AdminReadPromotionAttestationResponse,
    AdminReadRangeReplicaSetResponse,
};
use vtop_meta::{
    AdminClient, MetadataCommand, MetadataResponse, RangeReplicaPositionsRecord, TransportResult,
};

mod led_grant;
mod metadata_behind;
mod positions;
mod recorded;
mod used_epochs;
pub use led_grant::{boot_id, LedGrant};
pub(crate) use metadata_behind::while_it_is_behind;
pub use metadata_behind::{MetadataBehind, OwnEpochs};
use positions::{Renewal, Reports};
#[cfg(test)]
pub(crate) use used_epochs::used_epoch;
use used_epochs::OwnLease;
pub use used_epochs::{Enough, EpochAnswer};

/// What the agent asks of the metadata plane.
///
/// A trait so that a test can put the real state machine behind the real agent
/// in one process, on a clock it controls (`wedged_range`, #727). Every node
/// runs [`AdminClient`].
#[async_trait::async_trait]
pub trait LeaseMetadata: Send + Sync {
    async fn propose(
        &self,
        command: MetadataCommand,
    ) -> TransportResult<vtop_meta::AdminProposeResponse>;
    async fn read_range_lease(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<vtop_meta::AdminReadRangeLeaseResponse>;
    /// The same read, made between two regular ones. One that nobody serves
    /// must not make the next regular one slower
    /// ([`AdminClient::look_at_range_lease`]).
    async fn look_at_range_lease(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<vtop_meta::AdminReadRangeLeaseResponse> {
        self.read_range_lease(topic_uuid, range_uuid).await
    }
    /// `None` when the metadata node answering predates the read.
    async fn read_range_replica_set(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<Option<AdminReadRangeReplicaSetResponse>>;
    async fn read_promotion_attestation(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<AdminReadPromotionAttestationResponse>;
    /// What the range's leaders reported that its replicas confirmed. `None` if
    /// nothing was, as below feature level 12, and when no metadata node knows the
    /// read: the level cannot have been raised then.
    async fn read_range_replica_positions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<Option<RangeReplicaPositionsRecord>>;
    async fn read_range_transitions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        from_epoch: u64,
        limit: u16,
    ) -> TransportResult<vtop_meta::AdminReadRangeTransitionsResponse>;
    /// The same read beside the regular ones, as [`Self::look_at_range_lease`].
    async fn look_at_range_transitions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        from_epoch: u64,
        limit: u16,
    ) -> TransportResult<vtop_meta::AdminReadRangeTransitionsResponse> {
        self.read_range_transitions(topic_uuid, range_uuid, from_epoch, limit)
            .await
    }
    /// The metadata leader, when the last request failed because this node has
    /// no address for it ([`AdminClient::leader_without_address`]).
    fn leader_without_address(&self) -> Option<vtop_meta::MetaNodeId> {
        None
    }
}

#[async_trait::async_trait]
impl LeaseMetadata for AdminClient {
    async fn propose(
        &self,
        command: MetadataCommand,
    ) -> TransportResult<vtop_meta::AdminProposeResponse> {
        AdminClient::propose(self, command).await
    }

    async fn read_range_lease(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<vtop_meta::AdminReadRangeLeaseResponse> {
        AdminClient::read_range_lease(self, topic_uuid, range_uuid).await
    }

    async fn look_at_range_lease(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<vtop_meta::AdminReadRangeLeaseResponse> {
        AdminClient::look_at_range_lease(self, topic_uuid, range_uuid).await
    }

    async fn read_range_replica_set(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<Option<AdminReadRangeReplicaSetResponse>> {
        AdminClient::read_range_replica_set(self, topic_uuid, range_uuid).await
    }

    async fn read_promotion_attestation(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<AdminReadPromotionAttestationResponse> {
        AdminClient::read_promotion_attestation(self, topic_uuid, range_uuid).await
    }

    async fn read_range_replica_positions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> TransportResult<Option<RangeReplicaPositionsRecord>> {
        match AdminClient::read_range_replica_positions(self, topic_uuid, range_uuid).await {
            Ok(answer) => Ok(answer.positions),
            Err(error) if vtop_meta::transport::predates_replica_positions_read(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn read_range_transitions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        from_epoch: u64,
        limit: u16,
    ) -> TransportResult<vtop_meta::AdminReadRangeTransitionsResponse> {
        AdminClient::read_range_transitions(self, topic_uuid, range_uuid, from_epoch, limit).await
    }

    async fn look_at_range_transitions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        from_epoch: u64,
        limit: u16,
    ) -> TransportResult<vtop_meta::AdminReadRangeTransitionsResponse> {
        AdminClient::look_at_range_transitions(self, topic_uuid, range_uuid, from_epoch, limit)
            .await
    }

    fn leader_without_address(&self) -> Option<vtop_meta::MetaNodeId> {
        AdminClient::leader_without_address(self)
    }
}

/// Where the agent publishes what metadata decided.
///
/// A trait rather than a direct `LocalBroker` handle so the transitions that
/// matter — promotion, and the demotion a partitioned node discovers — can be
/// asserted without standing up a broker, a segment, and a disk.
pub trait LeasePublisher: Send + Sync {
    /// This node now holds the range at `fencing_epoch`, with `committed_offset`
    /// the boundary a quorum proved (`None` for a standalone range, which has
    /// no quorum to prove anything).
    ///
    /// `rivals` are the older epochs that may have written a record this node
    /// does not hold (#727): a leader acknowledges and shows an inherited
    /// record only as far as they allow. Of no meaning to a follower.
    fn promote(&self, fencing_epoch: u64, committed_offset: Option<u64>, rivals: &[Rival]);
    /// This node no longer holds the range at `fencing_epoch` — metadata has
    /// moved on (a rival grant, a refused renewal, a released lease). The
    /// epoch is finished for this process.
    fn demote(&self, fencing_epoch: u64);
    /// This node must stop serving at `fencing_epoch` NOW, but the epoch is
    /// still its own live grant and a retry may reactivate it — a promotion
    /// whose quorum probe transiently failed. Distinct from [`Self::demote`]:
    /// demotion records the epoch as finished, and a later promotion at the
    /// same epoch would be a permanent no-op.
    fn suspend(&self, fencing_epoch: u64);
    /// Metadata names `holder` as holding the range at `fencing_epoch` (R8),
    /// this node included. Called for every lease that is read or acquired,
    /// BEFORE the promote or demote that makes that epoch the one a follower
    /// serves, so the follower can refuse a replicated write at it from any
    /// other member of the replica set
    /// ([`vtop_broker::MetaFencingEpoch::observe_holder`]). Defaults to
    /// nothing, for a publisher whose node never takes replicated writes.
    fn observe_holder(&self, _fencing_epoch: u64, _holder: Uuid) {}
    /// How long this node may serve `fencing_epoch`, for a leader that refuses
    /// by itself once the lease has run out
    /// ([`vtop_broker::MetaFencingEpoch::observe_term`]). Called at every grant
    /// and every renewal of this node's own lease, also while it does not serve,
    /// and never for a lease that was only read. A leader that was not told does
    /// not serve, so there is no default: a publisher that has no leader says so.
    fn observe_term(&self, fencing_epoch: u64, term: LeaseTerm);
}

/// Whether the others may discard records by this node's history, by where its own log
/// ends and that history: see [`QuorumProbe::probe_within`].
pub type MayCut<'a> =
    &'a (dyn Fn(u64, &[vtop_broker::fencing_epochs::EpochStart]) -> bool + Send + Sync);

/// Asks the replica set where its disks actually are.
///
/// Behind a trait because the real implementation makes N concurrent RPCs, and
/// the agent's decisions must be assertable without a network.
#[async_trait::async_trait]
pub trait QuorumProbe: Send + Sync {
    /// Fence every configured replica at `fencing_epoch` and report what each
    /// held at that instant, including the leader's own view.
    ///
    /// Takes the epoch because probing without fencing reads a moving target:
    /// the deposed leader may still be appending to a follower while the new
    /// leader measures it. A replica that could not be fenced must report
    /// `None` — absent from the quorum — rather than its last known offset.
    async fn probe(&self, fencing_epoch: u64) -> Vec<crate::promotion::ReplicaProbe>;
    /// [`Self::probe`], answering within `budget`: a replica that has not
    /// answered by then is absent, and the ones that did still count. A
    /// promotion runs inside the agent's round, and one blackholed follower
    /// must not cost the answers of the rest - with a 3-replica set the
    /// candidate and one follower ARE the quorum (review of #566). Without a
    /// `budget` it takes as long as it takes.
    ///
    /// The fence carries this node's epoch history, by which the others discard what
    /// this node shows to be replaced. `may_cut` is asked first, once this node's own
    /// log stands still. If it says no, the fence carries no history and nobody
    /// discards anything. The answers are judged by the history in either case.
    ///
    /// `only`: the replicas to ask, where that is not all of them. The others have no
    /// entry in the answer.
    async fn probe_within(
        &self,
        fencing_epoch: u64,
        budget: Option<Duration>,
        may_cut: MayCut<'_>,
        only: Option<&[Uuid]>,
    ) -> Vec<crate::promotion::ReplicaProbe> {
        let _ = (budget, may_cut, only);
        self.probe(fencing_epoch).await
    }
    /// The epoch histories the last probe brought back from a fence at
    /// `fencing_epoch`, this node's own included (#727). One it does not
    /// return is unknown, which only makes the new leader more careful. No
    /// default: an implementation that forgot it would make every leader wait.
    fn histories(&self, fencing_epoch: u64) -> Vec<FencedHistory>;
    /// The CONFIGURED replica-set size, not the number that answered.
    fn replication_factor(&self) -> usize;
    /// The configured replica set, this node included, sorted: what the
    /// quorum is counted over, checked against the set metadata recorded for
    /// the range (#553). `None` when the probe cannot say, which a recorded
    /// set refuses.
    fn members(&self) -> Option<Vec<Uuid>> {
        None
    }
    /// The candidate's own sealed-prefix end at promotion, for the
    /// transition record (#240 item 5); `None` when unknown.
    fn sealed_prefix_end(&self) -> Option<u64> {
        None
    }
    /// Make the candidate's own log the range's history, after metadata
    /// recorded a promotion made under an operator's attestation (#636).
    /// `Ok(true)` when a history was written, `Ok(false)` when the replica
    /// already had one; an error when it could not be written.
    fn adopt_attested_history(&self, _fencing_epoch: u64) -> Result<bool, String> {
        Err("this probe cannot write the candidate's epoch history".to_owned())
    }
    /// Whether the candidate can vouch for its own records right now, asked
    /// without fencing anything: the same judgement [`Self::probe`] makes of
    /// the candidate's own answer. `false` only when it holds records and has
    /// no epoch history for them (none was ever written, or it is broken),
    /// so every answer it could collect, its own included, is Unknown (#577).
    /// A probe that cannot say answers `true`, which withholds no campaign.
    fn candidate_history_is_provable(&self) -> bool {
        true
    }
    /// The highest quorum mark the candidate has seen for the range, `None`
    /// when it cannot say. Above 0, the range has acknowledged records (#727).
    fn candidate_mark(&self) -> Option<u64> {
        None
    }
    /// See [`CandidateLocalView::waits_for_missing_records`].
    fn waits_for_missing_records(&self) -> Option<(MissingRecords, Duration)> {
        None
    }
    /// See [`CandidateLocalView::positions_to_report`].
    fn positions_to_report(&self, _fencing_epoch: u64) -> Option<PositionsReport> {
        None
    }
    /// See [`CandidateLocalView::positions_reported`].
    fn positions_reported(&self, _fencing_epoch: u64, _report: Option<&PositionsReport>) {}
    /// What this node and the other members say about the epochs they know,
    /// without fencing anyone: this node first, the others as they answer. It
    /// ends when `enough` says so of the answers so far, or when `budget` has
    /// run out, and one that has not answered by then is left out. Once there are
    /// enough, the others that were asked have [`HEARD_AS_WELL`] left: one of them
    /// can know that metadata is older than they are. No default:
    /// without the answers a node could lead under an epoch that was used.
    async fn known_epochs(&self, budget: Option<Duration>, enough: Enough<'_>) -> Vec<EpochAnswer>;
    /// See [`CandidateLocalView::drop_refused_lineage`].
    fn drop_refused_lineage(&self, fencing_epoch: u64) -> Result<bool, String>;
    /// What a verification would find now, as far as it can be told WITHOUT
    /// fencing: this node first, then the other members as they answer. Only
    /// for noticing that something changed since a refusal (#727); nothing
    /// here is a vote. It stops at the first answer that is news to `known`,
    /// which is all the caller needs, so a member whose host drops packets is
    /// waited for only while there is none. One it did not wait for is
    /// left out. A probe that cannot say answers with nothing.
    async fn peek(
        &self,
        _budget: Option<Duration>,
        _known: Option<&KnownReplicas>,
    ) -> Vec<ReplicaPeek> {
        Vec::new()
    }
}

/// One replica as [`QuorumProbe::peek`] found it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaPeek {
    pub node_uuid: Uuid,
    /// `None` when it did not answer.
    pub answer: Option<PeekedReplica>,
    /// Its epoch history, empty if it has none or did not answer. Not a part of the
    /// answer: a history that grows by an epoch is no news.
    pub epoch_starts: Vec<EpochStart>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeekedReplica {
    /// Whether the candidate can prove this replica's lineage.
    pub provable: bool,
    /// Where its log ends, with the records that it keeps in dispute; `None` when the
    /// view cannot say.
    pub next_offset: Option<u64>,
}

/// The replicas' answers that a wait already takes into account (#727).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KnownReplicas {
    answers: std::collections::BTreeMap<Uuid, PeekedReplica>,
    /// Whether an answer from a replica that holds nothing is no news.
    empty_is_no_news: bool,
    /// The replicas that hold less than they once confirmed, and how much that
    /// was. An answer below it is no news.
    behind: std::collections::BTreeMap<Uuid, u64>,
    /// Where the log of the node that looks ends. One that holds more gives it no vote.
    own_end: Option<u64>,
}

impl KnownReplicas {
    pub fn of<'a>(peeked: impl IntoIterator<Item = &'a ReplicaPeek>) -> Self {
        let mut known = Self::default();
        for peek in peeked {
            known.note(peek);
        }
        known
    }

    /// Whether `peek` could make a refused promotion succeed: an answer that
    /// would count toward the majority, and is not the one already known. A
    /// replica that stopped answering, or whose lineage cannot be proven,
    /// helps nobody, and one that comes back exactly as it was has been
    /// accounted for.
    pub fn is_news(&self, peek: &ReplicaPeek) -> bool {
        peek.answer.is_some_and(|answer| {
            let is_behind = self
                .behind
                .get(&peek.node_uuid)
                .is_some_and(|confirmed| answer.next_offset.is_some_and(|end| end < *confirmed));
            let is_longer = self.own_end.zip(answer.next_offset);
            let is_longer = is_longer.is_some_and(|(own, end)| end > own);
            answer.provable
                && !(self.empty_is_no_news && answer.next_offset == Some(0))
                && !is_behind
                && !is_longer
                && self.answers.get(&peek.node_uuid) != Some(&answer)
        })
    }

    fn note(&mut self, peek: &ReplicaPeek) {
        if let Some(answer) = peek.answer {
            self.answers.insert(peek.node_uuid, answer);
        }
    }

    /// The same for a look in a range that has records (#727). Whether an empty
    /// replica counts there depends on what the others hold, so its answer does
    /// not end the look: they are asked too.
    fn past_empty_answers(&self) -> Self {
        Self {
            empty_is_no_news: true,
            ..self.clone()
        }
    }

    /// The same for the replicas that were `behind` when they were last asked
    /// (#727): whether one of them counts depends on the others too.
    fn past_answers_behind(mut self, behind: &[Behind]) -> Self {
        self.behind = behind
            .iter()
            .map(|replica| (replica.node, replica.confirmed))
            .collect();
        self
    }

    /// The same for a node whose log ends at `own_end`: the answer of a replica that
    /// holds more does not end its look, or it would not hear the others.
    pub fn past_longer_answers(&self, own_end: Option<u64>) -> Self {
        Self {
            own_end,
            ..self.clone()
        }
    }
}

/// Probes over the replication plane, one RPC per follower.
///
/// Deliberately NOT `NetworkedReplicaSet::follower_durable_offset`. That
/// accessor reads a counter this leader's own replication stream advances, and
/// it returns `None` only when a node id is absent from the configured set — a
/// config mismatch, never an unreachable peer. On a freshly promoted leader
/// that stream has never run, so every follower would report `Some(0)`: a
/// disconnected replica would be counted as holding nothing, the quorum floor
/// would collapse to zero, and the refusal path could never fire. It would make
/// verified promotion a no-op precisely on the failover it exists for.
///
/// `ReplicaStatusClient` asks the follower's disk instead, and a peer that does
/// not answer is genuinely absent.
/// A candidate's own local view, as the promotion probe reads it (#284):
/// the committed offset it votes with, and the epoch lineage it sends with
/// every fence. A leader answers from its broker and a follower from its
/// replica state; a candidate answers through whichever it currently is —
/// which is exactly why this is a trait and not `Arc<LocalBroker>`.
pub trait CandidateLocalView: Send + Sync {
    fn local_committed_offset(&self) -> u64;
    fn epoch_starts(&self) -> Vec<vtop_broker::fencing_epochs::EpochStart>;
    /// The highest fencing epoch this replica knows, as it tells the others
    /// ([`vtop_broker::fencing_epochs::KnownEpochs`]): `Some(0)` for none and
    /// `None` when it cannot tell. No default: a view that forgot to pass it on
    /// would leave out an epoch that nothing else remembers.
    fn highest_epoch(&self) -> Option<u64>;
    /// Empty a file with a leader's history that could not be read, now that
    /// this replica leads at `fencing_epoch`
    /// ([`LocalBroker::drop_refused_lineage`]). `Ok(false)` when there is none.
    fn drop_refused_lineage(&self, fencing_epoch: u64) -> Result<bool, String>;
    /// Where this replica's sealed prefix ends (#306), for the transition
    /// record (#240 item 5); `None` when the view cannot say.
    fn sealed_prefix_end(&self) -> Option<u64> {
        None
    }
    /// Where this view's log ENDS: every record it holds, durable or not
    /// (#611, #616 review). The candidate judges whether a replica's
    /// divergence concerns a record the candidate holds, and records past
    /// its durable vote are still records it holds. `None` when the view
    /// cannot say, which keeps every dispute below a replica's tail unproven.
    /// Read after the fence: the log is stopped then, and a later read can
    /// only be larger, which only makes the judgement stricter.
    fn local_next_offset(&self) -> Option<u64> {
        None
    }
    /// The highest quorum mark this view has seen: what the range is known to
    /// have acknowledged at least (#727). `None` when the view cannot say.
    fn seen_mark(&self) -> Option<u64> {
        None
    }
    /// The acknowledged records this node found itself without when it led, and
    /// how much longer it leaves the range to a replica that holds them
    /// ([`vtop_broker::missing_records`]). A view that passes calls on to a
    /// follower has to pass this one on.
    fn waits_for_missing_records(&self) -> Option<(MissingRecords, Duration)> {
        None
    }
    /// Stop this view's log at `fencing_epoch` and return the vote — the
    /// committed offset AS STOPPED (review, #410, twice). Every REMOTE
    /// vote in the promotion probe is read from a log the fence RPC has
    /// just stopped; a view a deposed leader can still append to through
    /// the replication plane must be stopped the same way, or the local
    /// vote is taken from a moving log and the boundary can be
    /// established below a tail still growing under the old epoch. The
    /// vote comes back from the fence itself rather than a read after it
    /// (second round): between an Ok and a separate read, a rival's
    /// adoption can reopen the log, and the read measures something
    /// already moving again. The default stops nothing and reads
    /// directly, and is only for views nothing else can write to — a
    /// standing leader's broker already refuses appends away from the
    /// epoch it holds.
    fn fence_for_probe(&self, _fencing_epoch: u64) -> Result<u64, String> {
        Ok(self.local_committed_offset())
    }
    /// What a leader says of its replicas with its renewal
    /// ([`LocalBroker::confirmed_positions`]). `None` for a view that leads
    /// nobody. A view that passes calls on to a leader has to pass on this one and
    /// the next.
    fn positions_to_report(&self, _fencing_epoch: u64) -> Option<PositionsReport> {
        None
    }
    /// Metadata took `report`, or takes none
    /// ([`LocalBroker::confirmed_positions_recorded`]).
    fn positions_reported(&self, _fencing_epoch: u64, _report: Option<&PositionsReport>) {}
    /// Make this replica's log the range's history after an attested
    /// promotion was recorded (#636). The default writes nothing and says so.
    fn adopt_attested_history(&self, _fencing_epoch: u64) -> Result<bool, String> {
        Err("this view cannot write an epoch history".to_owned())
    }
}

impl CandidateLocalView for LocalBroker {
    fn local_committed_offset(&self) -> u64 {
        // The BLOCKING accessor, deliberately — see the probe body.
        self.local_offsets().0
    }

    fn local_next_offset(&self) -> Option<u64> {
        Some(self.local_offsets().1)
    }

    fn seen_mark(&self) -> Option<u64> {
        self.cluster_committed().map(|mark| mark.get())
    }

    fn waits_for_missing_records(&self) -> Option<(MissingRecords, Duration)> {
        Self::waits_for_missing_records(self)
    }

    fn epoch_starts(&self) -> Vec<vtop_broker::fencing_epochs::EpochStart> {
        self.epoch_starts()
    }

    fn highest_epoch(&self) -> Option<u64> {
        self.known_epochs().highest_epoch
    }

    fn drop_refused_lineage(&self, fencing_epoch: u64) -> Result<bool, String> {
        Self::drop_refused_lineage(self, fencing_epoch).map_err(|error| error.to_string())
    }

    fn sealed_prefix_end(&self) -> Option<u64> {
        self.sealed_segment_handles()
            .last()
            .map(|handle| handle.next_offset)
    }

    fn positions_to_report(&self, fencing_epoch: u64) -> Option<PositionsReport> {
        self.confirmed_positions(fencing_epoch)
    }

    fn positions_reported(&self, fencing_epoch: u64, report: Option<&PositionsReport>) {
        self.confirmed_positions_recorded(fencing_epoch, report);
    }

    fn adopt_attested_history(&self, fencing_epoch: u64) -> Result<bool, String> {
        LocalBroker::adopt_attested_history(self, fencing_epoch).map_err(|error| error.to_string())
    }
}

impl CandidateLocalView for vtop_broker::replication::InProcessFollower {
    fn local_committed_offset(&self) -> u64 {
        self.local_committed_offset()
    }

    fn local_next_offset(&self) -> Option<u64> {
        Some(self.next_offset())
    }

    fn seen_mark(&self) -> Option<u64> {
        Some(self.cluster_committed().get())
    }

    fn waits_for_missing_records(&self) -> Option<(MissingRecords, Duration)> {
        Self::waits_for_missing_records(self)
    }

    fn epoch_starts(&self) -> Vec<vtop_broker::fencing_epochs::EpochStart> {
        self.epoch_starts()
    }

    fn highest_epoch(&self) -> Option<u64> {
        self.known_epochs().highest_epoch
    }

    fn drop_refused_lineage(&self, fencing_epoch: u64) -> Result<bool, String> {
        Self::drop_refused_lineage(self, fencing_epoch).map_err(|error| error.to_string())
    }

    fn sealed_prefix_end(&self) -> Option<u64> {
        // The candidate's view during its probe IS the follower it was
        // (review): the sealed prefix it reports is the one it holds now,
        // not the broker's after the build.
        self.sealed_prefix_end()
    }

    fn fence_for_probe(&self, fencing_epoch: u64) -> Result<u64, String> {
        // Under the append paths' own critical section (review, #439):
        // bare adoption is an atomic maximum an in-flight append can
        // straddle — checked at the old epoch, applied after the
        // "stopped" offset was read. `fence_locally` owns the trust
        // argument (this epoch is the process's own authenticated read of
        // its grant, not a peer's claim), the serialization, and the vote
        // itself — read inside the same critical section, because a rival
        // adoption arriving right after the fence reopens the log and a
        // separate read would measure it moving. A refusal means the
        // grant was superseded, and the probe abstains.
        self.fence_locally(fencing_epoch)
            .map_err(|(code, reason)| format!("{code:?}: {reason}"))
    }

    fn adopt_attested_history(&self, fencing_epoch: u64) -> Result<bool, String> {
        vtop_broker::replication::InProcessFollower::adopt_attested_history(self, fencing_epoch)
            .map_err(|error| error.to_string())
    }
}

/// A local view whose every call steps aside from the runtime's workers.
///
/// Each of them waits for a lock that an append holds over its fsync, or
/// writes itself, and the lease agent makes them on its own task. On a disk
/// that hangs, the node's other tasks went on only if another worker was left
/// to run them (#727).
struct BesideTheRuntime(Arc<dyn CandidateLocalView>);

impl CandidateLocalView for BesideTheRuntime {
    fn local_committed_offset(&self) -> u64 {
        beside_the_runtime(|| self.0.local_committed_offset())
    }

    fn epoch_starts(&self) -> Vec<vtop_broker::fencing_epochs::EpochStart> {
        beside_the_runtime(|| self.0.epoch_starts())
    }

    fn highest_epoch(&self) -> Option<u64> {
        beside_the_runtime(|| self.0.highest_epoch())
    }

    fn drop_refused_lineage(&self, fencing_epoch: u64) -> Result<bool, String> {
        beside_the_runtime(|| self.0.drop_refused_lineage(fencing_epoch))
    }

    fn sealed_prefix_end(&self) -> Option<u64> {
        beside_the_runtime(|| self.0.sealed_prefix_end())
    }

    fn local_next_offset(&self) -> Option<u64> {
        beside_the_runtime(|| self.0.local_next_offset())
    }

    fn seen_mark(&self) -> Option<u64> {
        beside_the_runtime(|| self.0.seen_mark())
    }

    fn waits_for_missing_records(&self) -> Option<(MissingRecords, Duration)> {
        beside_the_runtime(|| self.0.waits_for_missing_records())
    }

    fn positions_to_report(&self, fencing_epoch: u64) -> Option<PositionsReport> {
        beside_the_runtime(|| self.0.positions_to_report(fencing_epoch))
    }

    fn positions_reported(&self, fencing_epoch: u64, report: Option<&PositionsReport>) {
        beside_the_runtime(|| self.0.positions_reported(fencing_epoch, report));
    }

    fn fence_for_probe(&self, fencing_epoch: u64) -> Result<u64, String> {
        beside_the_runtime(|| self.0.fence_for_probe(fencing_epoch))
    }

    fn adopt_attested_history(&self, fencing_epoch: u64) -> Result<bool, String> {
        beside_the_runtime(|| self.0.adopt_attested_history(fencing_epoch))
    }
}

pub struct ReplicaPlaneProbe {
    view: BesideTheRuntime,
    node_uuid: Uuid,
    client: vtop_broker::replication::ReplicaStatusClient,
    followers: Vec<FollowerEndpoint>,
    range: vtop_protocol::RangeIdentity,
    /// The most recent address each named follower actually resolved to.
    ///
    /// The fallback when a lookup fails, and it must not be the address this
    /// process started with (#367): a follower that moved and was found stays
    /// found, so the next resolver hiccup does not send the probe back to
    /// where the follower used to be and report a healthy replica absent.
    last_known: std::sync::Mutex<std::collections::HashMap<Uuid, std::net::SocketAddr>>,
    /// See [`QuorumProbe::histories`].
    histories: std::sync::Mutex<Vec<FencedHistory>>,
}

/// How long a probe will wait for one follower's name.
///
/// Well inside the fence deadline it precedes, because a probe that waited out
/// a stalled resolver would spend its round budget before asking a single
/// replica anything.
const PROBE_RESOLVE_TIMEOUT: Duration = Duration::from_millis(500);

/// How long the replicas that have not answered yet are still heard once enough
/// have: see [`QuorumProbe::known_epochs`]. They were all asked at once, so one that
/// is well answers within this. One whose host drops packets, as that of a leader
/// that is gone, delays an election by this and no more.
const HEARD_AS_WELL: Duration = Duration::from_millis(100);

/// One follower, as the leader dials it.
#[derive(Clone, Debug)]
pub struct FollowerEndpoint {
    pub node_uuid: Uuid,
    /// Where the follower was, last time its name was looked up.
    pub addr: std::net::SocketAddr,
    /// The `host:port` it was configured under, when it was a name (#367).
    ///
    /// A probe is what decides whether a candidate may promote, so a stale
    /// address here does not merely lose a connection — it withholds a vote,
    /// and a range with one absent replica out of three cannot establish its
    /// boundary at all. Resolved per probe rather than cached: a probe runs
    /// once per grant, not per heartbeat, so the lookup is free at this rate
    /// and the answer is never older than the question.
    ///
    /// `None` for a follower given as a literal address.
    pub host: Option<String>,
    pub server_name: String,
}

impl ReplicaPlaneProbe {
    pub fn new(
        view: Arc<dyn CandidateLocalView>,
        node_uuid: Uuid,
        client: vtop_broker::replication::ReplicaStatusClient,
        followers: Vec<FollowerEndpoint>,
        range: vtop_protocol::RangeIdentity,
    ) -> Self {
        Self {
            view: BesideTheRuntime(view),
            node_uuid,
            client,
            followers,
            range,
            last_known: std::sync::Mutex::new(std::collections::HashMap::new()),
            histories: std::sync::Mutex::new(Vec::new()),
        }
    }
}

#[async_trait::async_trait]
impl QuorumProbe for ReplicaPlaneProbe {
    async fn probe(&self, fencing_epoch: u64) -> Vec<crate::promotion::ReplicaProbe> {
        self.probe_bounded(fencing_epoch, None, &|_, _| true, None)
            .await
    }

    async fn probe_within(
        &self,
        fencing_epoch: u64,
        budget: Option<Duration>,
        may_cut: MayCut<'_>,
        only: Option<&[Uuid]>,
    ) -> Vec<crate::promotion::ReplicaProbe> {
        self.probe_bounded(fencing_epoch, budget, may_cut, only)
            .await
    }

    fn replication_factor(&self) -> usize {
        // The leader plus its configured followers.
        self.followers.len() + 1
    }

    fn members(&self) -> Option<Vec<Uuid>> {
        let mut members: Vec<Uuid> = std::iter::once(self.node_uuid)
            .chain(self.followers.iter().map(|follower| follower.node_uuid))
            .collect();
        members.sort_unstable();
        Some(members)
    }

    fn histories(&self, fencing_epoch: u64) -> Vec<FencedHistory> {
        let mut histories = self.lock_histories().clone();
        histories.retain(|history| history.fencing_epoch == fencing_epoch);
        histories
    }

    fn sealed_prefix_end(&self) -> Option<u64> {
        self.view.sealed_prefix_end()
    }

    fn adopt_attested_history(&self, fencing_epoch: u64) -> Result<bool, String> {
        self.view.adopt_attested_history(fencing_epoch)
    }

    fn positions_to_report(&self, fencing_epoch: u64) -> Option<PositionsReport> {
        self.view.positions_to_report(fencing_epoch)
    }

    fn positions_reported(&self, fencing_epoch: u64, report: Option<&PositionsReport>) {
        self.view.positions_reported(fencing_epoch, report);
    }

    fn candidate_history_is_provable(&self) -> bool {
        !self.view.epoch_starts().is_empty() || self.view.local_committed_offset() == 0
    }

    fn candidate_mark(&self) -> Option<u64> {
        self.view.seen_mark()
    }

    fn waits_for_missing_records(&self) -> Option<(MissingRecords, Duration)> {
        self.view.waits_for_missing_records()
    }

    fn drop_refused_lineage(&self, fencing_epoch: u64) -> Result<bool, String> {
        self.view.drop_refused_lineage(fencing_epoch)
    }

    /// The status and the history of a follower are asked for at the same time.
    /// One after the other, a follower that needs most of the budget for one
    /// answer would take the fence and never answer this.
    async fn known_epochs(&self, budget: Option<Duration>, enough: Enough<'_>) -> Vec<EpochAnswer> {
        use futures::stream::StreamExt;
        use vtop_broker::replication::HighestEpoch;
        let deadline = budget.map(|budget| tokio::time::Instant::now() + budget);
        let mut answers = vec![EpochAnswer {
            node_uuid: self.node_uuid,
            next_offset: self.view.local_next_offset(),
            last_epoch: self.view.epoch_starts().last().map(|last| last.epoch),
            highest: self
                .view
                .highest_epoch()
                .map_or(HighestEpoch::Unknown, HighestEpoch::AtLeast),
        }];
        if enough(&answers) {
            return answers;
        }
        let mut asking: futures::stream::FuturesUnordered<_> = self
            .followers
            .iter()
            .map(|follower| async move {
                let ask = async {
                    let addr = self.follower_addr(follower, deadline).await;
                    let (name, node) = (&follower.server_name, follower.node_uuid);
                    let (status, known) = futures::try_join!(
                        self.client.status(addr, name, node, &self.range),
                        self.client.known_epochs(addr, name, node, &self.range),
                    )
                    .ok()?;
                    let last = known.epoch_starts.last();
                    Some(EpochAnswer {
                        node_uuid: node,
                        next_offset: Some(end_on_disk(
                            status.next_offset,
                            last.map(|last| last.start_offset),
                        )),
                        last_epoch: last.map(|last| last.epoch),
                        highest: known.highest_epoch,
                    })
                };
                match deadline {
                    Some(deadline) => tokio::time::timeout_at(deadline, ask).await.ok().flatten(),
                    None => ask.await,
                }
            })
            .collect();
        let mut last_call = None;
        loop {
            let next = match last_call {
                None => asking.next().await,
                Some(at) => tokio::time::timeout_at(at, asking.next())
                    .await
                    .ok()
                    .flatten(),
            };
            let Some(answer) = next else {
                break;
            };
            answers.extend(answer);
            if last_call.is_none() && enough(&answers) {
                last_call = Some(tokio::time::Instant::now() + HEARD_AS_WELL);
            }
        }
        answers
    }

    async fn peek(
        &self,
        budget: Option<Duration>,
        known: Option<&KnownReplicas>,
    ) -> Vec<ReplicaPeek> {
        self.peek_bounded(budget, known).await
    }
}

impl ReplicaPlaneProbe {
    /// See [`QuorumProbe::peek`]: a status and a history read of every
    /// follower at once, neither of which fences it.
    async fn peek_bounded(
        &self,
        budget: Option<Duration>,
        known: Option<&KnownReplicas>,
    ) -> Vec<ReplicaPeek> {
        use futures::stream::StreamExt;
        let own_history = &self.view.epoch_starts();
        let own_next = self.view.local_next_offset();
        let known = known.map(|known| known.past_longer_answers(own_next));
        let is_news = |peek: &ReplicaPeek| known.as_ref().is_some_and(|known| known.is_news(peek));
        let deadline = budget.map(|budget| tokio::time::Instant::now() + budget);
        let own = ReplicaPeek {
            node_uuid: self.node_uuid,
            answer: Some(PeekedReplica {
                provable: self.candidate_history_is_provable(),
                next_offset: own_next,
            }),
            epoch_starts: own_history.clone(),
        };
        let is_enough = is_news(&own);
        let mut peeked = vec![own];
        if is_enough {
            return peeked;
        }
        let mut asking: futures::stream::FuturesUnordered<_> = self
            .followers
            .iter()
            .map(|follower| async move {
                let ask = async {
                    let addr = self.follower_addr(follower, deadline).await;
                    let (name, node) = (&follower.server_name, follower.node_uuid);
                    let status = self
                        .client
                        .status(addr, name, node, &self.range)
                        .await
                        .ok()?;
                    let history = self
                        .client
                        .epoch_history(addr, name, node, &self.range)
                        .await
                        .ok()?;
                    let history: Vec<_> = history
                        .iter()
                        .map(|entry| vtop_broker::fencing_epochs::EpochStart {
                            epoch: entry.epoch,
                            start_offset: entry.start_offset,
                        })
                        .collect();
                    // As its fence will answer, which does not leave disputed
                    // records out.
                    let newest_start = history.last().map(|last| last.start_offset);
                    let next_offset = end_on_disk(status.next_offset, newest_start);
                    // The judgement the probe makes of a fenced answer. The
                    // log may be moving, so this one only says whether to
                    // look again.
                    let lineage = crate::promotion::fenced_lineage(
                        own_history,
                        &history,
                        next_offset,
                        0,
                        own_next.unwrap_or(u64::MAX),
                    );
                    let answer = PeekedReplica {
                        provable: lineage.is_provable(),
                        next_offset: Some(next_offset),
                    };
                    Some((answer, history))
                };
                let answered = match deadline {
                    Some(deadline) => tokio::time::timeout_at(deadline, ask).await.ok().flatten(),
                    None => ask.await,
                };
                let (answer, epoch_starts) = answered.unzip();
                ReplicaPeek {
                    node_uuid: follower.node_uuid,
                    answer,
                    epoch_starts: epoch_starts.unwrap_or_default(),
                }
            })
            .collect();
        while let Some(peek) = asking.next().await {
            let is_enough = is_news(&peek);
            peeked.push(peek);
            if is_enough {
                break;
            }
        }
        peeked
    }

    /// Where to dial `follower` now, resolved within `deadline`.
    async fn follower_addr(
        &self,
        follower: &FollowerEndpoint,
        deadline: Option<tokio::time::Instant>,
    ) -> std::net::SocketAddr {
        // The name, if we have one, outranks the address we last resolved
        // it to (#367). Called inside each follower's own future, so one
        // whose name is slow to answer does not delay the others.
        // THE FALLBACK IS THE LAST ADDRESS THAT WORKED, not the one this
        // process started with (review). A follower that moved and was
        // found is found again on the next probe; falling back to the
        // startup address would send the next transient resolver failure
        // straight back to where the follower used to be, report a healthy
        // replica absent, and lose the promotion quorum on it.
        //
        // Bounded by the same deadline the fence itself gets: a probe that
        // waited out a stalled resolver would spend the round budget
        // before asking a single replica anything.
        let resolve_within = match deadline {
            Some(deadline) => PROBE_RESOLVE_TIMEOUT
                .min(deadline.saturating_duration_since(tokio::time::Instant::now())),
            None => PROBE_RESOLVE_TIMEOUT,
        };
        match &follower.host {
            Some(host) => {
                match vtop_broker::replication::address_now(host, resolve_within).await {
                    // REMEMBERED ON RESOLUTION, and this reverses an
                    // earlier revision that waited for a fence to prove it
                    // (review, twice, in both directions — so here is the
                    // argument that settles it).
                    //
                    // The two candidates for the fallback are "the last
                    // address that answered a fence" and "the last address
                    // the NAME gave us". They differ exactly when a
                    // follower has moved and is not serving yet, and there
                    // the second is right: the name is authoritative about
                    // WHERE a peer is, while a fence only reports whether
                    // it is READY. Preferring the proven address means
                    // preferring one that is definitively dead — a
                    // replaced pod's old address never comes back — over
                    // one that is merely early, and a peer that is early
                    // becomes correct on its own.
                    //
                    // The startup address survives only as the last
                    // resort, for a peer no lookup has ever answered for.
                    Some(addr) => {
                        self.last_known
                            .lock()
                            .expect("resolved peers")
                            .insert(follower.node_uuid, addr);
                        addr
                    }
                    None => self
                        .last_known
                        .lock()
                        .expect("resolved peers")
                        .get(&follower.node_uuid)
                        .copied()
                        .unwrap_or(follower.addr),
                }
            }
            None => follower.addr,
        }
    }

    fn lock_histories(&self) -> std::sync::MutexGuard<'_, Vec<FencedHistory>> {
        self.histories
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Every follower is fenced concurrently; with a `budget`, each fence
    /// that has not answered when it runs out is counted absent.
    async fn probe_bounded(
        &self,
        fencing_epoch: u64,
        budget: Option<Duration>,
        may_cut: MayCut<'_>,
        only: Option<&[Uuid]>,
    ) -> Vec<crate::promotion::ReplicaProbe> {
        // THE LOCAL LOG IS STOPPED BEFORE IT IS COUNTED (review, #410).
        // Every remote vote below is read from a log its fence has just
        // stopped, and the local one gets no exemption: a candidate's view
        // is the follower it still is, and the deposed leader can keep
        // appending to it through the replication plane until it is fenced
        // — so an unfenced local vote is taken from a moving log, and the
        // boundary could be established below a tail still growing under
        // the old epoch. Still no fence RPC to itself — the fence is a
        // method call on the view, and a view nothing else can write to
        // (a standing leader's broker) answers without doing anything.
        //
        // A view that cannot be stopped ABSTAINS rather than votes — the
        // refusal doctrine: `establish` needs the candidate's own probe to
        // cover the boundary, so an abstention refuses this round and the
        // next grant or retry re-probes.
        self.lock_histories().clear();
        let mut own_holds = None;
        let fenced = self.view.fence_for_probe(fencing_epoch);
        let local_committed_offset = match fenced {
            // The vote arrives FROM the fence — measured inside the same
            // critical section that stopped the log, because a rival
            // adoption right after the fence reopens it (review). Blocking
            // is fine here: promotion is a request handler, not a scrape,
            // and it is allowed to queue behind an append. Like every call
            // of the view, it waits beside the runtime.
            Ok(offset) => Some(offset),
            Err(reason) => {
                own_holds = vtop_broker::replication::held_epoch_in(&reason);
                tracing::warn!(
                    fencing_epoch,
                    %reason,
                    "the local replica could not be stopped for the probe; abstaining \
                     from our own quorum rather than voting from a moving log"
                );
                None
            }
        };
        // This candidate's own lineage, sent with every fence so each replica
        // can reconcile against it while it is stopped. Empty when this node
        // cannot vouch for its own history, in which case no replica truncates
        // anything — the honest outcome, since there is nothing to reconcile
        // against. Not sent if it `may_cut` nobody, with the same outcome.
        let mut candidate_lineage = self.view.epoch_starts();
        // The history names the new epoch at the candidate's tail (#640,
        // #648 review). A follower view adopted it in `fence_for_probe`; a
        // standing leader's broker adopts its grant only when the publisher
        // promotes it, after this probe, and records it at its tail then.
        // Sent without that entry, a follower could not learn where this
        // leader's records under the new epoch begin, and would file them
        // under an older one. The entry is the one the broker records at
        // promotion: the epoch at its next offset, which its stopped log
        // keeps until then. A view that could not be stopped, cannot say
        // where its log ends, or has no history to extend sends what it has.
        if local_committed_offset.is_some() {
            if let (Some(last), Some(tail)) = (
                candidate_lineage.last().copied(),
                self.view.local_next_offset(),
            ) {
                if last.epoch < fencing_epoch && last.start_offset <= tail {
                    candidate_lineage.push(vtop_broker::fencing_epochs::EpochStart {
                        epoch: fencing_epoch,
                        start_offset: tail,
                    });
                }
            }
        }
        // The candidate's own answer is its own history by definition - when
        // it HAS one. A candidate holding records it cannot vouch for cannot
        // prove anyone else's lineage either (#577), itself included: its
        // answer is Unknown like theirs. One holding NO records has nothing
        // to vouch for: a lease-led broker on a fresh range has adopted no
        // epoch yet, so its vector is empty, and its 0 disputes nothing.
        let mut probes = vec![crate::promotion::ReplicaProbe {
            node_id: self.node_uuid,
            local_committed_offset,
            lineage: if candidate_lineage.is_empty() && local_committed_offset != Some(0) {
                vtop_meta::AnswerLineage::Unknown
            } else {
                vtop_meta::AnswerLineage::Agreed
            },
            holds: own_holds,
        }];
        // A log that did not stop says nothing for certain, so it makes nobody
        // discard anything either.
        let may_cut =
            local_committed_offset.is_some_and(|log_end| may_cut(log_end, &candidate_lineage));
        let leader_epoch_starts: Vec<vtop_protocol::ReplicaEpochStart> = candidate_lineage
            .iter()
            .filter(|_| may_cut)
            .map(|entry| vtop_protocol::ReplicaEpochStart {
                epoch: entry.epoch,
                start_offset: entry.start_offset,
            })
            .collect();
        if let (Some(_), Some(next_offset)) =
            (local_committed_offset, self.view.local_next_offset())
        {
            self.lock_histories().push(FencedHistory {
                node_id: self.node_uuid,
                fencing_epoch,
                epoch_starts: candidate_lineage.clone(),
                next_offset,
            });
        }
        let leader_epoch_starts = &leader_epoch_starts;
        let candidate_lineage = &candidate_lineage;
        // What the candidate HOLDS, for judging which disputes concern its
        // records at all (#611): its next offset, not its durable vote (#616
        // review), since a record past the vote is still a record it holds.
        // A candidate that could not stop its own log, or a view that cannot
        // say where its log ends, has no tail to judge by; MAX keeps every
        // dispute below a replica's tail unproven, as before.
        let candidate_tail = match local_committed_offset {
            Some(committed) => self
                .view
                .local_next_offset()
                .map_or(u64::MAX, |next| next.max(committed)),
            None => u64::MAX,
        };
        // ONE deadline per follower for the lookup AND the fence (review of
        // #566): a fence timeout that started only after a slow lookup let
        // one follower outlast the round, and the round's own deadline then
        // cancelled the whole probe - discarding the answers that HAD come
        // back. Fixed here, before any follower starts.
        let deadline = budget.map(|budget| tokio::time::Instant::now() + budget);
        // Concurrent: a follower that has stopped answering must not add its
        // full deadline to every other follower's wait.
        let asked = self
            .followers
            .iter()
            .filter(|follower| only.is_none_or(|only| only.contains(&follower.node_uuid)));
        let answers = futures::future::join_all(asked.map(|follower| async move {
            let addr = self.follower_addr(follower, deadline).await;
            let fence = self.client.fence(
                addr,
                &follower.server_name,
                follower.node_uuid,
                &self.range,
                fencing_epoch,
                leader_epoch_starts,
            );
            let fenced = match (budget, deadline) {
                (Some(budget), Some(deadline)) => {
                    match tokio::time::timeout_at(deadline, fence).await {
                        Ok(answer) => answer.map_err(|error| error.to_string()),
                        Err(_) => Err(format!(
                            "no answer within the probe's {budget:?} (lookup and fence together)"
                        )),
                    }
                }
                _ => fence.await.map_err(|error| error.to_string()),
            };
            // An absent replica counts for nothing, whatever its verdict.
            let mut lineage = vtop_meta::AnswerLineage::Unknown;
            let mut holds = None;
            let local_committed_offset = match fenced {
                Ok(response) => {
                    if response.truncated_records > 0 {
                        tracing::warn!(
                            follower = %follower.node_uuid,
                            fencing_epoch,
                            records = response.truncated_records,
                            "replica discarded records written under a leadership this \
                             candidate does not share"
                        );
                    }
                    // Judged HERE, from the history the replica returned
                    // after reconciling, not taken on the replica's word
                    // (#577): the reply carries no verdict, and a verdict
                    // the candidate computes cannot be one an older
                    // replica forgot to send.
                    let answered: Vec<vtop_broker::fencing_epochs::EpochStart> = response
                        .epoch_starts
                        .iter()
                        .map(|entry| vtop_broker::fencing_epochs::EpochStart {
                            epoch: entry.epoch,
                            start_offset: entry.start_offset,
                        })
                        .collect();
                    lineage = crate::promotion::fenced_lineage(
                        candidate_lineage,
                        &answered,
                        response.next_offset,
                        response.truncated_records,
                        candidate_tail,
                    );
                    // Rate-limited like the fence refusal below: a range with no
                    // provable majority is probed on every poll (#727).
                    if lineage == vtop_meta::AnswerLineage::Unknown
                        && warn_due(&format!("promotion-probe-lineage-{}", follower.node_uuid))
                    {
                        tracing::warn!(
                            follower = %follower.node_uuid,
                            fencing_epoch,
                            offset = response.local_committed_offset,
                            replica_history = answered.len(),
                            candidate_history = candidate_lineage.len(),
                            "replica's lineage could not be proven against this \
                             candidate's, so its offset does not count toward the \
                             promotion quorum (#577). If candidate_history is 0, this \
                             candidate cannot judge anyone and a replica with history \
                             should lead. If replica_history is 0, `vtopctl node repair` \
                             can restore it only from a source replica that HAS epoch \
                             history; from a source without one it installs nothing \
                             (#612)"
                        );
                    }
                    // Whatever the verdict (#727): it was fenced, so what its
                    // history does not show of an older epoch cannot come.
                    self.lock_histories().push(FencedHistory {
                        node_id: follower.node_uuid,
                        fencing_epoch,
                        epoch_starts: answered,
                        next_offset: response.next_offset,
                    });
                    Some(response.local_committed_offset)
                }
                Err(error) => {
                    // ABSENT, not "last known offset". A replica that could
                    // not be fenced may still be taking the deposed
                    // leader's appends, so its offset is a measurement of
                    // something still moving. Counting it is exactly the
                    // bug fencing exists to close, and a replica that has
                    // simply not yet seen the grant refuses here too —
                    // correctly, since it is not fenced until it has.
                    // Rate-limited per follower, not debug (#881): a
                    // replica that answers but refuses the fence is a reason
                    // the promotion keeps failing, and the soak's wedge
                    // could not be explained without it.
                    holds = vtop_broker::replication::held_epoch_in(&error);
                    if warn_due(&format!("promotion-probe-fence-{}", follower.node_uuid)) {
                        tracing::warn!(
                            follower = %follower.node_uuid,
                            fencing_epoch,
                            %error,
                            "replica could not be fenced; excluded from the promotion quorum"
                        );
                    }
                    None
                }
            };
            crate::promotion::ReplicaProbe {
                node_id: follower.node_uuid,
                local_committed_offset,
                lineage,
                holds,
            }
        }))
        .await;
        probes.extend(answers);
        probes
    }
}

/// Whether a warning keyed `key` is due: at most one per key every
/// [`WARN_EVERY`], so a refusal repeated every round is reported, not
/// repeated (#881).
fn warn_due(key: &str) -> bool {
    static LAST: std::sync::Mutex<Option<std::collections::HashMap<String, std::time::Instant>>> =
        std::sync::Mutex::new(None);
    let mut last = LAST.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let last = last.get_or_insert_with(std::collections::HashMap::new);
    let now = std::time::Instant::now();
    match last.get(key) {
        Some(at) if now.saturating_duration_since(*at) < WARN_EVERY => false,
        _ => {
            last.insert(key.to_owned(), now);
            true
        }
    }
}

/// Acquire-arm rounds a candidate sits out after its quorum-miss budget is
/// spent (#881): each waits a poll interval, so every rival polling at the
/// same interval reaches the lapse before it campaigns again.
const QUORUM_MISS_STEP_BACK_ROUNDS: u32 = 3;

/// How long a refused candidate that sees no reason to campaign waits before it
/// campaigns all the same, the first time: see [`CampaignBackoff`] (#727).
pub(crate) const BLIND_CAMPAIGN_FIRST: Duration = Duration::from_secs(300);

/// And the longest, which that wait doubles to: 24 epochs a day, so a journal's
/// [`vtop_protocol::MAX_REPLICA_EPOCH_STARTS`] entries last one waiting
/// candidate 170 days and two of them 85.
pub(crate) const BLIND_CAMPAIGN_CAP: Duration = Duration::from_secs(3600);

/// The furthest above metadata's epoch a replica's may be for a candidate to
/// campaign up to it, one epoch every [`BLIND_CAMPAIGN_FIRST`] (#727): a
/// sixteenth of a journal, and 21 hours for one candidate. Further than that,
/// metadata and the replicas do not belong together, which an operator has to
/// put right.
const EPOCH_CLIMB_LIMIT: u64 = 256;

/// Lease lifetimes after which a rival that still holds one epoch has been
/// promoted. A holder that was refused renews for one lifetime at most and its
/// last renewal runs for another; the third leaves room for the round.
const REFUSED_HOLD_LEASES: u32 = 3;

/// What decides a verification, as far as a candidate can see it without
/// minting an epoch or fencing anyone.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Outlook {
    replicas: Vec<ReplicaPeek>,
    /// Whether the replicas that would vote for this node, itself among them, are a
    /// majority: those that hold no more than it does, with a lineage it can prove, or
    /// with any if an operator named it.
    majority: bool,
    /// Whether this node counts the set metadata recorded for the range (#553).
    counts_recorded_set: bool,
    /// The live attestation, when it names this node (#636).
    attestation: Option<Uuid>,
}

/// The answers that say where a log ends.
fn held_by(replicas: &[ReplicaPeek]) -> Vec<HeldBy> {
    let held = replicas.iter().filter_map(|peek| {
        let answer = peek.answer?;
        Some(HeldBy {
            node: peek.node_uuid,
            offset: answer.next_offset?,
            is_provable: answer.provable,
        })
    });
    held.collect()
}

/// The [`Outlook`] a wait already takes into account.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Known {
    replicas: KnownReplicas,
    counts_recorded_set: bool,
    attestation: Option<Uuid>,
}

/// Paces campaigns whose verification keeps being refused (#727).
///
/// Asking costs nothing, so a waiting node asks on every poll, for good, and
/// campaigns as soon as it sees something that lets it promote. What it cannot
/// see it can only find out by campaigning, which mints an epoch, so those
/// campaigns become rare but never stop:
///
/// - Blind, where nothing visible changed: after [`BLIND_CAMPAIGN_FIRST`], then
///   twice as long each time, up to [`BLIND_CAMPAIGN_CAP`].
/// - Where the lapsed epoch is another node's, this one may not fence at it, so
///   it knows less: it cannot tell yet that the refusal still stands. Until the
///   first blind campaign its waits are shorter: none after the first refusal,
///   so a failover that needs a second attempt is no slower, then one lease
///   lifetime, and doubling.
/// - Climbing, where a majority would accept but for a newer epoch some of it
///   holds: every [`BLIND_CAMPAIGN_FIRST`], since each new epoch brings it
///   nearer, up to [`EPOCH_CLIMB_LIMIT`] of them.
/// - After an answer that promised a promotion and did not keep it, as from a
///   replica that keeps crashing at start: the answers must hold for one lease
///   lifetime, and twice as long each time, before they are believed again.
/// - After a verification that metadata cut short, which says nothing about the
///   replicas: no wait for the first three in a row, then one lease lifetime,
///   and doubling to [`BLIND_CAMPAIGN_FIRST`]. No longer than that, because
///   nothing ends this wait early: the node has no sign that metadata is back.
///
/// News that could let this node promote ([`CampaignBackoff::learn`]) starts
/// the blind waits again. A change that cannot help does not, nor does one seen
/// before. A majority seen before is a promise like any other: a replica that
/// comes back as it was ends the wait once it has lasted, and one that keeps
/// coming and going does not.
#[derive(Debug, Default)]
struct CampaignBackoff {
    /// Consecutive refusals with no news between them.
    refused: u32,
    /// How many of them ended a blind campaign.
    blind: u32,
    /// Promotions the replicas' answers promised and the campaign did not get.
    broken_promises: u32,
    /// Verifications in a row that metadata cut short.
    unrecorded: u32,
    /// Whether the campaign being made is a blind one, and whether answers
    /// promised it a promotion. One can be both.
    is_blind: bool,
    is_promised: bool,
    /// The epoch last counted; a held epoch is refused on every round.
    counted: Option<u64>,
    /// The first poll since then that could have campaigned.
    waiting_since: Option<tokio::time::Instant>,
    /// The first of an unbroken run of polls whose answers promise a promotion.
    promising_since: Option<tokio::time::Instant>,
    /// Set by the first look; a node that never had to wait looks at nothing.
    known: Option<Known>,
}

impl CampaignBackoff {
    /// Count the epoch the last campaign won, unless it has been.
    fn is_counted(&mut self, fencing_epoch: u64) -> bool {
        if self.counted == Some(fencing_epoch) {
            return true;
        }
        self.counted = Some(fencing_epoch);
        self.waiting_since = None;
        self.promising_since = None;
        false
    }

    /// The replicas' answers, or the recorded set, refused `fencing_epoch`.
    fn refused(&mut self, fencing_epoch: u64) {
        if !self.is_counted(fencing_epoch) {
            self.refused = self.refused.saturating_add(1);
            self.blind = self.blind.saturating_add(u32::from(self.is_blind));
            self.broken_promises = self
                .broken_promises
                .saturating_add(u32::from(self.is_promised));
            self.unrecorded = 0;
        }
    }

    /// Metadata could not be read or written while `fencing_epoch` was verified.
    fn cut_short(&mut self, fencing_epoch: u64) {
        if !self.is_counted(fencing_epoch) {
            self.unrecorded = self.unrecorded.saturating_add(1);
        }
    }

    /// `first`, doubled `times` times, up to [`BLIND_CAMPAIGN_CAP`].
    fn doubled(first: Duration, times: u32) -> Duration {
        first
            .saturating_mul(2_u32.saturating_pow(times))
            .min(BLIND_CAMPAIGN_CAP)
    }

    /// How long a refused node leaves the lease alone when nothing it can see
    /// lets it promote. `foreseen`: the replicas answered, and would refuse it.
    fn wait(&self, foreseen: bool, climbing: bool, lease: Duration) -> Duration {
        let blind = if climbing {
            BLIND_CAMPAIGN_FIRST
        } else {
            Self::doubled(BLIND_CAMPAIGN_FIRST, self.blind)
        };
        if foreseen || self.blind > 0 {
            return blind;
        }
        match self.refused {
            0 | 1 => Duration::ZERO,
            refused => Self::doubled(lease, refused - 2).min(blind),
        }
    }

    /// What is left at `now` before this node may campaign on `prospect`;
    /// `None` when it may, which it is then taken to do. Waits run from the
    /// first call after the last campaign.
    fn hold(
        &mut self,
        prospect: Prospect,
        climbing: bool,
        lease: Duration,
        now: tokio::time::Instant,
    ) -> Option<Duration> {
        let foreseen = prospect != Prospect::Unknown;
        let wait = match prospect {
            Prospect::CutShort => match self.unrecorded {
                0..=3 => Duration::ZERO,
                failed => Self::doubled(lease, failed - 4).min(BLIND_CAMPAIGN_FIRST),
            },
            _ => self.wait(foreseen, climbing, lease),
        };
        let since = *self.waiting_since.get_or_insert(now);
        let waited_out = wait.saturating_sub(now.saturating_duration_since(since));
        let mut left = waited_out;
        match prospect {
            Prospect::Promising => {
                let since = *self.promising_since.get_or_insert(now);
                let steady = match self.broken_promises {
                    0 => Duration::ZERO,
                    broken => Self::doubled(lease, broken - 1),
                };
                left = left.min(steady.saturating_sub(now.saturating_duration_since(since)));
            }
            Prospect::Refusal(_) | Prospect::CutShort => self.promising_since = None,
            // A look decides that: see `look_ends_the_wait`.
            Prospect::Unknown => {}
        }
        if !left.is_zero() {
            return Some(left);
        }
        self.is_promised = prospect == Prospect::Promising;
        self.is_blind = wait >= BLIND_CAMPAIGN_FIRST
            && waited_out.is_zero()
            && !climbing
            && prospect != Prospect::CutShort;
        None
    }

    /// Whether what a node saw, that could not ask, lets it campaign before its
    /// wait has run out: news at once, and a majority it knows already on the
    /// terms of any promise.
    fn look_ends_the_wait(
        &mut self,
        outlook: &Outlook,
        counted: Option<&[Uuid]>,
        climbing: bool,
        lease: Duration,
        now: tokio::time::Instant,
    ) -> bool {
        if self.learn(outlook, counted) {
            return true;
        }
        if !outlook.majority {
            self.promising_since = None;
            return false;
        }
        self.hold(Prospect::Promising, climbing, lease, now)
            .is_none()
    }

    /// Take `outlook` into account: whether it holds news that could let this
    /// node promote, which starts the count of refusals again. `counted` are
    /// the replicas whose answers counted when they were last asked, `None` if
    /// they never were.
    fn learn(&mut self, outlook: &Outlook, counted: Option<&[Uuid]>) -> bool {
        let known =
            self.known.get_or_insert_with(|| Known {
                // What there was to see at the last refusal, as near as this can
                // tell: a replica that did not count then and would now came back
                // since. An attestation is always news once: it is an operator
                // asking for a campaign.
                replicas: KnownReplicas::of(outlook.replicas.iter().filter(|peek| {
                    counted.is_none_or(|counted| counted.contains(&peek.node_uuid))
                })),
                counts_recorded_set: outlook.counts_recorded_set,
                attestation: None,
            });
        let mut news = outlook.counts_recorded_set && !known.counts_recorded_set;
        known.counts_recorded_set = outlook.counts_recorded_set;
        if outlook.attestation.is_some() && outlook.attestation != known.attestation {
            known.attestation = outlook.attestation;
            news = true;
        }
        for peek in &outlook.replicas {
            if known.replicas.is_news(peek) {
                known.replicas.note(peek);
                news = true;
            }
        }
        if news {
            self.refused = 0;
            self.blind = 0;
            self.is_blind = false;
            self.is_promised = true;
            self.waiting_since = None;
        }
        news
    }
}

/// How often [`warn_due`] lets one key's warning through.
const WARN_EVERY: Duration = Duration::from_secs(30);

/// What one successful marker publication proved: the epoch whose marker
/// is now quorum-acked, and the high-water mark it published (review).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublishedMarker {
    pub epoch: u64,
    pub committed: u64,
}

/// Publishes into a live broker.
///
/// On a replicated v2 range the probed boundary is NOT published here (#240,
/// Raft §5.4.2): a boundary established by counting other replicas' pasts is
/// a CANDIDATE value, and the only thing that may raise the published
/// high-water mark is an entry of this epoch that a quorum holds. So
/// `promote` adopts the epoch and stashes the candidate; the driver
/// ([`Self::drive_boundary_marker`]) appends the epoch's marker, proves it on
/// a quorum, and publishes the marker's END — which covers the candidate,
/// because the election restriction (§5.4.1, #342) guarantees the winner
/// holds everything the boundary names. Until then the watermark stays at
/// the durable floor the broker opened with (#402), so consumers see
/// nothing this epoch has not proven and a produce that lands first commits
/// the marker prefix implicitly, which is Raft's own rule.
///
/// The consequence is deliberate: on a range where a majority cannot hold
/// the new leader's tail, promotion establishes, appends, and then refuses
/// to publish until repair closes the gap. Failover on such a range is
/// slower to serve; the alternative was publishing a boundary nothing
/// proved. A v1-format range keeps the pre-marker publication path — its
/// frame cannot carry a marker consumers could be shielded from — and a
/// standalone range has no quorum to convince and no other past to trust,
/// so neither is gated.
pub struct BrokerLeasePublisher {
    broker: Arc<LocalBroker>,
    /// The epoch whose boundary marker has yet to be quorum-acked, if any.
    /// Cleared by publication, or by a demotion or suspension — a fenced
    /// leader's marker refuses anyway, and the driver must not spin on it.
    pending_marker: std::sync::Mutex<Option<u64>>,
    /// Woken on every change to `pending_marker`, so the driver waits
    /// rather than polls.
    marker_changed: tokio::sync::Notify,
}

impl BrokerLeasePublisher {
    pub fn new(broker: Arc<LocalBroker>) -> Self {
        Self {
            broker,
            pending_marker: std::sync::Mutex::new(None),
            marker_changed: tokio::sync::Notify::new(),
        }
    }

    /// Whether promotion on this broker publishes through the marker: only a
    /// replicated v2 range can append one a quorum proves and consumers
    /// never see. Public so a role that knows the answer is "never" can
    /// skip spawning a driver that would only ever park.
    pub fn gates_on_marker(&self) -> bool {
        self.broker.cluster_committed().is_some()
            && self.broker.segment_format() == vtop_broker::SegmentFormat::V2
    }

    /// The epoch whose boundary is established but not yet published.
    pub fn pending_marker_epoch(&self) -> Option<u64> {
        *self
            .pending_marker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Pend `epoch`'s marker unless a newer epoch is already pending
    /// (review): promotion rounds can arrive reordered, and a stale one
    /// must not replace the marker the current epoch still owes.
    fn pend_marker(&self, epoch: u64) {
        let mut pending = self
            .pending_marker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if pending.is_some_and(|current| current > epoch) {
            return;
        }
        *pending = Some(epoch);
        // The gate is raised UNDER the same lock that pends the marker, so
        // no fetch can slip between the promotion and the refusal.
        self.broker.set_boundary_pending(true);
        drop(pending);
        self.marker_changed.notify_one();
    }

    /// Retire the pending marker only if it is `epoch`'s (review): a delayed
    /// demotion or suspension naming an older epoch says nothing about the
    /// newer epoch's marker, whose lease the broker still holds.
    fn retire_marker(&self, epoch: u64) {
        let mut pending = self
            .pending_marker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *pending == Some(epoch) {
            *pending = None;
            self.broker.set_boundary_pending(false);
            drop(pending);
            self.marker_changed.notify_one();
        }
    }

    /// One attempt at the pending marker, answering only the mark: the
    /// tests' shorthand over [`Self::publish_pending_boundary`].
    #[cfg(test)]
    pub fn try_publish_pending_boundary(&self) -> Result<Option<u64>, String> {
        self.publish_pending_boundary()
            .map(|published| published.map(|published| published.committed))
    }

    /// One attempt at the pending marker: `Ok(Some(published))` names the
    /// epoch whose marker went out and the mark it published, `Ok(None)`
    /// found nothing pending, `Err` names why it stays pending. The pending
    /// epoch is read INSIDE this call, so a re-grant between a caller's own
    /// read and this one publishes the newer marker — and a caller that
    /// reports the epoch must report the one answered here, not the one it
    /// captured (review). Synchronous and blocking (an fsync plus a
    /// replication round trip), so the driver runs it on the blocking pool.
    pub fn publish_pending_boundary(&self) -> Result<Option<PublishedMarker>, String> {
        let Some(epoch) = self.pending_marker_epoch() else {
            return Ok(None);
        };
        match self.broker.publish_boundary_marker(epoch) {
            Ok(mark) => {
                // Cleared only if this is still the epoch that was pending: a
                // re-grant between the attempt and here is a newer marker to
                // publish, not a job done.
                let mut pending = self
                    .pending_marker
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if *pending == Some(epoch) {
                    *pending = None;
                    // Proven: the mark is published, and fetch may serve it.
                    self.broker.set_boundary_pending(false);
                }
                Ok(Some(PublishedMarker {
                    epoch,
                    committed: mark,
                }))
            }
            Err(error) => Err(error.to_string()),
        }
    }

    /// Publish every pending boundary marker until told to stop: retried
    /// with a bounded backoff while a quorum cannot hold the marker, woken
    /// the moment a new promotion or a demotion changes what is pending.
    /// The retry is the whole point — the refusal is the #340 wall, and the
    /// boundary must publish the instant repair closes the gap, without a
    /// restart and without anybody re-promoting.
    ///
    /// A closed shutdown watch is not a shutdown: the arm stops being polled
    /// and the driver keeps serving whoever still owns it, the same rule the
    /// supervisor's adapters follow.
    pub async fn drive_boundary_marker(
        self: Arc<Self>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) {
        let mut attempts: u32 = 0;
        let mut watch_closed = false;
        loop {
            if *shutdown.borrow() {
                return;
            }
            let Some(epoch) = self.pending_marker_epoch() else {
                attempts = 0;
                tokio::select! {
                    _ = self.marker_changed.notified() => {}
                    changed = shutdown.changed(), if !watch_closed => {
                        if changed.is_err() {
                            watch_closed = true;
                        } else if *shutdown.borrow() {
                            return;
                        }
                    }
                }
                continue;
            };
            let publisher = Arc::clone(&self);
            let outcome =
                tokio::task::spawn_blocking(move || publisher.publish_pending_boundary()).await;
            match outcome {
                Ok(Ok(Some(PublishedMarker {
                    epoch: published,
                    committed,
                }))) => {
                    attempts = 0;
                    // THE EPOCH THAT WENT OUT, not the one read above
                    // (review): a re-grant between the two publishes the
                    // newer marker, and the harness waits for that one by
                    // number.
                    tracing::info!(
                        range = %self.broker.range().range_id,
                        fencing_epoch = published,
                        committed_high_watermark = committed,
                        "boundary marker quorum-acked; the high-water mark is published"
                    );
                    // The harness-readable line, beside the structured one:
                    // scenarios assert this exact event.
                    vtop_meta::stdout_line!(
                        "boundary_marker_published epoch={published} committed={committed} range={}",
                        self.broker.range().range_id
                    );
                    use std::io::Write;
                    std::io::stdout().flush().ok();
                }
                Ok(Ok(None)) => {}
                Ok(Err(reason)) => {
                    attempts = attempts.saturating_add(1);
                    // The first refusal and every twentieth after it: the
                    // condition is expected to persist for as long as repair
                    // takes, and a log line per attempt would bury the
                    // reason under its own repetitions.
                    if attempts == 1 || attempts.is_multiple_of(20) {
                        tracing::warn!(
                            range = %self.broker.range().range_id,
                            fencing_epoch = epoch,
                            attempts,
                            %reason,
                            "boundary marker not yet published; the high-water mark stays \
                             at the durable floor until a majority holds this epoch's tail"
                        );
                    }
                    let backoff = std::time::Duration::from_millis(
                        250_u64.saturating_mul(1_u64 << attempts.min(3)),
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(backoff) => {}
                        _ = self.marker_changed.notified() => {}
                        changed = shutdown.changed(), if !watch_closed => {
                            if changed.is_err() {
                                watch_closed = true;
                            } else if *shutdown.borrow() {
                                return;
                            }
                        }
                    }
                }
                Err(join) => {
                    let why = vtop_meta::task_ended(join.is_panic(), &join);
                    tracing::error!(%why, "boundary marker attempt ended abnormally; retrying");
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
            }
        }
    }
}

/// Beside the runtime, all three: they wait for the lease view's lock, which an
/// append holds over its fsync. The agent that calls them is a task among
/// others, and a disk that hangs would take a worker thread along with it. Each
/// returns when its work is done, so the agent's own order does not change.
impl LeasePublisher for BrokerLeasePublisher {
    fn promote(&self, fencing_epoch: u64, committed_offset: Option<u64>, rivals: &[Rival]) {
        beside_the_runtime(|| self.promote_now(fencing_epoch, committed_offset, rivals));
    }

    fn demote(&self, fencing_epoch: u64) {
        beside_the_runtime(|| self.demote_now(fencing_epoch));
    }

    fn suspend(&self, fencing_epoch: u64) {
        beside_the_runtime(|| self.suspend_now(fencing_epoch));
    }

    /// Not beside the runtime: it does not wait for an append.
    fn observe_term(&self, fencing_epoch: u64, term: LeaseTerm) {
        self.broker
            .meta_fencing_epoch()
            .observe_term(fencing_epoch, term);
    }
}

/// What the three calls of [`LeasePublisher`] do.
impl BrokerLeasePublisher {
    fn promote_now(&self, fencing_epoch: u64, committed_offset: Option<u64>, rivals: &[Rival]) {
        let gated = self.gates_on_marker();
        if gated {
            // THE GATE GOES UP BEFORE THE LEASE GOES LIVE (review): a fetch
            // that takes the metadata lock between activation and the gate
            // would pass its lease check and serve the unproven floor. Raised
            // first, a fetch in that window is refused — retryably — and
            // nothing is served that this epoch has not proven. A stale
            // round restores the gate to whatever the current marker needs.
            self.broker.set_boundary_pending(true);
        }
        // Both values must end up equal or the broker refuses every request.
        // The order is not a safety question — produce checks equality, so any
        // window between the two writes fails closed — but both must happen.
        self.broker.adopt_fencing_epoch(fencing_epoch);
        // What this leader may vouch for of what it inherited (#727), in force
        // before the lease is live: nothing is acknowledged or shown without.
        self.broker.begin_tenure(fencing_epoch, rivals);
        if !gated {
            // The pre-marker publication path, kept ONLY where no marker can
            // exist: a v1 range cannot shield consumers from one, and a
            // standalone range (no cluster cell) has nothing to prove and
            // nothing to publish here either.
            if self.broker.held_fencing_epoch() != fencing_epoch {
                tracing::debug!(
                    range = %self.broker.range().range_id,
                    fencing_epoch,
                    held = self.broker.held_fencing_epoch(),
                    "stale promotion round; the newer epoch's boundary stands"
                );
                return;
            }
            if let Some(boundary) = committed_offset {
                self.broker.offer_boundary(boundary);
            }
        }
        self.broker.meta_fencing_epoch().set(fencing_epoch);
        if !gated {
            // Always, also when the mark did not move: the followers may not
            // have it, and no round tells them on a range nobody writes to.
            self.broker.announce_mark();
        }
        if gated {
            // AFTER the epoch is adopted, so the driver's first attempt finds
            // a broker that holds the epoch rather than one that refuses it
            // for a reason that will clear a microsecond later. And only if
            // the adoption stands (review): adoption is monotonic, so a
            // stale round names an epoch the broker has moved past, and the
            // marker it would pend is one the newer epoch's would supersede
            // anyway — pending it would only displace the marker still owed.
            if self.broker.held_fencing_epoch() != fencing_epoch {
                tracing::debug!(
                    range = %self.broker.range().range_id,
                    fencing_epoch,
                    held = self.broker.held_fencing_epoch(),
                    "stale promotion round; the held epoch's marker stays pending"
                );
                self.broker
                    .set_boundary_pending(self.pending_marker_epoch().is_some());
                return;
            }
            tracing::info!(
                range = %self.broker.range().range_id,
                fencing_epoch,
                candidate_boundary = ?committed_offset,
                "promotion established a candidate boundary; publishing through this \
                 epoch's marker rather than by trusting the count (#240, §5.4.2)"
            );
            self.pend_marker(fencing_epoch);
        }
    }

    fn demote_now(&self, fencing_epoch: u64) {
        // Only the metadata view is cleared. The held epoch stays where it is:
        // it records what this process was last granted, and rewinding it
        // would let a later stale grant look current.
        // FENCE FIRST, gate second (review): a fetch between the two would
        // otherwise pass an active lease and find the gate already down.
        // Deactivated first, it is refused as fenced, which is the truth.
        self.broker.meta_fencing_epoch().clear_lease(fencing_epoch);
        self.retire_marker(fencing_epoch);
        self.broker.retire_inherited_wait();
    }

    fn suspend_now(&self, fencing_epoch: u64) {
        // NOT `clear_lease`: that records the epoch in `released_through`,
        // after which a successful re-promotion at the same epoch could never
        // reactivate the view — the broker would stay fenced under its own
        // live lease until an external epoch change.
        // The pending marker goes too: a suspended lease refuses the marker,
        // and the re-promotion that lifts the suspension pends it again — a
        // republish at the same epoch rides the duplicate path. Suspended
        // FIRST, then retired, for the reason `demote` gives.
        self.broker.meta_fencing_epoch().suspend(fencing_epoch);
        self.retire_marker(fencing_epoch);
        self.broker.retire_inherited_wait();
    }
}

/// The decision to keep holding an epoch through a quorum miss, and the
/// budget state that follows it (#375).
///
/// A pure function on purpose. The policy is the part worth testing — that the
/// hold is bounded, that the bound belongs to an epoch rather than to the
/// process, and that it is measured in the unit it is described in — and the
/// surrounding method needs a live admin client, which is the same reason
/// [`Promoter`] is split out from [`LeaseAgent`].
struct QuorumMissBudget {
    /// Whether to renew, holding this epoch still for another round.
    hold: bool,
    /// The state to carry into the next round.
    state: Option<QuorumMissHold>,
}

/// How much of an epoch's hold is left.
///
/// LATCHED, not recomputed from a timestamp every round (review). Comparing
/// wall clock against a stored deadline means a clock that steps backwards —
/// NTP correction, a VM restored from a snapshot — reopens a window that had
/// already closed, and the hold restarts. Once an epoch's window is spent it
/// stays spent, because "we already decided this" is a fact and not a
/// measurement.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum QuorumMissHold {
    /// Holding `epoch` until `until_ms`.
    Until { epoch: u64, until_ms: i64 },
    /// `epoch`'s window is closed and does not reopen.
    Spent { epoch: u64 },
}

impl QuorumMissHold {
    fn epoch(self) -> u64 {
        match self {
            Self::Until { epoch, .. } | Self::Spent { epoch } => epoch,
        }
    }
}

/// WALL CLOCK, NOT ROUND COUNT (review). The bound is described as two lease
/// lifetimes and was counted in poll rounds, which are not the same thing: a
/// probe against blackholed replicas spends the fence deadline before the poll
/// interval is applied, so N rounds can be several times N poll intervals.
///
/// `hold_for` is ONE lease lifetime, not two, and the difference is the
/// promise (review). The last renewal inside the window extends the metadata
/// lease by a further full lifetime, so a window of two would hold the epoch
/// for nearly three. One in, one trailing, two total — which is what a
/// survivor is waiting on.
///
/// A range that recovered and later missed again gets a FRESH window rather
/// than inheriting a spent one, which is why the epoch travels with the state:
/// the two situations are indistinguishable from the deadline alone.
fn quorum_miss_budget(
    fencing_epoch: u64,
    now_ms: i64,
    carried: Option<QuorumMissHold>,
    hold_for: Duration,
) -> QuorumMissBudget {
    let carried = carried.filter(|held| held.epoch() == fencing_epoch);
    match carried {
        // Already decided, and not revisited: see `QuorumMissHold`.
        Some(QuorumMissHold::Spent { epoch }) => QuorumMissBudget {
            hold: false,
            state: Some(QuorumMissHold::Spent { epoch }),
        },
        Some(QuorumMissHold::Until { epoch, until_ms }) if now_ms < until_ms => QuorumMissBudget {
            hold: true,
            state: Some(QuorumMissHold::Until { epoch, until_ms }),
        },
        // The window just closed. Latch it.
        Some(QuorumMissHold::Until { epoch, .. }) => QuorumMissBudget {
            hold: false,
            state: Some(QuorumMissHold::Spent { epoch }),
        },
        // First miss on this epoch, or a different epoch entirely.
        None => QuorumMissBudget {
            hold: true,
            state: Some(QuorumMissHold::Until {
                epoch: fencing_epoch,
                until_ms: now_ms
                    .saturating_add_unsigned(hold_for.as_millis().min(i64::MAX as u128) as u64),
            }),
        },
    }
}

/// What a promotion attempt decided, as distinct from whether it succeeded.
///
/// `publish_held` returned a bare bool and every `false` was treated alike:
/// stop renewing, let the lease lapse. For an eligibility refusal that is the
/// point — the lapse is how the range reaches the replica the refusal named.
/// For a quorum MISS it is backwards, and #375 is what it costs.
///
/// A replica refuses a fence precisely when the epoch is above the grant it
/// has observed, and lapsing is how the epoch goes UP: acquisition mints
/// `fencing_epoch + 1` where renewal mints nothing. So the answer to "my
/// followers are behind me" was to get further ahead of them, every lease
/// lifetime, without bound.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Promoted {
    /// Servable at this epoch.
    Yes,
    /// Refused on an eligibility verdict: a peer is the better holder, and
    /// letting the lease lapse is the mechanism that hands it over.
    Refused,
    /// Refused because too few replicas answered. No rival can serve this
    /// range either — the missing answers are the ones a rival would need —
    /// so the epoch is worth holding still while they catch up.
    QuorumMissed,
}

/// Owns everything about believing this node leads: verifying the boundary,
/// publishing the epoch, and giving it up.
///
/// Separate from [`LeaseAgent`] so the transitions can be tested without an
/// admin client — the interesting behaviour here is not "can we reach
/// metadata", it is what happens when a quorum will not answer.
/// Records a promotion's outcome on its transition record in metadata
/// (#240 item 5) — and, for an established boundary, does so BEFORE the
/// boundary is exposed (#449, review): a boundary a client has seen must be
/// in the chain a later promotion reads its floor from. A holder that dies
/// between the record and the promote leaves a floor higher than anything it
/// published, which is safe; one that dies between the grant and the record
/// never published, so its `Pending` record is rightly no floor.
#[async_trait::async_trait]
pub trait TransitionReporter: Send + Sync {
    /// Record `outcome` under `request_id`. The caller chooses the id so that
    /// a report whose answer never arrived can be sent again AS THE SAME
    /// REQUEST: metadata's dedup table then answers with what the first one
    /// did, instead of a fresh report being refused because the first one
    /// already recorded the outcome (review of #566).
    async fn report(
        &self,
        fencing_epoch: u64,
        outcome: vtop_meta::PromotionOutcome,
        request_id: Uuid,
    ) -> Result<(), ReportFailure>;
}

/// Why a promotion report did not succeed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReportFailure {
    /// Metadata answered, and the answer was no.
    Refused(String),
    /// No answer: it may or may not have been recorded.
    Unanswered(String),
}

impl std::fmt::Display for ReportFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReportFailure::Refused(why) | ReportFailure::Unanswered(why) => f.write_str(why),
        }
    }
}

/// An Established report whose answer never arrived, kept so the next round
/// resolves it before anything else (review of #566).
#[derive(Clone, Debug)]
struct UnansweredReport {
    fencing_epoch: u64,
    outcome: vtop_meta::PromotionOutcome,
    committed_offset: Option<u64>,
    /// As the probe behind `committed_offset` found them (#727). They still
    /// stand: the replicas it fenced stay fenced at this epoch.
    rivals: Vec<Rival>,
    request_id: Uuid,
}

/// The reporter over the admin plane: a bounded proposal, retried a few
/// times with backoff, that returns only once metadata answered
/// `TransitionRecorded` — or the reason it did not.
struct AdminTransitionReporter {
    admin: Arc<dyn LeaseMetadata>,
    topic_uuid: Uuid,
    range_uuid: Uuid,
    node_uuid: Uuid,
    attempt_deadline: Duration,
}

#[async_trait::async_trait]
impl TransitionReporter for AdminTransitionReporter {
    async fn report(
        &self,
        fencing_epoch: u64,
        outcome: vtop_meta::PromotionOutcome,
        request_id: Uuid,
    ) -> Result<(), ReportFailure> {
        let env = CommandEnvelope {
            request_id,
            issued_at_ms: now_ms(),
        };
        let report =
            |outcome: vtop_meta::PromotionOutcome| MetadataCommand::ReportPromotionOutcome {
                env,
                topic_uuid: self.topic_uuid,
                range_uuid: self.range_uuid,
                holder_node_uuid: self.node_uuid,
                fencing_epoch,
                outcome,
            };
        let mut command = report(outcome.clone());
        // Whether the legacy form is what is being sent (#577); a report with
        // no verdicts to drop starts there.
        let mut legacy = !outcome.records_lineage();
        let mut backoff = Duration::from_millis(500);
        let mut last = String::new();
        for attempt in 1..=5_u32 {
            match tokio::time::timeout(self.attempt_deadline, self.admin.propose(command.clone()))
                .await
            {
                // VERDICTS ARE REFUSED BELOW THEIR FEATURE LEVEL (#577), and
                // by any metadata node that predates them. Either refusal
                // happens before replication, so the same request id is
                // free, and the report goes again at once in the form that
                // tier records - without verdicts and without the Unknown
                // answers, which a reader of that form would count by
                // offset. Not doing this would leave the promotion
                // unreported, and an unreported boundary is never exposed:
                // a data node upgraded ahead of its metadata tier would
                // never serve.
                Ok(Err(error))
                    if !legacy && vtop_meta::transport::refuses_lineage_verdicts(&error) =>
                {
                    tracing::warn!(
                        range = %self.range_uuid,
                        fencing_epoch,
                        %error,
                        "metadata does not record lineage verdicts yet (feature level below \
                         {}); recording this promotion without them, and without the answers \
                         whose lineage was unknown",
                        vtop_meta::LINEAGE_VERDICTS_FEATURE_LEVEL
                    );
                    legacy = true;
                    command = report(outcome.without_lineage());
                    continue;
                }
                // THE OVERRIDE'S PAYLOADS ARE REFUSED BELOW LEVEL 8 (#636),
                // before replication. The lineage-unproven refusal goes
                // again as the quorum shortfall it was recorded as before
                // the reason existed. An attested promotion has no older
                // form, so it is refused outright: it is never recorded,
                // and so never exposed.
                Ok(Err(error)) if vtop_meta::transport::refuses_promote_unproven(&error) => {
                    let refusal = matches!(
                        &command,
                        MetadataCommand::ReportPromotionOutcome {
                            outcome: vtop_meta::PromotionOutcome::Refused {
                                reason: vtop_meta::PromotionRefusal::LineageUnproven,
                            },
                            ..
                        }
                    );
                    if !refusal {
                        return Err(ReportFailure::Refused(format!(
                            "metadata cannot record a promotion made under an attestation \
                             ({error}); the transition stays as it was"
                        )));
                    }
                    tracing::warn!(
                        range = %self.range_uuid,
                        fencing_epoch,
                        %error,
                        "metadata does not record the lineage-unproven refusal reason yet \
                         (feature level below {}); recording it as a quorum shortfall",
                        vtop_meta::PROMOTE_UNPROVEN_FEATURE_LEVEL
                    );
                    command = report(outcome.without_unproven_refusal());
                    continue;
                }
                Ok(Ok(response)) => match response.response {
                    MetadataResponse::TransitionRecorded { .. } => {
                        tracing::info!(
                            range = %self.range_uuid,
                            fencing_epoch,
                            attempt,
                            "promotion outcome recorded against the epoch's transition"
                        );
                        return Ok(());
                    }
                    other => {
                        return Err(ReportFailure::Refused(format!(
                            "metadata refused the promotion report ({other:?}); the transition \
                             stays as it was"
                        )));
                    }
                },
                Ok(Err(error)) => last = format!("promotion report not delivered: {error}"),
                Err(_) => {
                    last = format!(
                        "promotion report not answered within {:?}",
                        self.attempt_deadline
                    )
                }
            }
            tracing::warn!(range = %self.range_uuid, fencing_epoch, attempt, %last, "retrying");
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(4));
        }
        Err(ReportFailure::Unanswered(format!(
            "{last} (after 5 attempts)"
        )))
    }
}

/// Promotion refusals by reason, and promotions made under an operator's
/// attestation, as this data node counted them (#636): the observable that
/// tells a range refused for want of provable lineage from one refused for
/// want of replicas, without a wire change. Shared between a range's lease
/// agent and its metrics collector.
#[derive(Debug, Default)]
pub struct PromotionRefusals {
    by_reason: [std::sync::atomic::AtomicU64; 5],
    attested: std::sync::atomic::AtomicU64,
    /// Whether the range's lease is free and this node is sitting out (#727).
    withheld: std::sync::atomic::AtomicBool,
    /// Grants this node did not use, because replicas knew the epoch already.
    unused_epochs: std::sync::atomic::AtomicU64,
}

impl PromotionRefusals {
    /// Every reason, in the order [`PromotionRefusals::snapshot`] reports.
    pub const REASONS: [vtop_meta::PromotionRefusal; 5] = [
        vtop_meta::PromotionRefusal::QuorumUnavailable,
        vtop_meta::PromotionRefusal::LeaderBehind,
        vtop_meta::PromotionRefusal::CandidateBehindVoters,
        vtop_meta::PromotionRefusal::BelowPublished,
        vtop_meta::PromotionRefusal::LineageUnproven,
    ];

    fn slot(reason: vtop_meta::PromotionRefusal) -> usize {
        Self::REASONS
            .iter()
            .position(|known| *known == reason)
            .expect("every reason is listed")
    }

    pub fn record(&self, reason: vtop_meta::PromotionRefusal) {
        self.by_reason[Self::slot(reason)].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn record_attested(&self) {
        self.attested
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Each reason with how many refusals it has caused.
    pub fn snapshot(&self) -> Vec<(vtop_meta::PromotionRefusal, u64)> {
        Self::REASONS
            .iter()
            .map(|reason| {
                (
                    *reason,
                    self.by_reason[Self::slot(*reason)].load(std::sync::atomic::Ordering::Relaxed),
                )
            })
            .collect()
    }

    pub fn set_campaign_withheld(&self, withheld: bool) {
        self.withheld
            .store(withheld, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether the range's lease is free and this node is not campaigning for
    /// it, because its last attempt to lead was refused or failed.
    pub fn campaign_withheld(&self) -> bool {
        self.withheld.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn record_unused_epoch(&self) {
        self.unused_epochs
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Epochs metadata granted this node that it did not lead under, because
    /// replicas of the range knew them already.
    pub fn unused_epochs(&self) -> u64 {
        self.unused_epochs
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Promotions this node made under an operator's attestation.
    pub fn attested(&self) -> u64 {
        self.attested.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// What a verification found when it read the range's attestation (#636).
enum Attested {
    /// None live, or none readable.
    None,
    /// A live attestation names this node.
    Mine(vtop_meta::PromotionAttestation),
    /// A live attestation names another replica.
    Elsewhere,
}

impl Attested {
    /// The same, but for one that names this node and does not help it.
    fn that(self, helps: impl FnOnce(&vtop_meta::PromotionAttestation) -> bool) -> Self {
        match self {
            Attested::Mine(live) if !helps(&live) => Attested::None,
            read => read,
        }
    }
}

/// Where a verification reads the range's live promotion attestation from
/// (#636). Read only when a quorum answered but could not prove its lineage:
/// the one case the attestation can change.
#[async_trait::async_trait]
trait AttestationSource: Send + Sync {
    /// The live attestation, if any. An error is never "none" to the
    /// caller's safety - the caller counts no Unknown answer either way - but
    /// it is logged differently.
    async fn read(&self) -> Result<Option<vtop_meta::PromotionAttestation>, String>;
}

/// The attestation from metadata, over the admin plane, within the round's
/// budget like every other call a promotion makes.
struct AdminAttestationSource {
    admin: Arc<dyn LeaseMetadata>,
    topic_uuid: Uuid,
    range_uuid: Uuid,
    round: RoundClock,
    rpc_deadline: Duration,
}

#[async_trait::async_trait]
impl AttestationSource for AdminAttestationSource {
    async fn read(&self) -> Result<Option<vtop_meta::PromotionAttestation>, String> {
        let budget = self.round.budget(self.rpc_deadline);
        match tokio::time::timeout(
            budget,
            self.admin
                .read_promotion_attestation(self.topic_uuid, self.range_uuid),
        )
        .await
        {
            Ok(Ok(response)) => Ok(response.attestation),
            Ok(Err(error)) => Err(format!("read promotion attestation: {error}")),
            Err(_) => Err(format!(
                "read promotion attestation: no answer within {budget:?}"
            )),
        }
    }
}

struct Promoter {
    /// Set by the quorum-miss arm; read and cleared by the caller (#375).
    quorum_miss: bool,
    /// This node's own view, for the evidence a STANDALONE promotion can
    /// still report (review): a range with no replica set has no probe to
    /// carry its view, but its sealed prefix is as knowable as anyone's.
    local_view: Option<Arc<dyn CandidateLocalView>>,
    /// What the last verification established or why it refused, kept for
    /// the agent to report to metadata (#240 item 5) — the evidence the
    /// promotion computes and used to discard. Taken by the caller; a
    /// verification that was skipped (epoch already verified) leaves none.
    /// The outcome of the verification in progress, reported through
    /// `reporter` before the boundary is exposed (established) or before the
    /// refusal is acted on (refused).
    evidence: Option<vtop_meta::PromotionOutcome>,
    reporter: Arc<dyn TransitionReporter>,
    publisher: Arc<dyn LeasePublisher>,
    probe: Option<Arc<dyn QuorumProbe>>,
    /// The epoch whose boundary has already been verified.
    ///
    /// Verification happens once per epoch TRANSITION, not once per renewal.
    /// Re-probing a quorum every few seconds for a leader that has not changed
    /// is pure cost.
    verified_epoch: Option<u64>,
    /// This node, so `establish` can check the candidate's own probe covers
    /// the boundary it is about to publish.
    node_uuid: Uuid,
    range_uuid: Uuid,
    /// Set when a refusal was an ELIGIBILITY verdict — the quorum answered
    /// and this node's log is the problem — rather than a transient quorum
    /// miss. The agent turns it into a campaign hold-off: a refused
    /// candidate that keeps winning the acquisition race starves the very
    /// replica its own refusal named, because a suspended non-leader
    /// receives no replication with which to become eligible.
    stand_aside: bool,
    /// The highest boundary any earlier promotion of this range published,
    /// read from metadata's transition chain before each verification
    /// (#449), or the mark that the range's leaders reported since, if that is
    /// higher: the boundary established here must not fall below it.
    published_floor: Option<u64>,
    /// Where `published_floor` is read from, AFTER the probe has fenced a
    /// majority (review of #566). A floor read BEFORE the fence could miss a
    /// boundary an earlier epoch's holder published in between: it reports
    /// before it exposes, and exposes once its marker is quorum-acked -
    /// which replicas fenced at this epoch refuse. So every boundary that
    /// was ever exposed was reported before a majority fence, and a read
    /// after the fence sees it. `None` keeps `published_floor` as set (the
    /// tests set it directly).
    floor: Option<Arc<dyn FloorSource>>,
    /// The agent's round clock. A promotion runs inside a round, and its
    /// probe and transition report are network calls the round's budget must
    /// cover too: the reporter alone retries five times with backoff, which
    /// is several renew intervals (review of #566).
    round: RoundClock,
    /// An Established report sent and never answered (review of #566).
    unanswered: Option<UnansweredReport>,
    /// The replica set metadata recorded for this range, read before each
    /// verification (#553); `None` when none was ever recorded, and then the
    /// configured set is counted as it always was.
    recorded_replica_set: Option<AdminRangeReplicaSetView>,
    /// What the transition chain says about that set, read with the floor.
    set_history: Option<SetHistory>,
    /// Whether the range is known to have acknowledged records (#727). Stays
    /// set: a mark this node saw as leader is in memory only, and is gone once
    /// it follows.
    records_known: bool,
    /// The replicas that last answered with an empty log and were left out for
    /// it: see [`EmptyReplicas`].
    without_records: Vec<Uuid>,
    /// What the transition chain says each replica once held, read with the
    /// floor.
    confirmed: Option<ConfirmedPositions>,
    /// The replicas that last answered with less than that.
    behind: Vec<Behind>,
    /// Whether their answers were left out of the count for it.
    behind_left_out: bool,
    /// What the range's leaders reported that the replicas confirmed, read before the
    /// fence, and how this node compares: see [`recorded`].
    recorded: recorded::Recorded,
    /// Where the range's live promotion attestation is read (#636); `None`
    /// reads as no attestation, so no Unknown answer is ever counted.
    attestations: Option<Arc<dyn AttestationSource>>,
    /// Refusals by reason and attested promotions, for the metrics (#636).
    refusals: Arc<PromotionRefusals>,
    /// A verification refused because THIS node holds records it has no epoch
    /// history for, and nothing it can wait for changes that. Read before
    /// each campaign: see [`Promoter::prospect`] (#727).
    own_history_unproven: bool,
    /// The last epoch this node was granted and refused to serve because the
    /// replicas' answers did not make a provable majority. While the range's
    /// lapsed lease is still that one, the replicas are asked again at IT before
    /// another is minted: see [`Promoter::prospect`] (#727).
    refused_epoch: Option<u64>,
    /// The epoch of the last verification, if what the replicas answered or
    /// the recorded set refused it. Not set when metadata could not be read or
    /// written: that says nothing about the replicas, and is no reason to
    /// back off (#727).
    refused_on_verdict: Option<u64>,
    /// The epoch of the last verification, if it was that instead: metadata
    /// could not be read or written.
    cut_short: Option<u64>,
    /// The reason for `refused_on_verdict`; `None` for a replica set that is
    /// not the recorded one, which is not counted.
    last_refusal: Option<vtop_meta::PromotionRefusal>,
    /// The epoch the replicas last asked would need, when newer epochs they
    /// hold are what refuses this node: see
    /// [`crate::promotion::epoch_a_majority_would_accept`] (#727).
    epoch_to_reach: Option<u64>,
    /// The replicas whose answers counted then, `None` before the first asking
    /// of a verification.
    counted: Option<Vec<Uuid>>,
    /// A grant this node holds and did not ask the replicas about, because it
    /// has no history: see [`used_epochs`]. An attestation that comes while it
    /// holds that one is for the next.
    unchecked_epoch: Option<u64>,
    /// A grant this node holds without having asked enough replicas before it: an
    /// operator's, or one from before it started. A refusal at that epoch is not
    /// reported, see [`Self::report_refusal`].
    unasked_epoch: Option<u64>,
    /// The view the replica of this node votes by, and leads by.
    lease_view: Option<vtop_broker::MetaFencingEpoch>,
    /// The epoch this node asked the replicas at while an operator's attestation named
    /// it, by the last answer about that.
    named_at: Option<u64>,
}

/// What [`Promoter::prospect`] can tell before a campaign.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Prospect {
    /// The epoch it would mint could only be refused.
    Refusal(vtop_meta::PromotionRefusal),
    /// What refused it is gone: a majority answers now with a lineage this
    /// node can prove, or it answers and what is left (an operator's
    /// attestation, or an attested promotion to finish) is a verification's to
    /// find, or this node has the history it lacked.
    Promising,
    /// Only a campaign can tell.
    Unknown,
    /// The last verification ended because metadata could not be read or
    /// written, so there is nothing to ask the replicas.
    CutShort,
}

impl Promoter {
    /// What taking the lease now would come to, without taking it (#727).
    /// `lapsed_epoch` is the epoch of the lease record metadata still holds
    /// for the range, `None` when it was released.
    ///
    /// Campaigning is not free. Each grant is a transition record metadata
    /// keeps for good, and an entry in the epoch journal of every replica
    /// that observes it. That journal holds
    /// [`vtop_protocol::MAX_REPLICA_EPOCH_STARTS`] entries, and the next one
    /// marks the history broken. In the seven-day soak a range with no
    /// electable leader minted 87,000 epochs in 6.5 days, and that loop is
    /// what cost its last intact replica the history the range needed to
    /// recover. So two questions are asked first, and neither mints:
    ///
    /// 1. Can this node vouch for its own records? One that holds records
    ///    with no epoch history can prove no answer, its own included
    ///    (#577), whichever replicas answer.
    /// 2. If the lapsed lease is one this node was granted and refused, do
    ///    the replicas answer any better NOW, at that same epoch? They were
    ///    all asked to stop at it already: it is the re-probe a held epoch
    ///    makes every round, made after the lapse, and it writes no history.
    ///    Never at an epoch granted to another node, whose fence is not this
    ///    node's to send.
    ///
    /// They are asked on every poll, and the node campaigns in the same round
    /// as the answer that lets it promote: a history of its own, a returned
    /// or repaired replica, or a live operator's attestation naming it
    /// (#636). Meanwhile the lease is free for any replica that can lead. How
    /// long a refusal foreseen here holds the campaign back is
    /// [`CampaignBackoff`]'s to say.
    async fn prospect(&mut self, lapsed_epoch: Option<u64>) -> Prospect {
        let Some(probe) = self.probe.clone() else {
            return self.prospect_alone().await;
        };
        if self.own_history_unproven {
            // Either way it is judged afresh by the campaign this allows. In
            // particular an attested promotion whose answer is lost is looked
            // for by the next refusal, which a flag left set would prevent.
            if probe.candidate_history_is_provable() {
                self.own_history_unproven = false;
                return Prospect::Promising;
            }
            if self.attestation_here().await.is_some() {
                self.own_history_unproven = false;
                return Prospect::Unknown;
            }
            return Prospect::Refusal(vtop_meta::PromotionRefusal::LineageUnproven);
        }
        let Some(refused) = self
            .refused_epoch
            .filter(|refused| Some(*refused) == lapsed_epoch)
        else {
            return Prospect::Unknown;
        };
        if self.replica_set_mismatch().is_some() {
            return Prospect::Unknown;
        }
        let (answers, _) = self.ask_replicas(&probe, refused).await;
        let answers = self.weigh(&probe, &answers, self.empty_replicas_foreseen());
        let verdict = crate::promotion::establish(
            &answers,
            probe.replication_factor(),
            self.node_uuid,
            self.published_floor,
        );
        if let Some(objection) = self.objection_to(&verdict) {
            let lacks_records = matches!(objection, recorded::Objection::Lacks(_));
            return match self
                .word_for(&probe, refused, &answers, lacks_records)
                .await
            {
                recorded::Word::Helps => Prospect::Promising,
                _ => Prospect::Refusal(objection.reason()),
            };
        }
        match verdict {
            crate::promotion::Promotion::Established { .. } => Prospect::Promising,
            crate::promotion::Promotion::QuorumUnavailable { .. } => {
                Prospect::Refusal(vtop_meta::PromotionRefusal::QuorumUnavailable)
            }
            crate::promotion::Promotion::LineageUnproven { .. } => {
                // A node that cannot prove its own answer still campaigns
                // once a majority answers: only that verification looks for
                // an attested promotion to finish, and then sets the flag
                // above.
                let is_below = self.ends_below_published(&answers).is_some();
                let word = self.word_for(&probe, refused, &answers, is_below).await;
                let can_judge = probe.candidate_history_is_provable();
                match word {
                    recorded::Word::Helps => Prospect::Promising,
                    recorded::Word::None if !can_judge => Prospect::Promising,
                    _ if is_below => Prospect::Refusal(vtop_meta::PromotionRefusal::BelowPublished),
                    _ => Prospect::Refusal(vtop_meta::PromotionRefusal::LineageUnproven),
                }
            }
            // A log that is too short grows under another leader only, and then
            // the lapsed epoch is that one's.
            crate::promotion::Promotion::BelowPublished { .. } => {
                match self.word_for(&probe, refused, &answers, true).await {
                    recorded::Word::Helps => Prospect::Promising,
                    _ => Prospect::Refusal(vtop_meta::PromotionRefusal::BelowPublished),
                }
            }
            // Among them the verdicts that name a better holder: the
            // campaign, and what follows a refusal of it, are as they were.
            _ => Prospect::Unknown,
        }
    }

    /// What a verification would be decided by, for [`CampaignBackoff`]. A
    /// standalone range has no other replica to look at, but a recorded set
    /// and an attestation like any other.
    ///
    /// Asked only while the node is waiting, so what the asking takes delays
    /// no campaign that is due, and within `left`, the rest of that wait.
    async fn outlook(&self, known: Option<&KnownReplicas>, left: Duration) -> Outlook {
        // An empty replica that would not count is no reason to campaign, and
        // neither is an empty log of this node's own once the range is known
        // to have records.
        let rule = self.empty_replicas_foreseen();
        let own_may_count = rule == EmptyReplicas::Counted;
        let live = self.read_live_attestation().await.ok().flatten();
        let live = live.filter(|live| live.replica_node_uuid == self.node_uuid);
        // By one rule here and below, or this node sees a promise that it does not keep,
        // or keeps waiting where it could lead.
        let makes_up = |own_end: Option<u64>| {
            live.as_ref()
                .is_some_and(|live| self.makes_up_for_this_log(live, own_end))
        };
        let mut replicas = match &self.probe {
            Some(probe) => {
                let budget = self
                    .round
                    .remaining()
                    .map_or(left, |round| (round / 2).min(left));
                let known = known.map(|known| match rule {
                    EmptyReplicas::Counted => known.clone(),
                    _ => known.past_empty_answers(),
                });
                let known = known.map(|known| known.past_answers_behind(&self.behind));
                let look = probe.peek(Some(budget), known.as_ref());
                let seen = self.within_round(look).await.unwrap_or_default();
                // This node's own answer comes first, and ends the look if it is not
                // the known one. If an operator's word makes up for what speaks against
                // its log, the others decide.
                let size = probe.replication_factor();
                let is_own_alone = seen.len() == 1 && size > 1;
                let own_end = seen.first().and_then(|own| own.answer?.next_offset);
                if is_own_alone
                    && makes_up(own_end)
                    && !self.own_log_may_lead(&held_by(&seen), size)
                {
                    let look = probe.peek(Some(budget), None);
                    self.within_round(look).await.unwrap_or_default()
                } else {
                    seen
                }
            }
            None => Vec::new(),
        };
        let mut answers = held_by(&replicas);
        let replication_factor = self
            .probe
            .as_ref()
            .map_or(1, |probe| probe.replication_factor());
        let own_log_may_lead = self.own_log_may_lead(&answers, replication_factor);
        // As the last fence found them, as long as they hold no more. Nothing is
        // derived here: only a fence says what a replica holds.
        let still_behind: Vec<Behind> = self
            .behind
            .iter()
            .filter(|replica| {
                let now = answers.iter().find(|answer| answer.node == replica.node);
                now.is_some_and(|answer| answer.offset < replica.confirmed)
            })
            .copied()
            .collect();
        let behind_left_out =
            crate::confirmed::left_out(&still_behind, replication_factor, self.node_uuid, &answers);
        for answer in &mut answers {
            answer.is_provable &= !behind_left_out.contains(&answer.node);
        }
        let mut left_out = rule.left_out(self.node_uuid, &answers);
        left_out.extend(behind_left_out);
        if !own_log_may_lead {
            left_out.push(self.node_uuid);
        }
        if !own_may_count {
            left_out.extend(
                answers
                    .iter()
                    .filter(|own| own.node == self.node_uuid && own.offset == 0)
                    .map(|own| own.node),
            );
        }
        for peek in &mut replicas {
            if left_out.contains(&peek.node_uuid) {
                if let Some(answer) = &mut peek.answer {
                    answer.provable = false;
                }
            }
        }
        let counts_recorded_set = self.replica_set_mismatch().is_none();
        let own_end = replicas
            .iter()
            .find(|peek| peek.node_uuid == self.node_uuid)
            .and_then(|own| own.answer?.next_offset);
        // A replica that holds more gives no vote, whoever was named. Were it counted,
        // or its answer news, this node would campaign again and again for nothing, and
        // then wait long when one comes back that does vote for it.
        let holds_more = |answer: &PeekedReplica| {
            let ends = own_end.zip(answer.next_offset);
            ends.is_some_and(|(own, end)| end > own)
        };
        for answer in replicas.iter_mut().filter_map(|peek| peek.answer.as_mut()) {
            answer.provable &= !holds_more(answer);
        }
        // An operator's word makes up for what the others cannot prove, as in the
        // verification. One that accepts a loss does not while another replica may have
        // the records.
        let accepts_a_loss = live
            .as_ref()
            .is_some_and(|live| live.accepted_mark.is_some());
        let is_named =
            makes_up(own_end) && !(accepts_a_loss && !self.peeked_holders(&replicas).is_empty());
        let own = replicas
            .iter()
            .find(|peek| peek.node_uuid == self.node_uuid);
        let votes = |peek: &ReplicaPeek| {
            peek.answer
                .is_some_and(|answer| (answer.provable || is_named) && !holds_more(&answer))
        };
        let majority = self.probe.as_ref().is_some_and(|probe| {
            replicas.iter().filter(|peek| votes(peek)).count()
                >= crate::promotion::majority(probe.replication_factor())
                && own.is_some_and(votes)
        });
        Outlook {
            replicas,
            majority: majority && counts_recorded_set,
            counts_recorded_set,
            attestation: live.map(|live| live.attestation_id),
        }
    }

    /// The live attestation, when it names this node (#636). One that cannot
    /// be read counts as none for this round only: metadata that cannot
    /// answer the read could not grant the lease either.
    async fn attestation_here(&self) -> Option<Uuid> {
        let live = self.read_live_attestation().await.ok()??;
        (live.replica_node_uuid == self.node_uuid).then_some(live.attestation_id)
    }

    /// The live attestation, if there is one. An error if metadata did not answer, or
    /// this node does not read any.
    async fn read_live_attestation(&self) -> Result<Option<vtop_meta::PromotionAttestation>, ()> {
        let source = self.attestations.clone().ok_or(())?;
        let read = self.within_round(source.read()).await;
        read.ok_or(())?.map_err(drop)
    }

    fn waits_for_missing_records(&self) -> Option<(MissingRecords, Duration)> {
        self.probe.as_ref()?.waits_for_missing_records()
    }

    /// Whether an operator's attestation that can be used names this node, for
    /// [`Self::expose`]. `None` if nobody answered. Within the time that
    /// [`Self::ask_replicas`] has, which it is asked beside.
    async fn is_named(&self) -> Option<bool> {
        self.lease_view.as_ref()?;
        let read = self.read_live_attestation();
        let live = match self.round.remaining() {
            Some(left) => tokio::time::timeout(left / 2, read).await.ok()?,
            None => read.await,
        }
        .ok()?;
        let names = |live: vtop_meta::PromotionAttestation| {
            live.replica_node_uuid == self.node_uuid && self.covers_the_mark(&live)
        };
        Some(live.is_some_and(names))
    }

    /// Serve at `fencing_epoch`, whose promotion metadata has recorded.
    fn expose(&mut self, fencing_epoch: u64, committed_offset: Option<u64>, rivals: &[Rival]) {
        // If an operator named this node, the records it lacks were given up, also
        // when the others gave it a majority as in any election. So it does not stop
        // when a replica with them comes back.
        let named = self.named_at == Some(fencing_epoch);
        if let Some(view) = self.lease_view.as_ref().filter(|_| named) {
            view.loss_was_accepted(fencing_epoch);
        }
        self.publisher
            .promote(fencing_epoch, committed_offset, rivals);
        self.verified_epoch = Some(fencing_epoch);
        // It was about the log that stood for election, and what this node writes and
        // reports from here on is not in it.
        self.recorded = Default::default();
    }

    /// Fence the replicas at `fencing_epoch` and collect their answers. A
    /// probe the round could not wait for has none, the same verdict as a
    /// quorum that did not answer.
    ///
    /// Half of what is left of the round, and per replica: a follower that
    /// has not answered by then is absent and the others still count, and the
    /// other half is the report's. Cancelling the whole probe at the round's
    /// end threw away a quorum the candidate and one healthy follower had
    /// already formed (review of #566).
    ///
    /// Nobody discards a record for a node that what was recorded speaks against
    /// ([`Self::may_cut_others`]). `true` beside the answers if so: then this node has
    /// to ask once more before it leads ([`Self::ask_as_leader`]).
    async fn ask_replicas(
        &self,
        probe: &Arc<dyn QuorumProbe>,
        fencing_epoch: u64,
    ) -> (Vec<crate::promotion::ReplicaProbe>, bool) {
        let cuts_nobody = std::sync::atomic::AtomicBool::new(false);
        let may_cut = |log_end: u64, history: &[vtop_broker::fencing_epochs::EpochStart]| {
            let may_cut = self.may_cut_others(fencing_epoch, log_end, history);
            cuts_nobody.store(!may_cut, std::sync::atomic::Ordering::SeqCst);
            may_cut
        };
        let answers = self
            .ask_within_round(probe, fencing_epoch, &may_cut, None)
            .await;
        (answers, cuts_nobody.into_inner())
    }

    /// The same for a node that the `first` answers let lead: a majority that agrees
    /// with it, or an operator's word. Now the replicas that gave them get its history,
    /// and discard what it replaces. They need it also to file what this leader sends
    /// them (#640). One that did not answer is not waited for again.
    async fn ask_as_leader(
        &mut self,
        probe: &Arc<dyn QuorumProbe>,
        fencing_epoch: u64,
        first: &[crate::promotion::ReplicaProbe],
    ) -> Vec<crate::promotion::ReplicaProbe> {
        let has_answered =
            |it: &&crate::promotion::ReplicaProbe| it.local_committed_offset.is_some();
        let answered = first.iter().filter(has_answered).map(|it| it.node_id);
        let answered: Vec<Uuid> = answered.collect();
        let absent = first.iter().filter(|it| !has_answered(it)).cloned();
        let mut answers = self
            .ask_within_round(probe, fencing_epoch, &|_, _| true, Some(&answered))
            .await;
        answers.extend(absent);
        self.weigh(probe, &answers, self.empty_replicas())
    }

    async fn ask_within_round(
        &self,
        probe: &Arc<dyn QuorumProbe>,
        fencing_epoch: u64,
        may_cut: MayCut<'_>,
        only: Option<&[Uuid]>,
    ) -> Vec<crate::promotion::ReplicaProbe> {
        let budget = self.round.remaining().map(|left| left / 2);
        self.within_round(probe.probe_within(fencing_epoch, budget, may_cut, only))
            .await
            .unwrap_or_default()
    }

    /// The older epochs that may have written a record this node does not hold,
    /// from the probe and the chain this round read (#727). A standalone range
    /// has no other replica that could.
    fn rivals(&self, fencing_epoch: u64) -> Vec<Rival> {
        let Some(probe) = &self.probe else {
            return Vec::new();
        };
        let chain = self
            .floor
            .as_ref()
            .and_then(|source| source.grants(fencing_epoch))
            .map(|chain| chain.without_the_word_of(&self.behind));
        rivals(
            self.node_uuid,
            fencing_epoch,
            CountedSet {
                configured_size: probe.replication_factor(),
                recorded: self.recorded_replica_set.as_ref(),
            },
            chain.as_ref(),
            &probe.histories(fencing_epoch),
        )
    }

    /// Whether the range is known to have acknowledged records (#727).
    fn has_records(&self) -> bool {
        let mark = self.probe.as_ref().and_then(|probe| probe.candidate_mark());
        self.records_known || crate::promotion::records_are_known(self.published_floor, mark)
    }

    /// Whether an empty replica counts in the verification being made.
    fn empty_replicas(&self) -> EmptyReplicas {
        EmptyReplicas::rule(
            self.has_records(),
            self.recorded_replica_set.as_ref(),
            self.set_history.as_ref(),
        )
    }

    /// The same before a campaign, when the transition chain may not have been
    /// read for the recorded set. Then the campaign has to find out, so an
    /// answer it could count is taken to count.
    fn empty_replicas_foreseen(&self) -> EmptyReplicas {
        let unread = self.recorded_replica_set.as_ref().is_some_and(|set| {
            set.members.len() % 2 == 0
                && self
                    .set_history
                    .as_ref()
                    .is_none_or(|history| history.generation() != set.generation)
        });
        if unread && self.has_records() {
            return EmptyReplicas::OneCounted;
        }
        self.empty_replicas()
    }

    /// What an operator can do about the empty replicas, for the log.
    fn empty_replica_remedy(&self) -> &'static str {
        match &self.probe {
            Some(probe) if probe.replication_factor() == 2 => EMPTY_PAIR_REMEDY,
            _ => EMPTY_REPLICA_REMEDY,
        }
    }

    /// Where this node's log ends and the boundary metadata published last, if
    /// that is above it: whoever else answers, and whoever names it, this node
    /// cannot lead then. Not for an empty log or one without a history, each of
    /// which has a refusal of its own.
    fn ends_below_published(
        &self,
        answers: &[crate::promotion::ReplicaProbe],
    ) -> Option<(u64, u64)> {
        let published = self.published_floor?;
        let own = answers
            .iter()
            .find(|answer| answer.node_id == self.node_uuid && answer.lineage.is_provable())?
            .local_committed_offset?;
        (1..published).contains(&own).then_some((own, published))
    }

    /// What was recorded that speaks against this node, where `verdict` is one that
    /// the replicas' answers alone would let it lead on, now or under an operator's
    /// attestation.
    fn objection_to(&self, verdict: &crate::promotion::Promotion) -> Option<recorded::Objection> {
        let by_the_answers = matches!(
            verdict,
            crate::promotion::Promotion::Established { .. }
                | crate::promotion::Promotion::LineageUnproven { .. }
        );
        self.recorded.objection().filter(|_| by_the_answers)
    }

    /// Leave out the replicas that hold less than they once confirmed (#727),
    /// and say so: whatever this election comes to, a disk was lost, or put
    /// back from an older copy.
    fn judge_who_is_behind(
        &mut self,
        probe: &Arc<dyn QuorumProbe>,
        answers: &mut [crate::promotion::ReplicaProbe],
    ) {
        self.behind = Vec::new();
        self.behind_left_out = false;
        let held = crate::promotion::held_by(answers);
        let confirmed = self
            .confirmed
            .as_ref()
            .and_then(|confirmed| Some((confirmed, confirmed.as_of()?)));
        if let Some((confirmed, epoch)) = confirmed {
            let (own_history, _) = self.own_history(probe.as_ref(), epoch);
            self.behind = confirmed.behind(&own_history, &held);
        }
        if let Some(recorded) = &self.recorded.positions {
            let also = crate::confirmed::behind_their_positions(recorded, self.node_uuid, &held);
            self.behind = crate::confirmed::merged(std::mem::take(&mut self.behind), also);
        }
        let left_out = crate::promotion::set_aside_behind(
            answers,
            probe.replication_factor(),
            self.node_uuid,
            &self.behind,
        );
        self.behind_left_out = !left_out.is_empty();
        for replica in &self.behind {
            if warn_due(&format!(
                "replica-behind-{}-{}",
                self.range_uuid, replica.node
            )) {
                tracing::warn!(
                    range = %self.range_uuid,
                    replica = %replica.node,
                    holds = replica.holds,
                    confirmed = replica.confirmed,
                    confirmed_at_epoch = replica.epoch,
                    counted = !self.behind_left_out,
                    "a replica holds less than it confirmed when it answered an earlier \
                     promotion, or to an earlier leader: its disk was replaced and it is still \
                     being filled, or the disk was put back from an older copy, or a repair of it \
                     stopped short. It may have lost newer records too, so it counts in no \
                     election before it holds as much again, unless every replica answers and \
                     none has more than the candidate (#727). {BEHIND_REMEDY}"
                );
            }
        }
    }

    /// The replicas' answers with those left out that do not count, the empty
    /// ones as `rule` says, and what follows from them for the next campaign.
    fn weigh(
        &mut self,
        probe: &Arc<dyn QuorumProbe>,
        answers: &[crate::promotion::ReplicaProbe],
        rule: EmptyReplicas,
    ) -> Vec<crate::promotion::ReplicaProbe> {
        self.records_known = self.has_records();
        let mut answers = answers.to_vec();
        self.compare_with_the_record(probe.as_ref(), &crate::promotion::held_by(&answers));
        self.judge_who_is_behind(probe, &mut answers);
        self.without_records =
            crate::promotion::set_aside_empty(&mut answers, self.node_uuid, &rule);
        self.epoch_to_reach = crate::promotion::epoch_a_majority_would_accept(
            &answers,
            probe.replication_factor(),
            self.node_uuid,
        );
        self.counted = Some(
            answers
                .iter()
                .filter(|answer| answer.counts())
                .map(|answer| answer.node_id)
                .collect(),
        );
        answers
    }

    /// The set this node is configured with (`Some(None)` when its probe
    /// cannot say), if it is not the one metadata recorded for the range
    /// (#553).
    fn replica_set_mismatch(&self) -> Option<Option<Vec<Uuid>>> {
        let recorded = &self.recorded_replica_set.as_ref()?.members;
        let configured = match &self.probe {
            Some(probe) => probe.members().map(|mut members| {
                members.sort_unstable();
                members
            }),
            // A standalone range's set is this node alone.
            None => Some(vec![self.node_uuid]),
        };
        (configured.as_ref() != Some(recorded)).then_some(configured)
    }

    /// The range's live attestation (#636): `Mine` only when it names THIS
    /// node. Every failure to read is `None`: the override is the one thing
    /// here that must fail closed, since without it the Unknown answers
    /// simply stay uncounted, which is #607's rule.
    async fn read_attestation(&self, fencing_epoch: u64) -> Attested {
        let Some(source) = self.attestations.clone() else {
            return Attested::None;
        };
        match source.read().await {
            Ok(Some(attestation))
                if attestation.replica_node_uuid == self.node_uuid
                    && self.unchecked_epoch == Some(fencing_epoch) =>
            {
                tracing::info!(
                    range = %self.range_uuid,
                    fencing_epoch,
                    attestation = %attestation.attestation_id,
                    "an operator's attestation names this node. It came after this epoch was \
                     requested, and nobody has checked that the epoch is a new one, so this node \
                     uses it with the next"
                );
                Attested::None
            }
            Ok(Some(attestation))
                if attestation.replica_node_uuid == self.node_uuid
                    && !self.covers_the_mark(&attestation) =>
            {
                tracing::warn!(
                    range = %self.range_uuid,
                    fencing_epoch,
                    attestation = %attestation.attestation_id,
                    accepted_mark = attestation.accepted_mark.map(|mark| mark.offset),
                    acknowledged_through = self.recorded.mark(),
                    "an operator accepted for this node that records up to accepted_mark are \
                     lost, and a majority has confirmed more since. Record a new one if those are \
                     lost as well"
                );
                Attested::None
            }
            Ok(Some(attestation)) if attestation.replica_node_uuid == self.node_uuid => {
                Attested::Mine(attestation)
            }
            Ok(Some(attestation)) => {
                tracing::warn!(
                    range = %self.range_uuid,
                    fencing_epoch,
                    attestation = %attestation.attestation_id,
                    attested_replica = %attestation.replica_node_uuid,
                    operator = %attestation.operator,
                    "an operator attested another replica's log for this range (#636); this \
                     node counts no answer of unproven lineage, and stands aside for it"
                );
                Attested::Elsewhere
            }
            Ok(None) => Attested::None,
            Err(error) => {
                tracing::warn!(
                    range = %self.range_uuid,
                    fencing_epoch,
                    %error,
                    "the range's promotion attestation could not be read; counting no answer \
                     of unproven lineage this round (#636)"
                );
                Attested::None
            }
        }
    }

    /// What an attested promotion owes once metadata has recorded it, on
    /// whichever path the report landed (#636, #656 review): the count
    /// operators alert on, and the history that makes the override recover
    /// anything. The replica's log becomes the range's history, so it can
    /// prove its lineage at the next failover and repair can install it on
    /// the others. Only after the record: before it, the attestation may not
    /// be this promotion's to use. A failure to write is logged, not fatal -
    /// the promotion stands as metadata recorded it - but it leaves the range
    /// where it was for the next failover, and says so.
    fn after_attested_promotion(&self, fencing_epoch: u64) {
        self.refusals.record_attested();
        let written = match &self.probe {
            Some(probe) => probe.adopt_attested_history(fencing_epoch),
            None => Err("a standalone range has no quorum to have counted".to_owned()),
        };
        match written {
            Ok(true) => tracing::warn!(
                range = %self.range_uuid,
                fencing_epoch,
                "attested promotion recorded: this replica's whole log is now the range's \
                 history under epoch {fencing_epoch}; repair the other replicas from it"
            ),
            Ok(false) => tracing::info!(
                range = %self.range_uuid,
                fencing_epoch,
                "attested promotion recorded; this replica already had an epoch history"
            ),
            Err(error) => tracing::error!(
                range = %self.range_uuid,
                fencing_epoch,
                %error,
                "attested promotion recorded, but this replica's epoch history could not be \
                 written: it still cannot prove its lineage, repair from it installs none, and \
                 the next failover will refuse again"
            ),
        }
    }

    /// The step after the record for an attested promotion at `epoch` whose
    /// answer was lost (#636 review): write the history it should have
    /// written then, and count the promotion if it was not counted. Counted
    /// only when a history is written, so a node that already wrote one is
    /// not counted twice. `false` when the write failed: a later verification
    /// must be able to try it again.
    fn recover_attested_history(&self, epoch: u64) -> bool {
        let Some(probe) = &self.probe else {
            return true;
        };
        let written = probe.adopt_attested_history(epoch);
        let settled = written.is_ok();
        match written {
            Ok(true) => {
                self.refusals.record_attested();
                tracing::warn!(
                    range = %self.range_uuid,
                    attested_epoch = epoch,
                    "metadata recorded an attested promotion of this node at epoch {epoch} whose \
                     answer was lost; this replica's whole log is now the range's history under \
                     that epoch. Repair the other replicas from it"
                );
            }
            Ok(false) => {}
            Err(error) => tracing::error!(
                range = %self.range_uuid,
                attested_epoch = epoch,
                %error,
                "metadata recorded an attested promotion of this node, but its epoch history \
                 could not be written: it still cannot prove its lineage, and repair from it \
                 installs none"
            ),
        }
        settled
    }

    /// Run `call` within what is left of the current round; `None` if the
    /// round's budget ran out first. Outside a round, unbounded.
    async fn within_round<T>(&self, call: impl std::future::Future<Output = T>) -> Option<T> {
        match self.round.remaining() {
            None => Some(call.await),
            Some(left) => tokio::time::timeout(left, call).await.ok(),
        }
    }

    /// Make this node servable at `fencing_epoch`, verifying the committed
    /// boundary first if this epoch has not been verified yet.
    async fn ensure(&mut self, fencing_epoch: u64) -> bool {
        if self.verified_epoch == Some(fencing_epoch) {
            return true;
        }
        self.refused_epoch = None;
        self.refused_on_verdict = None;
        self.cut_short = None;
        self.epoch_to_reach = None;
        self.counted = None;
        self.without_records = Vec::new();
        self.behind = Vec::new();
        self.behind_left_out = false;
        if self.floor.is_some() {
            self.confirmed = None;
            // Nobody can add to it since this node holds the epoch.
            if !self.recorded.is_of(fencing_epoch) {
                self.recorded = Default::default();
            }
        }
        // A report sent for THIS epoch whose answer never came may have been
        // recorded. Probing afresh and reporting again would be refused once
        // it was - the outcome is already established - and the lease would
        // lapse into another epoch. So the same request goes first: metadata
        // answers a recorded one from its dedup table, and records an
        // unrecorded one now; the boundary it carries was proven on logs
        // this epoch's fence stopped, so it still stands (review of #566).
        if let Some(pending) = self.unanswered.take() {
            if pending.fencing_epoch == fencing_epoch {
                let answer = self
                    .within_round(self.reporter.report(
                        fencing_epoch,
                        pending.outcome.clone(),
                        pending.request_id,
                    ))
                    .await
                    .unwrap_or_else(|| {
                        Err(ReportFailure::Unanswered(
                            "the round's budget ran out before metadata answered".to_owned(),
                        ))
                    });
                match answer {
                    Ok(()) => {
                        if pending.outcome.attestation().is_some() {
                            self.after_attested_promotion(fencing_epoch);
                        }
                        self.expose(fencing_epoch, pending.committed_offset, &pending.rivals);
                        tracing::info!(
                            range = %self.range_uuid,
                            fencing_epoch,
                            "range lease held: the earlier unanswered report was recorded"
                        );
                        return true;
                    }
                    Err(ReportFailure::Unanswered(error)) => {
                        tracing::warn!(
                            range = %self.range_uuid,
                            fencing_epoch,
                            %error,
                            "the earlier promotion report is still unanswered; holding the epoch"
                        );
                        self.unanswered = Some(pending);
                        self.cut_short = Some(fencing_epoch);
                        self.quorum_miss = true;
                        self.suspended(fencing_epoch);
                        return false;
                    }
                    // A definite no: verify afresh below.
                    Err(ReportFailure::Refused(_)) => {}
                }
            }
        }
        // THE QUORUM IS COUNTED OVER THE RECORDED SET, OR NOT AT ALL (#553).
        // A majority of this node's configured set proves nothing if the
        // range's other replicas count a different set: grow 3 to 5 by
        // rolling configs and a node on the new config can promote on 3 of
        // {A..E} while one on the old config promotes on 2 of {A,B,C} - two
        // majorities with no node in common, and records acknowledged under
        // one overwritten by the other. Checked before anything is fenced:
        // a candidate that may not count this quorum has no business
        // stopping the replicas' logs to count it.
        if let Some(configured) = self.replica_set_mismatch() {
            tracing::warn!(
                range = %self.range_uuid,
                fencing_epoch,
                recorded = ?self.recorded_replica_set.as_ref().map(|set| &set.members),
                ?configured,
                "refusing promotion: this node's configured replica set is not the one \
                 metadata recorded for the range (#553), so a majority of it need not \
                 intersect the majority that acknowledged the range's records; standing \
                 aside for a replica configured with the recorded set. Configure this node \
                 with the recorded set, or change the record with `vtopctl meta \
                 set-replica-set`"
            );
            // An eligibility verdict, not a quorum miss: retrying will
            // not change this node's configuration, and a replica whose
            // configuration matches can take the range.
            self.stand_aside = true;
            self.refused_on_verdict = Some(fencing_epoch);
            self.last_refusal = None;
            self.suspended(fencing_epoch);
            return false;
        }
        let committed_offset = match self.probe.clone() {
            // A standalone range has no quorum to establish against and
            // promotes on its own durable boundary; requiring one it cannot
            // form would make single-replica deployments unleadable.
            None => None,
            Some(probe) => {
                if !self.reads_what_is_recorded(fencing_epoch).await {
                    return false;
                }
                // At the same time, so that the promotion does not wait for both.
                let ((answers, mut cuts_nobody), is_named) =
                    tokio::join!(self.ask_replicas(&probe, fencing_epoch), self.is_named());
                // Also at an epoch that nobody has checked ([`Self::read_attestation`]):
                // no answer counts for more by this, and the promotion uses the
                // attestation up, so this node would not find it at the next epoch.
                match is_named {
                    Some(true) => self.named_at = Some(fencing_epoch),
                    // The operator has named another one since, or nobody is named.
                    Some(false) => self.named_at = None,
                    None => {}
                }
                let mut probes = self.weigh(&probe, &answers, self.empty_replicas());
                // THE FLOOR AFTER THE FENCE (review of #566; see `floor`):
                // only once a majority answered the fence, so no earlier
                // epoch can publish anything this read could miss. Without
                // a majority there is nothing to establish, and the read
                // would only be stale.
                let majority = probe.replication_factor() / 2 + 1;
                let fenced = probes
                    .iter()
                    .filter(|answer| answer.local_committed_offset.is_some())
                    .count();
                if let Some(source) = self.floor.clone().filter(|_| fenced >= majority) {
                    let set = self.recorded_replica_set.as_ref();
                    // Before the chain is read (#727): see `GrantHistory`.
                    let answered = self.counted.clone().unwrap_or_default();
                    let read = source.read(fencing_epoch, set, &answered).await;
                    match read {
                        // The same read says whether the range is known to have
                        // records, so the answers are weighed again (#727).
                        Ok(floor) => {
                            self.set_history = source.set_history(fencing_epoch);
                            self.confirmed = source.confirmed(fencing_epoch);
                            // What a majority confirmed binds like a boundary that
                            // was published, and it is newer.
                            self.published_floor = floor.max(self.recorded.mark());
                            probes = self.weigh(&probe, &answers, self.empty_replicas());
                        }
                        Err(error) => {
                            tracing::warn!(
                                range = %self.range_uuid,
                                fencing_epoch,
                                %error,
                                "refusing promotion this round: the published watermark could \
                                 not be read from metadata, so the boundary cannot be held to it \
                                 (#449)"
                            );
                            self.cut_short = Some(fencing_epoch);
                            self.quorum_miss = true;
                            self.suspended(fencing_epoch);
                            return false;
                        }
                    }
                }
                let mut verdict = crate::promotion::establish(
                    &probes,
                    probe.replication_factor(),
                    self.node_uuid,
                    self.published_floor,
                );
                // Everybody agrees with this node, as far as they were asked. Only now
                // they get its history. Nobody was added since, so nothing else has
                // changed but who answers.
                let leads = matches!(verdict, crate::promotion::Promotion::Established { .. })
                    && self.objection_to(&verdict).is_none();
                if leads && cuts_nobody {
                    cuts_nobody = false;
                    probes = self.ask_as_leader(&probe, fencing_epoch, &probes).await;
                    verdict = crate::promotion::establish(
                        &probes,
                        probe.replication_factor(),
                        self.node_uuid,
                        self.published_floor,
                    );
                }
                // THE OPERATOR'S OVERRIDE (#636), and nothing else, counts
                // an Unknown answer - and only for the replica a live
                // attestation names. Read only when lineage is all that is
                // missing. Metadata re-checks the attestation when the
                // outcome is reported, and uses it up in the same apply, so
                // a stale read here cannot make it count twice: that report
                // is refused, and an unreported boundary is never exposed.
                //
                // It is read for a log that lacks acknowledged records, or may, as
                // well. A plain one makes up for what cannot be shown, and for a
                // replica that does not answer. It does not make up for a record
                // that is missing: only one that accepts the loss does, and under
                // that one nothing that was published or confirmed before binds.
                let mut attestation = None;
                let mut attested_elsewhere = false;
                let mut objection = self.objection_to(&verdict);
                let lacks_records =
                    matches!(verdict, crate::promotion::Promotion::BelowPublished { .. })
                        || matches!(objection, Some(recorded::Objection::Lacks(_)));
                if lacks_records
                    || objection.is_some()
                    || matches!(verdict, crate::promotion::Promotion::LineageUnproven { .. })
                {
                    let read = self.read_attestation(fencing_epoch).await;
                    attested_elsewhere = matches!(read, Attested::Elsewhere);
                    let helps = |live: &vtop_meta::PromotionAttestation| {
                        !lacks_records || live.accepted_mark.is_some()
                    };
                    if let Attested::Mine(live) = read.that(helps) {
                        // Before anybody discards a record for it.
                        if live.accepted_mark.is_some() {
                            let holders = self.holders(&probe, fencing_epoch, &answers).await;
                            if !holders.is_empty() {
                                // By the verdict alone a log that is too short does not
                                // show where too few of the answers count.
                                let is_short = self.ends_below_published(&probes).is_some();
                                let reason = match objection {
                                    _ if lacks_records || is_short => {
                                        vtop_meta::PromotionRefusal::BelowPublished
                                    }
                                    Some(objection) => objection.reason(),
                                    None => vtop_meta::PromotionRefusal::LineageUnproven,
                                };
                                self.refuse_for_the_holders(fencing_epoch, &live, &holders, reason)
                                    .await;
                                return false;
                            }
                        }
                        objection = None;
                        let floor = match live.accepted_mark {
                            Some(_) => None,
                            None => self.published_floor,
                        };
                        let (replicas, me) = (probe.replication_factor(), self.node_uuid);
                        let judge = |probes: &[crate::promotion::ReplicaProbe]| {
                            crate::promotion::establish_under_attestation(
                                probes, replicas, me, floor,
                            )
                        };
                        verdict = judge(&probes);
                        // The operator may have chosen the wrong log. Until the answers
                        // elect it, it has made nobody discard what it does not have.
                        let leads =
                            matches!(verdict, crate::promotion::Promotion::Established { .. });
                        if leads && cuts_nobody {
                            probes = self.ask_as_leader(&probe, fencing_epoch, &probes).await;
                            verdict = judge(&probes);
                        }
                        if !matches!(verdict, crate::promotion::Promotion::Established { .. }) {
                            tracing::warn!(
                                range = %self.range_uuid,
                                fencing_epoch,
                                attestation = %live.attestation_id,
                                ?verdict,
                                "an operator's attestation names this node, but even counting \
                                 answers of unproven lineage the promotion is refused; the \
                                 attestation stays unused"
                            );
                        }
                        attestation = Some(live);
                    }
                }
                // Whether this candidate can prove NO answer, its own
                // included (#577), or holds nothing beside a replica holding
                // records it cannot judge (#612 Q3): eligibility verdicts,
                // for whichever refusal arm below meets them.
                let candidate_unproven = probes.iter().any(|answer| {
                    answer.node_id == self.node_uuid
                        && answer.local_committed_offset.is_some()
                        && !answer.lineage.is_provable()
                });
                // AN ATTESTED PROMOTION WHOSE ANSWER WAS LOST (#636 review).
                // Metadata recorded this node's attested promotion at an
                // earlier epoch and used the attestation up, but the answer
                // never arrived and that epoch ended before a retry landed,
                // so the step after the record never ran: this node still
                // has no history, and repair from it installs none. The
                // record is in the chain the floor read just scanned; write
                // the history now. Only for this node, only when that is the
                // NEWEST established promotion (no one has led since), and
                // only into an empty journal (`adopt_attested_history`
                // leaves a history alone). Nothing more is counted toward
                // this round's quorum: the others still cannot prove their
                // lineage until they are repaired from this replica.
                let mut recovery_settled = true;
                if candidate_unproven && attestation.is_none() {
                    if let Some(recorded) = self
                        .floor
                        .as_ref()
                        .and_then(|source| source.newest_established(fencing_epoch))
                    {
                        if recorded.attested
                            && recorded.holder == self.node_uuid
                            && recorded.epoch < fencing_epoch
                        {
                            recovery_settled = self.recover_attested_history(recorded.epoch);
                        }
                    }
                }
                // Its own missing history, not the empty-log case below,
                // which a rival's records settle.
                let own_history_missing = candidate_unproven && recovery_settled;
                let candidate_empty_behind_unproven = probes.iter().any(|answer| {
                    answer.node_id == self.node_uuid && answer.local_committed_offset == Some(0)
                }) && probes.iter().any(|answer| {
                    answer.node_id != self.node_uuid
                        && !answer.lineage.is_provable()
                        && answer
                            .local_committed_offset
                            .is_some_and(|offset| offset > 0)
                });
                // Nor can an empty log lead a range known to have records
                // (#727), whoever else answers.
                let candidate_unproven = candidate_unproven
                    || candidate_empty_behind_unproven
                    || (self.records_known
                        && probes.iter().any(|answer| {
                            answer.node_id == self.node_uuid
                                && answer.local_committed_offset == Some(0)
                        }));
                if let Some(objection) = objection {
                    self.refuse_by_the_record(fencing_epoch, objection).await;
                    return false;
                }
                match verdict {
                    crate::promotion::Promotion::Established {
                        committed_offset,
                        answered,
                        unproven,
                    } => {
                        if let Some(attestation) = &attestation {
                            tracing::warn!(
                                range = %self.range_uuid,
                                fencing_epoch,
                                committed_offset,
                                accepted_mark = attestation.accepted_mark.map(|mark| mark.offset),
                                attestation = %attestation.attestation_id,
                                operator = %attestation.operator,
                                attested_at_ms = attestation.attested_at_ms,
                                counted_unknown_lineage = probes
                                    .iter()
                                    .filter(|answer| answer.local_committed_offset.is_some()
                                        && !answer.lineage.is_provable())
                                    .count(),
                                "UNPROVEN PROMOTION under an operator's attestation (#636): \
                                 answers whose lineage could not be proven were counted, and \
                                 this node's log becomes the range's history; records it does \
                                 not hold may be lost. Repair the other replicas from this one \
                                 once it serves"
                            );
                        }
                        tracing::info!(
                            range = %self.range_uuid,
                            fencing_epoch,
                            committed_offset,
                            replicas = answered.len(),
                            uncounted_unknown_lineage = unproven.len(),
                            attested = attestation.is_some(),
                            "verified promotion: committed boundary established by quorum"
                        );
                        // The evidence, kept rather than discarded (#240
                        // item 5): the fenced quorum as it answered, and the
                        // §5.4.1 vote recomputed the way `establish` counts
                        // it — fenced replicas at or below the candidate's
                        // own offset — so a checker can recompute it from
                        // the quorum rather than trust it.
                        let candidate_offset = answered
                            .get(&self.node_uuid)
                            .copied()
                            .unwrap_or(committed_offset);
                        //
                        // Each answer with its lineage verdict (#577), the
                        // uncounted Unknown ones included so the record
                        // shows what was set aside; readers count only the
                        // proven ones, as `establish` did. Metadata below the
                        // verdicts' feature level gets the legacy form
                        // instead (`AdminTransitionReporter`).
                        let verdict_of = |node: &Uuid| {
                            probes
                                .iter()
                                .find(|answer| answer.node_id == *node)
                                .map_or(vtop_meta::AnswerLineage::Unknown, |answer| answer.lineage)
                        };
                        let mut quorum: std::collections::BTreeMap<Uuid, vtop_meta::QuorumAnswer> =
                            answered
                                .iter()
                                .map(|(node_uuid, offset)| {
                                    (
                                        *node_uuid,
                                        vtop_meta::QuorumAnswer {
                                            node_uuid: *node_uuid,
                                            offset: *offset,
                                            lineage: Some(verdict_of(node_uuid)),
                                        },
                                    )
                                })
                                .collect();
                        quorum.extend(unproven.iter().map(|(node_uuid, offset)| {
                            (
                                *node_uuid,
                                vtop_meta::QuorumAnswer {
                                    node_uuid: *node_uuid,
                                    offset: *offset,
                                    lineage: Some(vtop_meta::AnswerLineage::Unknown),
                                },
                            )
                        }));
                        self.evidence = Some(vtop_meta::PromotionOutcome::Established {
                            boundary_offset: Some(committed_offset),
                            sealed_prefix_end: probe.sealed_prefix_end(),
                            quorum: quorum.into_values().collect(),
                            votes: answered
                                .values()
                                .filter(|offset| **offset <= candidate_offset)
                                .count() as u32,
                            required: crate::promotion::majority(probe.replication_factor()) as u32,
                            attestation: attestation.clone(),
                        });
                        Some(committed_offset)
                    }
                    crate::promotion::Promotion::LineageUnproven {
                        answered,
                        required,
                        unproven,
                    } => {
                        // ENOUGH REPLICAS ANSWERED; TOO FEW COULD PROVE THEIR
                        // LINEAGE (#577, #636). Told apart from a shortfall
                        // in the log, the metric and the transition record,
                        // because the remedies differ: more time does not
                        // help here. What follows is the shortfall's
                        // handling otherwise, unchanged: a candidate that
                        // can prove no answer, or holds nothing beside a
                        // replica holding records, stands aside; any other
                        // keeps the lease and retries.
                        let below_published = self.ends_below_published(&probes);
                        if let Some((candidate_offset, published_floor)) = below_published {
                            tracing::warn!(
                                range = %self.range_uuid,
                                fencing_epoch,
                                reason = vtop_meta::PromotionRefusal::BelowPublished.as_str(),
                                candidate_offset,
                                published_floor,
                                behind = %listed(&self.behind),
                                without_records = ?self.without_records,
                                answered,
                                required,
                                unproven,
                                "refusing promotion: this node lacks acknowledged records, and too \
                                 few others could confirm a boundary (#449). \
                                 {BELOW_PUBLISHED_REMEDY}"
                            );
                        } else if self.behind_left_out {
                            tracing::warn!(
                                range = %self.range_uuid,
                                fencing_epoch,
                                reason = vtop_meta::PromotionRefusal::LineageUnproven.as_str(),
                                behind = %listed(&self.behind),
                                without_records = ?self.without_records,
                                answered,
                                required,
                                unproven,
                                candidate_unproven,
                                "refusing promotion: the replicas in behind hold less than they \
                                 once confirmed. They may have lost acknowledged records that \
                                 this node does not have either, so they are not counted, and \
                                 too few others answered (#727). {BEHIND_REMEDY}"
                            );
                        } else if self.without_records.is_empty() {
                            tracing::warn!(
                                range = %self.range_uuid,
                                fencing_epoch,
                                reason = vtop_meta::PromotionRefusal::LineageUnproven.as_str(),
                                answered,
                                required,
                                unproven,
                                candidate_unproven,
                                "refusing promotion: enough replicas answered, but too few with a \
                                 lineage this candidate could prove (#577); answers whose epoch \
                                 history could not be compared are not counted, whatever their \
                                 offsets. A replica holding records with no epoch history can be \
                                 repaired (`vtopctl node repair`) from a replica that has one. If \
                                 NO replica of the range has epoch history, restore the range \
                                 from backup; failing that, the last resort is `vtopctl node \
                                 promote-unproven`, which loses every record the replica it names \
                                 does not hold (docs/PRODUCTION_HA.md)"
                            );
                        } else {
                            tracing::warn!(
                                range = %self.range_uuid,
                                fencing_epoch,
                                reason = vtop_meta::PromotionRefusal::LineageUnproven.as_str(),
                                without_records = ?self.without_records,
                                answered,
                                required,
                                unproven,
                                candidate_unproven,
                                "refusing promotion: the range has acknowledged records, and the \
                                 replicas in without_records hold none. They may have lost their \
                                 disks, and with them records this node does not have either, so \
                                 they are not counted, and too few others answered (#727). \
                                 {}",
                                self.empty_replica_remedy()
                            );
                        }
                        self.evidence = Some(vtop_meta::PromotionOutcome::Refused {
                            reason: if below_published.is_some() {
                                vtop_meta::PromotionRefusal::BelowPublished
                            } else {
                                vtop_meta::PromotionRefusal::LineageUnproven
                            },
                        });
                        // The operator named another replica's log: let that
                        // one win the range rather than retry against it. And
                        // one below the published boundary wins nothing by it.
                        if candidate_unproven || attested_elsewhere || below_published.is_some() {
                            self.stand_aside = true;
                        } else {
                            self.quorum_miss = true;
                        }
                        // Only on this verdict: it means a majority was
                        // fenced, so the transition chain was read and an
                        // attested promotion whose answer was lost has been
                        // looked for above. After a shortfall it has not.
                        self.own_history_unproven = own_history_missing;
                        self.refused_epoch = Some(fencing_epoch);
                        self.report_refusal(fencing_epoch).await;
                        self.suspended(fencing_epoch);
                        return false;
                    }
                    crate::promotion::Promotion::QuorumUnavailable {
                        answered,
                        required,
                        unproven,
                    } => {
                        // A candidate with no history of its own cannot
                        // prove ANY answer, its own included (#577): no
                        // retry at this node changes that, while a replica
                        // that has a history can promote. An eligibility
                        // verdict, so it stands aside like the others. And
                        // a candidate that holds NOTHING cannot judge a
                        // replica that holds records (#612 Q3): before #607
                        // that round was LeaderBehind and the candidate
                        // stood aside; without that, it held the lease
                        // through the quorum-miss budget and could re-win
                        // with no hold-off, keeping the replica that holds
                        // the records off the range. The Unknown answers are
                        // not counted here either. They only establish that
                        // a replica better placed to lead exists.
                        tracing::warn!(
                            range = %self.range_uuid,
                            fencing_epoch,
                            reason = vtop_meta::PromotionRefusal::QuorumUnavailable.as_str(),
                            without_records = ?self.without_records,
                            behind = %listed(&self.behind),
                            answered,
                            required,
                            unproven,
                            candidate_unproven,
                            "refusing promotion: too few replicas could confirm the committed \
                             boundary"
                        );
                        self.refused_epoch = Some(fencing_epoch);
                        if candidate_unproven {
                            self.stand_aside = true;
                            self.evidence = Some(vtop_meta::PromotionOutcome::Refused {
                                reason: vtop_meta::PromotionRefusal::QuorumUnavailable,
                            });
                            self.report_refusal(fencing_epoch).await;
                            self.suspended(fencing_epoch);
                            return false;
                        }
                        // Publish the refusal, not merely a local state flip.
                        // Flipping state alone would leave the broker's
                        // metadata view live while the agent stops renewing:
                        // the lease lapses, a rival takes it, and the `Wait`
                        // branch that normally demotes is guarded on `Held` —
                        // so nothing would ever clear it and this node would
                        // keep passing /readyz as a deposed leader.
                        //
                        // SUSPEND, though, not demote: a quorum miss is
                        // retryable, and demotion marks the epoch released —
                        // making the successful re-probe a promotion the view
                        // permanently refuses, wedging the range under its own
                        // live lease.
                        self.quorum_miss = true;
                        self.evidence = Some(vtop_meta::PromotionOutcome::Refused {
                            reason: vtop_meta::PromotionRefusal::QuorumUnavailable,
                        });
                        self.report_refusal(fencing_epoch).await;
                        self.suspended(fencing_epoch);
                        return false;
                    }
                    crate::promotion::Promotion::LeaderBehind {
                        committed_offset,
                        leader_committed_offset,
                    } => {
                        tracing::warn!(
                            range = %self.range_uuid,
                            fencing_epoch,
                            committed_offset,
                            leader_committed_offset,
                            "refusing promotion: this node's log does not reach the \
                             quorum-proven boundary; letting the lease lapse so a \
                             caught-up replica can win the range"
                        );
                        // Also retryable in principle: probes are a snapshot,
                        // and a stale follower answer can transiently place
                        // the boundary above this node's own disk.
                        self.stand_aside = true;
                        self.evidence = Some(vtop_meta::PromotionOutcome::Refused {
                            reason: vtop_meta::PromotionRefusal::LeaderBehind,
                        });
                        self.report_refusal(fencing_epoch).await;
                        self.suspended(fencing_epoch);
                        return false;
                    }
                    crate::promotion::Promotion::CandidateBehindVoters {
                        candidate_offset,
                        votes,
                        required,
                        most_complete,
                    } => {
                        tracing::warn!(
                            range = %self.range_uuid,
                            fencing_epoch,
                            candidate_offset,
                            votes,
                            required,
                            most_complete_node = %most_complete.0,
                            most_complete_offset = most_complete.1,
                            "refusing promotion: fewer than a majority of the fenced \
                             replicas are at or below this node's offset (Raft §5.4.1); \
                             letting the lease lapse so the more complete replica can \
                             win the range"
                        );
                        // Retryable for the same reason as LeaderBehind: the
                        // right fix is a different candidate, and suspending
                        // leaves the epoch grantable to it.
                        self.stand_aside = true;
                        self.evidence = Some(vtop_meta::PromotionOutcome::Refused {
                            reason: vtop_meta::PromotionRefusal::CandidateBehindVoters,
                        });
                        self.report_refusal(fencing_epoch).await;
                        self.suspended(fencing_epoch);
                        return false;
                    }
                    crate::promotion::Promotion::BelowPublished {
                        committed_offset,
                        published_floor,
                        most_complete,
                    } => {
                        tracing::warn!(
                            range = %self.range_uuid,
                            fencing_epoch,
                            committed_offset,
                            published_floor,
                            most_complete_node = %most_complete.0,
                            most_complete_offset = most_complete.1,
                            "refusing promotion: the boundary this quorum proves sits below a \
                             watermark an earlier promotion published (#449); a published \
                             watermark must never regress, so the lease lapses for the replica \
                             that holds the published prefix. {BELOW_PUBLISHED_REMEDY}"
                        );
                        self.stand_aside = true;
                        // So that it is foreseen: nothing that the replicas answer
                        // lets this node lead until another one has led.
                        self.refused_epoch = Some(fencing_epoch);
                        self.evidence = Some(vtop_meta::PromotionOutcome::Refused {
                            reason: vtop_meta::PromotionRefusal::BelowPublished,
                        });
                        self.report_refusal(fencing_epoch).await;
                        self.suspended(fencing_epoch);
                        return false;
                    }
                }
            }
        };
        if self.probe.is_none() {
            if !self.alone_holds_what_is_recorded(fencing_epoch).await {
                return false;
            }
            // A standalone promotion has no quorum and no proven boundary:
            // the node's own log is the boundary. Recorded as served with
            // nothing to recompute, rather than left Pending as if nobody
            // had promoted.
            self.evidence = Some(vtop_meta::PromotionOutcome::Established {
                boundary_offset: None,
                sealed_prefix_end: self
                    .local_view
                    .as_ref()
                    .and_then(|view| view.sealed_prefix_end()),
                quorum: Vec::new(),
                votes: 0,
                required: 0,
                attestation: None,
            });
        }
        let rivals = self.rivals(fencing_epoch);
        // PERSIST BEFORE EXPOSE (#449, review): the boundary goes into the
        // transition record — where the next promotion reads its floor —
        // before any client can observe it. A report that does not land is
        // not a boundary nobody will know about: the epoch is held still and
        // the next round verifies again.
        let mut attested = false;
        if let Some(outcome) = self.evidence.take() {
            attested = outcome.attestation().is_some();
            let request_id = Uuid::new_v4();
            let reported = self
                .within_round(
                    self.reporter
                        .report(fencing_epoch, outcome.clone(), request_id),
                )
                .await
                .unwrap_or_else(|| {
                    Err(ReportFailure::Unanswered(
                        "the round's budget ran out before metadata answered".to_owned(),
                    ))
                });
            if let Err(error) = reported {
                if matches!(error, ReportFailure::Unanswered(_)) {
                    self.unanswered = Some(UnansweredReport {
                        fencing_epoch,
                        outcome,
                        committed_offset,
                        rivals,
                        request_id,
                    });
                }
                tracing::warn!(
                    range = %self.range_uuid,
                    fencing_epoch,
                    committed_offset,
                    %error,
                    "refusing to expose the boundary this round: its transition record could \
                     not be written first, and a boundary metadata does not hold cannot floor \
                     the next promotion (#449)"
                );
                self.cut_short = Some(fencing_epoch);
                self.quorum_miss = true;
                self.suspended(fencing_epoch);
                return false;
            }
        }
        if attested {
            self.after_attested_promotion(fencing_epoch);
        }
        self.expose(fencing_epoch, committed_offset, &rivals);
        tracing::info!(range = %self.range_uuid, fencing_epoch, "range lease held");
        true
    }

    /// A refusal is recorded too, best effort: it is evidence, not a floor,
    /// and a report that fails must not change the verdict.
    async fn report_refusal(&mut self, fencing_epoch: u64) {
        if let Some(vtop_meta::PromotionOutcome::Refused { reason }) = &self.evidence {
            self.refusals.record(*reason);
            self.refused_on_verdict = Some(fencing_epoch);
            self.last_refusal = Some(*reason);
        }
        // A later leader takes a refusal for a verdict on the epoch: nobody led
        // under it (`rivals.rs`). This node cannot say that, so metadata keeps the
        // grant as one without a verdict.
        if self.unasked_epoch == Some(fencing_epoch) {
            self.evidence = None;
        }
        if let Some(mut outcome) = self.evidence.take() {
            // This node has no history, so it asked nobody whether the epoch is
            // a new one. That is what metadata keeps, and not that too few
            // answered: a later leader must not take it for a verdict on the
            // epoch (`rivals.rs`).
            if self.unchecked_epoch == Some(fencing_epoch) {
                outcome = vtop_meta::PromotionOutcome::Refused {
                    reason: vtop_meta::PromotionRefusal::LineageUnproven,
                };
            }
            let reported = self
                .within_round(self.reporter.report(fencing_epoch, outcome, Uuid::new_v4()))
                .await
                .unwrap_or_else(|| {
                    Err(ReportFailure::Unanswered(
                        "the round's budget ran out before metadata answered".to_owned(),
                    ))
                });
            if let Err(error) = reported {
                tracing::warn!(
                    range = %self.range_uuid,
                    fencing_epoch,
                    %error,
                    "the promotion refusal was not recorded on the transition"
                );
            }
        }
    }

    fn lost(&mut self, fencing_epoch: u64) {
        self.publisher.demote(fencing_epoch);
        self.verified_epoch = None;
    }

    /// Stop serving at `fencing_epoch` without finishing the epoch: the lease
    /// is still ours and the refusal that forced this may clear on retry.
    /// `verified_epoch` resets so the next round re-probes rather than
    /// trusting the verification that just failed.
    fn suspended(&mut self, fencing_epoch: u64) {
        self.publisher.suspend(fencing_epoch);
        self.verified_epoch = None;
    }

    /// Whether the last refusal was a quorum miss, as opposed to an
    /// eligibility verdict or no refusal at all.
    ///
    /// The two need opposite responses and the caller could not tell them
    /// apart (#375). An eligibility refusal names a better holder, so lapsing
    /// is the mechanism that hands the range over. A quorum miss names
    /// nobody — the answers a rival would need are the same ones that did not
    /// arrive — and lapsing is what mints the next epoch, putting it out of
    /// reach of the very follower that was catching up to this one.
    fn take_quorum_miss(&mut self) -> bool {
        std::mem::take(&mut self.quorum_miss)
    }

    /// Whether the last refusal was an eligibility verdict; reading clears
    /// it, because one verdict funds one hold-off.
    fn take_stand_aside(&mut self) -> bool {
        std::mem::take(&mut self.stand_aside)
    }
}

/// How often in one call a lease request that waited too long on its way is
/// made again. Each time costs one more voter that hangs, and with four such
/// voters nobody has a majority; the call's budget ends it earlier.
const LEASE_REQUESTS_MADE_AGAIN: usize = 4;

/// The least the agent waits between rounds, however long the last one took, so
/// a run of slow rounds cannot spin.
const MIN_ROUND_PAUSE: Duration = Duration::from_millis(50);

/// The wait after a round that took `elapsed` when rounds should START `delay`
/// apart.
fn paced(delay: Duration, elapsed: Duration) -> Duration {
    delay
        .saturating_sub(elapsed)
        .max(MIN_ROUND_PAUSE.min(delay))
}

/// The first wait of a node that does not hold the lease, after it could not
/// read it.
const FIRST_RETRY: Duration = Duration::from_millis(250);

/// How long a node that does not hold the lease waits before it reads it again,
/// after `failed` reads got no answer (#727).
///
/// Until it reads the lease it refuses its leader's writes, so waiting a whole
/// `poll` after one lost answer costs the range a replica for that long: a write
/// finds no quorum if another replica is down. But all followers lose sight of
/// metadata at once, and metadata that is electing a leader must not get a storm
/// of reads for it. So the wait starts at [`FIRST_RETRY`] and doubles until it is
/// `poll` again. A whole outage costs one node three reads more at the default
/// of 2 s, however long it lasts. Up to there each wait is drawn from its upper
/// half, by `random`, so that nodes which failed together do not come back
/// together.
pub(crate) fn follower_retry(failed: u32, poll: Duration, random: u64) -> Duration {
    let whole = FIRST_RETRY.saturating_mul(1 << failed.saturating_sub(1).min(16));
    if whole >= poll {
        return poll;
    }
    whole / 2 + (whole / 2).mul_f64((random % 1_001) as f64 / 1_000.0)
}

/// For [`follower_retry`]. No generator is linked in; the low half of a v4 UUID
/// is random.
pub(crate) fn random() -> u64 {
    Uuid::new_v4().as_u128() as u64
}

/// One round's RPC budget: a single interval shared by every call the round
/// makes, so a slow read followed by a slow renewal cannot add up to more than
/// the interval [`LeaseAgentConfig::validate`] reasons about.
#[derive(Clone, Default)]
struct RoundClock(
    Arc<std::sync::Mutex<Option<tokio::time::Instant>>>,
    Arc<std::sync::atomic::AtomicU64>,
);

impl RoundClock {
    fn slot(&self) -> std::sync::MutexGuard<'_, Option<tokio::time::Instant>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Start a round that may spend `interval` in total. The guard ends it
    /// when the round finishes or its future is dropped (a `select!` arm).
    fn open(&self, interval: Duration) -> RoundGuard {
        self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        *self.slot() = Some(tokio::time::Instant::now() + interval);
        RoundGuard(self.clone())
    }

    /// How many rounds have been opened: the current round's number inside
    /// one.
    fn number(&self) -> u64 {
        self.1.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// What is left of the current round; `None` outside one.
    fn remaining(&self) -> Option<Duration> {
        self.slot()
            .map(|end| end.saturating_duration_since(tokio::time::Instant::now()))
    }

    /// What one call may spend: what is left of the round, never more than
    /// `interval`; outside a round, the whole `interval`.
    fn budget(&self, interval: Duration) -> Duration {
        match *self.slot() {
            Some(end) => end
                .saturating_duration_since(tokio::time::Instant::now())
                .min(interval),
            None => interval,
        }
    }
}

struct RoundGuard(RoundClock);

/// A published-floor scan's progress for one epoch (see
/// [`LeaseAgent::floor_scan`]).
#[derive(Clone, Debug, PartialEq, Eq)]
struct FloorScan {
    for_epoch: u64,
    /// The epoch the next page starts at.
    next_from: u64,
    /// The highest Established boundary in the pages read so far.
    floor: Option<u64>,
    /// The newest Established promotion in the pages read so far (#636
    /// review).
    newest: Option<EstablishedPromotion>,
    /// What those pages say about the recorded replica set, if there is one.
    set: Option<SetHistory>,
    /// Who was granted the epochs in them (#727).
    grants: GrantHistory,
    /// What each replica held when it answered one of them (#727).
    confirmed: ConfirmedPositions,
    complete: bool,
    /// The round its last page was read in; a completed scan is reused in
    /// that round and the next, no later.
    completed_in_round: Option<u64>,
}

/// What [`FloorSource::read_last_boundary`] found at the end of the chain.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum LastBoundary {
    /// No promotion published one that binds.
    #[default]
    None,
    At(u64),
    /// The epochs that were read have no promotion that says it.
    FurtherBack,
}

/// Where a verification reads the published floor (#449) from.
#[async_trait::async_trait]
trait FloorSource: Send + Sync {
    /// The highest boundary any earlier promotion of the range published;
    /// `None` when none has. `set` is the range's recorded replica set, for
    /// [`Self::set_history`], and `answered` the replicas whose answer to the
    /// fence at `fencing_epoch` counted, for [`Self::grants`].
    async fn read(
        &self,
        fencing_epoch: u64,
        set: Option<&AdminRangeReplicaSetView>,
        answered: &[Uuid],
    ) -> Result<Option<u64>, String>;

    /// Who was granted the epochs before `fencing_epoch`, from the chain the
    /// last successful `read` for it scanned (#727); `None` when no such read
    /// completed, or this source does not say.
    fn grants(&self, _fencing_epoch: u64) -> Option<GrantHistory> {
        None
    }

    /// What each replica once held, from the same chain (#727); `None` when no
    /// such read completed, when the chain does not end with the grant of
    /// `fencing_epoch`, or when this source does not say.
    fn confirmed(&self, _fencing_epoch: u64) -> Option<ConfirmedPositions> {
        None
    }

    /// What the chain the last successful `read` for `fencing_epoch` scanned
    /// says about the set it was given (#727); `None` when it was given none,
    /// no such read completed, or this source does not say.
    fn set_history(&self, _fencing_epoch: u64) -> Option<SetHistory> {
        None
    }

    /// What the range's leaders reported that its replicas confirmed, read now;
    /// `None` when nothing was. Once this node's own grant is in metadata, no older
    /// leader can add to it, so it is read before anybody is fenced.
    async fn read_positions(&self) -> Result<Option<RangeReplicaPositionsRecord>, String> {
        Ok(None)
    }

    /// The boundary that the newest promotions before `fencing_epoch` published, read
    /// now. More can be published until the replicas are fenced, so this is a lower
    /// bound, and [`Self::read`] has the floor.
    async fn read_last_boundary(&self, _fencing_epoch: u64) -> Result<LastBoundary, String> {
        Ok(LastBoundary::None)
    }

    /// The newest Established promotion in the chain the last successful
    /// `read` for `fencing_epoch` scanned (#636 review); `None` when it held
    /// none, no such read completed, or this source does not say.
    fn newest_established(&self, _fencing_epoch: u64) -> Option<EstablishedPromotion> {
        None
    }
}

/// An Established promotion as the transition chain records it (#636
/// review): its epoch, its holder, and whether it was made under an
/// attestation naming that holder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct EstablishedPromotion {
    epoch: u64,
    holder: Uuid,
    attested: bool,
}

/// The floor from metadata's transition chain, read over the admin plane.
///
/// Every page draws on the round's budget, so a long chain can outlast a
/// round: the scan's progress is kept per epoch and the next round resumes
/// it (review of #566), and a completed scan is reused in the round it
/// finished in and the next. Sound because the scan runs only AFTER a
/// majority of the replicas has been fenced at the epoch being verified
/// (see `Promoter::floor`): from then on no earlier epoch can publish a
/// boundary, so pages read in an earlier round of the same epoch cannot
/// have missed one.
///
/// [`FloorSource::read_last_boundary`] is from before the fence, so it is no part of
/// that scan.
struct AdminFloorSource {
    admin: Arc<dyn LeaseMetadata>,
    node_uuid: Uuid,
    topic_uuid: Uuid,
    range_uuid: Uuid,
    round: RoundClock,
    rpc_deadline: Duration,
    scan: std::sync::Mutex<Option<FloorScan>>,
}

impl AdminFloorSource {
    /// How many transitions are asked for at once.
    const PAGE: u16 = 256;
    /// How many pages before a fence are read for the last boundary: 4,096 epochs, which
    /// is half a year of campaigns an hour apart. Metadata may know one from before them.
    /// Then this node takes no chance, and its first fence carries no history.
    const BOUNDARY_PAGES: usize = 16;
}

#[async_trait::async_trait]
impl FloorSource for AdminFloorSource {
    async fn read(
        &self,
        fencing_epoch: u64,
        set: Option<&AdminRangeReplicaSetView>,
        answered: &[Uuid],
    ) -> Result<Option<u64>, String> {
        const PAGE: u16 = AdminFloorSource::PAGE;
        let taken = self
            .scan
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let mut scan = match taken {
            Some(scan)
                if scan.for_epoch == fencing_epoch
                    && scan.set.as_ref().map(SetHistory::generation)
                        == set.map(|set| set.generation)
                    && scan
                        .completed_in_round
                        .is_none_or(|round| self.round.number() <= round + 1) =>
            {
                scan
            }
            _ => FloorScan {
                for_epoch: fencing_epoch,
                next_from: 1,
                floor: None,
                newest: None,
                set: set.map(SetHistory::new),
                grants: GrantHistory::new(answered),
                confirmed: ConfirmedPositions::new(self.node_uuid, set),
                complete: false,
                completed_in_round: None,
            },
        };
        let keep = |scan: FloorScan| {
            *self
                .scan
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(scan);
        };
        while !scan.complete {
            let budget = self.round.budget(self.rpc_deadline);
            let page = match tokio::time::timeout(
                budget,
                self.admin.read_range_transitions(
                    self.topic_uuid,
                    self.range_uuid,
                    scan.next_from,
                    PAGE,
                ),
            )
            .await
            {
                Ok(Ok(page)) => page,
                Ok(Err(error)) => {
                    keep(scan);
                    return Err(format!("read range transitions: {error}"));
                }
                Err(_) => {
                    keep(scan);
                    return Err(format!(
                        "read range transitions: no answer within {budget:?} (the round's budget \
                         is {:?})",
                        self.rpc_deadline
                    ));
                }
            };
            if !page.found {
                scan.floor = None;
                scan.newest = None;
                scan.set = set.map(SetHistory::new);
                scan.confirmed = ConfirmedPositions::new(self.node_uuid, set);
                scan.complete = true;
                scan.completed_in_round = Some(self.round.number());
                break;
            }
            for view in &page.transitions {
                // A newer grant ends this candidacy (#727). Its boundary is
                // not one an earlier promotion published: taken for the floor,
                // it would lift this candidate's own boundary to records no
                // quorum was shown to hold.
                if view.epoch_to > fencing_epoch {
                    return Err(format!(
                        "metadata has granted epoch {}; this candidate's epoch {fencing_epoch} \
                         is over",
                        view.epoch_to
                    ));
                }
                scan.grants.note(view);
                scan.confirmed.note(view);
                if let vtop_meta::TransitionOutcome::Reported {
                    outcome:
                        established @ vtop_meta::PromotionOutcome::Established {
                            boundary_offset, ..
                        },
                    ..
                } = &view.outcome
                {
                    // The range began again there, and an operator accepted that
                    // what was published before is gone.
                    let is_a_new_start = established
                        .attestation()
                        .is_some_and(|used| used.accepted_mark.is_some());
                    scan.floor = match is_a_new_start {
                        true => *boundary_offset,
                        false => scan.floor.max(*boundary_offset),
                    };
                }
                if let vtop_meta::TransitionOutcome::Reported {
                    outcome:
                        established @ vtop_meta::PromotionOutcome::Established {
                            quorum, required, ..
                        },
                    ..
                } = &view.outcome
                {
                    if let (Some(history), Some(set)) = (&mut scan.set, set) {
                        history.note(set, view.epoch_to, view.holder_to, quorum, *required);
                    }
                    // Pages run in epoch order, so the last one seen is the
                    // newest.
                    scan.newest = Some(EstablishedPromotion {
                        epoch: view.epoch_to,
                        holder: view.holder_to,
                        attested: established
                            .attestation()
                            .is_some_and(|used| used.replica_node_uuid == view.holder_to),
                    });
                }
            }
            match page.transitions.last() {
                Some(last) if page.transitions.len() == usize::from(PAGE) => {
                    scan.next_from = last.epoch_to.saturating_add(1);
                }
                _ => {
                    scan.complete = true;
                    scan.completed_in_round = Some(self.round.number());
                }
            }
        }
        let floor = scan.floor;
        keep(scan);
        Ok(floor)
    }

    async fn read_positions(&self) -> Result<Option<RangeReplicaPositionsRecord>, String> {
        let budget = self.round.budget(self.rpc_deadline);
        let read = self
            .admin
            .read_range_replica_positions(self.topic_uuid, self.range_uuid);
        match tokio::time::timeout(budget, read).await {
            Ok(Ok(positions)) => Ok(positions),
            Ok(Err(error)) => Err(format!("read what the replicas confirmed: {error}")),
            Err(_) => Err(format!(
                "read what the replicas confirmed: no answer within {budget:?}"
            )),
        }
    }

    /// The chain from its end, one page after the other, up to the last promotion that
    /// says what binds: one that published a boundary, or one under an accepted loss,
    /// which ends what older ones published. At most [`Self::BOUNDARY_PAGES`].
    async fn read_last_boundary(&self, fencing_epoch: u64) -> Result<LastBoundary, String> {
        let mut before = fencing_epoch;
        for _ in 0..Self::BOUNDARY_PAGES {
            let budget = self.round.budget(self.rpc_deadline);
            let from = before.saturating_sub(Self::PAGE.into()).max(1);
            let (topic, range) = (self.topic_uuid, self.range_uuid);
            let read = self
                .admin
                .read_range_transitions(topic, range, from, Self::PAGE);
            let page = match tokio::time::timeout(budget, read).await {
                Ok(Ok(page)) => page,
                Ok(Err(error)) => return Err(format!("read the last range transitions: {error}")),
                Err(_) => {
                    return Err(format!(
                        "read the last range transitions: no answer within {budget:?}"
                    ))
                }
            };
            let earlier = page.transitions.iter();
            let earlier = earlier.take_while(|view| view.epoch_to < before);
            let outcomes: Vec<_> = earlier.map(|view| (view.epoch_to, &view.outcome)).collect();
            let binds = |outcome: &vtop_meta::TransitionOutcome| match outcome {
                vtop_meta::TransitionOutcome::Reported {
                    outcome:
                        vtop_meta::PromotionOutcome::Established {
                            boundary_offset,
                            attestation,
                            ..
                        },
                    ..
                } => {
                    let used = attestation.as_ref();
                    boundary_offset.is_some() || used.is_some_and(|it| it.accepted_mark.is_some())
                }
                _ => false,
            };
            if from == 1 || outcomes.iter().any(|(_, outcome)| binds(outcome)) {
                let published = vtop_meta::published_boundaries(outcomes);
                let published = vtop_meta::published_through(&published);
                return Ok(published.map_or(LastBoundary::None, |(_, at)| LastBoundary::At(at)));
            }
            before = from;
        }
        Ok(LastBoundary::FurtherBack)
    }

    fn grants(&self, fencing_epoch: u64) -> Option<GrantHistory> {
        self.scan
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .filter(|scan| scan.complete && scan.for_epoch == fencing_epoch)
            .map(|scan| scan.grants.clone())
    }

    fn confirmed(&self, fencing_epoch: u64) -> Option<ConfirmedPositions> {
        self.scan
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .filter(|scan| scan.complete && scan.for_epoch == fencing_epoch)
            .map(|scan| scan.confirmed.clone())
            .filter(|confirmed| confirmed.as_of() == Some(fencing_epoch))
    }

    fn newest_established(&self, fencing_epoch: u64) -> Option<EstablishedPromotion> {
        self.scan
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .filter(|scan| scan.complete && scan.for_epoch == fencing_epoch)
            .and_then(|scan| scan.newest)
    }

    fn set_history(&self, fencing_epoch: u64) -> Option<SetHistory> {
        self.scan
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .filter(|scan| scan.complete && scan.for_epoch == fencing_epoch)
            .and_then(|scan| scan.set.clone())
    }
}

impl Drop for RoundGuard {
    fn drop(&mut self) {
        *self.0.slot() = None;
    }
}

/// How the agent paces itself.
#[derive(Clone, Copy, Debug)]
pub struct LeaseAgentConfig {
    /// Lease length requested on every acquire and renew.
    pub lease_duration: Duration,
    /// How often a holder renews. Must be comfortably shorter than
    /// `lease_duration`, or a single lost round trip costs the range.
    pub renew_interval: Duration,
    /// How often a non-holder re-checks whether the lease has lapsed. After a
    /// read that failed it looks again sooner: [`follower_retry`].
    pub poll_interval: Duration,
}

impl Default for LeaseAgentConfig {
    fn default() -> Self {
        Self {
            lease_duration: Duration::from_secs(15),
            // A third of the lease: two consecutive renewals can fail — a
            // metadata leader election, say — and the range still does not
            // change hands. At half, one hiccup is a failover.
            renew_interval: Duration::from_secs(5),
            poll_interval: Duration::from_secs(2),
        }
    }
}

impl LeaseAgentConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.lease_duration.is_zero() {
            return Err("lease_duration must be greater than zero".into());
        }
        if self.lease_duration > Duration::from_millis(vtop_meta::MAX_LEASE_DURATION_MS) {
            return Err(format!(
                "lease_duration ({:?}) is longer than the {} ms the metadata plane grants",
                self.lease_duration,
                vtop_meta::MAX_LEASE_DURATION_MS
            ));
        }
        if self.renew_interval >= self.lease_duration {
            return Err(format!(
                "renew_interval ({:?}) must be shorter than lease_duration ({:?}), or the \
                 lease expires before its holder renews it",
                self.renew_interval, self.lease_duration
            ));
        }
        // The longest ONE failed round can take before the next attempt, from
        // the START of the last good renewal round. Rounds start
        // `renew_interval` apart (the wait after a round is shortened by the
        // time it took - see `paced`), so the agent next acts `renew_interval`
        // later however long that round ran;
        // a round that hangs rather than failing fast spends its whole RPC
        // budget, which is `renew_interval` IN TOTAL across the read and the
        // renewal (`RoundClock` — each call draws on what the round has left);
        // and a round
        // that fails is retried after `poll_interval`, not `renew_interval`.
        // If that sum reaches the lease, ONE lost round trip (a metadata
        // leader election, say) costs the range.
        //
        // And the lease a rival sees is not the whole lease: the deadline is
        // this node's clock plus the lease, and a rival's acquire is judged by
        // the rival's clock, so a holder slow by the tolerated skew and a
        // rival fast by it shorten the lease, in real time, by twice the
        // allowance metadata tolerates (review of #566). The sum must fit in
        // what is left.
        //
        // And the pause (review of #566): `paced` never waits less than
        // MIN_ROUND_PAUSE, so a good round that used its whole budget puts
        // the next round's start `renew_interval` PLUS that pause after its
        // own, and a failed round is retried after at least the pause even
        // when `poll_interval` is shorter.
        let after_one_lost_round = self
            .renew_interval
            .saturating_mul(2)
            .saturating_add(MIN_ROUND_PAUSE)
            .saturating_add(self.poll_interval.max(MIN_ROUND_PAUSE));
        let lease_ms = u64::try_from(self.lease_duration.as_millis()).unwrap_or(u64::MAX);
        let skew = Duration::from_millis(vtop_meta::lease_skew_bound_ms(lease_ms));
        let worst_case_lease = self.lease_duration.saturating_sub(skew.saturating_mul(2));
        if after_one_lost_round >= worst_case_lease {
            return Err(format!(
                "renew_interval ({:?}) twice, plus poll_interval ({:?}) and the agent's minimum \
                 pause between rounds ({MIN_ROUND_PAUSE:?}), is at least the lease a rival can see ({worst_case_lease:?}: lease_duration {:?} less twice the {skew:?} \
                 clock skew metadata tolerates for it): a hung renewal costs a full RPC deadline \
                 and is retried after the poll interval, so a single lost round trip would lose \
                 the range; shorten them or lengthen the lease",
                self.renew_interval, self.poll_interval, self.lease_duration
            ));
        }
        if self.renew_interval.saturating_mul(3) > self.lease_duration {
            tracing::warn!(
                renew_interval = ?self.renew_interval,
                lease_duration = ?self.lease_duration,
                "renew_interval is more than a third of lease_duration: two consecutive failed \
                 renewals will lose the range"
            );
        }
        if self.poll_interval.is_zero() {
            return Err("poll_interval must be greater than zero".into());
        }
        Ok(())
    }
}

/// What the agent believes about this node's hold on the range.
///
/// Deliberately not exposed: the broker's fencing view is the authoritative
/// signal — it is what produce checks and what `/readyz` reports — and a second
/// public source of truth would only invite the two to diverge. This exists so
/// the agent can tell a transition from a repeat and log accordingly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseState {
    /// This node holds the range at the given epoch.
    Held { fencing_epoch: u64 },
    /// Someone else holds it, or nobody does.
    NotHeld,
}

/// One round of the agent's decision, separated from the I/O so it can be
/// tested without a metadata cluster.
///
/// The agent is a state machine over (what metadata says, what we believed).
/// Keeping that decision pure is what makes the interesting transitions —
/// losing a lease to a rival, discovering a stale epoch — testable at all;
/// they are exactly the cases that are hardest to stage against a live cluster.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseDecision {
    /// Metadata agrees we hold it and the lease is still live; renew before
    /// the deadline.
    Renew { fencing_epoch: u64 },
    /// Metadata pinned this node administratively (no deadline). There is
    /// nothing to renew — the state machine refuses renewing a deadline-less
    /// lease — so publish it as held and check back later.
    HeldAdministratively { fencing_epoch: u64 },
    /// Nobody holds a live lease (including our own lapsed one); try to take
    /// it. A lapsed lease cannot be renewed back to life — the only way back
    /// is acquisition, which mints a fresh epoch.
    Acquire { expected_range_generation: u64 },
    /// Someone else holds a live lease at this epoch; wait.
    Wait { fencing_epoch: u64 },
    /// The range does not exist. Waiting is right: a range is created by an
    /// operator, and spinning on acquisition would bury that in noise.
    RangeMissing,
}

/// Decide what to do from a lease view and this node's identity.
///
/// `now_ms` is the caller's clock and is used only to judge liveness of
/// someone else's lease. Being wrong here costs a needless acquisition attempt
/// that the metadata group will adjudicate — never correctness, because the
/// epoch mint fences regardless.
pub fn decide(
    view: &vtop_meta::AdminReadRangeLeaseResponse,
    this_node: Uuid,
    now_ms: i64,
) -> LeaseDecision {
    if !view.found {
        return LeaseDecision::RangeMissing;
    }
    match view.lease.as_ref() {
        None => LeaseDecision::Acquire {
            expected_range_generation: view.range_generation,
        },
        Some(lease) if lease.holder_node_uuid == this_node => {
            match lease.expires_at_ms {
                // An operator pinned this node permanently. Renewing would be
                // refused by the state machine — and demoting on that refusal
                // would oscillate a holder metadata says owns the range.
                None => LeaseDecision::HeldAdministratively {
                    fencing_epoch: lease.fencing_epoch,
                },
                // Ours and live: renew it. Note this is keyed on the epoch
                // metadata reports, not the one we remember, so an agent whose
                // broker has drifted re-synchronises rather than renewing a
                // fiction.
                Some(deadline) if now_ms < deadline => LeaseDecision::Renew {
                    fencing_epoch: lease.fencing_epoch,
                },
                // Ours but lapsed. Returning Renew here would loop forever:
                // renew → refused (expiry is final) → demote → read → still
                // nominally ours → renew again. Re-enter acquisition instead,
                // which mints a fresh epoch.
                Some(_) => LeaseDecision::Acquire {
                    expected_range_generation: view.range_generation,
                },
            }
        }
        Some(lease) => {
            let live = match lease.expires_at_ms {
                // An administrative grant never lapses. Waiting forever is
                // correct: an operator pinned this holder, and an election
                // must not quietly undo that.
                None => true,
                Some(deadline) => now_ms < deadline,
            };
            if live {
                LeaseDecision::Wait {
                    fencing_epoch: lease.fencing_epoch,
                }
            } else {
                LeaseDecision::Acquire {
                    expected_range_generation: view.range_generation,
                }
            }
        }
    }
}

/// The node holding the range, as one read of the lease named it (#751).
///
/// A candidate that does not hold the range still answers Kafka Metadata, and
/// names the holder so a client can go there. This is what the agent hands
/// the gateway after every read: the holder's node uuid and the fencing epoch
/// it holds the range at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObservedHolder {
    pub node_uuid: Uuid,
    pub fencing_epoch: u64,
}

/// Who holds the range by `view`, judged at `now_ms` (#751). `None` when the
/// range is missing, has no lease, or its lease has lapsed: a lapsed holder
/// is not one a client should be sent to, and naming nobody makes a client
/// ask again, which is right while an election is under way. Judged on the
/// local clock, like [`decide`]'s reading of a rival's lease; a wrong answer
/// costs a client one redirect, never correctness.
pub fn observed_holder(
    view: &vtop_meta::AdminReadRangeLeaseResponse,
    now_ms: i64,
) -> Option<ObservedHolder> {
    if !view.found {
        return None;
    }
    let lease = view.lease.as_ref()?;
    match lease.expires_at_ms {
        Some(deadline) if now_ms >= deadline => None,
        _ => Some(ObservedHolder {
            node_uuid: lease.holder_node_uuid,
            fencing_epoch: lease.fencing_epoch,
        }),
    }
}

/// What the stood-down latch says about a round's decision (review, #410).
///
/// A pure function for the same reason [`QuorumMissBudget`] is one: the
/// policy is the part worth testing — that a refused hand-back cannot
/// become the next round's renewal — and the surrounding method needs a
/// live admin client.
///
/// A STOOD-DOWN EPOCH IS NOT RENEWED BACK TO LIFE. The stand-down's
/// release is best-effort; when it was refused or timed out, metadata
/// still names this node, the next read decides `Renew` (or
/// `HeldAdministratively` — which has no lapse to mop up a failed
/// hand-back at all), and renewing would re-promote the exact build the
/// supervisor just watched fail — the campaign hold-off cannot help,
/// because it only guards `Acquire`. While the latch stands, a round that
/// finds this node named AT ANY EPOCH retries the hand-back — the
/// abandoned acquisition's delayed commit can surface above the latch —
/// and an EMPTY read is not proof it never will (review, fourth round):
/// a proposal the server decoded can commit after any number of reads
/// that showed no lease, so emptiness holds the latch through the
/// campaign hold-off window rather than clearing it. What does clear it:
/// the hold-off running out with metadata still naming nobody (the
/// realistic commit window is long spent), a rival's live grant, or the
/// range vanishing — the latter two because the zombie proposal applies
/// against that state and is refused by it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum StoodDownVerdict {
    /// Metadata still names this node — at ANY epoch — while the latch
    /// stands: hand that epoch back instead of renewing it.
    RetryHandBack { fencing_epoch: u64 },
    /// Metadata names nobody, but the abandoned proposal could still
    /// commit: keep the latch and let the hold-off tick — the Acquire arm
    /// stands aside this round either way.
    HoldingThrough,
    /// Metadata's answer refutes the stood-down grant (or the hold-off
    /// window outlived any realistic delayed commit); the latch is spent.
    Cleared,
    /// No latch stands.
    NotLatched,
}

fn stood_down_verdict(
    latched: bool,
    hold_off_active: bool,
    decision: &LeaseDecision,
) -> StoodDownVerdict {
    if !latched {
        return StoodDownVerdict::NotLatched;
    }
    match *decision {
        // ANY self-owned epoch, not just one remembered (review, second
        // round): the delayed commit mints whatever epoch it mints, and a
        // legitimate re-grant only ever arrives through the Acquire arm —
        // which cannot run while this latch stands.
        LeaseDecision::Renew { fencing_epoch }
        | LeaseDecision::HeldAdministratively { fencing_epoch } => {
            StoodDownVerdict::RetryHandBack { fencing_epoch }
        }
        // Nobody holds the range. NOT proof the abandoned proposal died
        // (review, fourth round) — it can commit after this read — so the
        // latch rides out the hold-off, which the fall-through Acquire arm
        // is spending on standing aside anyway. Once the hold-off is gone,
        // an empty answer has held for the whole window and the latch
        // yields to the campaign.
        LeaseDecision::Acquire { .. } if hold_off_active => StoodDownVerdict::HoldingThrough,
        // A rival's live grant or a deleted range refutes the zombie at
        // its own apply — a proposal against a live lease or a missing
        // range is refused by the state machine — and a spent hold-off
        // over an empty range is the window outliving the commit.
        _ => StoodDownVerdict::Cleared,
    }
}

/// The supervisor's stand-down order (#367): this node was granted an epoch
/// it cannot serve, so the lease must go back and the node must sit out.
///
/// A flag AND a waker, not a bare flag (review, #410): the agent reads the
/// flag at its loop head, and between loop heads it is asleep on its pacing
/// delay or parked inside a bounded metadata RPC — up to a renew interval
/// away. A store nothing wakes for leaves the unservable epoch renewable
/// for that whole window, and the next renewal re-publishes the hold the
/// supervisor is trying to give back. The notify delivers the order into
/// the agent's waits; the flag stays the truth the loop head consumes.
pub struct StandDownSignal {
    flag: std::sync::atomic::AtomicBool,
    wake: tokio::sync::Notify,
}

impl StandDownSignal {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self {
            flag: std::sync::atomic::AtomicBool::new(false),
            wake: tokio::sync::Notify::new(),
        }
    }

    /// Order the agent to hand its epoch back, and wake it to do so now.
    pub fn raise(&self) {
        self.flag.store(true, std::sync::atomic::Ordering::SeqCst);
        // `notify_one` stores a permit when nobody is waiting, so an order
        // raised between the agent's waits is delivered to its next one.
        self.wake.notify_one();
    }

    /// [`Self::raise`] whenever a leader over `view` stopped because it lacks
    /// acknowledged records ([`vtop_broker::missing_records`]). Never returns.
    pub async fn raise_when_it_gives_way(self: Arc<Self>, view: vtop_broker::MetaFencingEpoch) {
        loop {
            view.gave_way().await;
            self.raise();
        }
    }

    /// Consume the order. The loop head owns this; a raise is handled once.
    fn take(&self) -> bool {
        self.flag.swap(false, std::sync::atomic::Ordering::SeqCst)
    }

    /// Resolves when an order is raised. Pending forever when no signal is
    /// wired, so a select branch over an absent signal simply never fires.
    async fn raised(signal: &Option<Arc<StandDownSignal>>) {
        match signal {
            Some(signal) => signal.wake.notified().await,
            None => std::future::pending().await,
        }
    }
}

/// Drives one range's lease against the metadata group.
pub struct LeaseAgent {
    admin: Arc<dyn LeaseMetadata>,
    config: LeaseAgentConfig,
    node_uuid: Uuid,
    topic_uuid: Uuid,
    range_uuid: Uuid,
    promoter: Promoter,
    state: LeaseState,
    /// Marked once the first metadata exchange COMPLETES, whatever it said
    /// (granted, refused, rival held — each tells this node where it
    /// stands). Same doctrine as the watcher's gate: a candidate that has
    /// never reached metadata does not know the current epoch, its follower
    /// refuses every append, and reporting ready before that first read is
    /// the same false green the static follower already refuses to show.
    ready: Option<vtop_observe::ReadinessGate>,
    /// Set by the SUPERVISOR when it holds a granted epoch it cannot serve
    /// (#367): the leader build failed after the grant, so the lease must go
    /// back and this node must not immediately campaign for it again.
    ///
    /// The eligibility stand-aside in `publish_held` cannot cover this. That
    /// one fires BEFORE a grant, on a refusal the promoter made; this fires
    /// AFTER one, on a failure only the supervisor can see.
    stand_down: Option<Arc<StandDownSignal>>,
    /// The epoch this node stood down FROM, held until metadata stops
    /// naming this node for it (review, #410). Handing the lease back is
    /// best-effort: when the release proposal is refused or times out,
    /// metadata still records this node as holder, the next read decides
    /// `Renew`, and without this latch the agent would re-promote and the
    /// supervisor would retry the exact build that just failed — the
    /// campaign hold-off cannot help, because it only guards `Acquire`.
    /// While latched, a round that finds this node named at ANY epoch
    /// retries the hand-back instead of renewing — a delayed acquisition
    /// commit can surface an epoch the stand-down never saw (review,
    /// twice: first above the epoch it latched, then after a
    /// reconciliation that found nothing, which is why this is a fact and
    /// not an epoch) — and only an answer that stops naming this node
    /// clears it. See [`stood_down_verdict`].
    stood_down_latched: bool,
    /// The instant the current round's RPC budget runs out (see
    /// [`LeaseAgent::bounded`]). Open for the span of a round and closed by a
    /// guard when the round ends OR is dropped by a `select!`, so a shutdown
    /// release outside any round gets a fresh budget.
    round_clock: RoundClock,
    /// A persistent handle on the same gate, kept so a range that goes
    /// missing AFTER the gate opened can revoke readiness — the consumable
    /// `ready` above only governs the first open (review).
    gate: Option<vtop_observe::ReadinessGate>,
    /// True while readiness is being withheld because of a missing range,
    /// so recovery re-marks the gate exactly once.
    gate_degraded: bool,
    /// True when the last completed exchange said the RANGE ITSELF is gone.
    /// That answer must not open the readiness gate: a candidate configured
    /// with a deleted or unknown range is a configuration fault, and the
    /// watcher keeps readiness closed for the same case (review).
    range_missing: bool,
    /// The rival epoch most recently fenced into the local view by the Wait
    /// arm. Kept so that LOSING SIGHT of metadata while following suspends
    /// that epoch — the watcher's exact doctrine: without it, a following
    /// candidate would keep accepting replication at a stale epoch for as
    /// long as metadata stays unreachable, on nothing but the memory of a
    /// read that may already be superseded (review).
    observed_rival: Option<u64>,
    /// Reads of the lease that got no answer since a round last had one:
    /// paces [`follower_retry`].
    failed_reads: u32,
    unknown_leader: crate::unknown_leader::UnknownLeader,
    /// Rounds of the run loop during which this node will NOT campaign for
    /// the lease, set when a promotion was refused on eligibility grounds
    /// (LeaderBehind or the §5.4.1 vote check). A refused candidate that
    /// keeps winning the acquisition race starves the replica its own
    /// refusal named — it holds the lease it cannot serve, lets it lapse,
    /// and wins again — while receiving no replication with which to become
    /// eligible. Standing aside for a bounded window gives the eligible
    /// replica uncontested acquisitions; BOUNDED, not until-another-holder,
    /// because if the eligible replica is down someone must keep probing,
    /// and the refusal repeating is the honest unavailability signal.
    campaign_hold_off_rounds: u32,
    campaign_backoff: CampaignBackoff,
    /// What the replicas said about the epochs they know.
    used_epochs: used_epochs::UsedEpochs,
    /// What it knows of metadata that is older than the replicas.
    behind: metadata_behind::Behind,
    /// See [`LeaseAgent::with_led_grant`].
    led_grant: Option<Arc<LedGrant>>,
    /// The task that writes it.
    writes_led_grant: Option<tokio::task::JoinHandle<()>>,
    /// Set by a round that found the lease free and left it (#727).
    campaign_withheld: bool,
    /// The epoch a rival holds the range at, and since when this node has
    /// seen it do so.
    rival_term: Option<(u64, tokio::time::Instant)>,
    /// How much of the current epoch's quorum-miss hold is left (#375).
    ///
    /// Per epoch, not per process: cleared on a successful promotion, and a
    /// different epoch opens a fresh window rather than inheriting a spent one.
    quorum_miss_hold: Option<QuorumMissHold>,
    /// Local upper bound on how long the current hold may be trusted without
    /// hearing from metadata.
    ///
    /// Always at or before the deadline metadata recorded: it is taken from
    /// the lease view, or computed from a moment captured BEFORE the
    /// renewal/acquisition proposal, from whose own time metadata counts.
    /// `None` while not held, or held administratively (which cannot lapse).
    held_until: Option<HeldUntil>,
    /// The lease requests of this process that a read can still answer.
    unanswered: std::sync::Mutex<UnansweredRequests>,
    reports: Reports,
    /// Where this node's replica asks for an early renewal: see
    /// [`LeaseAgent::with_early_renewals`].
    asks_for_renewals: Option<vtop_broker::MetaFencingEpoch>,
    /// Where each read's holder is published for the Kafka gateway (#751).
    /// `None` on a node without one.
    holder: Option<tokio::sync::watch::Sender<Option<ObservedHolder>>>,
}

/// Whether a holder that cannot reach the metadata plane must stop serving.
///
/// Without this, a broker partitioned from metadata after promotion would
/// keep accepting writes forever on its process-local epoch while a rival
/// legitimately acquires the range after the recorded deadline. The epoch
/// still guarantees no torn history — this is about not accepting writes we
/// already know a rival may be authorized to supersede.
/// How many poll rounds a stand-aside sits out, given the two durations that
/// decide it.
///
/// A free function so the arithmetic is testable without an admin client —
/// and it is worth testing, because the LENGTH is the whole mechanism. Too
/// short and the node that just stood aside wins the next race anyway, which
/// is the re-acquisition loop of #367 with extra steps; the hold-off has to
/// outlast the lease so somebody else gets an uncontested acquisition.
fn stand_aside_rounds_for(lease: Duration, poll: Duration) -> u32 {
    let lease_ms = lease.as_millis().max(1);
    let poll_ms = poll.as_millis().max(1);
    (lease_ms.saturating_mul(2).div_ceil(poll_ms)).min(u128::from(u32::MAX)) as u32
}

fn must_demote_locally(state: LeaseState, held_until: Option<HeldUntil>, now: Moment) -> bool {
    matches!(state, LeaseState::Held { .. })
        && held_until.is_some_and(|deadline| match deadline {
            HeldUntil::Read { wall_ms } => now.wall_ms >= wall_ms,
            HeldUntil::Granted(expiry) => expiry.passed(now),
        })
}

/// See [`LeaseAgent::held_until`].
#[derive(Clone, Copy, Debug)]
enum HeldUntil {
    /// As a lease that was only read has it, on the wall clock alone. The
    /// leader does not serve on the strength of that.
    Read { wall_ms: i64 },
    /// As a grant or a renewal of this process has it, on both clocks. The
    /// wall clock alone would keep a node leader for as long as it was set
    /// back.
    Granted(LeaseExpiry),
}

/// Requests for the lease whose answer this process has not read (#727).
///
/// Metadata sets the deadline to the time in the request and the length of the
/// lease. So a read that shows this node with exactly that deadline is the
/// answer that was lost, and the lease counts from the moment that request was
/// made, which is before metadata granted it. When the read was made does not
/// matter.
#[derive(Default)]
struct UnansweredRequests {
    /// The deadline the last read showed.
    read: Option<i64>,
    /// The oldest first.
    sent: Vec<LeaseRequest>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LeaseRequest {
    /// The epoch it renews, `None` if it asks for a new one.
    renews: Option<u64>,
    /// When it was made. Its wall time is the time in the request.
    made: Moment,
}

impl UnansweredRequests {
    /// More than a lease has room for.
    const KEPT: usize = 16;

    /// `request` is about to be sent. One that would set the deadline metadata
    /// has already cannot be told from what set it, which takes a wall clock
    /// that was set back.
    fn sends(&mut self, request: LeaseRequest, lease_ms: i64) {
        if self.read == Some(request.made.wall_ms.saturating_add(lease_ms)) {
            return;
        }
        if self.sent.len() == Self::KEPT {
            self.sent.remove(0);
        }
        self.sent.push(request);
    }

    /// When the request was made that set the deadline `self.read` of this
    /// node's `epoch`, if it is one of these. Of two with the same time in them
    /// the first, which is the shorter term. A renewal sets nothing for another
    /// epoch than its own.
    fn behind_the_read(&self, epoch: u64, lease_ms: i64) -> Option<Moment> {
        let read = self.read?;
        let sets_it = |request: &&LeaseRequest| {
            request.made.wall_ms.saturating_add(lease_ms) == read
                && request.renews.is_none_or(|renewed| renewed == epoch)
        };
        self.sent.iter().find(sets_it).map(|request| request.made)
    }

    /// The request made at `made` has its answer. A later read says nothing new
    /// about it, or about one that was made before it.
    fn answered(&mut self, made: Moment) {
        self.sent.retain(|other| {
            other.made.monotonic > made.monotonic && other.made.wall_ms != made.wall_ms
        });
    }
}

impl LeaseAgent {
    pub fn new(
        admin: AdminClient,
        config: LeaseAgentConfig,
        node_uuid: Uuid,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        publisher: Arc<dyn LeasePublisher>,
        probe: Option<Arc<dyn QuorumProbe>>,
    ) -> Result<Self, String> {
        Self::over(
            Arc::new(admin),
            config,
            node_uuid,
            topic_uuid,
            range_uuid,
            publisher,
            probe,
        )
    }

    /// [`Self::new`] over any metadata plane.
    pub fn over(
        admin: Arc<dyn LeaseMetadata>,
        config: LeaseAgentConfig,
        node_uuid: Uuid,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        publisher: Arc<dyn LeasePublisher>,
        probe: Option<Arc<dyn QuorumProbe>>,
    ) -> Result<Self, String> {
        config.validate()?;
        let round_clock = RoundClock::default();
        Ok(Self {
            admin: Arc::clone(&admin),
            config,
            node_uuid,
            topic_uuid,
            range_uuid,
            promoter: Promoter {
                quorum_miss: false,
                local_view: None,
                evidence: None,
                reporter: Arc::new(AdminTransitionReporter {
                    admin: Arc::clone(&admin),
                    topic_uuid,
                    range_uuid,
                    node_uuid,
                    attempt_deadline: (config.renew_interval / 4)
                        .clamp(Duration::from_millis(200), Duration::from_secs(2)),
                }),
                publisher,
                probe,
                verified_epoch: None,
                node_uuid,
                range_uuid,
                stand_aside: false,
                published_floor: None,
                floor: Some(Arc::new(AdminFloorSource {
                    admin: Arc::clone(&admin),
                    node_uuid,
                    topic_uuid,
                    range_uuid,
                    round: round_clock.clone(),
                    rpc_deadline: config.renew_interval,
                    scan: std::sync::Mutex::new(None),
                })),
                round: round_clock.clone(),
                unanswered: None,
                recorded_replica_set: None,
                set_history: None,
                records_known: false,
                without_records: Vec::new(),
                confirmed: None,
                behind: Vec::new(),
                behind_left_out: false,
                recorded: Default::default(),
                attestations: Some(Arc::new(AdminAttestationSource {
                    admin: Arc::clone(&admin),
                    topic_uuid,
                    range_uuid,
                    round: round_clock.clone(),
                    rpc_deadline: config.renew_interval,
                })),
                refusals: Arc::new(PromotionRefusals::default()),
                own_history_unproven: false,
                refused_epoch: None,
                refused_on_verdict: None,
                cut_short: None,
                last_refusal: None,
                epoch_to_reach: None,
                counted: None,
                unchecked_epoch: None,
                unasked_epoch: None,
                lease_view: None,
                named_at: None,
            },
            state: LeaseState::NotHeld,
            ready: None,
            stand_down: None,
            stood_down_latched: false,
            round_clock,
            gate: None,
            gate_degraded: false,
            range_missing: false,
            observed_rival: None,
            failed_reads: 0,
            unknown_leader: Default::default(),
            held_until: None,
            unanswered: Default::default(),
            reports: Reports::default(),
            asks_for_renewals: None,
            campaign_hold_off_rounds: 0,
            campaign_backoff: CampaignBackoff::default(),
            used_epochs: Default::default(),
            behind: Default::default(),
            led_grant: None,
            writes_led_grant: None,
            campaign_withheld: false,
            rival_term: None,
            quorum_miss_hold: None,
            holder: None,
        })
    }

    /// Publish the holder every read names on `holder` (#751): the Kafka
    /// gateway of a candidate that does not hold the range names it to
    /// clients. A read that fails publishes nothing, so the last holder read
    /// stands until a read says otherwise.
    pub fn with_holder_watch(
        mut self,
        holder: tokio::sync::watch::Sender<Option<ObservedHolder>>,
    ) -> Self {
        self.holder = Some(holder);
        self
    }

    /// Count this agent's promotion refusals by reason, and its promotions
    /// under an operator's attestation, into `refusals` (#636) - the same
    /// counters the node's metrics collector reads.
    pub fn with_refusal_counters(mut self, refusals: Arc<PromotionRefusals>) -> Self {
        self.promoter.refusals = refusals;
        self
    }

    /// Where a node that has locked its data directory writes down which grant it led
    /// under. `None`, as without this call, if it could not lock it. Then the process
    /// before may be paused and not gone, and the node waits for the end of a lease that
    /// it finds.
    pub fn with_led_grant(mut self, led_grant: Option<LedGrant>) -> Self {
        self.led_grant = led_grant.map(Arc::new);
        self
    }

    /// This node's own view, so a STANDALONE promotion's transition record
    /// still carries the sealed prefix the node knows (#240 item 5). A
    /// replicated range's probe carries its view already.
    pub fn with_local_view(mut self, view: Arc<dyn CandidateLocalView>) -> Self {
        self.promoter.local_view = Some(Arc::new(BesideTheRuntime(view)));
        self
    }

    /// Share the signal a supervisor raises when it cannot serve an epoch it
    /// was granted (#367). See [`LeaseAgent::stand_down`].
    pub fn with_stand_down(mut self, signal: Arc<StandDownSignal>) -> Self {
        self.stand_down = Some(signal);
        self
    }

    /// The view of this node's replica, which hears here that an operator chose a
    /// leader ([`vtop_broker::MetaFencingEpoch::an_operator_chose`]).
    pub fn with_lease_view(mut self, view: vtop_broker::MetaFencingEpoch) -> Self {
        self.promoter.lease_view = Some(view);
        self
    }

    /// The view on which a leader asks for its next renewal soon
    /// ([`vtop_broker::MetaFencingEpoch::ask_for_a_renewal`]). Without it, a
    /// follower that lost records waits for the next ordinary one.
    pub fn with_early_renewals(mut self, view: vtop_broker::MetaFencingEpoch) -> Self {
        self.asks_for_renewals = Some(view);
        self
    }

    /// Open `gate` on the first completed metadata exchange (see the
    /// `ready` field for why a candidate is not ready before that).
    pub fn with_ready_gate(mut self, gate: vtop_observe::ReadinessGate) -> Self {
        self.ready = Some(gate.clone());
        self.gate = Some(gate);
        self
    }

    /// Run until the process stops or `release` fires (#280).
    ///
    /// Losing a lease is a state transition, not a reason to exit — the node
    /// stays up so it can be inspected and can win the range back. Shutdown
    /// is different: a departing holder RELEASES the range instead of letting
    /// the lease lapse, so failover starts as soon as the holder leaves
    /// rather than after a metadata deadline the departed leader can no
    /// longer make use of.
    ///
    /// `release` is NOT the raw process signal — the node fires it only after
    /// the native server has stopped admitting and drained. Releasing any
    /// earlier would let metadata authorize a successor at a higher epoch
    /// while this broker still executes an admitted produce under the old
    /// one, and a record acked in that window could sit above the boundary
    /// the successor's promotion proves — acknowledged, then outside the
    /// range everyone agrees on. The order is: stop admitting, drain, THEN
    /// hand the range back.
    pub async fn run(mut self, mut release: tokio::sync::watch::Receiver<bool>) {
        // Said out loud at start of life: an agent that never logs is
        // indistinguishable from an agent that never ran, and the difference
        // once cost a debugging session (#284).
        tracing::info!(
            range = %self.range_uuid,
            node = %self.node_uuid,
            "lease agent running"
        );
        let mut release_closed = false;
        loop {
            if *release.borrow() {
                break;
            }
            // GIVE THE EPOCH BACK BEFORE ANYTHING ELSE (#367). The supervisor
            // sets this when a leader build failed after the grant: the node
            // holds an epoch it demonstrably cannot serve, so renewing it
            // strands the range on a replica that will never answer.
            //
            // Releasing alone is not enough, and that is the whole bug. The
            // previous behaviour — exit the process — assumed the lease would
            // lapse and a healthy candidate would win, but an orchestrator
            // restarts the pod well inside the lease duration and the fresh
            // process campaigns at once, wins again because nothing marks it
            // as the node that just failed, and fails the same way. The epoch
            // climbs, the survivors starve. So the release is paired with the
            // same hold-off an eligibility refusal takes: hand it back AND sit
            // out, long enough for somebody else to win uncontested.
            if self.stand_down.as_ref().is_some_and(|signal| signal.take()) {
                // NOT GATED ON `LeaseState::Held` (review, #439). The wake
                // that delivers this order can cancel the round that was
                // publishing the grant — AFTER metadata committed the
                // acquisition, BEFORE `self.state` caught up — so a
                // stand-down that only released what it recorded would skip
                // both the hand-back and the latch exactly when the build
                // failure races the grant, and the next read would renew
                // the unservable epoch back to life. `release()` already
                // reconciles: whatever epoch metadata attributes to this
                // node is the epoch it hands back, recorded or not.
                let held = match self.state {
                    LeaseState::Held { fencing_epoch } => Some(fencing_epoch),
                    _ => None,
                };
                // Raced against the release signal exactly as the round
                // is (review): this release can spend two bounded
                // deadlines, and a shutdown arriving inside it used to
                // wait them out before the loop head could break —
                // leaving the FINAL release less drain budget than its
                // own two calls need. Abandoning loses nothing: the
                // exit-path release re-reconciles against metadata and
                // proposes with whatever epoch it finds.
                if release_closed {
                    self.release().await;
                } else {
                    tokio::select! {
                        () = self.release() => {}
                        changed = release.changed() => {
                            if changed.is_err() {
                                release_closed = true;
                            }
                            // Only an actual `true` abandons — the loop
                            // head breaks on it and the exit release
                            // takes over. A closed watch or a spurious
                            // wake finishes the hand-back here.
                            if !*release.borrow() {
                                self.release().await;
                            }
                        }
                    }
                }
                // LATCHED UNCONDITIONALLY (review, third round) — not on
                // what the release found. The abandoned acquisition can
                // commit AFTER the reconciliation read, so "metadata
                // attributed nothing to us" is an answer the delayed
                // commit can invalidate a moment later — with the latch
                // dropped, that grant would arrive as an ordinary Renew
                // and re-promote the failed build. The latch is the fact
                // that this node stood down; which epoch metadata names is
                // re-read every round it stands, and only an answer that
                // names nobody-us clears it.
                self.stood_down_latched = true;
                if let Some(fencing_epoch) = held {
                    self.publish_lost(fencing_epoch);
                }
                self.state = LeaseState::NotHeld;
                self.held_until = None;
                self.campaign_hold_off_rounds = self.stand_aside_rounds();
                // After the hand-back: a full stderr makes the line wait.
                tracing::warn!(
                    range = %self.range_uuid,
                    recorded_epoch = held,
                    "standing down: this node holds an epoch it cannot serve, for the \
                     reason logged before this, so the lease goes back and this node sits \
                     out the next rounds"
                );
                // Re-checked AFTER the block (review, round six): the
                // abandon arm above CONSUMES the watch notification, so the
                // round's own race below can never wake for it — falling
                // through would spend a full round plus its delay before
                // the loop head looked again, exactly the starvation the
                // race exists to prevent. The loss is published and the
                // state reset either way; the exit release reconciles the
                // epoch from metadata.
                if *release.borrow() {
                    break;
                }
            }
            // The round races the release (#408): an agent already inside
            // `step()` used to finish it — up to one bounded deadline reading
            // metadata and another renewing — before it ever looked at the
            // flag again, and with `renew_interval` near the lease duration a
            // valid configuration could run the drain budget dry before the
            // ReleaseRangeLease proposal was even submitted. A holder that is
            // leaving has no use for the abandoned round's answer; the loop
            // head re-reads the flag, so the release path starts immediately
            // and a spurious wake just re-races. A watch that CLOSED without
            // publishing `true` is "no release will ever be requested" — the
            // oneshot adapter's rule — not a reason to abandon rounds.
            //
            // One window stays open KNOWINGLY (review): dropping the step
            // future does not cancel a proposal the admin server already
            // decoded, so an abandoned AcquireRangeLease can commit AFTER
            // the shutdown reconciliation read observed no lease. That
            // shape is crash-equivalent — an acquisition always mints an
            // EXPIRING lease (only the operator's grant path mints the
            // non-expiring kind), so it lapses on its deadline exactly as a
            // SIGKILL'd holder's would — and closing it would mean awaiting
            // the in-flight proposal at shutdown, the very delay this race
            // exists to remove.
            // Cloned out of `self` so the wake branch can ride the same
            // select as the mutably-borrowed step.
            let stand_down = self.stand_down.clone();
            let round_began = tokio::time::Instant::now();
            let stepped = if release_closed {
                tokio::select! {
                    stepped = self.step() => stepped,
                    // The stand-down order interrupts the round exactly as
                    // the release does (review, #410): an agent parked in a
                    // bounded metadata RPC used to finish it — and possibly
                    // renew the unservable epoch — before the loop head
                    // looked at the flag again. Dropping the step is the
                    // release race's documented shape: crash-equivalent,
                    // and a node about to hand the epoch back has no use
                    // for the abandoned round's answer.
                    () = StandDownSignal::raised(&stand_down) => continue,
                }
            } else {
                tokio::select! {
                    stepped = self.step() => stepped,
                    () = StandDownSignal::raised(&stand_down) => continue,
                    changed = release.changed() => {
                        // The VALUE decides before the closure does
                        // (review): a sender that published `true` and was
                        // then dropped is a release whose channel closed —
                        // the loop head breaks on it — not a closure to
                        // keep stepping through.
                        if *release.borrow() {
                            continue;
                        }
                        if changed.is_err() {
                            release_closed = true;
                            self.step().await
                        } else {
                            continue;
                        }
                    }
                }
            };
            let delay = match stepped {
                Ok(delay) => {
                    self.unknown_leader = Default::default();
                    if self.range_missing {
                        // Definitive, not transient: metadata answered and
                        // said the range does not exist. Readiness is
                        // withheld before the first open and REVOKED after
                        // it — a node serving a deleted range is a
                        // configuration fault however long it has been up
                        // (review).
                        if let Some(gate) = &self.gate {
                            gate.mark_not_ready(
                                "the configured range is missing from metadata".to_owned(),
                            );
                        }
                        self.gate_degraded = true;
                    } else {
                        if let Some(gate) = self.ready.take() {
                            gate.mark_ready();
                        } else if self.gate_degraded {
                            if let Some(gate) = &self.gate {
                                gate.mark_ready();
                            }
                        }
                        self.gate_degraded = false;
                    }
                    // Rounds START every `delay`, not every `delay` after the
                    // last one ENDED: a successful round that spent most of
                    // its RPC budget would otherwise push the next one later
                    // by that much, past the spacing `validate` proves the
                    // lease survives (review of #566).
                    paced(delay, round_began.elapsed())
                }
                Err(error) => {
                    // A metadata group mid-election refuses reads. Retrying is
                    // right; what would be wrong is treating an unreachable
                    // metadata plane as proof that we still hold the lease.
                    // The broker keeps serving only until the deadline of the
                    // last lease metadata actually confirmed — past that, a
                    // rival may already have been granted the range, so the
                    // broker is demoted locally rather than trusting a future
                    // read to deliver the news.
                    //
                    // The lines come last: a write to a full stderr waits for
                    // whoever reads it, for as long as that takes.
                    let mut demoted = None;
                    if must_demote_locally(self.state, self.held_until, moment()) {
                        if let LeaseState::Held { fencing_epoch } = self.state {
                            // A follower from here on, with short waits of its
                            // own: a holder has none.
                            self.failed_reads = self.failed_reads.min(1);
                            self.publish_lost(fencing_epoch);
                            demoted = Some(fencing_epoch);
                        }
                    } else if !matches!(self.state, LeaseState::Held { .. }) {
                        // Following, and blind: the watcher's doctrine applies
                        // here too. Losing sight of metadata is not the lease
                        // ending, but it is the end of knowing the observed
                        // epoch is still current — so the view is suspended,
                        // reactivatable the moment a read lands, rather than
                        // left accepting replication on the memory of a read
                        // a turnover may already have superseded (review).
                        // Suspension is idempotent; repeating it every
                        // failing round is free.
                        if let Some(epoch) = self.observed_rival {
                            self.promoter.publisher.suspend(epoch);
                        }
                    }
                    if let Some(fencing_epoch) = demoted {
                        tracing::warn!(
                            range = %self.range_uuid,
                            fencing_epoch,
                            "metadata unreachable past the lease deadline; demoting locally"
                        );
                    }
                    if let Some(leader) = self.admin.leader_without_address() {
                        self.unknown_leader.report(self.range_uuid, leader);
                        tracing::debug!(
                            %error,
                            range = %self.range_uuid,
                            "lease agent round failed; retrying"
                        );
                    } else {
                        tracing::warn!(
                            %error,
                            range = %self.range_uuid,
                            "lease agent round failed; retrying"
                        );
                    }
                    // Metadata that so many nodes ask may be slow to answer. That is no
                    // reason to ask it more often.
                    self.behind.wait(self.config.poll_interval)
                }
            };
            if release_closed {
                tokio::select! {
                    _ = self.wait_for_next_round(delay) => {}
                    // The pacing delay is the other wait the order must cut
                    // short (review, #410): with the renew interval near
                    // the lease duration, sleeping it out leaves the
                    // unservable epoch on the books for most of a lifetime.
                    () = StandDownSignal::raised(&stand_down) => {}
                }
                continue;
            }
            tokio::select! {
                _ = self.wait_for_next_round(delay) => {}
                () = StandDownSignal::raised(&stand_down) => {}
                changed = release.changed() => {
                    // A closed watch completes instantly forever; without the
                    // flag this select would never sleep again and the agent
                    // would hot-poll metadata (#408).
                    if changed.is_err() {
                        release_closed = true;
                    }
                }
            }
        }
        self.release().await;
    }

    /// Hand the range back on the way out (#280) — the operational half of an
    /// orderly stop. Best-effort by design: a refusal means the lease was
    /// already lost or taken, and blocking exit on metadata would trade a
    /// prompt failover for a hung shutdown, the exact inversion of the goal.
    async fn release(&mut self) {
        // What THIS PROCESS recorded is not what metadata decided (review,
        // twice over): the abandoned round can die after metadata committed
        // an acquisition and before `self.state` caught up (NotHeld with a
        // lease on record), and it can equally die during a re-grant's
        // publish while `self.state` still names the PREVIOUS epoch — a
        // release proposed at a stale epoch is refused, and an
        // administrative lease has no expiry to mop up the refusal. One
        // bounded read reconciles both shapes: whatever epoch metadata
        // attributes to this node is the epoch the release names. The read
        // failing falls back to what the agent recorded — best effort, as
        // this whole path is — and a lease metadata attributes to someone
        // else is not this node's to release. Loss is published only for a
        // hold that was actually published.
        let recorded = match self.state {
            LeaseState::Held { fencing_epoch } => Some(fencing_epoch),
            _ => None,
        };
        let metadata_view = self
            .bounded(
                "read range lease at shutdown",
                self.admin
                    .read_range_lease(self.topic_uuid, self.range_uuid),
            )
            .await
            .ok()
            .map(|view| {
                // As every lease that is read (R8): a round abandoned in the
                // middle of an acquisition did not get that far.
                if let Some(lease) = &view.lease {
                    self.promoter
                        .publisher
                        .observe_holder(lease.fencing_epoch, lease.holder_node_uuid);
                }
                view.lease
                    .filter(|lease| lease.holder_node_uuid == self.node_uuid)
                    .map(|lease| lease.fencing_epoch)
            });
        let fencing_epoch = match (recorded, metadata_view) {
            // Metadata answered: its attribution wins, stale or fresh.
            (_, Some(Some(meta_epoch))) => meta_epoch,
            // Metadata answered and this node holds nothing: no proposal to
            // make, but a hold that was published is still published as lost.
            (recorded, Some(None)) => {
                if let Some(epoch) = recorded {
                    self.publish_lost(epoch);
                }
                return;
            }
            // The read failed: propose with what the agent recorded, the
            // pre-reconciliation behavior — best effort either way.
            (Some(recorded), None) => recorded,
            (None, None) => return,
        };
        let was_published = recorded.is_some();
        // The release that names this node as the holder (#732): under an
        // enforcing admin policy it is this node's to make, where the
        // holder-less one is an operator's and was refused, leaving the
        // lease to lapse on its deadline. A tier below its level (or one
        // that predates it) refuses it before replicating anything, and
        // then the holder-less release goes instead, which works wherever
        // admin authorization is off - as it did before.
        let budget = self.round_clock.budget(self.rpc_deadline());
        let as_holder = tokio::time::timeout(
            budget,
            self.admin
                .propose(MetadataCommand::ReleaseRangeLeaseAsHolder {
                    env: envelope(),
                    topic_uuid: self.topic_uuid,
                    range_uuid: self.range_uuid,
                    holder_node_uuid: self.node_uuid,
                    expected_fencing_epoch: fencing_epoch,
                }),
        )
        .await;
        let proposal = match as_holder {
            Ok(Err(error)) if vtop_meta::transport::refuses_holder_release(&error) => {
                let released = self
                    .bounded(
                        "propose release",
                        self.admin.propose(MetadataCommand::ReleaseRangeLease {
                            env: envelope(),
                            topic_uuid: self.topic_uuid,
                            range_uuid: self.range_uuid,
                            expected_fencing_epoch: fencing_epoch,
                        }),
                    )
                    .await;
                tracing::info!(
                    range = %self.range_uuid,
                    fencing_epoch,
                    %error,
                    "metadata cannot record a holder's own release yet (feature level below \
                     {}); releasing with the holder-less form, which works where admin \
                     authorization is off",
                    vtop_meta::HOLDER_RELEASE_FEATURE_LEVEL
                );
                released
            }
            Ok(result) => result.map_err(|error| format!("propose release: {error}")),
            Err(_) => Err(format!(
                "propose release: no answer within {budget:?} (the round's budget is {:?})",
                self.rpc_deadline()
            )),
        };
        // The lines come after the hand-back and the demotion: a full stderr
        // makes them wait.
        if was_published {
            self.publish_lost(fencing_epoch);
        }
        if let Some(Some(meta_epoch)) = metadata_view {
            if recorded.is_none() {
                tracing::warn!(
                    range = %self.range_uuid,
                    fencing_epoch = meta_epoch,
                    "metadata says this node holds a lease this agent never \
                     recorded (a round abandoned mid-acquisition); releasing it \
                     before exit"
                );
            } else if recorded != Some(meta_epoch) {
                tracing::warn!(
                    range = %self.range_uuid,
                    recorded = recorded.unwrap_or_default(),
                    fencing_epoch = meta_epoch,
                    "metadata attributes this node's lease to a newer epoch than \
                     the agent recorded (a round abandoned mid-publish); the \
                     release names metadata's epoch"
                );
            }
        }
        match proposal {
            Ok(response) => match response.response {
                MetadataResponse::Ack { .. } => tracing::info!(
                    range = %self.range_uuid,
                    fencing_epoch,
                    "range lease released for shutdown; failover need not wait out the deadline"
                ),
                other => tracing::warn!(
                    range = %self.range_uuid,
                    fencing_epoch,
                    ?other,
                    "lease release refused; the lease will lapse on its deadline"
                ),
            },
            Err(error) => tracing::warn!(
                %error,
                range = %self.range_uuid,
                fencing_epoch,
                "lease release failed; the lease will lapse on its deadline"
            ),
        }
    }

    /// Every admin round trip is bounded by this. A blackholed endpoint (as
    /// opposed to a refused connection) would otherwise leave the await
    /// pending indefinitely — and the local-deadline demotion only runs
    /// between rounds, so an unbounded await is a partitioned holder that
    /// stays promoted past the instant a rival may legally own the range.
    /// The renew interval is the natural bound: an answer that arrives later
    /// than the next renewal was due is an answer the pacing cannot use.
    ///
    /// The bound is per ROUND, not per call: a round reads the lease, may
    /// publish, then proposes, and giving each call the full interval let a
    /// slow read plus a slow renewal run two intervals — past the budget
    /// [`LeaseAgentConfig::validate`] proves the lease survives (review of
    /// #566). Inside a round, every bounded call draws on what is left of one
    /// interval; outside a round (shutdown) a call gets the whole interval.
    fn rpc_deadline(&self) -> Duration {
        self.config.renew_interval
    }

    async fn bounded<T, E: std::fmt::Display>(
        &self,
        what: &str,
        call: impl std::future::Future<Output = Result<T, E>>,
    ) -> Result<T, String> {
        let budget = self.round_clock.budget(self.rpc_deadline());
        match tokio::time::timeout(budget, call).await {
            Ok(result) => result.map_err(|error| format!("{what}: {error}")),
            Err(_) => Err(format!(
                "{what}: no answer within {budget:?} (the round's budget is {:?})",
                self.rpc_deadline()
            )),
        }
    }

    /// [`Self::ask_for_the_lease`], for a request whose every error is the same.
    async fn propose_lease(
        &self,
        what: &str,
        renews: Option<u64>,
        request: impl Fn(CommandEnvelope) -> MetadataCommand,
    ) -> Result<(vtop_meta::AdminProposeResponse, Moment), String> {
        self.ask_for_the_lease(what, renews, request)
            .await?
            .map_err(|error| format!("{what}: {error}"))
    }

    /// Wait `delay` for the next round. A node that follows, or knows no leader,
    /// and could not read the lease looks again meanwhile, as [`follower_retry`]
    /// paces it: until it reads who leads, it refuses that node's writes (#727).
    ///
    /// A look only adopts the grant of another node. It never campaigns, renews
    /// or promotes, whatever it sees, and the next round starts when it would
    /// have without it. One that fails does not count for the metadata client
    /// either, whose next request would else ask the voters again later.
    async fn wait_for_next_round(&mut self, delay: Duration) {
        let due = tokio::time::Instant::now() + delay;
        let holds = matches!(self.state, LeaseState::Held { .. });
        if let Some(view) = self.asks_for_renewals.as_ref().filter(|_| holds) {
            // Never sooner than a round that failed would come, however often a
            // follower asks.
            let soonest = tokio::time::Instant::now() + self.config.poll_interval;
            tokio::select! {
                () = async {
                    view.renewal_asked_for().await;
                    tokio::time::sleep_until(soonest).await;
                } => {}
                () = tokio::time::sleep_until(due) => {}
            }
            return;
        }
        // Nor does a node look that has stopped: it may adopt nothing.
        while !holds && self.failed_reads > 0 && !self.behind.has_stopped() {
            let poll = self.config.poll_interval;
            let look =
                tokio::time::Instant::now() + follower_retry(self.failed_reads, poll, random());
            if look >= due {
                break;
            }
            tokio::time::sleep_until(look).await;
            let own_number = self.own_number();
            let read = self
                .admin
                .look_at_range_lease(self.topic_uuid, self.range_uuid);
            let Ok(Ok(view)) = tokio::time::timeout_at(due, read).await else {
                self.failed_reads = self.failed_reads.saturating_add(1);
                continue;
            };
            if own_number.is_some_and(|number| number > view.fencing_epoch) {
                // Metadata may be behind. The next round finds out.
                break;
            }
            let decision = decide(&view, self.node_uuid, now_ms());
            if let (Some(lease), LeaseDecision::Wait { fencing_epoch }) = (&view.lease, decision) {
                // As a round does; the holder first (R8).
                self.promoter
                    .publisher
                    .observe_holder(fencing_epoch, lease.holder_node_uuid);
                self.promoter.lost(fencing_epoch);
                self.observed_rival = Some(fencing_epoch);
            }
            // The count of failed reads stays until a round has an answer, so
            // that metadata which answers now and then gets few looks.
            break;
        }
        tokio::time::sleep_until(due).await;
    }

    /// One round. Returns how long to wait before the next.
    async fn step(&mut self) -> Result<Duration, String> {
        let _round = self.round_clock.open(self.rpc_deadline());
        self.campaign_withheld = false;
        let delay = self.step_round().await?;
        // A round metadata did not answer says nothing about the lease, so it
        // leaves the last answer standing.
        self.promoter
            .refusals
            .set_campaign_withheld(self.campaign_withheld);
        self.show_whether_metadata_is_behind();
        Ok(delay)
    }

    async fn step_round(&mut self) -> Result<Duration, String> {
        // Captured BEFORE any proposal: the state machine mints its deadline
        // later than this, so a local deadline derived from it is always at
        // or before the one metadata records.
        let round_started_ms = now_ms();
        self.range_missing = false;
        // Before metadata is asked: see `OwnEpochs::number`.
        let own_number = self.own_number();
        let read = self
            .bounded(
                "read range lease",
                self.admin
                    .read_range_lease(self.topic_uuid, self.range_uuid),
            )
            .await;
        self.failed_reads = match read {
            Ok(_) => 0,
            Err(_) => self.failed_reads.saturating_add(1),
        };
        let view = read?;
        let lease_ms = lease_ms(self.config.lease_duration);
        let deadline_read = view.lease.as_ref().and_then(|lease| lease.expires_at_ms);
        self.unanswered().read = deadline_read;
        // First of all: a round does not follow metadata that is older than the
        // replicas, nor does it take or renew a lease in it.
        if self.stops_for_older_metadata(&view, own_number).await?
            || self.still_hears_a_higher_number(&view).await?
        {
            self.behind.stops = self.behind.stops.saturating_add(1);
            return Ok(self.behind.wait(self.config.poll_interval));
        }
        self.behind.stops = 0;
        // Who holds it, whoever that is and before anything below makes the
        // epoch one this node's replica serves (R8). This node's own leases
        // too: it follows again after them, at the same epoch.
        if let Some(lease) = &view.lease {
            self.promoter
                .publisher
                .observe_holder(lease.fencing_epoch, lease.holder_node_uuid);
        }
        self.heed_an_operators_choice(&view).await;
        let decision = decide(&view, self.node_uuid, now_ms());
        if let Some(holder) = &self.holder {
            let seen = observed_holder(&view, now_ms());
            holder.send_if_modified(|current| {
                let changed = *current != seen;
                *current = seen;
                changed
            });
        }
        match stood_down_verdict(
            self.stood_down_latched,
            self.campaign_hold_off_rounds > 0,
            &decision,
        ) {
            StoodDownVerdict::RetryHandBack { fencing_epoch } => {
                self.release().await;
                tracing::warn!(
                    range = %self.range_uuid,
                    fencing_epoch,
                    "metadata still names this node while it stands down; retrying \
                     the hand-back instead of renewing"
                );
                return Ok(self.config.poll_interval);
            }
            // The latch stays; the Acquire arm below spends a hold-off
            // round standing aside, which is the wait this verdict wants.
            StoodDownVerdict::HoldingThrough => {}
            StoodDownVerdict::Cleared => self.stood_down_latched = false,
            StoodDownVerdict::NotLatched => {}
        }
        let own_lease = match decision {
            LeaseDecision::Renew { fencing_epoch } => {
                self.judge_own_lease(&view, fencing_epoch).await?
            }
            _ => OwnLease::GoesOn,
        };
        match decision {
            // This node's own lease, at an epoch that may have been used: it is from
            // before this process started, metadata granted it on a request whose
            // answer was lost, or metadata was restored since.
            LeaseDecision::Renew { .. } if own_lease != OwnLease::GoesOn => {
                if let LeaseState::Held { fencing_epoch } = self.state {
                    self.publish_lost(fencing_epoch);
                }
                let OwnLease::IsReplaced(heard) = own_lease else {
                    return Ok(self.config.poll_interval);
                };
                // If it gets no other one it lets this lease run out, and others
                // go first then.
                self.campaign_hold_off_rounds = QUORUM_MISS_STEP_BACK_ROUNDS;
                self.campaign(&view, heard, round_started_ms).await
            }
            LeaseDecision::Renew { fencing_epoch } => {
                // Trust exactly what metadata reported until the renewal
                // lands; a renewal that errors out must not slide the local
                // deadline forward on the strength of a read alone.
                let confirmed_until = match (self.state, self.held_until) {
                    // What this process was granted stands until the next
                    // grant: a read knows the wall clock only.
                    (
                        LeaseState::Held {
                            fencing_epoch: held,
                        },
                        Some(granted @ HeldUntil::Granted(_)),
                    ) if held == fencing_epoch => Some(granted),
                    _ => deadline_read.map(|wall_ms| HeldUntil::Read { wall_ms }),
                };
                // The answer to a request of this process was lost, and this
                // read is that answer.
                let lost = self.unanswered().behind_the_read(fencing_epoch, lease_ms);
                let confirmed_until = match lost {
                    Some(made) => Some(HeldUntil::Granted(self.granted(fencing_epoch, made))),
                    None => confirmed_until,
                };
                match self.publish_held(fencing_epoch, confirmed_until).await {
                    Promoted::Yes => {
                        self.clear_quorum_miss_hold();
                        self.settle_own_epoch(fencing_epoch);
                    }
                    // AN ELIGIBILITY REFUSAL LAPSES ON PURPOSE. It named a
                    // better holder, and the lapse is how the range reaches it.
                    Promoted::Refused => return Ok(self.config.poll_interval),
                    Promoted::QuorumMissed => {
                        self.hold_through_quorum_miss(fencing_epoch, round_started_ms)
                            .await?;
                        return Ok(self.config.poll_interval);
                    }
                }
                match self.renew_and_report(fencing_epoch).await? {
                    Renewal::Until(renewed_until) => {
                        // Not the later of old and new: after the wall clock
                        // was set back, the old one is later and wrong.
                        self.held_until = Some(HeldUntil::Granted(renewed_until));
                        self.write_down_the_grant(fencing_epoch);
                        Ok(self.config.renew_interval)
                    }
                    Renewal::RecordsMissing { held, confirmed } => {
                        self.stand_down_for_missing_records(fencing_epoch, held, confirmed)
                            .await;
                        Ok(self.config.poll_interval)
                    }
                    Renewal::Refused => {
                        // Refused: metadata has moved on. Publish the loss
                        // BEFORE trying to win it back, so there is no window
                        // in which the broker serves under an epoch metadata
                        // has already given away.
                        self.publish_lost(fencing_epoch);
                        Ok(self.config.poll_interval)
                    }
                }
            }
            LeaseDecision::HeldAdministratively { fencing_epoch } => {
                // No deadline to track: an administrative lease cannot lapse,
                // so a metadata partition never forces a local demotion, and
                // the leader never refuses for it.
                self.promoter
                    .publisher
                    .observe_term(fencing_epoch, LeaseTerm::NeverLapses);
                self.judge_an_operators_grant(fencing_epoch).await;
                if self.publish_held(fencing_epoch, None).await != Promoted::Yes {
                    return Ok(self.config.poll_interval);
                }
                Ok(self.config.renew_interval)
            }
            LeaseDecision::Acquire { .. } => {
                // Metadata no longer guarantees us the range — no lease, an
                // expired rival, or our own lapsed one. If the broker was
                // serving, stop it BEFORE campaigning: a rival may win the
                // acquisition race the moment we enter it.
                if let LeaseState::Held { fencing_epoch } = self.state {
                    self.publish_lost(fencing_epoch);
                }
                // Standing aside after an eligibility refusal: campaigning
                // now would only take the lease away from the replica the
                // refusal named, hold it unserved, and lapse it again.
                if self.campaign_hold_off_rounds > 0 {
                    self.campaign_hold_off_rounds -= 1;
                    self.campaign_withheld = true;
                    tracing::debug!(
                        range = %self.range_uuid,
                        rounds_remaining = self.campaign_hold_off_rounds,
                        "standing aside from the lease race after an eligibility refusal"
                    );
                    return Ok(self.config.poll_interval);
                }
                if self.leaves_the_range_to_a_fuller_replica(view.fencing_epoch) {
                    return Ok(self.config.poll_interval);
                }
                // The epoch on the lapsed lease RECORD, not the highest one
                // minted: a follower learns the epoch it may be fenced at
                // from that record. Once an operator has released the lease
                // there is none, a follower that starts then would refuse
                // the old epoch for good, and only a new grant reaches it.
                let lapsed_epoch = view.lease.as_ref().map(|lease| lease.fencing_epoch);
                if let Some(refused) = self.promoter.refused_on_verdict {
                    self.campaign_backoff.refused(refused);
                    // As before any verification (#553): the replicas may be
                    // asked only by a node that counts the recorded set, and
                    // a new set is a reason to campaign again.
                    self.promoter.recorded_replica_set = self.read_recorded_replica_set().await?;
                }
                let prospect = if let Some(cut_short) = self.promoter.cut_short {
                    self.campaign_backoff.cut_short(cut_short);
                    Prospect::CutShort
                } else {
                    self.promoter.prospect(lapsed_epoch).await
                };
                let ahead = self
                    .promoter
                    .epoch_to_reach
                    .map_or(0, |held| held.saturating_sub(view.fencing_epoch));
                let climbing = (1..=EPOCH_CLIMB_LIMIT).contains(&ahead);
                let hold = self.campaign_backoff.hold(
                    prospect,
                    climbing,
                    self.config.lease_duration,
                    tokio::time::Instant::now(),
                );
                if let Some(left) = hold {
                    // What the replicas said when asked is all a look would
                    // tell, unless this node could not ask them.
                    let look = prospect == Prospect::Unknown;
                    if !(look && self.look_ends_the_wait(left, climbing).await) {
                        self.withhold_campaign(view.fencing_epoch, prospect, left);
                        return Ok(self.config.poll_interval);
                    }
                }
                self.campaign(&view, None, round_started_ms).await
            }
            LeaseDecision::Wait { fencing_epoch } => {
                if let LeaseState::Held {
                    fencing_epoch: ours,
                } = self.state
                {
                    // We thought we held it and metadata disagrees. This is
                    // the transition that matters most: it is how a node that
                    // was partitioned learns it has been replaced.
                    self.publish_lost(ours);
                }
                // Fence the local view up to the rival's epoch even when we
                // never believed we held the range: at startup the broker may
                // still carry a configured epoch metadata has already
                // superseded, and it must not keep serving on it. Demotion is
                // monotonic and idempotent, so repeating it every poll is
                // free.
                self.promoter.lost(fencing_epoch);
                self.observed_rival = Some(fencing_epoch);
                self.forget_refusals_under_a_leader(fencing_epoch);
                // A rival holding the range is the stand-aside's purpose
                // ACHIEVED: the replica this node's refusal made way for (or
                // any other eligible one) has the lease. Clearing the
                // hold-off here means a much later failure of that holder is
                // answered by an immediate campaign, not by serving out the
                // residue of a wait that already did its job (review round
                // four).
                self.campaign_hold_off_rounds = 0;
                Ok(self.config.poll_interval)
            }
            LeaseDecision::RangeMissing => {
                self.range_missing = true;
                if let LeaseState::Held { fencing_epoch } = self.state {
                    // A range deleted out from under its holder is an operator
                    // action; the broker must not keep serving it.
                    self.publish_lost(fencing_epoch);
                } else if let Some(epoch) = self.observed_rival {
                    // A FOLLOWING view fails closed on the same answer:
                    // without this, the last observed rival epoch stays
                    // active and the node keeps accepting authenticated
                    // replication for a range metadata has deleted (review).
                    // Suspend, not demote — through the candidate's
                    // observation dialect a demotion MEANS "rival grant,
                    // serve this epoch", while suspension is the fail-closed
                    // verb in both dialects, and it leaves the view
                    // reactivatable should the range be recreated and a new
                    // grant observed. Idempotent, so repeating it every
                    // round the range stays missing is free.
                    self.promoter.publisher.suspend(epoch);
                }
                Ok(self.config.poll_interval)
            }
        }
    }

    /// Take the lease at an epoch that was not used, and serve it if the
    /// replicas let it: see [`used_epochs`]. `heard` is what they said in this
    /// round, if they were asked already.
    async fn campaign(
        &mut self,
        view: &vtop_meta::AdminReadRangeLeaseResponse,
        heard: Option<used_epochs::Basis>,
        round_started_ms: i64,
    ) -> Result<Duration, String> {
        let Some((fencing_epoch, granted_until)) = self.take_an_unused_epoch(view, heard).await?
        else {
            // It did not ask for the lease, lost the race, or its CAS token was
            // stale. Either way the next read tells the truth; guessing would
            // not.
            return Ok(self.config.poll_interval);
        };
        // As every lease that is read (R8).
        self.promoter
            .publisher
            .observe_holder(fencing_epoch, self.node_uuid);
        let granted_until = Some(HeldUntil::Granted(granted_until));
        match self.publish_held(fencing_epoch, granted_until).await {
            Promoted::Yes => {
                self.clear_quorum_miss_hold();
                self.settle_own_epoch(fencing_epoch);
                Ok(self.first_renewal_after())
            }
            // A FRESH EPOCH CAN MISS ON ITS FIRST PROBE, and falling through
            // here let the next poll arrive after the grant expired — minting
            // another epoch and bypassing the bound (review).
            Promoted::QuorumMissed => {
                self.hold_through_quorum_miss(fencing_epoch, round_started_ms)
                    .await?;
                Ok(self.config.poll_interval)
            }
            // An eligibility verdict named a better holder, so metadata's
            // deadline hands it on; serving now would be the guess.
            Promoted::Refused => Ok(self.config.poll_interval),
        }
    }

    /// Look at the replicas, `left` before this node would campaign anyway: see
    /// [`CampaignBackoff::look_ends_the_wait`].
    async fn look_ends_the_wait(&mut self, left: Duration, climbing: bool) -> bool {
        let known = self
            .campaign_backoff
            .known
            .as_ref()
            .map(|known| &known.replicas);
        let outlook = self.promoter.outlook(known, left).await;
        self.campaign_backoff.look_ends_the_wait(
            &outlook,
            self.promoter.counted.as_deref(),
            climbing,
            self.config.lease_duration,
            tokio::time::Instant::now(),
        )
    }

    /// A rival that has held one epoch for longer than a refused holder can
    /// was promoted, so the refusals from before its term are settled: when it
    /// is lost, this node campaigns on its first poll, as one that was never
    /// refused does (#727).
    fn forget_refusals_under_a_leader(&mut self, fencing_epoch: u64) {
        let now = tokio::time::Instant::now();
        match self.rival_term {
            Some((epoch, since)) if epoch == fencing_epoch => {
                let led = now.saturating_duration_since(since);
                if led > REFUSED_HOLD_LEASES * self.config.lease_duration {
                    self.campaign_backoff = CampaignBackoff::default();
                    self.promoter.refused_epoch = None;
                    self.promoter.refused_on_verdict = None;
                    self.promoter.cut_short = None;
                    self.promoter.behind = Vec::new();
                    self.promoter.behind_left_out = false;
                    self.promoter.recorded = Default::default();
                    // It may have begun the range again below, under a loss that an
                    // operator accepted.
                    self.promoter.published_floor = None;
                }
            }
            _ => self.rival_term = Some((fencing_epoch, now)),
        }
    }

    /// This node gives no vote to a replica that lacks acknowledged records, while it
    /// waits for one that holds them. An operator who named a replica, or granted it
    /// the lease, has decided which records the range goes on with. So that one gets
    /// the vote, and no other that lacks records.
    ///
    /// Until another replica leads: an attestation is for one promotion, also if that
    /// was another replica's. The one it was for is still fenced as the leader after it
    /// has used the attestation up.
    async fn heed_an_operators_choice(&self, view: &vtop_meta::AdminReadRangeLeaseResponse) {
        let Some(replica) = &self.promoter.lease_view else {
            return;
        };
        if self.promoter.waits_for_missing_records().is_none() {
            return;
        }
        let granted = view
            .lease
            .as_ref()
            .filter(|lease| lease.expires_at_ms.is_none());
        if let Some(lease) = granted {
            replica.an_operator_chose(Some(lease.holder_node_uuid));
            return;
        }
        match self.promoter.read_live_attestation().await {
            Ok(Some(live)) => replica.an_operator_chose(Some(live.replica_node_uuid)),
            Ok(None) => {
                let Some(chosen) = replica.operators_choice() else {
                    return;
                };
                // Read after the attestation: the promotion that used it up can be
                // newer than `view`.
                let read = self
                    .admin
                    .read_range_lease(self.topic_uuid, self.range_uuid);
                let leads = match self.bounded("read range lease", read).await {
                    Ok(now) => now.lease.map(|lease| lease.holder_node_uuid),
                    Err(_) => return,
                };
                if leads != Some(chosen) {
                    replica.an_operator_chose(None);
                }
            }
            // Nobody answered. That does not take a choice back.
            Err(()) => {}
        }
    }

    /// Whether this node gave the range up because it lacks acknowledged records,
    /// and still waits for a replica that holds them to lead. Not if an operator
    /// named this one.
    fn leaves_the_range_to_a_fuller_replica(&mut self, recorded_epoch: u64) -> bool {
        let Some((missing, left)) = self.promoter.waits_for_missing_records() else {
            return false;
        };
        // As of this round, or of the last one that metadata answered.
        let view = self.promoter.lease_view.as_ref();
        if view.and_then(|view| view.operators_choice()) == Some(self.node_uuid) {
            return false;
        }
        self.campaign_withheld = true;
        if warn_due(&format!("lease-campaign-withheld-{}", self.range_uuid)) {
            tracing::warn!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                recorded_epoch,
                held_by = %missing.held_by,
                acknowledged_through = missing.acknowledged,
                next_campaign_in_seconds = left.as_secs(),
                "the range has no leader and this replica is not campaigning for it: when it led, \
                 it found that held_by holds acknowledged records, up to offset \
                 acknowledged_through at least, and that its own log ends before them. A replica \
                 that holds them has to lead. Start held_by, on the disk it had, and check that \
                 it reaches this node and metadata. After next_campaign_in_seconds this node \
                 campaigns again, and if it wins, new records take the offsets of the missing \
                 ones: to prevent that, stop this node until the range has a leader"
            );
        }
        true
    }

    /// Leave the lease alone this round: see [`Promoter::prospect`] and
    /// [`CampaignBackoff`] (#727). Counted as the refusal the campaign would
    /// have ended in, so an alert on `vtop_broker_promotion_refusals_total`
    /// keeps firing for as long as the range has no leader. A replica set that
    /// is not the recorded one has no reason to count under; the gauge
    /// `vtop_broker_campaign_withheld` shows that wait too.
    fn withhold_campaign(&mut self, recorded_epoch: u64, prospect: Prospect, left: Duration) {
        self.campaign_withheld = true;
        let reason = match prospect {
            Prospect::Refusal(reason) => Some(reason),
            Prospect::Promising | Prospect::Unknown => self.promoter.last_refusal,
            Prospect::CutShort => None,
        };
        if let Some(reason) = reason {
            self.promoter.refusals.record(reason);
        }
        let is_below_published = reason == Some(vtop_meta::PromotionRefusal::BelowPublished);
        // What was seen this round, by asking or by looking.
        let promising = self.campaign_backoff.promising_since.is_some();
        let next_campaign_in_seconds = left.as_secs();
        if !warn_due(&format!("lease-campaign-withheld-{}", self.range_uuid)) {
            // Said within the last half minute.
        } else if prospect == Prospect::CutShort {
            tracing::warn!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                recorded_epoch,
                reason = "metadata_unavailable",
                consecutive_failures = self.campaign_backoff.unrecorded,
                next_campaign_in_seconds,
                "the range has no leader and this replica is not campaigning for it: metadata \
                 granted it the lease several times in a row and then could not be read, or did \
                 not record the promotion, and every such attempt uses up the replicas' epoch \
                 history (#727). It campaigns again in next_campaign_in_seconds. Once metadata \
                 answers, restarting this node makes it campaign at once"
            );
        } else if promising {
            tracing::warn!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                recorded_epoch,
                broken_promises = self.campaign_backoff.broken_promises,
                next_campaign_in_seconds,
                "the range has no leader and this replica is not campaigning for it yet. Enough \
                 replicas answer for it to lead, but its last campaign on such answers failed, so \
                 it waits to see that they last: a replica that keeps crashing would otherwise \
                 cost an epoch each time (#727). It campaigns in next_campaign_in_seconds at the \
                 latest. Check the replicas for one that keeps restarting"
            );
        } else if let Some(objection) = self.promoter.recorded.objection() {
            tracing::warn!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                recorded_epoch,
                reason = objection.reason().as_str(),
                not_in_agreement = ?self.promoter.not_in_agreement(),
                consecutive_refusals = self.campaign_backoff.refused,
                next_campaign_in_seconds,
                "the range has no leader and this replica is not campaigning for it: {objection}. \
                 It looks again on every poll, campaigns as soon as that changes, and in \
                 next_campaign_in_seconds even if it does not. {}",
                objection.remedy()
            );
        } else if self.promoter.behind_left_out {
            let remedy = if is_below_published {
                BELOW_PUBLISHED_REMEDY
            } else {
                BEHIND_REMEDY
            };
            tracing::warn!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                recorded_epoch,
                reason = reason.map_or("not_known", |reason| reason.as_str()),
                behind = %listed(&self.promoter.behind),
                without_records = ?self.promoter.without_records,
                consecutive_refusals = self.campaign_backoff.refused,
                next_campaign_in_seconds,
                "the range has no leader and this replica is not campaigning for it: the \
                 replicas in behind hold less than they once confirmed, and without them too few \
                 replicas answer or vote for this one (#727). This replica looks again on every \
                 poll, campaigns as soon as that changes, and in next_campaign_in_seconds even \
                 if it does not. {remedy}"
            );
        } else if !self.promoter.without_records.is_empty() {
            let remedy = if is_below_published {
                BELOW_PUBLISHED_REMEDY
            } else {
                self.promoter.empty_replica_remedy()
            };
            tracing::warn!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                recorded_epoch,
                reason = reason.map_or("not_known", |reason| reason.as_str()),
                without_records = ?self.promoter.without_records,
                consecutive_refusals = self.campaign_backoff.refused,
                next_campaign_in_seconds,
                "the range has no leader and this replica is not campaigning for it: the range \
                 has acknowledged records, the replicas in without_records hold none, and \
                 without them too few replicas answer or vote for this one (#727). This \
                 replica looks again on every poll, campaigns as soon as that changes, and in \
                 next_campaign_in_seconds even if it does not. {remedy}"
            );
        } else if is_below_published {
            tracing::warn!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                recorded_epoch,
                reason = vtop_meta::PromotionRefusal::BelowPublished.as_str(),
                acknowledged_through = self.promoter.published_floor,
                consecutive_refusals = self.campaign_backoff.refused,
                next_campaign_in_seconds,
                "the range has no leader and this replica is not campaigning for it: its log ends \
                 below acknowledged_through, so it lacks acknowledged records (#727). It looks \
                 again on every poll, campaigns as soon as that changes, and in \
                 next_campaign_in_seconds even if it does not. {BELOW_PUBLISHED_REMEDY}"
            );
        } else {
            tracing::warn!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                recorded_epoch,
                reason = match reason {
                    Some(reason) => reason.as_str(),
                    None if self.promoter.replica_set_mismatch().is_some() => {
                        "replica_set_mismatch"
                    }
                    None => "not_known",
                },
                own_history_unproven = self.promoter.own_history_unproven,
                consecutive_refusals = self.campaign_backoff.refused,
                next_campaign_in_seconds,
                "the range has no leader and this replica is not campaigning for it: its last \
                 promotion was refused and nothing that could change the answer has changed, so \
                 it would most likely win another epoch it must refuse to serve, and every epoch \
                 uses up the replicas' epoch history (#727). It looks again on every poll, \
                 campaigns as soon as that changes, and in next_campaign_in_seconds even if it \
                 does not. Bring the missing replicas back; a replica without epoch history \
                 is repaired from one that has it (`vtopctl node repair`); if none has it, see \
                 docs/PRODUCTION_HA.md"
            );
        }
        self.warn_of_a_newer_epoch(recorded_epoch);
    }

    /// The one refusal that names its own remedy: the replicas this node is
    /// short of hold a newer epoch than metadata has granted (#727).
    fn warn_of_a_newer_epoch(&self, recorded_epoch: u64) {
        let Some(held_epoch) = self
            .promoter
            .epoch_to_reach
            .filter(|held| *held > recorded_epoch)
        else {
            return;
        };
        if !warn_due(&format!("lease-epoch-behind-replicas-{}", self.range_uuid)) {
            return;
        }
        let epochs_behind = held_epoch - recorded_epoch;
        if epochs_behind <= EPOCH_CLIMB_LIMIT {
            tracing::warn!(
                range = %self.range_uuid,
                recorded_epoch,
                held_epoch,
                epochs_behind,
                "replicas of this range hold a newer epoch than metadata has granted, so they \
                 refuse every leader below it. This replica campaigns every 5 minutes until \
                 metadata has reached held_epoch. To end it sooner, see docs/PRODUCTION_HA.md"
            );
        } else {
            tracing::error!(
                range = %self.range_uuid,
                recorded_epoch,
                held_epoch,
                epochs_behind,
                limit = EPOCH_CLIMB_LIMIT,
                "replicas of this range hold a much newer epoch than metadata has granted, so \
                 they refuse every leader below it, and metadata is too far behind for this \
                 replica to campaign up to it: that would use up the replicas' epoch histories. \
                 An operator has to act. If fencing_epoch in a replica's configuration is above \
                 recorded_epoch, lower it to recorded_epoch and restart that replica. If not, \
                 metadata was replaced by an older or a new copy while the replicas ran: restore \
                 the metadata they followed (docs/PRODUCTION_HA.md)"
            );
        }
    }

    /// The epoch metadata granted, and until when, if it did.
    async fn acquire(
        &self,
        expected_range_generation: u64,
    ) -> Result<Option<(u64, LeaseExpiry)>, String> {
        let lease_duration_ms = duration_ms(self.config.lease_duration)?;
        let (response, made) = self
            .propose_lease("propose acquire", None, |env| {
                MetadataCommand::AcquireRangeLease {
                    env,
                    topic_uuid: self.topic_uuid,
                    range_uuid: self.range_uuid,
                    holder_node_uuid: self.node_uuid,
                    expected_range_generation,
                    lease_duration_ms,
                }
            })
            .await?;
        Ok(match response.response {
            MetadataResponse::LeaseGranted { fencing_epoch } => {
                Some((fencing_epoch, self.granted(fencing_epoch, made)))
            }
            // A rejection here is ordinary: a rival won, or the generation
            // moved. It is not an error to log loudly - but it is the only
            // trace of why a node that should win the range never does, so
            // it is logged, at most once a window (#881).
            other => {
                let reason = match &other {
                    MetadataResponse::Rejected(error) => error.to_string(),
                    other => format!("unexpected answer {other:?}"),
                };
                if warn_due(&format!("lease-acquire-refused-{}", self.range_uuid)) {
                    tracing::warn!(
                        range = %self.range_uuid,
                        expected_range_generation,
                        %reason,
                        "lease acquisition refused"
                    );
                }
                None
            }
        })
    }

    /// Until when the lease runs now, `None` if metadata did not renew it.
    async fn renew(&self, fencing_epoch: u64) -> Result<Option<LeaseExpiry>, String> {
        let lease_duration_ms = duration_ms(self.config.lease_duration)?;
        let (response, made) = self
            .propose_lease("propose renew", Some(fencing_epoch), |env| {
                MetadataCommand::RenewRangeLease {
                    env,
                    topic_uuid: self.topic_uuid,
                    range_uuid: self.range_uuid,
                    holder_node_uuid: self.node_uuid,
                    expected_fencing_epoch: fencing_epoch,
                    lease_duration_ms,
                }
            })
            .await?;
        Ok(match response.response {
            MetadataResponse::LeaseGranted { .. } => Some(self.granted(fencing_epoch, made)),
            _ => None,
        })
    }

    /// Metadata granted or renewed `fencing_epoch` on the request that was made
    /// at `made`. The broker is told at once, whatever becomes of the round.
    fn granted(&self, fencing_epoch: u64, made: Moment) -> LeaseExpiry {
        self.unanswered().answered(made);
        let expiry = LeaseExpiry::of_request(made, self.config.lease_duration);
        self.promoter
            .publisher
            .observe_term(fencing_epoch, LeaseTerm::Until(expiry));
        expiry
    }

    fn unanswered(&self) -> std::sync::MutexGuard<'_, UnansweredRequests> {
        self.unanswered
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The replica set metadata recorded for this range (#553), `None` when
    /// none was ever recorded - or when the metadata node answering predates
    /// the read, which cannot hold one (see `AdminClient::read_range_replica_set`).
    async fn read_recorded_replica_set(&self) -> Result<Option<AdminRangeReplicaSetView>, String> {
        let read = self
            .bounded(
                "read range replica set",
                self.admin
                    .read_range_replica_set(self.topic_uuid, self.range_uuid),
            )
            .await?;
        Ok(read.and_then(|response| response.replica_set))
    }

    async fn publish_held(
        &mut self,
        fencing_epoch: u64,
        held_until: Option<HeldUntil>,
    ) -> Promoted {
        // The published watermark (#449) is read inside `ensure`, AFTER the
        // probe has fenced the replicas - see `Promoter::floor`.
        if self.promoter.verified_epoch != Some(fencing_epoch) {
            // The recorded replica set (#553): a set that
            // cannot be read is not "none recorded", or a metadata outage
            // would be the one moment a node counts a set the range left.
            match self.read_recorded_replica_set().await {
                Ok(set) => self.promoter.recorded_replica_set = set,
                Err(error) => {
                    tracing::warn!(
                        range = %self.range_uuid,
                        fencing_epoch,
                        %error,
                        "refusing promotion this round: the range's recorded replica set could \
                         not be read from metadata, so this node cannot tell whether its \
                         configured set is the one the quorum is counted over (#553)"
                    );
                    self.promoter.suspended(fencing_epoch);
                    self.promoter.cut_short = Some(fencing_epoch);
                    self.state = LeaseState::NotHeld;
                    self.held_until = None;
                    return Promoted::QuorumMissed;
                }
            }
        }
        let held = self.promoter.ensure(fencing_epoch).await;
        if !held {
            let quorum_miss = self.promoter.take_quorum_miss();
            if self.promoter.take_stand_aside() {
                // Two lease lifetimes of poll rounds: enough for the replica
                // the refusal named to see the lapse and win at least one
                // uncontested acquisition, however the two agents' polls
                // interleave.
                self.campaign_hold_off_rounds = self.stand_aside_rounds();
            }
            self.state = LeaseState::NotHeld;
            self.held_until = None;
            return if quorum_miss {
                Promoted::QuorumMissed
            } else {
                Promoted::Refused
            };
        }
        self.state = LeaseState::Held { fencing_epoch };
        self.held_until = held_until;
        Promoted::Yes
    }

    /// Hold a quorum-missed epoch still for as long as the budget allows.
    ///
    /// SHARED BY BOTH ARMS THAT CAN SEE A QUORUM MISS (review). The renew arm
    /// is the common one, but a freshly acquired epoch can miss on its very
    /// first probe, and leaving that arm to fall through meant the next poll
    /// could arrive after the grant expired — minting another epoch and
    /// bypassing the bound this exists to impose. One path, so there is one
    /// behaviour.
    async fn hold_through_quorum_miss(
        &mut self,
        fencing_epoch: u64,
        now_ms: i64,
    ) -> Result<(), String> {
        // ONE lease lifetime, because the last renewal inside it adds another.
        let budget = quorum_miss_budget(
            fencing_epoch,
            now_ms,
            self.quorum_miss_hold,
            self.config.lease_duration,
        );
        self.quorum_miss_hold = budget.state;
        if budget.hold {
            // Renewing is not serving: `suspended` cleared `lease_active` on
            // the broker's view and only a successful re-probe restores it.
            // All this does is stop the epoch moving, which is the one thing a
            // replica that is behind needs in order to stop being behind.
            let _ = self.renew(fencing_epoch).await?;
        } else {
            // THE BUDGET IS SPENT, SO STEP BACK (#881). The lease now lapses,
            // and this node must not be first to take it again: a whole lease
            // lifetime has shown it cannot reach a quorum, and any replica
            // that can is better placed to lead. Without this it re-acquired
            // on its first poll after the lapse - its own renewal set the
            // deadline, so it reached the lapse at the same point of its
            // polling cycle every time, and rivals polling at the same
            // interval lost the same race every time. The soak's lagging
            // replica won 21 epochs running that way, while the caught-up
            // ones never took the range.
            //
            // A few rounds, not the eligibility stand-aside's two lease
            // lifetimes: enough that every rival polling at this interval
            // sees the lapse and campaigns first, while a node that is the
            // range's only candidate (a static set of followers, say) loses
            // a second or so, not a failover's worth. Set every round until
            // the lapse, so it is counted from the lapse; a rival taking the
            // range clears it (the Wait arm). Liveness only: the epoch still
            // fences every holder.
            self.campaign_hold_off_rounds = QUORUM_MISS_STEP_BACK_ROUNDS;
        }
        Ok(())
    }

    /// The epoch is served. Whatever hold or step-back an earlier miss left
    /// is moot, and a step-back left standing would delay this node's next
    /// campaign after a later, unrelated loss (#881).
    fn clear_quorum_miss_hold(&mut self) {
        self.quorum_miss_hold = None;
        self.campaign_hold_off_rounds = 0;
        self.campaign_backoff = CampaignBackoff::default();
    }

    /// How many poll rounds an eligibility refusal sits out: two lease
    /// lifetimes, expressed in this agent's own polling cadence.
    fn stand_aside_rounds(&self) -> u32 {
        stand_aside_rounds_for(self.config.lease_duration, self.config.poll_interval)
    }

    /// Demotes first and says so after: a write to a full stderr waits.
    fn publish_lost(&mut self, fencing_epoch: u64) {
        self.promoter.lost(fencing_epoch);
        self.state = LeaseState::NotHeld;
        self.held_until = None;
        tracing::warn!(
            range = %self.range_uuid,
            fencing_epoch,
            "range lease lost; the broker will refuse writes under this epoch"
        );
    }
}

fn envelope() -> CommandEnvelope {
    CommandEnvelope {
        request_id: Uuid::new_v4(),
        issued_at_ms: now_ms(),
    }
}

fn now_ms() -> i64 {
    #[cfg(test)]
    if let Some(now) = virtual_clock::now_ms() {
        return now;
    }
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| i64::try_from(since.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// [`now_ms`], with the clock that nobody can set beside it.
fn moment() -> Moment {
    Moment {
        monotonic: tokio::time::Instant::now().into_std(),
        wall_ms: now_ms(),
    }
}

fn lease_ms(lease: Duration) -> i64 {
    i64::try_from(lease.as_millis()).unwrap_or(i64::MAX)
}

fn duration_ms(duration: Duration) -> Result<u64, String> {
    u64::try_from(duration.as_millis())
        .map_err(|_| format!("lease duration {duration:?} does not fit the wire format"))
}

/// Wall time for a test that runs on tokio's paused clock: leases then lapse
/// when that clock says so, on the thread that asked for it.
#[cfg(test)]
pub(crate) mod virtual_clock {
    use std::cell::Cell;
    use tokio::time::Instant;

    /// An arbitrary instant, far from zero as real ones are.
    const START_MS: i64 = 1_700_000_000_000;

    thread_local! {
        static STARTED: Cell<Option<Instant>> = const { Cell::new(None) };
    }

    /// Wall time follows tokio's clock on this thread until this is dropped.
    pub(crate) struct Following;

    pub(crate) fn follow() -> Following {
        STARTED.set(Some(Instant::now()));
        Following
    }

    impl Drop for Following {
        fn drop(&mut self) {
            STARTED.set(None);
        }
    }

    pub(crate) fn now_ms() -> Option<i64> {
        STARTED.get().map(since)
    }

    fn since(started: Instant) -> i64 {
        START_MS + started.elapsed().as_millis() as i64
    }

    /// The same time for a broker's lease view, on every thread of the
    /// runtime. Without [`follow`] it is the machine's.
    pub(crate) fn of_the_lease() -> vtop_broker::lease_term::LeaseClock {
        STARTED.get().map_or_else(Default::default, |started| {
            vtop_broker::lease_term::LeaseClock::from_fn(move || vtop_broker::lease_term::Moment {
                monotonic: Instant::now().into_std(),
                wall_ms: since(started),
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vtop_meta::{AdminLeaseView, AdminReadRangeLeaseResponse};

    const US: Uuid = Uuid::from_u128(1);
    const THEM: Uuid = Uuid::from_u128(2);

    fn view(lease: Option<AdminLeaseView>) -> AdminReadRangeLeaseResponse {
        AdminReadRangeLeaseResponse {
            found: true,
            range_generation: 7,
            fencing_epoch: lease.map(|l| l.fencing_epoch).unwrap_or(0),
            lease,
            read_at_applied_index: 42,
        }
    }

    fn held_by(holder: Uuid, expires_at_ms: Option<i64>) -> Option<AdminLeaseView> {
        Some(AdminLeaseView {
            holder_node_uuid: holder,
            fencing_epoch: 4,
            expires_at_ms,
        })
    }

    /// A stood-down epoch is not renewed back to life (review, #410). The
    /// hand-back is best-effort; when it fails, metadata still names this
    /// node and the next read decides Renew — and without the latch that
    /// renewal re-promotes the exact leader build the supervisor just
    /// watched fail. The administrative dialect matters most: it has no
    /// lapse to mop up a failed hand-back, so the retry is the ONLY exit.
    /// Review of #566: the pause between rounds counts. 10 s / 3 s /
    /// 1999 ms looks like 7999 ms against the 8000 ms a rival can see after
    /// two 1 s skew allowances, but a good round that used its whole budget
    /// starts the next one 50 ms late, and the retry lands at 8049 ms.
    #[test]
    fn the_pause_between_rounds_counts_against_the_lease() {
        let config = LeaseAgentConfig {
            lease_duration: Duration::from_secs(10),
            renew_interval: Duration::from_secs(3),
            poll_interval: Duration::from_millis(1_999),
        };
        let error = config.validate().unwrap_err();
        assert!(error.contains("minimum pause"), "{error}");
        let config = LeaseAgentConfig {
            poll_interval: Duration::from_millis(1_900),
            ..config
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn a_stood_down_epoch_is_handed_back_again_not_renewed() {
        assert_eq!(
            stood_down_verdict(true, true, &LeaseDecision::Renew { fencing_epoch: 4 }),
            StoodDownVerdict::RetryHandBack { fencing_epoch: 4 },
            "a refused hand-back must not become the next round's renewal"
        );
        assert_eq!(
            stood_down_verdict(
                true,
                true,
                &LeaseDecision::HeldAdministratively { fencing_epoch: 4 }
            ),
            StoodDownVerdict::RetryHandBack { fencing_epoch: 4 },
            "an administrative lease cannot lapse, so retrying the hand-back is the \
             only way it ever leaves this node"
        );
        // A SELF-OWNED EPOCH THE STAND-DOWN NEVER SAW is the abandoned
        // acquisition, not a fresh grant (review, second round): a
        // legitimate re-grant only ever arrives through the Acquire arm,
        // which cannot run while the latch stands.
        assert_eq!(
            stood_down_verdict(true, true, &LeaseDecision::Renew { fencing_epoch: 6 }),
            StoodDownVerdict::RetryHandBack { fencing_epoch: 6 },
            "a delayed acquisition commit surfaces at an epoch the latch never saw, \
             and it is still the failed build's grant to hand back"
        );
        // AN EMPTY READ IS NOT PROOF (review, fourth round): the abandoned
        // proposal was decoded by the server and can commit after any
        // number of reads that showed no lease, so emptiness holds the
        // latch while the hold-off ticks.
        assert_eq!(
            stood_down_verdict(
                true,
                true,
                &LeaseDecision::Acquire {
                    expected_range_generation: 7,
                }
            ),
            StoodDownVerdict::HoldingThrough,
            "one empty read cannot clear the latch: the cancelled acquisition can \
             still commit, and an unlatched agent would serve it as an ordinary Renew"
        );
        // What DOES clear it: an answer the zombie proposal is refused
        // against at its own apply, or the hold-off outliving any
        // realistic commit.
        assert_eq!(
            stood_down_verdict(true, true, &LeaseDecision::Wait { fencing_epoch: 5 }),
            StoodDownVerdict::Cleared,
            "a rival's live grant refuses the zombie proposal at apply time, so the \
             latch has nothing left to guard"
        );
        assert_eq!(
            stood_down_verdict(
                true,
                false,
                &LeaseDecision::Acquire {
                    expected_range_generation: 7,
                }
            ),
            StoodDownVerdict::Cleared,
            "an empty answer that held for the whole hold-off window has outlived \
             any realistic delayed commit; holding longer would wedge the campaign"
        );
        assert_eq!(
            stood_down_verdict(false, true, &LeaseDecision::Renew { fencing_epoch: 4 }),
            StoodDownVerdict::NotLatched
        );
    }

    /// The stand-down order reaches a parked agent (review, #410): the raise
    /// stores a permit, so a wait that begins after it still wakes, and the
    /// flag is consumed exactly once by the loop head.
    #[tokio::test]
    async fn a_stand_down_raise_wakes_a_parked_wait_and_is_consumed_once() {
        let signal = Arc::new(StandDownSignal::new());
        let wired = Some(Arc::clone(&signal));
        signal.raise();
        tokio::time::timeout(Duration::from_secs(1), StandDownSignal::raised(&wired))
            .await
            .expect("a raise before the wait began must still wake it — the permit is stored");
        assert!(signal.take(), "the loop head consumes the order");
        assert!(
            !signal.take(),
            "consumed once: a second loop head must not stand down again"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), StandDownSignal::raised(&None),)
                .await
                .is_err(),
            "an absent signal never fires its select branch"
        );
    }

    #[test]
    fn an_unleased_range_is_acquired() {
        assert_eq!(
            decide(&view(None), US, 1_000),
            LeaseDecision::Acquire {
                expected_range_generation: 7
            }
        );
    }

    #[test]
    fn our_own_lease_is_renewed_at_the_epoch_metadata_reports() {
        // Keyed on metadata's epoch, not one we remember, so an agent whose
        // broker drifted re-synchronises instead of renewing a fiction.
        assert_eq!(
            decide(&view(held_by(US, Some(9_000))), US, 1_000),
            LeaseDecision::Renew { fencing_epoch: 4 }
        );
    }

    #[test]
    fn a_live_rival_lease_is_waited_out() {
        assert_eq!(
            decide(&view(held_by(THEM, Some(9_000))), US, 1_000),
            LeaseDecision::Wait { fencing_epoch: 4 }
        );
    }

    /// Our own administrative grant is held, not renewed: the state machine
    /// refuses renewing a deadline-less lease, and demoting on that refusal
    /// every round would oscillate a holder metadata says owns the range.
    #[test]
    fn our_own_administrative_lease_is_held_without_renewing() {
        assert_eq!(
            decide(&view(held_by(US, None)), US, i64::MAX),
            LeaseDecision::HeldAdministratively { fencing_epoch: 4 }
        );
    }

    /// Our own lapsed lease is re-acquired, never renewed: expiry is final in
    /// the state machine, so returning Renew would loop forever — renew,
    /// refused, demote, read, still nominally ours, renew — and the range
    /// would stay unservable.
    #[test]
    fn our_own_lapsed_lease_is_reacquired_not_renewed() {
        assert_eq!(
            decide(&view(held_by(US, Some(9_000))), US, 9_000),
            LeaseDecision::Acquire {
                expected_range_generation: 7
            }
        );
    }

    /// The liveness property the whole issue exists for: once the incumbent
    /// stops renewing, a rival takes over.
    #[test]
    fn an_expired_rival_lease_is_acquired() {
        assert_eq!(
            decide(&view(held_by(THEM, Some(9_000))), US, 9_001),
            LeaseDecision::Acquire {
                expected_range_generation: 7
            }
        );
    }

    /// An administrative grant is an operator's explicit choice and must never
    /// be taken by an election, however long the agent waits.
    #[test]
    fn an_administrative_rival_lease_is_never_taken() {
        assert_eq!(
            decide(&view(held_by(THEM, None)), US, i64::MAX),
            LeaseDecision::Wait { fencing_epoch: 4 }
        );
    }

    /// The fail-stop half of the lease contract: a holder that cannot reach
    /// metadata must stop serving once the last confirmed deadline passes,
    /// because past it a rival may legally hold the range.
    #[test]
    fn a_partitioned_holder_demotes_itself_once_its_deadline_passes() {
        let held = LeaseState::Held { fencing_epoch: 4 };
        let start = moment();
        let at = |ms: u64, wall_ms| Moment {
            monotonic: start.monotonic + Duration::from_millis(ms),
            wall_ms,
        };
        let read = Some(HeldUntil::Read { wall_ms: 9_000 });
        assert!(must_demote_locally(held, read, at(0, 9_000)));
        assert!(
            !must_demote_locally(held, read, at(0, 8_999)),
            "before the deadline the lease is still metadata's word"
        );
        assert!(
            !must_demote_locally(held, None, at(0, i64::MAX)),
            "an administrative hold has no deadline to outlive"
        );
        assert!(
            !must_demote_locally(LeaseState::NotHeld, read, at(0, i64::MAX)),
            "a non-holder has nothing to demote"
        );

        // What this process was granted has both clocks: one that is set back
        // must not keep the node leader.
        let expiry = LeaseExpiry::of_request(at(0, 0), Duration::from_secs(9));
        let granted = Some(HeldUntil::Granted(expiry));
        assert!(!must_demote_locally(held, granted, at(8_999, 8_999)));
        assert!(must_demote_locally(held, granted, at(9_000, -3_600_000)));
        assert!(must_demote_locally(held, granted, at(1, 9_000)));
    }

    /// A read answers a lost request only when nothing else can have set the
    /// deadline it shows.
    #[test]
    fn a_read_answers_one_lost_request() {
        const LEASE: i64 = 15_000;
        const EPOCH: u64 = 4;
        let start = moment();
        let renewal = |monotonic_ms: u64, wall_ms: i64| LeaseRequest {
            renews: Some(EPOCH),
            made: Moment {
                monotonic: start.monotonic + Duration::from_millis(monotonic_ms),
                wall_ms,
            },
        };
        let mut requests = UnansweredRequests {
            read: Some(LEASE),
            sent: Vec::new(),
        };
        let (first, second) = (renewal(5_000, 5_000), renewal(12_000, 12_000));
        requests.sends(first, LEASE);
        requests.sends(second, LEASE);
        assert_eq!(requests.behind_the_read(EPOCH, LEASE), None, "not applied");
        requests.read = None;
        assert_eq!(requests.behind_the_read(EPOCH, LEASE), None, "no deadline");
        requests.read = Some(5_000 + LEASE);
        assert_eq!(requests.behind_the_read(EPOCH + 1, LEASE), None);
        assert_eq!(requests.behind_the_read(EPOCH, LEASE), Some(first.made));
        requests.answered(first.made);
        assert_eq!(requests.behind_the_read(EPOCH, LEASE), None, "answered");
        requests.read = Some(12_000 + LEASE);
        assert_eq!(requests.behind_the_read(EPOCH, LEASE), Some(second.made));
        requests.answered(second.made);
        assert!(requests.sent.is_empty());

        // The wall clock is set back, and shows the same time again. The first
        // of two requests counts, and the second is not taken for it later.
        requests.read = Some(LEASE);
        let (first, second) = (renewal(20_000, 20_000), renewal(27_000, 20_000));
        requests.sends(first, LEASE);
        requests.sends(second, LEASE);
        requests.read = Some(20_000 + LEASE);
        assert_eq!(requests.behind_the_read(EPOCH, LEASE), Some(first.made));
        requests.answered(first.made);
        assert_eq!(requests.behind_the_read(EPOCH, LEASE), None);
        // The deadline a third would set is there already.
        requests.sends(renewal(34_000, 20_000), LEASE);
        assert_eq!(requests.behind_the_read(EPOCH, LEASE), None);

        // A request for a new epoch does not know which one it gets.
        let grant = LeaseRequest {
            renews: None,
            ..renewal(41_000, 41_000)
        };
        requests.sends(grant, LEASE);
        requests.read = Some(41_000 + LEASE);
        let answers = requests.behind_the_read(EPOCH + 1, LEASE);
        assert_eq!(answers, Some(grant.made));

        for sent in 0..100 {
            requests.sends(renewal(50_000 + sent, 50_000 + sent as i64), LEASE);
        }
        assert_eq!(requests.sent.len(), UnansweredRequests::KEPT);
    }

    /// A range nobody created is not a range to campaign for; spinning on
    /// acquisition would bury the real problem in noise.
    #[test]
    fn a_missing_range_is_not_campaigned_for() {
        let mut missing = view(None);
        missing.found = false;
        assert_eq!(decide(&missing, US, 1_000), LeaseDecision::RangeMissing);
    }

    /// The holder a read names is the one the Kafka gateway sends clients to
    /// (#751): a live holder, ours or a rival's, at the epoch it holds; an
    /// administrative grant, which never lapses; and nobody for a lapsed
    /// lease, an unheld range or a missing one.
    #[test]
    fn a_read_names_the_live_holder_and_nobody_else() {
        let named = |holder| {
            Some(ObservedHolder {
                node_uuid: holder,
                fencing_epoch: 4,
            })
        };
        assert_eq!(
            observed_holder(&view(held_by(THEM, Some(9_000))), 1_000),
            named(THEM)
        );
        assert_eq!(
            observed_holder(&view(held_by(US, Some(9_000))), 1_000),
            named(US)
        );
        assert_eq!(
            observed_holder(&view(held_by(THEM, None)), i64::MAX),
            named(THEM)
        );
        assert_eq!(
            observed_holder(&view(held_by(THEM, Some(9_000))), 9_000),
            None,
            "a lapsed lease names nobody a client should go to"
        );
        assert_eq!(observed_holder(&view(None), 1_000), None);
        let mut missing = view(held_by(THEM, Some(9_000)));
        missing.found = false;
        assert_eq!(observed_holder(&missing, 1_000), None);
    }

    /// Promotion must leave the broker's two epoch views EQUAL. Produce
    /// requires that equality, so a promotion that moved only one of them
    /// would wedge the range while looking like a successful failover.
    #[test]
    fn promotion_leaves_the_broker_able_to_serve_the_new_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let broker = Arc::new(test_broker(dir.path(), 4));
        let publisher = BrokerLeasePublisher::new(Arc::clone(&broker));

        publisher.promote(5, None, &[]);
        assert_eq!(broker.held_fencing_epoch(), 5);
        let (epoch, live) = broker.meta_fencing_epoch().try_snapshot().unwrap();
        assert_eq!(epoch, 5);
        assert!(live, "a promoted broker must hold a live lease");
    }

    /// A standalone broker has no replica set to establish against and must
    /// still promote on its own durable boundary; requiring a quorum it cannot
    /// form would make single-replica deployments unleadable.
    #[test]
    fn a_standalone_broker_promotes_without_a_replica_set() {
        let dir = tempfile::tempdir().unwrap();
        let broker = Arc::new(test_broker(dir.path(), 4));
        let publisher = BrokerLeasePublisher::new(Arc::clone(&broker));
        publisher.promote(5, None, &[]);
    }

    /// A stale promotion arriving late must not rewind the broker onto an
    /// epoch metadata has already superseded.
    #[test]
    fn a_stale_promotion_cannot_rewind_the_held_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let broker = Arc::new(test_broker(dir.path(), 4));
        let publisher = BrokerLeasePublisher::new(Arc::clone(&broker));

        publisher.promote(7, None, &[]);
        publisher.promote(5, None, &[]);
        assert_eq!(
            broker.held_fencing_epoch(),
            7,
            "adoption is monotonic; a reordered round must not undo a newer grant"
        );
    }

    /// Demotion is what a partitioned node discovers. The broker must stop
    /// believing it may write, without rewinding what it was last granted.
    #[test]
    fn demotion_stops_the_broker_serving_but_keeps_the_granted_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let broker = Arc::new(test_broker(dir.path(), 4));
        let publisher = BrokerLeasePublisher::new(Arc::clone(&broker));

        publisher.promote(5, None, &[]);
        publisher.demote(5);
        let (_, live) = broker.meta_fencing_epoch().try_snapshot().unwrap();
        assert!(!live, "a demoted broker must not hold a live lease");
        assert_eq!(
            broker.held_fencing_epoch(),
            5,
            "the granted epoch records history; rewinding it would let a later \
             stale grant look current"
        );
    }

    /// A replicated v2 range publishes NOTHING at promotion (#240, §5.4.2):
    /// the probed boundary is a candidate, the cell stays where it was, and
    /// the epoch's marker is what pends. Driving the marker once against a
    /// healthy quorum publishes the marker's end — which covers the
    /// candidate — and clears the pending epoch.
    #[test]
    fn a_replicated_v2_promotion_publishes_only_through_its_marker() {
        let h = replicated_v2_harness();
        let publisher = BrokerLeasePublisher::new(Arc::clone(&h.leader));

        publisher.promote(FENCING_EPOCH, Some(0), &[]);
        assert_eq!(h.leader.held_fencing_epoch(), FENCING_EPOCH);
        assert_eq!(
            h.cluster_committed.get(),
            0,
            "the candidate boundary must not raise the cell: that is the counted-majority \
             trust the marker exists to replace"
        );
        assert_eq!(publisher.pending_marker_epoch(), Some(FENCING_EPOCH));

        let published = publisher
            .try_publish_pending_boundary()
            .expect("a healthy quorum acks the marker");
        assert_eq!(
            published,
            Some(1),
            "the marker sits at offset 0, so the published mark is its end"
        );
        assert_eq!(h.cluster_committed.get(), 1);
        assert_eq!(
            publisher.pending_marker_epoch(),
            None,
            "publication is what retires the pending epoch"
        );
        assert_eq!(
            publisher.try_publish_pending_boundary(),
            Ok(None),
            "nothing pending means nothing to do — not a second marker"
        );
    }

    /// The #340 wall, in miniature: while no majority can hold the marker
    /// the boundary stays unpublished and PENDING, and the moment the
    /// quorum returns the same pending epoch publishes — no restart, no
    /// re-promotion, and no second marker.
    #[test]
    fn a_pending_marker_publishes_the_moment_a_quorum_returns() {
        let h = replicated_v2_harness();
        let publisher = BrokerLeasePublisher::new(Arc::clone(&h.leader));
        h.followers[0].set_online(false);
        h.followers[1].set_online(false);

        publisher.promote(FENCING_EPOCH, Some(0), &[]);
        let refused = publisher
            .try_publish_pending_boundary()
            .expect_err("no majority holds the marker, so nothing may publish");
        assert!(
            refused.contains("not quorum-acked"),
            "the refusal must name the quorum, not something incidental: {refused}"
        );
        assert_eq!(
            h.cluster_committed.get(),
            0,
            "unpublished, as §5.4.2 requires"
        );
        assert_eq!(
            publisher.pending_marker_epoch(),
            Some(FENCING_EPOCH),
            "a refusal keeps the epoch pending for the next attempt"
        );

        h.followers[0].set_online(true);
        assert_eq!(
            publisher.try_publish_pending_boundary(),
            Ok(Some(1)),
            "one follower back is a majority of three; the retry publishes"
        );
        let (_, next_offset) = h.leader.local_offsets();
        assert_eq!(
            next_offset, 1,
            "the retry rode the duplicate path: one marker, not one per attempt"
        );
    }

    /// The driver itself, end to end on a runtime: it publishes what pends,
    /// keeps retrying through a refusal, and picks up a re-grant at a newer
    /// epoch without being poked.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_driver_publishes_pending_boundaries_until_stopped() {
        let h = replicated_v2_harness();
        let publisher = Arc::new(BrokerLeasePublisher::new(Arc::clone(&h.leader)));
        let (stop, stop_rx) = tokio::sync::watch::channel(false);
        let driver = tokio::spawn(Arc::clone(&publisher).drive_boundary_marker(stop_rx));

        // Refused first: the driver must not give up.
        h.followers[0].set_online(false);
        h.followers[1].set_online(false);
        publisher.promote(FENCING_EPOCH, Some(0), &[]);
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        assert_eq!(
            h.cluster_committed.get(),
            0,
            "nothing publishes without a quorum"
        );
        assert_eq!(publisher.pending_marker_epoch(), Some(FENCING_EPOCH));

        h.followers[0].set_online(true);
        h.followers[1].set_online(true);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while publisher.pending_marker_epoch().is_some() && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(
            h.cluster_committed.get(),
            1,
            "the retry published once quorum returned"
        );

        // A re-grant at a newer epoch pends a new marker; the driver wakes.
        // The followers adopt the epoch first, as their lease watchers do in
        // production — a follower still at the old epoch refuses the
        // marker, which is fencing working, not the driver failing.
        h.meta.set(FENCING_EPOCH + 1);
        for follower in &h.followers {
            follower.adopt_fencing_epoch(FENCING_EPOCH + 1);
        }
        publisher.promote(FENCING_EPOCH + 1, Some(1), &[]);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while publisher.pending_marker_epoch().is_some() && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(
            h.cluster_committed.get(),
            2,
            "the newer epoch's marker is a second record and publishes its own end"
        );

        let _ = stop.send(true);
        tokio::time::timeout(std::time::Duration::from_secs(5), driver)
            .await
            .expect("the driver exits on shutdown")
            .unwrap();
    }

    /// A demotion or suspension retires the pending marker: a fenced or
    /// suspended leader's marker refuses anyway, and the driver must not
    /// spin against it. The re-promotion that lifts a suspension pends the
    /// epoch again.
    #[test]
    fn demotion_and_suspension_retire_the_pending_marker() {
        let h = replicated_v2_harness();
        let publisher = BrokerLeasePublisher::new(Arc::clone(&h.leader));

        publisher.promote(FENCING_EPOCH, Some(0), &[]);
        assert_eq!(publisher.pending_marker_epoch(), Some(FENCING_EPOCH));
        publisher.suspend(FENCING_EPOCH);
        assert_eq!(publisher.pending_marker_epoch(), None);
        publisher.promote(FENCING_EPOCH, Some(0), &[]);
        assert_eq!(
            publisher.pending_marker_epoch(),
            Some(FENCING_EPOCH),
            "lifting the suspension pends the same epoch again"
        );
        publisher.demote(FENCING_EPOCH);
        assert_eq!(publisher.pending_marker_epoch(), None);
        assert_eq!(h.cluster_committed.get(), 0, "nothing ever published");
    }

    /// While the marker is pending, fetch refuses — retryably — rather
    /// than serve the durable floor, which may sit below a mark the
    /// previous leader already published (review): a consumer must never
    /// watch the mark move backwards across a failover. Produce is still
    /// admitted, and publication reopens fetch.
    #[test]
    fn fetch_refuses_while_the_boundary_is_pending_and_serves_once_proven() {
        let h = replicated_v2_harness();
        let publisher = BrokerLeasePublisher::new(Arc::clone(&h.leader));
        let fetch = |start: u64| {
            h.leader.handle(
                vtop_protocol::Role::Consumer,
                vtop_protocol::WireFrame {
                    request_id: 900 + start,
                    stream_id: 1,
                    message: vtop_protocol::Message::FetchRequest(vtop_protocol::FetchRequest {
                        range: h.leader.range().clone(),
                        fencing_epoch: FENCING_EPOCH,
                        start_offset: start,
                        max_bytes: 1 << 20,
                        max_records: 64,
                    }),
                },
            )
        };
        assert!(!h.leader.boundary_pending());
        publisher.promote(FENCING_EPOCH, Some(0), &[]);
        assert!(h.leader.boundary_pending(), "the promotion raised the gate");
        match fetch(0).message {
            vtop_protocol::Message::Error(error) => assert_eq!(
                error.code,
                vtop_protocol::ErrorCode::Overloaded,
                "the refusal is the retryable kind, not a fence"
            ),
            other => panic!("fetch served before the boundary was proven: {other:?}"),
        }
        publisher
            .try_publish_pending_boundary()
            .expect("a healthy quorum acks the marker");
        assert!(!h.leader.boundary_pending(), "publication lowered the gate");
        assert!(
            matches!(fetch(0).message, vtop_protocol::Message::FetchResponse(_)),
            "fetch serves once the mark is proven"
        );

        // A demotion that retires the pending marker lowers the gate too: a
        // fenced broker refuses for its own reason, not this one.
        h.meta.set(FENCING_EPOCH + 1);
        for follower in &h.followers {
            follower.adopt_fencing_epoch(FENCING_EPOCH + 1);
        }
        publisher.promote(FENCING_EPOCH + 1, Some(1), &[]);
        assert!(h.leader.boundary_pending());
        publisher.demote(FENCING_EPOCH + 1);
        assert!(!h.leader.boundary_pending());
    }

    /// Rounds can arrive reordered (review): a stale promotion must not
    /// displace the marker the current epoch still owes, and a delayed
    /// demotion or suspension naming an older epoch must not retire it.
    #[test]
    fn a_stale_round_neither_displaces_nor_retires_the_current_markers() {
        let h = replicated_v2_harness();
        let publisher = BrokerLeasePublisher::new(Arc::clone(&h.leader));
        h.meta.set(FENCING_EPOCH + 1);
        publisher.promote(FENCING_EPOCH + 1, Some(0), &[]);
        assert_eq!(publisher.pending_marker_epoch(), Some(FENCING_EPOCH + 1));

        // A reordered promotion at the older epoch: adoption is monotonic,
        // so the broker stays at the newer epoch and so does the marker.
        publisher.promote(FENCING_EPOCH, Some(0), &[]);
        assert_eq!(h.leader.held_fencing_epoch(), FENCING_EPOCH + 1);
        assert_eq!(
            publisher.pending_marker_epoch(),
            Some(FENCING_EPOCH + 1),
            "a stale round must not displace the current epoch's marker"
        );

        // A delayed suspension and demotion naming the older epoch: neither
        // says anything about the newer epoch's marker.
        publisher.suspend(FENCING_EPOCH);
        assert_eq!(publisher.pending_marker_epoch(), Some(FENCING_EPOCH + 1));
        publisher.demote(FENCING_EPOCH);
        assert_eq!(
            publisher.pending_marker_epoch(),
            Some(FENCING_EPOCH + 1),
            "an older epoch's retirement leaves the newer marker pending"
        );
        // Naming the right epoch retires it.
        publisher.demote(FENCING_EPOCH + 1);
        assert_eq!(publisher.pending_marker_epoch(), None);
        assert!(
            !h.leader.boundary_pending(),
            "a stale round must not leave the gate up once nothing is pending"
        );
        publisher.promote(FENCING_EPOCH, Some(0), &[]);
        assert!(
            !h.leader.boundary_pending(),
            "a stale round after retirement restores the gate to nothing-pending"
        );
    }

    /// A v1-format replicated range keeps the direct publication path: its
    /// frame cannot carry a marker consumers could be shielded from, so the
    /// probed boundary is published as before and nothing pends.
    #[test]
    fn a_v1_range_keeps_the_pre_marker_publication_path() {
        let h = replicated_harness(false);
        let publisher = BrokerLeasePublisher::new(Arc::clone(&h.leader));
        publisher.promote(FENCING_EPOCH, Some(3), &[]);
        assert_eq!(
            h.cluster_committed.get(),
            3,
            "a v1 range publishes the probed boundary directly, as it always did"
        );
        assert_eq!(publisher.pending_marker_epoch(), None);
        assert_eq!(publisher.try_publish_pending_boundary(), Ok(None));
    }

    const FENCING_EPOCH: u64 = 18;

    struct ReplicatedHarness {
        _dirs: Vec<tempfile::TempDir>,
        meta: vtop_broker::MetaFencingEpoch,
        leader: Arc<LocalBroker>,
        followers: Vec<Arc<vtop_broker::replication::InProcessFollower>>,
        cluster_committed: vtop_broker::replication::ClusterCommittedOffset,
    }

    fn replicated_v2_harness() -> ReplicatedHarness {
        replicated_harness(true)
    }

    /// The boundary-marker harness's shape (vtop-broker/tests): one leader,
    /// two in-process followers, a shared metadata view, starting fenced at
    /// an epoch below the one the tests promote to.
    fn replicated_harness(v2: bool) -> ReplicatedHarness {
        replicated_harness_over(v2, |replicas, _| replicas)
    }

    /// The same with the leader's replica set, and its lease view, handed to
    /// `wrap` first.
    fn replicated_harness_over(
        v2: bool,
        wrap: impl FnOnce(
            Arc<dyn vtop_broker::replication::ReplicaSet>,
            vtop_broker::MetaFencingEpoch,
        ) -> Arc<dyn vtop_broker::replication::ReplicaSet>,
    ) -> ReplicatedHarness {
        use vtop_broker::replication::{
            ClusterCommittedOffset, InProcessFollower, InProcessReplicaSet,
        };
        let range = vtop_protocol::RangeIdentity {
            topic: "events.v1".to_owned(),
            topic_epoch: 1,
            range_id: Uuid::from_u128(0xC1),
            range_generation: 0,
        };
        let lineage = vtop_log::RangeLineage {
            range_id: range.range_id,
            generation: 0,
            key_range: vtop_log::KeyRange::full(),
            parents: Vec::new(),
        };
        let segment = |dir: &tempfile::TempDir, id: u128, node: Uuid| {
            if v2 {
                vtop_log::ActiveSegment::create_v2(
                    dir.path().join("range.active"),
                    vtop_log::SegmentDescriptorV2 {
                        segment_id: Uuid::from_u128(id),
                        topic: range.topic.clone(),
                        topic_epoch: range.topic_epoch,
                        lineage: lineage.clone(),
                        base_offset: 0,
                        segment_generation: 0,
                        creation_node_id: node,
                        creation_fencing_epoch: FENCING_EPOCH,
                    },
                    vtop_log::SegmentConfigV2::default(),
                )
                .unwrap()
            } else {
                vtop_log::ActiveSegment::create(
                    dir.path().join("range.active"),
                    vtop_log::SegmentDescriptor {
                        segment_id: Uuid::from_u128(id),
                        topic: range.topic.clone(),
                        topic_epoch: range.topic_epoch,
                        lineage: lineage.clone(),
                        base_offset: 0,
                    },
                    vtop_log::SegmentConfig::default(),
                )
                .unwrap()
            }
        };
        let leader_id = Uuid::from_u128(0xA1);
        // Fenced below the promoted epoch until `promote` adopts it, exactly
        // as a freshly granted leader is.
        let meta = vtop_broker::MetaFencingEpoch::new(FENCING_EPOCH - 1);
        let cluster_committed = ClusterCommittedOffset::new(0);
        let leader_dir = tempfile::tempdir().unwrap();
        let leader_segment = segment(&leader_dir, 0xD1, leader_id);
        let leader_epochs =
            vtop_broker::ProducerEpochJournal::open(leader_dir.path().join("epochs")).unwrap();
        let mut dirs = vec![leader_dir];
        let mut followers = Vec::new();
        for (index, node_id) in [Uuid::from_u128(0xA2), Uuid::from_u128(0xA3)]
            .into_iter()
            .enumerate()
        {
            let dir = tempfile::tempdir().unwrap();
            let follower_segment = segment(&dir, 0xE1 + index as u128, node_id);
            let epochs =
                vtop_broker::ProducerEpochJournal::open(dir.path().join("epochs")).unwrap();
            followers.push(Arc::new(
                InProcessFollower::new(
                    node_id,
                    follower_segment,
                    epochs,
                    range.clone(),
                    FENCING_EPOCH,
                    meta.clone(),
                    ClusterCommittedOffset::new(0),
                )
                .unwrap(),
            ));
            dirs.push(dir);
        }
        let replica_set = wrap(
            Arc::new(InProcessReplicaSet::new(followers.clone())),
            meta.clone(),
        );
        let leader = Arc::new(
            LocalBroker::with_replication(
                leader_segment,
                leader_epochs,
                range,
                FENCING_EPOCH - 1,
                meta.clone(),
                leader_id,
                Some(cluster_committed.clone()),
                Some(replica_set),
            )
            .unwrap(),
        );
        ReplicatedHarness {
            _dirs: dirs,
            meta,
            leader,
            followers,
            cluster_committed,
        }
    }

    /// The candidate's local vote is counted only from a stopped log
    /// (review, #410). Every remote vote comes from a log the fence RPC
    /// just stopped; the local follower got an exemption on the grounds
    /// that nothing else writes to it — false in candidate mode, where the
    /// deposed leader keeps appending through the replication plane until
    /// the follower is fenced. The view's probe fence must stop those
    /// appends BEFORE the offset is read, and a grant a newer fence has
    /// already superseded must abstain rather than vouch for a boundary
    /// metadata has moved past.
    #[test]
    fn the_candidates_local_vote_is_counted_only_from_a_stopped_log() {
        let h = replicated_v2_harness();
        let follower = &h.followers[0];
        // The deposed leader's world: metadata still shows its epoch live,
        // and its stream is still appending.
        h.meta.set(FENCING_EPOCH);
        let append_at = |epoch: u64, expected_base_offset: u64| {
            follower.apply_append(&vtop_protocol::ReplicaAppendRequest {
                range: h.leader.range().clone(),
                fencing_epoch: epoch,
                leader_node_id: Uuid::from_u128(0xA1),
                expected_base_offset,
                producer_id: Uuid::from_u128(0xBB),
                producer_epoch: 1,
                first_sequence: expected_base_offset,
                records: vec![vtop_protocol::ProduceRecord {
                    timestamp_millis: 1_000,
                    key: b"k".to_vec(),
                    value: b"v".to_vec(),
                }],
            })
        };
        append_at(FENCING_EPOCH, 0)
            .expect("the deposed leader's stream is live before the probe fence");

        let view: &dyn CandidateLocalView = follower.as_ref();
        let vote = view
            .fence_for_probe(FENCING_EPOCH + 1)
            .expect("the probe fence adopts the grant this process read from metadata");
        assert_eq!(
            vote, 1,
            "the vote IS the fence's answer, measured inside the critical section \
             that stopped the log"
        );
        assert_eq!(
            follower.held_fencing_epoch(),
            FENCING_EPOCH + 1,
            "the fence is the adoption: held must rise to the probed grant"
        );
        append_at(FENCING_EPOCH, 1).expect_err(
            "an append from the deposed leader after the probe fence must refuse — \
             otherwise the local vote was taken from a moving log",
        );

        view.fence_for_probe(FENCING_EPOCH).expect_err(
            "a grant below the fence already held is superseded; voting on it would \
             vouch for a boundary metadata has moved past",
        );
    }

    /// A verification leaves the evidence the transition record keeps
    /// (#240 item 5): the fenced quorum as it answered, the vote recomputed
    /// the way `establish` counts it, the refusal named by its reason — and
    /// a skipped re-verification leaves nothing, so nothing is reported
    /// twice.
    /// A boundary below the watermark the range already published is refused
    /// (#449), the holder stands aside for the replica that holds the
    /// prefix, and the refusal is the evidence the transition record keeps.
    #[tokio::test]
    async fn a_boundary_below_the_published_watermark_is_refused_and_the_holder_stands_aside() {
        let recorder = Arc::new(Recorder::default());
        // Node 3 held the published 95; the other two are behind, so this
        // majority's k-th highest is 90.
        let probe = fixed(vec![at(1, Some(90)), at(2, Some(80)), at(3, Some(95))], 3);
        let mut verifier = promoter(recorder.clone(), Some(probe.clone()));
        verifier.published_floor = Some(95);
        assert!(!verifier.ensure(5).await, "90 is below the published 95");
        assert_eq!(
            recorder.last_reported(),
            Some(vtop_meta::PromotionOutcome::Refused {
                reason: vtop_meta::PromotionRefusal::BelowPublished,
            })
        );
        assert!(
            verifier.take_stand_aside(),
            "the replica holding 95 should win"
        );
        assert_eq!(recorder.suspended.lock().unwrap().as_slice(), &[5]);
        assert!(recorder.promoted.lock().unwrap().is_empty());
        // At the floor, the same quorum promotes.
        let mut verifier = promoter(recorder.clone(), Some(probe));
        verifier.published_floor = Some(90);
        assert!(verifier.ensure(6).await);
        assert_eq!(
            recorder.promoted.lock().unwrap().last(),
            Some(&(6, Some(90)))
        );
    }

    /// PERSIST BEFORE EXPOSE (#449, review): a boundary metadata did not
    /// record is not promoted — the epoch is held still for the next round —
    /// so a later promotion can never read a floor lower than what clients
    /// saw. Once metadata answers, the same verification promotes.
    #[tokio::test]
    async fn an_unrecorded_boundary_is_not_exposed() {
        let recorder = Arc::new(Recorder::default());
        recorder
            .refuse_reports
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let probe = fixed(vec![at(1, Some(90)), at(2, Some(80)), at(3, Some(95))], 3);
        let mut verifier = promoter(recorder.clone(), Some(probe));
        assert!(!verifier.ensure(5).await, "no record, no boundary");
        assert!(
            recorder.promoted.lock().unwrap().is_empty(),
            "nothing exposed"
        );
        assert_eq!(recorder.suspended.lock().unwrap().as_slice(), &[5]);
        assert!(
            verifier.take_quorum_miss(),
            "held still, like a quorum that did not answer"
        );
        assert!(
            !verifier.take_stand_aside(),
            "nobody else is the better holder"
        );
        recorder
            .refuse_reports
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(
            verifier.ensure(5).await,
            "the next round records, then promotes"
        );
        assert_eq!(recorder.reported_count(), 1);
        assert_eq!(
            recorder.promoted.lock().unwrap().as_slice(),
            &[(5, Some(90))]
        );
    }

    #[tokio::test]
    async fn a_verification_leaves_the_evidence_the_transition_record_keeps() {
        let recorder = Arc::new(Recorder::default());
        let probe = fixed(vec![at(1, Some(90)), at(2, Some(80)), at(3, Some(95))], 3);
        let mut verifier = promoter(recorder.clone(), Some(probe));
        assert!(verifier.ensure(5).await);
        let Some(vtop_meta::PromotionOutcome::Established {
            boundary_offset,
            quorum,
            votes,
            required,
            ..
        }) = recorder.last_reported()
        else {
            panic!("an established promotion leaves Established evidence");
        };
        assert_eq!(
            boundary_offset,
            Some(90),
            "the k-th largest of three is the floor"
        );
        assert_eq!(
            quorum.len(),
            3,
            "every fenced answer is kept, not only the voters"
        );
        assert_eq!(
            votes, 2,
            "nodes 1 and 2 are at or below the candidate's 90; node 3 is not"
        );
        assert_eq!(required, 2);
        assert_eq!(
            recorder.reported_count(),
            1,
            "one verification funds one report, and it was recorded BEFORE the promote"
        );
        assert_eq!(
            recorder.promoted.lock().unwrap().len(),
            1,
            "the boundary was exposed once, after its record"
        );
        assert!(verifier.ensure(5).await, "already verified");
        assert_eq!(
            recorder.reported_count(),
            1,
            "a skipped re-verification computes nothing and reports nothing"
        );

        let probe = fixed(vec![at(1, Some(90)), at(2, None), at(3, None)], 3);
        let mut verifier = promoter(recorder.clone(), Some(probe));
        assert!(!verifier.ensure(6).await);
        assert_eq!(
            recorder.last_reported(),
            Some(vtop_meta::PromotionOutcome::Refused {
                reason: vtop_meta::PromotionRefusal::QuorumUnavailable
            })
        );

        let mut standalone = promoter(recorder.clone(), None);
        assert!(standalone.ensure(7).await);
        assert_eq!(
            recorder.last_reported(),
            Some(vtop_meta::PromotionOutcome::Established {
                boundary_offset: None,
                sealed_prefix_end: None,
                quorum: Vec::new(),
                votes: 0,
                required: 0,
                attestation: None,
            }),
            "a standalone promotion is established with nothing to recompute, not left Pending"
        );
        // Given its own view, a standalone promotion still reports the
        // sealed prefix it holds (review).
        struct SealedAt(u64);
        impl CandidateLocalView for SealedAt {
            fn local_committed_offset(&self) -> u64 {
                self.0
            }
            fn epoch_starts(&self) -> Vec<vtop_broker::fencing_epochs::EpochStart> {
                Vec::new()
            }
            fn highest_epoch(&self) -> Option<u64> {
                None
            }
            fn drop_refused_lineage(&self, _fencing_epoch: u64) -> Result<bool, String> {
                Ok(false)
            }
            fn sealed_prefix_end(&self) -> Option<u64> {
                Some(self.0)
            }
        }
        standalone.local_view = Some(Arc::new(SealedAt(300)));
        assert!(standalone.ensure(8).await);
        assert!(matches!(
            recorder.last_reported(),
            Some(vtop_meta::PromotionOutcome::Established {
                sealed_prefix_end: Some(300),
                ..
            })
        ));
    }

    fn test_broker(dir: &std::path::Path, epoch: u64) -> LocalBroker {
        let range = vtop_protocol::RangeIdentity {
            topic: "telemetry".into(),
            topic_epoch: 1,
            range_id: Uuid::from_u128(7),
            range_generation: 0,
        };
        let descriptor = vtop_log::SegmentDescriptor {
            segment_id: Uuid::from_u128(9),
            topic: range.topic.clone(),
            topic_epoch: range.topic_epoch,
            lineage: vtop_log::RangeLineage {
                range_id: range.range_id,
                generation: range.range_generation,
                key_range: vtop_log::KeyRange::full(),
                parents: Vec::new(),
            },
            base_offset: 0,
        };
        let segment = vtop_log::ActiveSegment::create(
            dir.join("range.active"),
            descriptor,
            vtop_log::SegmentConfig::default(),
        )
        .unwrap();
        let epochs = vtop_broker::ProducerEpochJournal::open(dir.join("epochs")).unwrap();
        LocalBroker::new(segment, epochs, range, epoch).unwrap()
    }

    fn promoter(recorder: Arc<Recorder>, probe: Option<Arc<dyn QuorumProbe>>) -> Promoter {
        promoter_with(recorder.clone(), recorder, probe)
    }

    /// A promoter over a publisher that is not the recorder (a real broker
    /// publisher), with `reporter` as its transition reporter.
    fn promoter_with(
        publisher: Arc<dyn LeasePublisher>,
        reporter: Arc<dyn TransitionReporter>,
        probe: Option<Arc<dyn QuorumProbe>>,
    ) -> Promoter {
        Promoter {
            quorum_miss: false,
            local_view: None,
            evidence: None,
            reporter,
            publisher,
            probe,
            verified_epoch: None,
            stand_aside: false,
            // Matches `at(1, ..)`: the tests' candidate is node 1.
            node_uuid: Uuid::from_u128(1),
            range_uuid: Uuid::from_u128(21),
            published_floor: None,
            floor: None,
            round: RoundClock::default(),
            unanswered: None,
            recorded_replica_set: None,
            set_history: None,
            records_known: false,
            without_records: Vec::new(),
            confirmed: None,
            behind: Vec::new(),
            behind_left_out: false,
            recorded: Default::default(),
            attestations: None,
            refusals: Arc::new(PromotionRefusals::default()),
            own_history_unproven: false,
            refused_epoch: None,
            refused_on_verdict: None,
            cut_short: None,
            last_refusal: None,
            epoch_to_reach: None,
            counted: None,
            unchecked_epoch: None,
            unasked_epoch: None,
            lease_view: None,
            named_at: None,
        }
    }

    /// A metadata node serving a long transition chain, one page at a time,
    /// each page taking `delay`; it records where each page started. Epoch
    /// 600 carries an Established boundary of 77.
    struct SlowChain {
        chain_len: u64,
        delay: Duration,
        asked: std::sync::Mutex<Vec<u64>>,
    }

    #[async_trait::async_trait]
    impl vtop_meta::AdminHandler for SlowChain {
        async fn status(
            &self,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::AdminStatusResponse> {
            Ok(vtop_meta::transport::stub_status(vtop_meta::MetaNodeId(1)))
        }
        async fn propose(
            &self,
            _command: MetadataCommand,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::transport::AdminProposeResponse>
        {
            Err(unused())
        }
        async fn init(
            &self,
            _members: Vec<u64>,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::transport::AdminMembershipResponse>
        {
            Err(unused())
        }
        async fn add_learner(
            &self,
            _node_id: u64,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::transport::AdminMembershipResponse>
        {
            Err(unused())
        }
        async fn change_membership(
            &self,
            _voters: Vec<u64>,
            _retain: bool,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::transport::AdminMembershipResponse>
        {
            Err(unused())
        }
        async fn read_range_lease(
            &self,
            _request: vtop_meta::AdminReadRangeLeaseRequest,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::AdminReadRangeLeaseResponse> {
            Err(unused())
        }
        async fn read_segment_placement(
            &self,
            _request: vtop_meta::transport::AdminReadSegmentPlacementRequest,
        ) -> vtop_meta::transport::TransportResult<
            vtop_meta::transport::AdminReadSegmentPlacementResponse,
        > {
            Err(unused())
        }
        async fn read_range_replica_positions(
            &self,
            _request: vtop_meta::transport::AdminReadRangeReplicaPositionsRequest,
        ) -> vtop_meta::transport::TransportResult<
            vtop_meta::transport::AdminReadRangeReplicaPositionsResponse,
        > {
            Ok(
                vtop_meta::transport::AdminReadRangeReplicaPositionsResponse {
                    range_found: true,
                    feature_level: 1,
                    positions: None,
                    read_at_applied_index: 1,
                },
            )
        }
        async fn read_range_transitions(
            &self,
            request: vtop_meta::AdminReadRangeTransitionsRequest,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::AdminReadRangeTransitionsResponse>
        {
            self.asked.lock().unwrap().push(request.from_epoch);
            tokio::time::sleep(self.delay).await;
            let end = (request.from_epoch + u64::from(request.limit) - 1).min(self.chain_len);
            let transitions = (request.from_epoch..=end)
                .map(|epoch| vtop_meta::AdminTransitionView {
                    epoch_from: epoch - 1,
                    epoch_to: epoch,
                    holder_from: None,
                    holder_to: Uuid::from_u128(1),
                    grant: vtop_meta::GrantKind::Election,
                    granted_at_ms: 0,
                    granted_apply_index: epoch,
                    outcome: if epoch == 600 {
                        vtop_meta::TransitionOutcome::Reported {
                            outcome: vtop_meta::PromotionOutcome::Established {
                                boundary_offset: Some(77),
                                sealed_prefix_end: None,
                                quorum: Vec::new(),
                                votes: 0,
                                required: 0,
                                attestation: None,
                            },
                            reported_at_ms: 0,
                            reported_apply_index: epoch,
                        }
                    } else {
                        vtop_meta::TransitionOutcome::Pending
                    },
                    mac: None,
                })
                .collect();
            Ok(vtop_meta::AdminReadRangeTransitionsResponse {
                found: true,
                transitions,
                read_at_applied_index: 1,
            })
        }
    }

    /// A metadata tier that records promotion reports up to `level`, and
    /// refuses anything above it the way a release does: with the gate's
    /// `FeatureNotEnabled`, or - `predates_levels` - with v0.6.0's codec
    /// error, which cannot even decode the outcome (#577).
    struct ReportingTier {
        level: u32,
        predates_levels: bool,
        proposals: std::sync::Mutex<Vec<MetadataCommand>>,
    }

    #[async_trait::async_trait]
    impl vtop_meta::AdminHandler for ReportingTier {
        async fn status(
            &self,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::AdminStatusResponse> {
            Ok(vtop_meta::transport::stub_status(vtop_meta::MetaNodeId(1)))
        }
        async fn propose(
            &self,
            command: MetadataCommand,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::transport::AdminProposeResponse>
        {
            self.proposals.lock().unwrap().push(command.clone());
            let needed = command.feature_level();
            if needed > self.level {
                return Err(vtop_meta::transport::TransportError::Protocol(
                    if self.predates_levels {
                        "unknown promotion outcome tag 3".to_owned()
                    } else {
                        vtop_meta::ConsensusError::FeatureNotEnabled {
                            needed,
                            enabled: self.level,
                        }
                        .to_string()
                    },
                ));
            }
            let MetadataCommand::ReportPromotionOutcome { fencing_epoch, .. } = command else {
                return Err(unused());
            };
            Ok(vtop_meta::transport::AdminProposeResponse {
                log_id: vtop_meta::transport::WireLogId { term: 1, index: 1 },
                response: MetadataResponse::TransitionRecorded { fencing_epoch },
            })
        }
        async fn init(
            &self,
            _members: Vec<u64>,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::transport::AdminMembershipResponse>
        {
            Err(unused())
        }
        async fn add_learner(
            &self,
            _node_id: u64,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::transport::AdminMembershipResponse>
        {
            Err(unused())
        }
        async fn change_membership(
            &self,
            _voters: Vec<u64>,
            _retain: bool,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::transport::AdminMembershipResponse>
        {
            Err(unused())
        }
        async fn read_range_lease(
            &self,
            _request: vtop_meta::AdminReadRangeLeaseRequest,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::AdminReadRangeLeaseResponse> {
            Err(unused())
        }
        async fn read_segment_placement(
            &self,
            _request: vtop_meta::transport::AdminReadSegmentPlacementRequest,
        ) -> vtop_meta::transport::TransportResult<
            vtop_meta::transport::AdminReadSegmentPlacementResponse,
        > {
            Err(unused())
        }
    }

    /// Report `outcome` through the real admin reporter to a `tier`; what it
    /// returned, and every command the tier was asked to record.
    async fn report_to(
        tier: ReportingTier,
        outcome: vtop_meta::PromotionOutcome,
    ) -> (Result<(), ReportFailure>, Vec<MetadataCommand>) {
        let tier = Arc::new(tier);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let server = vtop_meta::AdminServer::plaintext(
            Arc::clone(&tier) as Arc<dyn vtop_meta::AdminHandler>,
            vtop_meta::transport::AdminAuthorizer::permissive(),
        )
        .unwrap();
        let serving = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        let reporter = AdminTransitionReporter {
            admin: Arc::new(
                AdminClient::plaintext(vec![vtop_meta::AdminCandidate {
                    node_id: Some(vtop_meta::MetaNodeId(1)),
                    endpoint,
                    host: None,
                    server_name: String::new(),
                    plaintext: true,
                }])
                .unwrap(),
            ),
            topic_uuid: Uuid::from_u128(20),
            range_uuid: Uuid::from_u128(21),
            node_uuid: Uuid::from_u128(1),
            attempt_deadline: Duration::from_secs(5),
        };
        let result = reporter.report(7, outcome, Uuid::from_u128(0x577)).await;
        serving.abort();
        let proposals = tier.proposals.lock().unwrap().clone();
        (result, proposals)
    }

    fn reported_outcome(command: &MetadataCommand) -> (Uuid, vtop_meta::PromotionOutcome) {
        let MetadataCommand::ReportPromotionOutcome { env, outcome, .. } = command else {
            panic!("{command:?}")
        };
        (env.request_id, outcome.clone())
    }

    fn outcome_with_an_unknown_answer() -> vtop_meta::PromotionOutcome {
        let answer = |node: u128, offset: u64, lineage| vtop_meta::QuorumAnswer {
            node_uuid: Uuid::from_u128(node),
            offset,
            lineage: Some(lineage),
        };
        vtop_meta::PromotionOutcome::Established {
            boundary_offset: Some(90),
            sealed_prefix_end: None,
            quorum: vec![
                answer(1, 100, vtop_meta::AnswerLineage::Agreed),
                answer(2, 90, vtop_meta::AnswerLineage::Agreed),
                answer(3, 500, vtop_meta::AnswerLineage::Unknown),
            ],
            votes: 2,
            required: 2,
            attestation: None,
        }
    }

    /// #577: a metadata tier below the verdicts' feature level - or one that
    /// predates levels altogether - refuses the verdict-carrying report
    /// before replicating it. The data node must still get its promotion
    /// recorded (an unrecorded boundary is never exposed), so it sends the
    /// same request again in the form that tier records: no verdicts, and
    /// none of the answers whose lineage was unknown, which that tier's
    /// readers would count by offset.
    #[tokio::test]
    async fn an_old_level_tier_records_the_report_without_verdicts() {
        for predates_levels in [false, true] {
            let (result, proposals) = report_to(
                ReportingTier {
                    level: vtop_meta::LINEAGE_VERDICTS_FEATURE_LEVEL - 1,
                    predates_levels,
                    proposals: std::sync::Mutex::new(Vec::new()),
                },
                outcome_with_an_unknown_answer(),
            )
            .await;
            assert_eq!(result, Ok(()), "predates_levels={predates_levels}");
            assert_eq!(
                proposals.len(),
                2,
                "the verdicts, refused, then the legacy form (predates_levels={predates_levels})"
            );
            let (first_id, first) = reported_outcome(&proposals[0]);
            let (second_id, second) = reported_outcome(&proposals[1]);
            assert!(first.records_lineage());
            assert!(!second.records_lineage(), "{second:?}");
            assert_eq!(second, outcome_with_an_unknown_answer().without_lineage());
            assert_eq!(
                first_id, second_id,
                "refused before replication, so the same request id is free"
            );
        }
    }

    /// #636: a tier below the override's level records the lineage-unproven
    /// refusal as the quorum shortfall it was recorded as before - same
    /// request, sent again - and refuses an attested promotion outright,
    /// which has no older form: unrecorded, it is never exposed.
    #[tokio::test]
    async fn an_old_level_tier_records_the_lineage_refusal_as_a_shortfall_and_no_override() {
        let tier = || ReportingTier {
            level: vtop_meta::PROMOTE_UNPROVEN_FEATURE_LEVEL - 1,
            predates_levels: false,
            proposals: std::sync::Mutex::new(Vec::new()),
        };
        let (result, proposals) = report_to(
            tier(),
            vtop_meta::PromotionOutcome::Refused {
                reason: vtop_meta::PromotionRefusal::LineageUnproven,
            },
        )
        .await;
        assert_eq!(result, Ok(()));
        assert_eq!(proposals.len(), 2, "{proposals:?}");
        let (first_id, _) = reported_outcome(&proposals[0]);
        let (second_id, second) = reported_outcome(&proposals[1]);
        assert_eq!(
            second,
            vtop_meta::PromotionOutcome::Refused {
                reason: vtop_meta::PromotionRefusal::QuorumUnavailable,
            }
        );
        assert_eq!(first_id, second_id);

        let attested = vtop_meta::PromotionOutcome::Established {
            boundary_offset: Some(100),
            sealed_prefix_end: None,
            quorum: vec![vtop_meta::QuorumAnswer {
                node_uuid: Uuid::from_u128(1),
                offset: 100,
                lineage: Some(vtop_meta::AnswerLineage::Unknown),
            }],
            votes: 1,
            required: 1,
            attestation: Some(attestation_naming(1)),
        };
        let (result, proposals) = report_to(tier(), attested).await;
        assert!(
            matches!(result, Err(ReportFailure::Refused(_))),
            "{result:?}"
        );
        assert_eq!(proposals.len(), 1, "no older form is tried: {proposals:?}");
    }

    /// #577: at the verdicts' level the report is recorded as it was made,
    /// in one proposal - the fallback is for a refusal, not a habit.
    #[tokio::test]
    async fn a_tier_at_the_verdicts_level_records_them() {
        let (result, proposals) = report_to(
            ReportingTier {
                level: vtop_meta::LINEAGE_VERDICTS_FEATURE_LEVEL,
                predates_levels: false,
                proposals: std::sync::Mutex::new(Vec::new()),
            },
            outcome_with_an_unknown_answer(),
        )
        .await;
        assert_eq!(result, Ok(()));
        assert_eq!(proposals.len(), 1);
        assert_eq!(
            reported_outcome(&proposals[0]).1,
            outcome_with_an_unknown_answer()
        );
    }

    fn unused() -> vtop_meta::transport::TransportError {
        vtop_meta::transport::TransportError::Protocol("not served by this fake".into())
    }

    /// A metadata tier whose range is leased to `holder` at `epoch`. It
    /// records every release it is asked for and refuses one above `level`
    /// with the gate's `FeatureNotEnabled`, as a tier below that level does.
    struct ReleasingTier {
        level: u32,
        holder: Uuid,
        epoch: u64,
        proposals: std::sync::Mutex<Vec<MetadataCommand>>,
    }

    #[async_trait::async_trait]
    impl vtop_meta::AdminHandler for ReleasingTier {
        async fn status(
            &self,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::AdminStatusResponse> {
            Ok(vtop_meta::transport::stub_status(vtop_meta::MetaNodeId(1)))
        }
        async fn propose(
            &self,
            command: MetadataCommand,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::transport::AdminProposeResponse>
        {
            self.proposals.lock().unwrap().push(command.clone());
            let needed = command.feature_level();
            if needed > self.level {
                return Err(vtop_meta::transport::TransportError::Protocol(
                    vtop_meta::ConsensusError::FeatureNotEnabled {
                        needed,
                        enabled: self.level,
                    }
                    .to_string(),
                ));
            }
            Ok(vtop_meta::transport::AdminProposeResponse {
                log_id: vtop_meta::transport::WireLogId { term: 1, index: 1 },
                response: MetadataResponse::Ack { generation: 2 },
            })
        }
        async fn init(
            &self,
            _members: Vec<u64>,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::transport::AdminMembershipResponse>
        {
            Err(unused())
        }
        async fn add_learner(
            &self,
            _node_id: u64,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::transport::AdminMembershipResponse>
        {
            Err(unused())
        }
        async fn change_membership(
            &self,
            _voters: Vec<u64>,
            _retain: bool,
        ) -> vtop_meta::transport::TransportResult<vtop_meta::transport::AdminMembershipResponse>
        {
            Err(unused())
        }
        async fn read_range_lease(
            &self,
            _request: vtop_meta::AdminReadRangeLeaseRequest,
        ) -> vtop_meta::transport::TransportResult<AdminReadRangeLeaseResponse> {
            Ok(AdminReadRangeLeaseResponse {
                found: true,
                range_generation: 1,
                fencing_epoch: self.epoch,
                lease: Some(AdminLeaseView {
                    holder_node_uuid: self.holder,
                    fencing_epoch: self.epoch,
                    expires_at_ms: Some(i64::MAX),
                }),
                read_at_applied_index: 1,
            })
        }
        async fn read_segment_placement(
            &self,
            _request: vtop_meta::transport::AdminReadSegmentPlacementRequest,
        ) -> vtop_meta::transport::TransportResult<
            vtop_meta::transport::AdminReadSegmentPlacementResponse,
        > {
            Err(unused())
        }
    }

    /// A self-signed leaf naming `common_name`, valid for `localhost`.
    fn leaf(
        common_name: &str,
    ) -> (
        rustls::pki_types::CertificateDer<'static>,
        rustls::pki_types::PrivatePkcs8KeyDer<'static>,
    ) {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params.distinguished_name = rcgen::DistinguishedName::new();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, common_name);
        let cert = params.self_signed(&key).unwrap();
        (
            cert.der().clone(),
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()),
        )
    }

    /// An admin endpoint over mTLS in front of `tier`, under `authorizer`,
    /// and a client for each of `clients` (certificate common names).
    async fn tls_admin(
        tier: Arc<ReleasingTier>,
        authorizer: vtop_meta::transport::AdminAuthorizer,
        clients: &[&str],
    ) -> (Vec<AdminClient>, tokio::task::JoinHandle<()>) {
        let server = leaf("1");
        let clients: Vec<_> = clients.iter().map(|name| leaf(name)).collect();
        let mut server_roots = rustls::RootCertStore::empty();
        for (cert, _) in &clients {
            server_roots.add(cert.clone()).unwrap();
        }
        let material = vtop_meta::TlsMaterial {
            certificate_chain: vec![server.0.clone()],
            private_key: server.1.clone_key().into(),
            trust_roots: server_roots,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let admin = vtop_meta::AdminServer::with_authorization(
            material,
            tier as Arc<dyn vtop_meta::AdminHandler>,
            authorizer,
        )
        .unwrap();
        let serving = tokio::spawn(async move {
            let _ = admin.serve(listener).await;
        });
        let clients = clients
            .into_iter()
            .map(|(cert, key)| {
                let mut roots = rustls::RootCertStore::empty();
                roots.add(server.0.clone()).unwrap();
                AdminClient::with_candidates(
                    vtop_meta::TlsMaterial {
                        certificate_chain: vec![cert],
                        private_key: key.into(),
                        trust_roots: roots,
                    },
                    vec![vtop_meta::AdminCandidate {
                        node_id: Some(vtop_meta::MetaNodeId(1)),
                        endpoint,
                        host: None,
                        server_name: "localhost".to_owned(),
                        plaintext: false,
                    }],
                )
                .unwrap()
            })
            .collect();
        (clients, serving)
    }

    /// #732: under an enforcing admin policy (no operators, so only node
    /// certificates), a data node's shutdown hands its range back AT ONCE,
    /// with the release that names it as the holder. Before, its only
    /// release was the holder-less one, which the policy refused as an
    /// operator's, and the lease lapsed on its deadline. Another node's
    /// certificate is still refused that release, and never reaches
    /// metadata.
    #[tokio::test]
    async fn under_an_enforcing_policy_a_shutdown_releases_the_nodes_own_lease_at_once() {
        let node = Uuid::from_u128(0xa1);
        let other = Uuid::from_u128(0xb2);
        let tier = Arc::new(ReleasingTier {
            level: vtop_meta::HOLDER_RELEASE_FEATURE_LEVEL,
            holder: node,
            epoch: 3,
            proposals: std::sync::Mutex::new(Vec::new()),
        });
        let (mut clients, serving) = tls_admin(
            Arc::clone(&tier),
            vtop_meta::transport::AdminAuthorizer::with_operators([]),
            &[&node.to_string(), &other.to_string()],
        )
        .await;
        let intruder = clients.pop().unwrap();
        let publisher = Arc::new(Recorder::default());
        let mut agent = LeaseAgent::new(
            clients.pop().unwrap(),
            LeaseAgentConfig::default(),
            node,
            Uuid::from_u128(20),
            Uuid::from_u128(21),
            Arc::clone(&publisher) as Arc<dyn LeasePublisher>,
            None,
        )
        .unwrap();
        agent.state = LeaseState::Held { fencing_epoch: 3 };

        let started = std::time::Instant::now();
        agent.release().await;
        let took = started.elapsed();
        assert!(
            took < Duration::from_secs(2),
            "the release took {took:?}; it must not wait out anything"
        );
        let proposals = tier.proposals.lock().unwrap().clone();
        assert_eq!(
            proposals.len(),
            1,
            "exactly one release reached metadata past the policy: {proposals:?}"
        );
        assert!(
            matches!(
                &proposals[0],
                MetadataCommand::ReleaseRangeLeaseAsHolder {
                    holder_node_uuid,
                    expected_fencing_epoch: 3,
                    ..
                } if *holder_node_uuid == node
            ),
            "{proposals:?}"
        );
        assert_eq!(*publisher.demoted.lock().unwrap(), vec![3]);

        let refused = intruder
            .propose(MetadataCommand::ReleaseRangeLeaseAsHolder {
                env: envelope(),
                topic_uuid: Uuid::from_u128(20),
                range_uuid: Uuid::from_u128(21),
                holder_node_uuid: node,
                expected_fencing_epoch: 3,
            })
            .await
            .unwrap_err()
            .to_string();
        assert!(refused.contains("unauthorized"), "{refused}");
        assert_eq!(
            tier.proposals.lock().unwrap().len(),
            1,
            "another node's release of this lease never reaches metadata"
        );
        serving.abort();
    }

    /// A tier whose range `holder` leases at epoch 4, and `node`'s client.
    async fn leased_to(
        holder: Uuid,
        node: Uuid,
    ) -> (AdminClient, Arc<ReleasingTier>, tokio::task::JoinHandle<()>) {
        let tier = Arc::new(ReleasingTier {
            level: vtop_meta::HOLDER_RELEASE_FEATURE_LEVEL,
            holder,
            epoch: 4,
            proposals: std::sync::Mutex::new(Vec::new()),
        });
        let (mut clients, serving) = tls_admin(
            Arc::clone(&tier),
            vtop_meta::transport::AdminAuthorizer::permissive(),
            &[&node.to_string()],
        )
        .await;
        (clients.pop().unwrap(), tier, serving)
    }

    /// R8: an agent that finds a rival holding the range tells its publisher
    /// who that is before the demotion that makes a following candidate serve
    /// the rival's epoch, whether or not it held the range itself. In the
    /// other order, or without it, the follower would take a write at that
    /// epoch from any member of the replica set. It asks metadata for nothing.
    #[tokio::test]
    async fn a_waiting_agent_names_the_holder_before_it_serves_the_holders_epoch() {
        let node = Uuid::from_u128(0xa1);
        let rival = Uuid::from_u128(0xb2);
        for (held, own_demotion) in [(None, None), (Some(3), Some(("demote", 3, None)))] {
            let (admin, tier, serving) = leased_to(rival, node).await;
            let publisher = Arc::new(Recorder::default());
            let mut agent = LeaseAgent::new(
                admin,
                LeaseAgentConfig::default(),
                node,
                Uuid::from_u128(20),
                Uuid::from_u128(21),
                Arc::clone(&publisher) as Arc<dyn LeasePublisher>,
                None,
            )
            .unwrap();
            if let Some(fencing_epoch) = held {
                agent.state = LeaseState::Held { fencing_epoch };
            }
            agent.step().await.unwrap();
            let expected: Vec<_> = [("holder", 4, Some(rival))]
                .into_iter()
                .chain(own_demotion)
                .chain([("demote", 4, None)])
                .collect();
            assert_eq!(
                *publisher.calls.lock().unwrap(),
                expected,
                "after holding {held:?}"
            );
            assert!(tier.proposals.lock().unwrap().is_empty());
            serving.abort();
        }
    }

    /// R8, the same for a static follower, whose reader is the lease watcher:
    /// on every poll the holder first, then the epoch.
    #[tokio::test]
    async fn a_lease_watcher_names_the_holder_before_it_serves_the_holders_epoch() {
        let leader = Uuid::from_u128(0xb2);
        let (admin, _tier, serving) = leased_to(leader, Uuid::from_u128(0xa1)).await;
        let publisher = Arc::new(Recorder::default());
        let watcher = crate::lease_watcher::LeaseWatcher::new(
            admin,
            Uuid::from_u128(20),
            Uuid::from_u128(21),
            crate::lease_watcher::LeaseWatcherConfig {
                poll_interval: Duration::from_millis(10),
                request_timeout: Duration::from_secs(5),
            },
            Arc::clone(&publisher) as Arc<dyn LeasePublisher>,
            None,
        )
        .unwrap();
        let (_shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
        let watching = tokio::spawn(watcher.run(shutdown_rx));
        let until = std::time::Instant::now() + Duration::from_secs(10);
        while publisher.calls.lock().unwrap().len() < 4 {
            assert!(
                std::time::Instant::now() < until,
                "the watcher published {:?}",
                publisher.calls.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        watching.abort();
        let poll = [("holder", 4, Some(leader)), ("promote", 4, None)];
        assert_eq!(
            publisher.calls.lock().unwrap()[..4],
            [poll, poll].concat()[..]
        );
        serving.abort();
    }

    /// Metadata that answers a read of the lease or not, by the time since the
    /// test began, and keeps the time of each.
    struct FlakyMetadata {
        began: tokio::time::Instant,
        answer: fn(Duration) -> Option<AdminReadRangeLeaseResponse>,
        /// Whether a read made at this time gets no reply at all.
        hangs: fn(Duration) -> bool,
        /// Every read, the looks among them.
        reads: std::sync::Mutex<Vec<Duration>>,
        looks: std::sync::Mutex<Vec<Duration>>,
        proposals: std::sync::Mutex<Vec<Duration>>,
        leader_without_address: std::sync::Mutex<Option<vtop_meta::MetaNodeId>>,
    }

    #[async_trait::async_trait]
    impl LeaseMetadata for FlakyMetadata {
        fn leader_without_address(&self) -> Option<vtop_meta::MetaNodeId> {
            *self.leader_without_address.lock().unwrap()
        }
        async fn propose(
            &self,
            _: MetadataCommand,
        ) -> TransportResult<vtop_meta::AdminProposeResponse> {
            self.proposals.lock().unwrap().push(self.began.elapsed());
            Err(unused())
        }
        async fn read_range_lease(
            &self,
            _: Uuid,
            _: Uuid,
        ) -> TransportResult<AdminReadRangeLeaseResponse> {
            let now = self.began.elapsed();
            self.reads.lock().unwrap().push(now);
            if (self.hangs)(now) {
                std::future::pending::<()>().await;
            }
            (self.answer)(now).ok_or_else(|| {
                vtop_meta::transport::TransportError::Protocol("not enough for a quorum".to_owned())
            })
        }
        async fn look_at_range_lease(
            &self,
            topic: Uuid,
            range: Uuid,
        ) -> TransportResult<AdminReadRangeLeaseResponse> {
            self.looks.lock().unwrap().push(self.began.elapsed());
            self.read_range_lease(topic, range).await
        }
        async fn read_range_replica_set(
            &self,
            _: Uuid,
            _: Uuid,
        ) -> TransportResult<Option<AdminReadRangeReplicaSetResponse>> {
            Err(unused())
        }
        async fn read_promotion_attestation(
            &self,
            _: Uuid,
            _: Uuid,
        ) -> TransportResult<AdminReadPromotionAttestationResponse> {
            Err(unused())
        }
        async fn read_range_replica_positions(
            &self,
            _: Uuid,
            _: Uuid,
        ) -> TransportResult<Option<RangeReplicaPositionsRecord>> {
            Err(unused())
        }
        async fn read_range_transitions(
            &self,
            _: Uuid,
            _: Uuid,
            _: u64,
            _: u16,
        ) -> TransportResult<vtop_meta::AdminReadRangeTransitionsResponse> {
            Err(unused())
        }
    }

    const POLL: Duration = Duration::from_secs(2);
    const THIS_NODE: Uuid = Uuid::from_u128(0xa1);

    /// The range, held by another node at epoch 4.
    fn led_by_a_rival() -> AdminReadRangeLeaseResponse {
        view(held_by(Uuid::from_u128(0xb2), None))
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Reads {
        /// A candidate that does not hold the lease.
        Candidate,
        /// The same agent while it holds it.
        Holder,
        /// The same, past the end of the lease as this node knows it.
        LapsedHolder,
        /// A holder whose leader could not be built.
        StandsDown,
        /// A node with `role: follower`.
        Watcher,
    }

    /// [`run_for`], for a test that asks only about the reads.
    async fn reads_in(
        time: Duration,
        who: Reads,
        answer: fn(Duration) -> Option<AdminReadRangeLeaseResponse>,
    ) -> (Vec<Duration>, Arc<Recorder>) {
        let (metadata, publisher) = run_for(time, who, answer).await;
        let reads = metadata.reads.lock().unwrap().clone();
        (reads, publisher)
    }

    /// Runs `who` for `time`. Returns what it asked metadata for and what it
    /// published.
    async fn run_for(
        time: Duration,
        who: Reads,
        answer: fn(Duration) -> Option<AdminReadRangeLeaseResponse>,
    ) -> (Arc<FlakyMetadata>, Arc<Recorder>) {
        let started = start(who, answer, |_| false);
        tokio::time::sleep(time).await;
        started.running.abort();
        (started.metadata, started.publisher)
    }

    struct Started {
        metadata: Arc<FlakyMetadata>,
        publisher: Arc<Recorder>,
        stop: tokio::sync::watch::Sender<bool>,
        running: tokio::task::JoinHandle<()>,
    }

    /// Starts `who`, with [`POLL`] as its interval.
    fn start(
        who: Reads,
        answer: fn(Duration) -> Option<AdminReadRangeLeaseResponse>,
        hangs: fn(Duration) -> bool,
    ) -> Started {
        let metadata = Arc::new(FlakyMetadata {
            began: tokio::time::Instant::now(),
            answer,
            hangs,
            reads: Default::default(),
            looks: Default::default(),
            proposals: Default::default(),
            leader_without_address: Default::default(),
        });
        let publisher = Arc::new(Recorder::default());
        let admin = Arc::clone(&metadata) as Arc<dyn LeaseMetadata>;
        let publishes = Arc::clone(&publisher) as Arc<dyn LeasePublisher>;
        let (topic, range) = (Uuid::from_u128(20), Uuid::from_u128(21));
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let running = if who == Reads::Watcher {
            let config = crate::lease_watcher::LeaseWatcherConfig {
                poll_interval: POLL,
                request_timeout: Duration::from_secs(15),
            };
            let watcher = crate::lease_watcher::LeaseWatcher::over(
                admin, topic, range, config, publishes, None,
            );
            tokio::spawn(watcher.unwrap().run(stopped))
        } else {
            let config = LeaseAgentConfig {
                poll_interval: POLL,
                ..LeaseAgentConfig::default()
            };
            let agent = LeaseAgent::over(admin, config, THIS_NODE, topic, range, publishes, None);
            let mut agent = agent.unwrap();
            if who == Reads::Holder {
                agent.state = LeaseState::Held { fencing_epoch: 5 };
                agent.observed_rival = Some(4);
            }
            if who == Reads::StandsDown {
                agent.state = LeaseState::Held { fencing_epoch: 5 };
                let order = Arc::new(StandDownSignal::new());
                order.raise();
                agent = agent.with_stand_down(order);
            }
            if who == Reads::LapsedHolder {
                agent.state = LeaseState::Held { fencing_epoch: 5 };
                agent.held_until = Some(HeldUntil::Read {
                    wall_ms: now_ms() - 1,
                });
                // The reads that failed while the lease ran out.
                agent.failed_reads = 5;
            }
            tokio::spawn(agent.run(stopped))
        };
        Started {
            metadata,
            publisher,
            stop,
            running,
        }
    }

    /// Runs `who` for `time` without a metadata leader it could ask. `leads`
    /// says who that is at each time, and `answer` when there is one after all.
    /// Returns the log.
    fn logged_without_a_leader(
        time: Duration,
        who: Reads,
        leads: fn(u64) -> Option<u64>,
        answer: fn(Duration) -> Option<AdminReadRangeLeaseResponse>,
    ) -> String {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let run = async {
            let started = start(who, answer, |_| false);
            for second in 0..time.as_secs() {
                *started.metadata.leader_without_address.lock().unwrap() =
                    leads(second).map(vtop_meta::MetaNodeId);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            started.running.abort();
            let reads = started.metadata.reads.lock().unwrap().len() as u64;
            assert!(reads >= time.as_secs() / 2, "{who:?}: {reads} reads");
        };
        crate::data_node::stream_wait_tests::capture_logs(|| runtime.block_on(run)).1
    }

    /// The nodes that the lines about a leader without an address name.
    fn leaders_said(logs: &str) -> Vec<u64> {
        logs.lines()
            .filter(|line| line.contains("lease.admin_peers has no entry for it"))
            .map(|line| {
                assert!(line.contains("\"level\":\"WARN\""), "{line}");
                let named = line.split("the metadata leader is node ").nth(1);
                let id = named.and_then(|rest| rest.split(',').next());
                id.expect("it names the leader").parse().unwrap()
            })
            .collect()
    }

    /// A metadata leader without an address here is said at once and then once
    /// a minute, by a candidate and by a follower, and the line that every
    /// failed round writes otherwise is not.
    #[test]
    fn a_metadata_leader_without_an_address_is_said_once_a_minute() {
        let time = Duration::from_secs(119);
        for who in [Reads::Candidate, Reads::Watcher] {
            let logs = logged_without_a_leader(time, who, |_| Some(3), |_| None);
            assert_eq!(leaders_said(&logs), [3, 3], "{who:?}: {logs}");
            assert!(!logs.contains("round failed"), "{who:?}: {logs}");

            // Any other failure is still said in every round.
            let logs = logged_without_a_leader(time, who, |_| None, |_| None);
            assert!(
                logs.matches("round failed").count() >= 59,
                "{who:?}: {logs}"
            );
            assert!(!logs.contains("lease.admin_peers"), "{who:?}: {logs}");
        }
    }

    /// When another voter without an address leads, the line names that one at
    /// once.
    #[test]
    fn another_metadata_leader_without_an_address_is_said_at_once() {
        for who in [Reads::Candidate, Reads::Watcher] {
            let leads = |second: u64| Some(if (15..30).contains(&second) { 4 } else { 3 });
            let logs = logged_without_a_leader(Duration::from_secs(45), who, leads, |_| None);
            assert_eq!(leaders_said(&logs), [3, 4, 3], "{who:?}: {logs}");
        }
    }

    /// After a round that metadata served, the next one without a leader's
    /// address is said at once.
    #[test]
    fn a_metadata_leader_without_an_address_is_said_again_after_an_answer() {
        for who in [Reads::Candidate, Reads::Watcher] {
            let answer = |now: Duration| {
                let served = (15..30).contains(&now.as_secs());
                served.then(led_by_a_rival)
            };
            let time = Duration::from_secs(45);
            let logs = logged_without_a_leader(time, who, |_| Some(3), answer);
            assert_eq!(leaders_said(&logs), [3, 3], "{who:?}: {logs}");
        }
    }

    fn gaps(reads: &[Duration]) -> Vec<Duration> {
        reads.windows(2).map(|pair| pair[1] - pair[0]).collect()
    }

    /// Timers fire on whole milliseconds, up to one late.
    const TICK: Duration = Duration::from_millis(2);

    /// One read that metadata does not answer made a follower refuse its
    /// leader's writes for a whole poll interval (#727). It reads again within
    /// [`FIRST_RETRY`], and takes writes again.
    #[tokio::test(start_paused = true)]
    async fn a_follower_that_missed_one_answer_reads_the_lease_again_at_once() {
        for who in [Reads::Candidate, Reads::Watcher] {
            let (reads, publisher) = reads_in(Duration::from_secs(5), who, |at| {
                (at < POLL / 2 || at > POLL + TICK).then(led_by_a_rival)
            })
            .await;
            let gaps = gaps(&reads);
            assert_eq!(gaps.len(), 3, "{who:?}: {reads:?}");
            assert!(
                gaps[0] >= POLL && gaps[0] <= POLL + TICK,
                "{who:?}: {gaps:?}"
            );
            assert!(
                gaps[1] >= FIRST_RETRY / 2 && gaps[1] <= FIRST_RETRY + TICK,
                "{who:?}: the read after the one that failed: {gaps:?}"
            );
            // A candidate's next round is due when it was before.
            let next = match who {
                Reads::Candidate => gaps[1] + gaps[2],
                _ => gaps[2],
            };
            assert!(
                next >= POLL && next <= POLL + TICK,
                "{who:?}: and then as before: {gaps:?}"
            );
            assert_eq!(*publisher.suspended.lock().unwrap(), [4], "{who:?}");
            let holders = publisher.calls.lock().unwrap();
            let named = holders.iter().filter(|call| call.0 == "holder").count();
            assert_eq!(named, 3, "{who:?}: every answer is published: {holders:?}");
        }
    }

    /// Whether `who` has read by `time` that the rival leads, and says so to its
    /// replica: from then on it takes the rival's writes.
    async fn follows_the_rival_by(
        time: Duration,
        who: Reads,
        answer: fn(Duration) -> Option<AdminReadRangeLeaseResponse>,
    ) -> bool {
        let (_, publisher) = reads_in(time, who, answer).await;
        let adopts = if who == Reads::Watcher {
            "promote"
        } else {
            "demote"
        };
        let calls = publisher.calls.lock().unwrap();
        calls.ends_with(&[
            ("holder", 4, Some(Uuid::from_u128(0xb2))),
            (adopts, 4, None),
        ])
    }

    /// A follower that starts while metadata does not answer has no grant yet,
    /// so it refuses its leader's writes until its first answer (#727).
    #[tokio::test(start_paused = true)]
    async fn a_follower_that_starts_without_an_answer_asks_again_at_once() {
        for who in [Reads::Candidate, Reads::Watcher] {
            let follows = follows_the_rival_by(FIRST_RETRY + TICK * 2, who, |at| {
                (at > TICK).then(led_by_a_rival)
            });
            assert!(follows.await, "{who:?}");
        }
    }

    /// The same for one that read that nobody leads, when the read that would
    /// have named the new leader fails.
    #[tokio::test(start_paused = true)]
    async fn a_follower_that_knew_no_leader_asks_again_at_once() {
        for who in [Reads::Candidate, Reads::Watcher] {
            let follows = follows_the_rival_by(POLL + FIRST_RETRY + TICK * 3, who, |at| {
                if at < POLL / 2 {
                    Some(view(None))
                } else {
                    (at > POLL + TICK).then(led_by_a_rival)
                }
            });
            assert!(follows.await, "{who:?}");
        }
    }

    /// A look can find the lease free. The node campaigns for it in its next
    /// round, when it would have without the look, and not at once.
    #[tokio::test(start_paused = true)]
    async fn a_candidate_that_looked_campaigns_when_it_would_have_anyway() {
        type Answer = fn(Duration) -> Option<AdminReadRangeLeaseResponse>;
        let one_lost: Answer = |at| (at > TICK).then(|| view(None));
        let an_outage: Answer = |at| (at > POLL * 5 / 2).then(|| view(None));
        for (answer, rounds, reads) in [(one_lost, 1, 3), (an_outage, 3, 7)] {
            let due = POLL * rounds;
            let (metadata, _) = run_for(due + TICK * 4, Reads::Candidate, answer).await;
            assert_eq!(metadata.reads.lock().unwrap().len(), reads);
            let campaigned = metadata.proposals.lock().unwrap()[0];
            assert!(
                campaigned >= due && campaigned <= due + TICK * rounds,
                "{campaigned:?} and not {due:?}"
            );
        }
    }

    /// A look that metadata leaves hanging is given up when the next round is
    /// due.
    #[tokio::test(start_paused = true)]
    async fn a_look_that_hangs_does_not_delay_the_next_round() {
        let started = start(
            Reads::Candidate,
            |at| (at > TICK).then(led_by_a_rival),
            |at| at > TICK && at < POLL - TICK,
        );
        tokio::time::sleep(POLL + TICK * 2).await;
        started.running.abort();
        let reads = started.metadata.reads.lock().unwrap().clone();
        assert_eq!(reads.len(), 3, "{reads:?}");
        assert!(reads[1] <= FIRST_RETRY + TICK, "{reads:?}");
        assert!(reads[2] <= POLL + TICK, "{reads:?}");
        assert_eq!(*started.publisher.demoted.lock().unwrap(), [4]);
    }

    /// A look that finds this node's own lease leaves it to the next round, a
    /// lease to renew as well as one an operator gave.
    #[tokio::test(start_paused = true)]
    async fn a_look_does_nothing_about_this_nodes_own_lease() {
        type Answer = fn(Duration) -> Option<AdminReadRangeLeaseResponse>;
        let for_good: Answer = |at| (at > TICK).then(|| view(held_by(THIS_NODE, None)));
        let expiring: Answer = |at| {
            let until = now_ms() + 60_000;
            (at > TICK).then(|| view(held_by(THIS_NODE, Some(until))))
        };
        for answer in [for_good, expiring] {
            let (metadata, publisher) = run_for(POLL - TICK, Reads::Candidate, answer).await;
            assert_eq!(metadata.reads.lock().unwrap().len(), 2);
            assert!(metadata.proposals.lock().unwrap().is_empty());
            assert!(publisher.calls.lock().unwrap().is_empty());
        }
    }

    /// A node that is told to stop does not wait for a look.
    #[tokio::test(start_paused = true)]
    async fn a_stop_ends_a_look() {
        let began = tokio::time::Instant::now();
        let started = start(
            Reads::Candidate,
            |at| (at > TICK).then(led_by_a_rival),
            |at| at > TICK && at < FIRST_RETRY * 2,
        );
        let stop_at = FIRST_RETRY * 3;
        tokio::time::sleep(stop_at).await;
        started.stop.send(true).unwrap();
        started.running.await.unwrap();
        assert!(began.elapsed() <= stop_at + TICK, "{:?}", began.elapsed());
        // The first round's, the look's and the one a stop makes.
        assert_eq!(started.metadata.reads.lock().unwrap().len(), 3);
    }

    /// A holder that cannot reach metadata until its lease is over is a node
    /// that knows no leader from then on, and looks for one. The reads that
    /// failed before do not use up its short waits.
    #[tokio::test(start_paused = true)]
    async fn a_holder_whose_lease_ran_out_looks_for_the_next_leader() {
        let (reads, publisher) = reads_in(POLL - TICK, Reads::LapsedHolder, |_| None).await;
        assert_eq!(*publisher.demoted.lock().unwrap(), [5]);
        let gaps = gaps(&reads);
        assert_eq!(gaps.len(), 3, "{gaps:?}");
        assert!(gaps[0] <= FIRST_RETRY + TICK, "{gaps:?}");
    }

    /// Whether `who` had `done` its part when it was about to log the first line
    /// with `text` in it. Until then the log takes no more, as a full pipe.
    fn before_the_line(
        text: &'static str,
        who: Reads,
        answer: fn(Duration) -> Option<AdminReadRangeLeaseResponse>,
        done: fn(&FlakyMetadata, &Recorder) -> bool,
    ) -> bool {
        use std::sync::mpsc;
        use tracing_subscriber::layer::SubscriberExt;

        #[derive(Clone)]
        struct FullPipe {
            text: &'static str,
            full: mpsc::Sender<()>,
            read_on: Arc<std::sync::Mutex<mpsc::Receiver<()>>>,
        }
        impl std::io::Write for FullPipe {
            fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
                if String::from_utf8_lossy(line).contains(self.text) {
                    let _ = self.full.send(());
                    // Until the other end is dropped, and then at once.
                    let _ = self.read_on.lock().unwrap().recv();
                }
                Ok(line.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let (full, is_full) = mpsc::channel();
        let (reader, read_on) = mpsc::channel();
        let read_on = Arc::new(std::sync::Mutex::new(read_on));
        let pipe = FullPipe {
            text,
            full,
            read_on,
        };
        let (tell, told) = mpsc::channel();
        // On a thread of its own: the write holds up the whole runtime.
        let node = std::thread::spawn(move || {
            crate::test_logs::keep_every_line_capturable();
            let writer = move || pipe.clone();
            let logs =
                vtop_observe::logging::log_layer_with_writer("info", None, false, false, writer);
            let _logs = tracing::subscriber::set_default(tracing_subscriber::registry().with(logs));
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .unwrap();
            runtime.block_on(async {
                let started = start(who, answer, |_| false);
                let seen = (
                    Arc::clone(&started.metadata),
                    Arc::clone(&started.publisher),
                );
                tell.send(seen).unwrap();
                tokio::time::sleep(POLL * 3).await;
                started.running.abort();
            });
        });
        let (metadata, publisher) = told.recv().unwrap();
        let logged = is_full.recv_timeout(Duration::from_secs(30));
        let done = done(&metadata, &publisher);
        drop(reader);
        node.join().unwrap();
        logged.expect("no such line");
        done
    }

    /// A write to a full stderr waits for whoever reads it, for as long as that
    /// takes. So a node stops serving first and says so after.
    #[test]
    fn a_node_stops_serving_before_it_says_so() {
        type Answer = fn(Duration) -> Option<AdminReadRangeLeaseResponse>;
        // The lease ran out, and metadata does not answer.
        assert!(
            before_the_line(
                " WARN ",
                Reads::LapsedHolder,
                |_| None,
                |_, seen| { *seen.demoted.lock().unwrap() == [5] }
            ),
            "a holder"
        );
        // The rival leads, and then metadata does not answer.
        let once: Answer = |at| (at < POLL / 2).then(led_by_a_rival);
        for who in [Reads::Candidate, Reads::Watcher] {
            assert!(
                before_the_line(" WARN ", who, once, |_, seen| {
                    *seen.suspended.lock().unwrap() == [4]
                }),
                "{who:?}"
            );
        }
        // The rival is the first leader this follower hears of.
        assert!(
            before_the_line(
                "follower adopting",
                Reads::Watcher,
                |_| Some(led_by_a_rival()),
                |_, seen| { seen.promoted.lock().unwrap().len() == 1 }
            ),
            "a follower that learns of a new epoch"
        );
        // A leader that could not be built. The fake answers no release, so the
        // next round hands the lease back once more.
        let ours: Answer = |_| Some(view(held_by(THIS_NODE, None)));
        assert!(
            before_the_line(" WARN ", Reads::StandsDown, ours, |metadata, seen| {
                metadata.proposals.lock().unwrap().len() == 1
                    && *seen.demoted.lock().unwrap() == [4]
            }),
            "a node that stands down"
        );
        assert!(
            before_the_line(
                "metadata still names this node",
                Reads::StandsDown,
                ours,
                |metadata, _| metadata.proposals.lock().unwrap().len() == 2
            ),
            "a node that has to hand the lease back again"
        );
        // The rival led, and nobody does now.
        let released: Answer = |at| {
            Some(if at < POLL / 2 {
                led_by_a_rival()
            } else {
                view(None)
            })
        };
        assert!(
            before_the_line(
                "range lease released",
                Reads::Watcher,
                released,
                |_, seen| { *seen.demoted.lock().unwrap() == [4] }
            ),
            "a follower whose leader gave the range back"
        );
    }

    /// Metadata that answers now and then, in the rhythms that make the most of
    /// the short waits.
    #[tokio::test(start_paused = true)]
    async fn metadata_that_answers_now_and_then_is_not_asked_much_more() {
        type Answer = fn(Duration) -> Option<AdminReadRangeLeaseResponse>;
        let every_other_round: Answer = |at| (at.as_millis() % 4_000 >= 1_900).then(led_by_a_rival);
        let looks_only: Answer = |at| (at.as_millis() % 2_000 >= 60).then(led_by_a_rival);
        for who in [Reads::Candidate, Reads::Watcher] {
            for answer in [every_other_round, looks_only] {
                let (reads, _) = reads_in(Duration::from_secs(40), who, answer).await;
                // 21 without the short waits.
                assert!(reads.len() <= 57, "{who:?}: {} reads", reads.len());
            }
        }
    }

    /// The reads after a short wait are looks, which the metadata client does
    /// not count, and no other read is one: a client whose failures all went
    /// uncounted would never slow down.
    #[tokio::test(start_paused = true)]
    async fn only_the_reads_after_a_short_wait_are_looks() {
        for who in [Reads::Candidate, Reads::Watcher] {
            let (metadata, _) = run_for(Duration::from_secs(9), who, |at| {
                (at < POLL / 2).then(led_by_a_rival)
            })
            .await;
            let reads = metadata.reads.lock().unwrap().clone();
            // One with an answer, one that failed, and three looks.
            assert!(reads.len() > 6, "{who:?}: {reads:?}");
            assert_eq!(*metadata.looks.lock().unwrap(), reads[2..5], "{who:?}");
        }
    }

    /// A metadata voter that does not lead, and knows of nobody who does.
    struct NotTheLeader;

    #[async_trait::async_trait]
    impl vtop_meta::AdminHandler for NotTheLeader {
        async fn status(&self) -> TransportResult<vtop_meta::AdminStatusResponse> {
            Err(unused())
        }
        async fn propose(
            &self,
            _: MetadataCommand,
        ) -> TransportResult<vtop_meta::AdminProposeResponse> {
            Err(unused())
        }
        async fn init(
            &self,
            _: Vec<u64>,
        ) -> TransportResult<vtop_meta::transport::AdminMembershipResponse> {
            Err(unused())
        }
        async fn add_learner(
            &self,
            _: u64,
        ) -> TransportResult<vtop_meta::transport::AdminMembershipResponse> {
            Err(unused())
        }
        async fn change_membership(
            &self,
            _: Vec<u64>,
            _: bool,
        ) -> TransportResult<vtop_meta::transport::AdminMembershipResponse> {
            Err(unused())
        }
        async fn read_range_lease(
            &self,
            _: vtop_meta::AdminReadRangeLeaseRequest,
        ) -> TransportResult<AdminReadRangeLeaseResponse> {
            Err(vtop_meta::transport::TransportError::NotLeader {
                message: "not the metadata leader".to_owned(),
                leader: None,
            })
        }
        async fn read_segment_placement(
            &self,
            _: vtop_meta::transport::AdminReadSegmentPlacementRequest,
        ) -> TransportResult<vtop_meta::transport::AdminReadSegmentPlacementResponse> {
            Err(unused())
        }
    }

    /// A look through the trait is a look in the real client: ten that nobody
    /// serves bring no pause. Ten reads would, of 63 s together at the least.
    #[tokio::test]
    async fn the_real_client_does_not_count_a_look() {
        let mut voters = Vec::new();
        let mut serving = Vec::new();
        for id in 1..=3 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            voters.push(vtop_meta::AdminCandidate {
                node_id: Some(vtop_meta::MetaNodeId(id)),
                endpoint: listener.local_addr().unwrap(),
                host: None,
                server_name: String::new(),
                plaintext: true,
            });
            let server = vtop_meta::AdminServer::plaintext(
                Arc::new(NotTheLeader) as Arc<dyn vtop_meta::AdminHandler>,
                vtop_meta::transport::AdminAuthorizer::permissive(),
            )
            .unwrap();
            serving.push(tokio::spawn(async move { server.serve(listener).await }));
        }
        let pace = vtop_meta::transport::VoterPace {
            longest_pause: Duration::from_secs(64),
            pause_only_after: Duration::ZERO,
            ..Default::default()
        };
        let client = AdminClient::plaintext(voters).unwrap().paced(pace);
        let metadata: Arc<dyn LeaseMetadata> = Arc::new(client);
        let looks = async {
            for _ in 0..10 {
                let looked = metadata
                    .look_at_range_lease(Uuid::from_u128(20), Uuid::from_u128(21))
                    .await;
                assert!(
                    matches!(
                        looked,
                        Err(vtop_meta::transport::TransportError::NotLeader { .. })
                    ),
                    "{looked:?}"
                );
            }
        };
        let done = tokio::time::timeout(Duration::from_secs(30), looks).await;
        for task in serving {
            task.abort();
        }
        assert!(done.is_ok(), "the client paused between looks");
    }

    /// A long outage must not turn every follower into a storm of reads: three
    /// reads more than one per poll interval, however long it lasts, and at most
    /// four in any second.
    #[tokio::test(start_paused = true)]
    async fn a_follower_reads_the_lease_three_times_more_in_a_whole_outage() {
        for who in [Reads::Candidate, Reads::Watcher] {
            let (reads, _) = reads_in(Duration::from_secs(121), who, |at| {
                (at < POLL / 2).then(led_by_a_rival)
            })
            .await;
            let gaps = gaps(&reads);
            // As before the outage, then the three short waits.
            let longest = [POLL, FIRST_RETRY, FIRST_RETRY * 2, FIRST_RETRY * 4];
            for (gap, longest) in gaps.iter().zip(longest) {
                assert!(*gap <= longest + TICK, "{who:?}: {gaps:?}");
            }
            // A candidate's rounds stay where they were, with the looks between
            // two of them.
            let next = match who {
                Reads::Candidate => gaps[1..5].iter().sum::<Duration>(),
                _ => gaps[4],
            };
            assert!(next >= POLL && next <= POLL + TICK, "{who:?}: {gaps:?}");
            assert!(
                gaps[5..].iter().all(|gap| *gap >= POLL),
                "{who:?}: {gaps:?}"
            );
            assert!(reads.len() <= 61 + 3, "{who:?}: {} reads", reads.len());
            for first in &reads {
                let second = *first..*first + Duration::from_secs(1);
                let busy = reads.iter().filter(|at| second.contains(*at)).count();
                assert!(busy <= 4, "{who:?}: {busy} reads from {first:?} on");
            }
        }
    }

    /// The node that holds the lease keeps its pace, which its settings are
    /// checked for, and so does a follower whose range metadata does not know:
    /// that is an answer.
    #[tokio::test(start_paused = true)]
    async fn a_holder_and_a_follower_that_got_an_answer_keep_their_pace() {
        let (reads, _) = reads_in(Duration::from_secs(9), Reads::Holder, |_| None).await;
        let unknown = |at: Duration| {
            Some(AdminReadRangeLeaseResponse {
                found: at < POLL / 2,
                ..led_by_a_rival()
            })
        };
        let (answered, publisher) = reads_in(Duration::from_secs(9), Reads::Watcher, unknown).await;
        assert!(!publisher.suspended.lock().unwrap().is_empty());
        for reads in [reads, answered] {
            assert_eq!(reads.len(), 5, "{reads:?}");
            assert!(gaps(&reads).iter().all(|gap| *gap >= POLL), "{reads:?}");
        }
    }

    /// The waits, at both ends of what is drawn, and the worst that metadata
    /// which answers now and then can make of them.
    #[test]
    fn the_wait_after_a_failed_read_doubles_to_the_poll_interval_and_is_spread() {
        let waits = |random| [1, 2, 3, 4, 5].map(|failed| follower_retry(failed, POLL, random));
        let ms = |waits: [u64; 5]| waits.map(Duration::from_millis);
        assert_eq!(waits(0), ms([125, 250, 500, 2_000, 2_000]));
        assert_eq!(waits(1_000), ms([250, 500, 1_000, 2_000, 2_000]));
        assert_eq!(follower_retry(u32::MAX, POLL, 0), POLL);
        // A poll interval that is as short already stays as it is set.
        for poll in [Duration::from_millis(50), FIRST_RETRY] {
            assert_eq!(follower_retry(1, poll, 0), poll);
        }

        // `failed` reads without an answer, then one with: over and over.
        for failed in 1..20 {
            let waited: Duration = (1..=failed).map(|n| follower_retry(n, POLL, 0)).sum();
            let rate = f64::from(failed + 1) / (waited + POLL).as_secs_f64();
            assert!(rate < 1.4, "{rate} reads a second after {failed} failures");
        }
    }

    /// #732: a metadata tier below the holder release's level refuses it
    /// before replicating anything, and the node releases with the
    /// holder-less form instead - which works wherever admin authorization
    /// is off, as it did before.
    #[tokio::test]
    async fn below_the_level_a_shutdown_releases_with_the_holder_less_form() {
        let node = Uuid::from_u128(0xa1);
        let tier = Arc::new(ReleasingTier {
            level: vtop_meta::HOLDER_RELEASE_FEATURE_LEVEL - 1,
            holder: node,
            epoch: 3,
            proposals: std::sync::Mutex::new(Vec::new()),
        });
        let (mut clients, serving) = tls_admin(
            Arc::clone(&tier),
            vtop_meta::transport::AdminAuthorizer::permissive(),
            &[&node.to_string()],
        )
        .await;
        let publisher = Arc::new(Recorder::default());
        let mut agent = LeaseAgent::new(
            clients.pop().unwrap(),
            LeaseAgentConfig::default(),
            node,
            Uuid::from_u128(20),
            Uuid::from_u128(21),
            Arc::clone(&publisher) as Arc<dyn LeasePublisher>,
            None,
        )
        .unwrap();
        agent.state = LeaseState::Held { fencing_epoch: 3 };
        agent.release().await;
        let proposals = tier.proposals.lock().unwrap().clone();
        assert!(
            matches!(
                proposals.as_slice(),
                [
                    MetadataCommand::ReleaseRangeLeaseAsHolder { .. },
                    MetadataCommand::ReleaseRangeLease {
                        expected_fencing_epoch: 3,
                        ..
                    },
                ]
            ),
            "{proposals:?}"
        );
        assert_eq!(*publisher.demoted.lock().unwrap(), vec![3]);
        serving.abort();
    }

    /// Review of #566: each page of the published-floor scan draws on the
    /// round's budget, and a chain longer than a round can read used to be
    /// restarted at epoch 1 every round - the scan never finished and the
    /// range never promoted. 700 transitions are three pages of 150 ms
    /// against a 400 ms round: the first round reads two and runs out, the
    /// next resumes at the third (not at 1) and finds the boundary of 77
    /// there. A different epoch starts over.
    #[tokio::test]
    async fn a_floor_scan_longer_than_a_round_resumes_where_it_stopped() {
        let handler = Arc::new(SlowChain {
            chain_len: 700,
            delay: Duration::from_millis(150),
            asked: std::sync::Mutex::new(Vec::new()),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let server = vtop_meta::AdminServer::plaintext(
            Arc::clone(&handler) as Arc<dyn vtop_meta::AdminHandler>,
            vtop_meta::transport::AdminAuthorizer::permissive(),
        )
        .unwrap();
        let serving = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        let admin = AdminClient::plaintext(vec![vtop_meta::AdminCandidate {
            node_id: Some(vtop_meta::MetaNodeId(1)),
            endpoint,
            host: None,
            server_name: String::new(),
            plaintext: true,
        }])
        .unwrap();
        let deadline = Duration::from_millis(400);
        let round = RoundClock::default();
        let source = AdminFloorSource {
            admin: Arc::new(admin),
            node_uuid: Uuid::from_u128(1),
            topic_uuid: Uuid::from_u128(20),
            range_uuid: Uuid::from_u128(21),
            round: round.clone(),
            rpc_deadline: deadline,
            scan: std::sync::Mutex::new(None),
        };

        let first = {
            let _round = round.open(deadline);
            source.read(700, None, &[]).await
        };
        assert!(
            first.is_err(),
            "three pages cannot fit one round: {first:?}"
        );
        let after_first = handler.asked.lock().unwrap().len();
        assert_eq!(
            source.newest_established(700),
            None,
            "an unfinished scan names no newest promotion (#636 review)"
        );

        let second = {
            let _round = round.open(deadline);
            source.read(700, None, &[]).await
        };
        assert_eq!(
            second,
            Ok(Some(77)),
            "the resumed scan finds epoch 600's boundary"
        );
        let resumed = handler.asked.lock().unwrap()[after_first..].to_vec();
        assert_eq!(
            resumed.first(),
            Some(&513),
            "the second round resumes at the page the first could not finish: {resumed:?}"
        );
        assert!(!resumed.contains(&1), "{resumed:?}");
        assert_eq!(
            source.newest_established(700),
            Some(EstablishedPromotion {
                epoch: 600,
                holder: Uuid::from_u128(1),
                attested: false,
            }),
            "the finished scan names epoch 600's promotion, the newest established"
        );
        assert_eq!(
            source.newest_established(701),
            None,
            "a scan read for another epoch says nothing about this one"
        );
        // Before the fence the chain is read from its end, up to the last promotion that
        // published a boundary, however many epochs came to nothing since.
        for (epoch, boundary, pages) in [
            (700, LastBoundary::At(77), vec![444]),
            (900, LastBoundary::At(77), vec![644, 388]),
            (600, LastBoundary::None, vec![344, 88, 1]),
        ] {
            handler.asked.lock().unwrap().clear();
            assert_eq!(source.read_last_boundary(epoch).await, Ok(boundary));
            assert_eq!(*handler.asked.lock().unwrap(), pages, "{epoch}");
        }
        handler.asked.lock().unwrap().clear();
        let found = source.read_last_boundary(20_000).await;
        assert_eq!(found, Ok(LastBoundary::FurtherBack));
        assert_eq!(
            handler.asked.lock().unwrap().len(),
            16,
            "it does not go on for ever"
        );

        // Complete: reused within one round, so a scan that took the whole
        // round can still be verified in the next...
        let asked = handler.asked.lock().unwrap().len();
        assert_eq!(source.read(700, None, &[]).await, Ok(Some(77)));
        assert_eq!(handler.asked.lock().unwrap().len(), asked);
        // ...and in the round right after it, the attempt it was read for...
        {
            let _round = round.open(deadline);
            assert_eq!(source.read(700, None, &[]).await, Ok(Some(77)));
        }
        assert_eq!(handler.asked.lock().unwrap().len(), asked);
        // ...but not by a later retry, however soon: it is read again, since a
        // Pending or Refused record can still become Established (review).
        let _ = {
            let _round = round.open(deadline);
            source.read(700, None, &[]).await
        };
        assert_eq!(
            handler.asked.lock().unwrap().get(asked),
            Some(&1),
            "a stale complete scan is re-read from the start"
        );
        let asked = handler.asked.lock().unwrap().len();

        // A new epoch reads the chain afresh.
        let _ = {
            let _round = round.open(deadline);
            source.read(701, None, &[]).await
        };
        assert_eq!(handler.asked.lock().unwrap()[asked], 1);
        serving.abort();
    }

    /// Metadata's state machine behind the admin plane: it applies what is
    /// proposed and answers reads of the chain, and counts both.
    struct MetadataOf {
        state: std::sync::Mutex<vtop_meta::MetaStateMachine>,
        applied: std::sync::atomic::AtomicU64,
        proposals: std::sync::atomic::AtomicUsize,
        pages: std::sync::atomic::AtomicUsize,
        /// How often it was asked what the replicas confirmed, and whether it
        /// does not answer that.
        positions_read: std::sync::atomic::AtomicUsize,
        tells_no_positions: std::sync::atomic::AtomicBool,
    }

    impl MetadataOf {
        const NODE: Uuid = Uuid::from_u128(1);
        const TOPIC: Uuid = Uuid::from_u128(20);
        const RANGE: Uuid = Uuid::from_u128(21);
        const LED: u64 = 7;

        /// A range nobody was granted yet, under feature level `level`.
        fn new(level: u32, nodes: &[Uuid]) -> Self {
            let metadata = Self {
                state: std::sync::Mutex::new(vtop_meta::MetaStateMachine::new()),
                applied: std::sync::atomic::AtomicU64::new(0),
                proposals: std::sync::atomic::AtomicUsize::new(0),
                pages: std::sync::atomic::AtomicUsize::new(0),
                positions_read: std::sync::atomic::AtomicUsize::new(0),
                tells_no_positions: std::sync::atomic::AtomicBool::new(false),
            };
            for (index, node_uuid) in nodes.iter().copied().enumerate() {
                metadata.accept(|env| MetadataCommand::RegisterNode {
                    env,
                    node_uuid,
                    addr: format!("n{}:9200", index + 1),
                    expected_generation: None,
                });
            }
            metadata.accept(|env| MetadataCommand::CreateTopic {
                env,
                name: "events.v1".to_owned(),
                topic_uuid: Self::TOPIC,
                root_range_uuid: Self::RANGE,
            });
            // Nobody holds the range yet, so no data node has to report first.
            metadata.accept(|env| MetadataCommand::SetFeatureLevel {
                env,
                feature_level: level,
            });
            metadata
        }

        /// A range at `epochs` epochs under feature level `level`, all held by
        /// `NODE`. It established a promotion under `LED`, and reported nothing
        /// for any other.
        fn led_once(level: u32, epochs: u64) -> Self {
            let metadata = Self::new(level, &[Self::NODE]);
            for epoch in 1..=epochs {
                metadata.grant(epoch, Self::NODE);
                if epoch == Self::LED {
                    metadata.establish(epoch, Self::NODE, 77);
                }
            }
            metadata
        }

        fn grant(&self, epoch: u64, holder_node_uuid: Uuid) {
            self.accept(|env| MetadataCommand::GrantRangeLease {
                env,
                topic_uuid: Self::TOPIC,
                range_uuid: Self::RANGE,
                holder_node_uuid,
                expected_range_generation: epoch - 1,
            });
        }

        /// Epoch `epoch` with a deadline, so that its holder can renew it. Whoever
        /// led before gives the lease up.
        fn lease(&self, epoch: u64, holder_node_uuid: Uuid) {
            let range = || {
                let key = vtop_meta::MetaKey::Range {
                    topic_uuid: Self::TOPIC,
                    range_uuid: Self::RANGE,
                };
                match self.state.lock().unwrap().record(&key) {
                    Some(vtop_meta::MetaValue::Range(range)) => range.clone(),
                    other => panic!("the range is in metadata: {other:?}"),
                }
            };
            if range().lease.is_some() {
                self.accept(|env| MetadataCommand::ReleaseRangeLease {
                    env,
                    topic_uuid: Self::TOPIC,
                    range_uuid: Self::RANGE,
                    expected_fencing_epoch: epoch - 1,
                });
            }
            self.accept(|env| MetadataCommand::AcquireRangeLease {
                env,
                topic_uuid: Self::TOPIC,
                range_uuid: Self::RANGE,
                holder_node_uuid,
                expected_range_generation: range().generation,
                lease_duration_ms: 60_000,
            });
            assert_eq!(range().fencing_epoch, epoch);
        }

        /// `vtopctl node promote-unproven` for `replica_node_uuid`. With `lost`, the
        /// operator accepts that the records up to there are gone, when the lease has run
        /// out.
        fn attest(&self, replica_node_uuid: Uuid, lost: Option<vtop_meta::ConfirmedOffset>) {
            self.accept_at(600_000, |env| {
                let (topic_uuid, range_uuid) = (Self::TOPIC, Self::RANGE);
                let operator = "oncall".to_owned();
                match lost {
                    Some(accepted_mark) => MetadataCommand::AcceptLostRecords {
                        env,
                        topic_uuid,
                        range_uuid,
                        replica_node_uuid,
                        operator,
                        accepted_mark,
                    },
                    None => MetadataCommand::AttestUnprovenPromotion {
                        env,
                        topic_uuid,
                        range_uuid,
                        replica_node_uuid,
                        operator,
                    },
                }
            });
        }

        /// The renewal of a holder whose log ends at `mark`, with what it reports.
        fn confirm(
            &self,
            fencing_epoch: u64,
            holder_node_uuid: Uuid,
            mark: vtop_meta::ConfirmedOffset,
            followers: &[(Uuid, vtop_meta::ConfirmedOffset)],
        ) {
            let followers =
                followers
                    .iter()
                    .map(|(node_uuid, confirmed)| vtop_meta::FollowerPosition {
                        node_uuid: *node_uuid,
                        confirmed: *confirmed,
                    });
            self.accept(|env| MetadataCommand::RenewRangeLeaseWithPositions {
                env,
                topic_uuid: Self::TOPIC,
                range_uuid: Self::RANGE,
                holder_node_uuid,
                expected_fencing_epoch: fencing_epoch,
                lease_duration_ms: 60_000,
                holder_log_end: mark.offset,
                mark,
                followers: followers.collect(),
            });
        }

        fn establish(&self, fencing_epoch: u64, holder_node_uuid: Uuid, boundary: u64) {
            let outcome = vtop_meta::PromotionOutcome::Established {
                boundary_offset: Some(boundary),
                sealed_prefix_end: None,
                quorum: Vec::new(),
                votes: 0,
                required: 0,
                attestation: None,
            };
            self.report(fencing_epoch, holder_node_uuid, outcome);
        }

        /// The holder's verdict that it does not lead under the epoch.
        fn refuse(&self, fencing_epoch: u64, holder_node_uuid: Uuid) {
            let reason = vtop_meta::PromotionRefusal::CandidateBehindVoters;
            let outcome = vtop_meta::PromotionOutcome::Refused { reason };
            self.report(fencing_epoch, holder_node_uuid, outcome);
        }

        fn report(
            &self,
            fencing_epoch: u64,
            holder_node_uuid: Uuid,
            outcome: vtop_meta::PromotionOutcome,
        ) {
            self.accept(|env| MetadataCommand::ReportPromotionOutcome {
                env,
                topic_uuid: Self::TOPIC,
                range_uuid: Self::RANGE,
                holder_node_uuid,
                fencing_epoch,
                outcome,
            });
        }

        fn accept(&self, command: impl FnOnce(CommandEnvelope) -> MetadataCommand) {
            self.accept_at(0, command);
        }

        fn accept_at(
            &self,
            issued_at_ms: i64,
            command: impl FnOnce(CommandEnvelope) -> MetadataCommand,
        ) {
            let request =
                0x727_0001 + self.applied.load(std::sync::atomic::Ordering::Relaxed) as u128;
            let response = self.apply(&command(CommandEnvelope {
                request_id: Uuid::from_u128(request),
                issued_at_ms,
            }));
            assert!(
                !matches!(response, MetadataResponse::Rejected(_)),
                "request {request:#x}: {response:?}"
            );
        }

        fn apply(&self, command: &MetadataCommand) -> MetadataResponse {
            let index = 1 + self
                .applied
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.state.lock().unwrap().apply(index, command)
        }

        fn chain(&self) -> Vec<vtop_meta::RangeTransitionRecord> {
            self.state
                .lock()
                .unwrap()
                .range_transitions(Self::TOPIC, Self::RANGE, 0, usize::MAX)
        }
    }

    #[async_trait::async_trait]
    impl LeaseMetadata for MetadataOf {
        async fn propose(
            &self,
            command: MetadataCommand,
        ) -> TransportResult<vtop_meta::AdminProposeResponse> {
            self.proposals
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(vtop_meta::AdminProposeResponse {
                log_id: vtop_meta::transport::WireLogId { term: 1, index: 1 },
                response: self.apply(&command),
            })
        }
        async fn read_range_lease(
            &self,
            _topic_uuid: Uuid,
            _range_uuid: Uuid,
        ) -> TransportResult<vtop_meta::AdminReadRangeLeaseResponse> {
            Err(unused())
        }
        async fn read_range_replica_set(
            &self,
            _topic_uuid: Uuid,
            _range_uuid: Uuid,
        ) -> TransportResult<Option<AdminReadRangeReplicaSetResponse>> {
            Err(unused())
        }
        async fn read_promotion_attestation(
            &self,
            topic_uuid: Uuid,
            range_uuid: Uuid,
        ) -> TransportResult<AdminReadPromotionAttestationResponse> {
            let state = self.state.lock().unwrap();
            Ok(AdminReadPromotionAttestationResponse {
                range_found: true,
                attestation: state.promotion_attestation(topic_uuid, range_uuid).cloned(),
                read_at_applied_index: 1,
            })
        }
        async fn read_range_replica_positions(
            &self,
            topic_uuid: Uuid,
            range_uuid: Uuid,
        ) -> TransportResult<Option<RangeReplicaPositionsRecord>> {
            self.positions_read
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if self
                .tells_no_positions
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                return Err(unused());
            }
            let state = self.state.lock().unwrap();
            Ok(state
                .range_replica_positions(topic_uuid, range_uuid)
                .cloned())
        }
        async fn read_range_transitions(
            &self,
            topic_uuid: Uuid,
            range_uuid: Uuid,
            from_epoch: u64,
            limit: u16,
        ) -> TransportResult<vtop_meta::AdminReadRangeTransitionsResponse> {
            self.pages
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(vtop_meta::AdminReadRangeTransitionsResponse {
                found: true,
                transitions: self
                    .state
                    .lock()
                    .unwrap()
                    .range_transitions(topic_uuid, range_uuid, from_epoch, usize::from(limit))
                    .into_iter()
                    .map(vtop_meta::AdminTransitionView::from)
                    .collect(),
                read_at_applied_index: 1,
            })
        }
    }

    /// #727: a candidate reads the whole chain in every round it verifies a
    /// boundary in. After 20,000 epochs that is 79 pages, and 5 once metadata
    /// folds the old ones, with the same floor and the same newest promotion.
    #[tokio::test]
    async fn the_floor_scan_of_a_long_refused_chain_stays_short() {
        const EPOCHS: u64 = 20_000;
        async fn scan(level: u32) -> (Option<u64>, Option<EstablishedPromotion>, usize) {
            let admin = Arc::new(MetadataOf::led_once(level, EPOCHS));
            let source = AdminFloorSource {
                admin: Arc::clone(&admin) as Arc<dyn LeaseMetadata>,
                node_uuid: MetadataOf::NODE,
                topic_uuid: MetadataOf::TOPIC,
                range_uuid: MetadataOf::RANGE,
                round: RoundClock::default(),
                rpc_deadline: Duration::from_secs(60),
                scan: std::sync::Mutex::new(None),
            };
            let floor = source.read(EPOCHS, None, &[]).await.unwrap();
            let newest = source.newest_established(EPOCHS);
            let pages = admin.pages.load(std::sync::atomic::Ordering::Relaxed);
            (floor, newest, pages)
        }

        let folding = vtop_meta::TRANSITION_FOLDING_FEATURE_LEVEL;
        let every = scan(folding - 1).await;
        let folded = scan(folding).await;
        let led = EstablishedPromotion {
            epoch: MetadataOf::LED,
            holder: MetadataOf::NODE,
            attested: false,
        };
        assert_eq!(every, (Some(77), Some(led), 79));
        assert_eq!(folded, (Some(77), Some(led), 5));
    }

    /// #727: a holder that reports a promotion after its epoch was folded into
    /// a run is refused by metadata, whose chain stays as it was. The refusal
    /// is an answer: the report is not sent again, and
    /// `an_unrecorded_boundary_is_not_exposed` shows what follows from it.
    #[tokio::test]
    async fn a_promotion_reported_after_its_epoch_was_folded_is_refused_once() {
        let admin = Arc::new(MetadataOf::led_once(
            vtop_meta::TRANSITION_FOLDING_FEATURE_LEVEL,
            2_000,
        ));
        let chain = admin.chain();
        let reporter = AdminTransitionReporter {
            admin: Arc::clone(&admin) as Arc<dyn LeaseMetadata>,
            topic_uuid: MetadataOf::TOPIC,
            range_uuid: MetadataOf::RANGE,
            node_uuid: MetadataOf::NODE,
            attempt_deadline: Duration::from_secs(5),
        };
        let reported = reporter
            .report(
                500,
                outcome_with_an_unknown_answer(),
                Uuid::from_u128(0x577),
            )
            .await;
        assert!(
            matches!(&reported, Err(ReportFailure::Refused(why))
                if why.contains("takes no more reports")),
            "{reported:?}"
        );
        assert_eq!(
            admin.proposals.load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert_eq!(admin.chain(), chain);
    }

    /// A floor source that records how many probes had run when it was read.
    struct OrderedFloor {
        probe: Arc<FixedProbe>,
        read_after_probes: std::sync::Mutex<Vec<usize>>,
        floor: Option<u64>,
    }

    #[async_trait::async_trait]
    impl FloorSource for OrderedFloor {
        async fn read(
            &self,
            _fencing_epoch: u64,
            _set: Option<&AdminRangeReplicaSetView>,
            _answered: &[Uuid],
        ) -> Result<Option<u64>, String> {
            self.read_after_probes
                .lock()
                .unwrap()
                .push(self.probe.calls.load(std::sync::atomic::Ordering::SeqCst));
            Ok(self.floor)
        }
    }

    /// Review of #566: the published floor is read AFTER the probe has
    /// fenced a majority - a read before it could miss a boundary an earlier
    /// epoch published in between - and not at all without a majority, when
    /// there is nothing to establish. The floor read then still binds: 90 is
    /// refused below a published 95.
    #[tokio::test]
    async fn the_floor_is_read_after_the_fence_and_only_with_a_majority() {
        let recorder = Arc::new(Recorder::default());
        let probe = fixed(vec![at(1, Some(90)), at(2, Some(90)), at(3, Some(80))], 3);
        let floor = Arc::new(OrderedFloor {
            probe: Arc::clone(&probe),
            read_after_probes: std::sync::Mutex::new(Vec::new()),
            floor: Some(95),
        });
        let mut verifier = promoter(recorder.clone(), Some(probe.clone()));
        verifier.floor = Some(floor.clone());
        assert!(!verifier.ensure(5).await, "90 is below the published 95");
        assert_eq!(
            floor.read_after_probes.lock().unwrap().as_slice(),
            &[1],
            "read once, after the one probe"
        );

        let lonely = fixed(vec![at(1, Some(90)), at(2, None), at(3, None)], 3);
        let floor = Arc::new(OrderedFloor {
            probe: Arc::clone(&lonely),
            read_after_probes: std::sync::Mutex::new(Vec::new()),
            floor: Some(95),
        });
        let mut verifier = promoter(recorder, Some(lonely));
        verifier.floor = Some(floor.clone());
        assert!(!verifier.ensure(6).await);
        assert!(
            floor.read_after_probes.lock().unwrap().is_empty(),
            "no majority fenced: nothing to establish, nothing read"
        );
    }

    #[derive(Default)]
    struct Recorder {
        promoted: std::sync::Mutex<Vec<(u64, Option<u64>)>>,
        /// The rivals of each promotion, in the same order (#727).
        rivals: std::sync::Mutex<Vec<Vec<Rival>>>,
        demoted: std::sync::Mutex<Vec<u64>>,
        suspended: std::sync::Mutex<Vec<u64>>,
        /// How long each epoch may be served, as told, in order.
        terms: std::sync::Mutex<Vec<(u64, LeaseTerm)>>,
        /// Every call that changes what a follower takes writes under, in
        /// order; the holder is named by `observe_holder` only.
        calls: std::sync::Mutex<Vec<(&'static str, u64, Option<Uuid>)>>,
        /// Outcomes reported to metadata, in order; `refuse_reports` makes
        /// every report fail, the way an unreachable metadata plane would.
        reported: std::sync::Mutex<Vec<(u64, vtop_meta::PromotionOutcome)>>,
        refuse_reports: std::sync::atomic::AtomicBool,
    }

    impl Recorder {
        fn called(&self, what: &'static str, fencing_epoch: u64, holder: Option<Uuid>) {
            self.calls
                .lock()
                .unwrap()
                .push((what, fencing_epoch, holder));
        }
        fn last_reported(&self) -> Option<vtop_meta::PromotionOutcome> {
            self.reported
                .lock()
                .unwrap()
                .last()
                .map(|(_, outcome)| outcome.clone())
        }
        fn reported_count(&self) -> usize {
            self.reported.lock().unwrap().len()
        }
    }

    #[async_trait::async_trait]
    impl TransitionReporter for Recorder {
        async fn report(
            &self,
            fencing_epoch: u64,
            outcome: vtop_meta::PromotionOutcome,
            _request_id: Uuid,
        ) -> Result<(), ReportFailure> {
            if self
                .refuse_reports
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(ReportFailure::Unanswered(
                    "metadata unreachable (test)".to_owned(),
                ));
            }
            self.reported.lock().unwrap().push((fencing_epoch, outcome));
            Ok(())
        }
    }

    impl LeasePublisher for Recorder {
        fn observe_holder(&self, fencing_epoch: u64, holder: Uuid) {
            self.called("holder", fencing_epoch, Some(holder));
        }
        fn promote(&self, fencing_epoch: u64, committed_offset: Option<u64>, rivals: &[Rival]) {
            self.called("promote", fencing_epoch, None);
            self.rivals.lock().unwrap().push(rivals.to_vec());
            self.promoted
                .lock()
                .unwrap()
                .push((fencing_epoch, committed_offset));
        }
        fn demote(&self, fencing_epoch: u64) {
            self.called("demote", fencing_epoch, None);
            self.demoted.lock().unwrap().push(fencing_epoch);
        }
        fn suspend(&self, fencing_epoch: u64) {
            self.suspended.lock().unwrap().push(fencing_epoch);
        }
        fn observe_term(&self, fencing_epoch: u64, term: LeaseTerm) {
            self.terms.lock().unwrap().push((fencing_epoch, term));
        }
    }

    struct FixedProbe {
        probes: std::sync::Mutex<Vec<crate::promotion::ReplicaProbe>>,
        factor: usize,
        members: Option<Vec<Uuid>>,
        calls: std::sync::atomic::AtomicUsize,
        /// Every epoch the probe was asked to fence at, in order. A probe taken
        /// at the wrong epoch would fence nothing that matters, so the value
        /// reaching this trait is worth asserting rather than assuming.
        fenced_at: std::sync::Mutex<Vec<u64>>,
        /// Every epoch an attested history was written at (#636).
        adopted: std::sync::Mutex<Vec<u64>>,
        /// Whether the candidate has a history now, whatever `probes` says it
        /// answered before (#727).
        history: std::sync::atomic::AtomicBool,
        /// Whether each fence let the others discard records, in order, where the
        /// probe has a history of its own.
        cuts: std::sync::Mutex<Vec<bool>>,
        /// And how many other replicas each of them was sent to.
        sent_to: std::sync::Mutex<Vec<usize>>,
        /// The replicas that refuse a fence, and answer a look all the same.
        takes_no_fence: std::sync::Mutex<Vec<Uuid>>,
    }

    #[async_trait::async_trait]
    impl QuorumProbe for FixedProbe {
        async fn probe(&self, fencing_epoch: u64) -> Vec<crate::promotion::ReplicaProbe> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.fenced_at.lock().unwrap().push(fencing_epoch);
            let mut answers = self.probes.lock().unwrap().clone();
            let refusing = self.takes_no_fence.lock().unwrap();
            for answer in answers.iter_mut() {
                if refusing.contains(&answer.node_id) {
                    answer.local_committed_offset = None;
                }
            }
            answers
        }
        fn replication_factor(&self) -> usize {
            self.factor
        }
        fn histories(&self, _fencing_epoch: u64) -> Vec<FencedHistory> {
            Vec::new()
        }
        fn members(&self) -> Option<Vec<Uuid>> {
            self.members.clone()
        }
        fn adopt_attested_history(&self, fencing_epoch: u64) -> Result<bool, String> {
            self.adopted.lock().unwrap().push(fencing_epoch);
            self.history
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(true)
        }
        fn candidate_history_is_provable(&self) -> bool {
            self.history.load(std::sync::atomic::Ordering::SeqCst)
        }
        /// Everybody answers this, also one that will not take the fence, and
        /// nobody knows an epoch.
        async fn known_epochs(
            &self,
            _budget: Option<Duration>,
            _enough: Enough<'_>,
        ) -> Vec<EpochAnswer> {
            let probes = self.probes.lock().unwrap();
            let answers = probes.iter().map(|probe| EpochAnswer {
                node_uuid: probe.node_id,
                next_offset: Some(probe.local_committed_offset.unwrap_or(1)),
                last_epoch: Some(0),
                highest: vtop_broker::replication::HighestEpoch::AtLeast(0),
            });
            answers.collect()
        }
        fn drop_refused_lineage(&self, _fencing_epoch: u64) -> Result<bool, String> {
            Ok(false)
        }
        async fn peek(
            &self,
            _budget: Option<Duration>,
            known: Option<&KnownReplicas>,
        ) -> Vec<ReplicaPeek> {
            // The replicas answer in the order they are given, and the first
            // answer that is news ends the look, as in the real probe.
            let mut peeked = Vec::new();
            let probes = self.probes.lock().unwrap();
            let own = probes.iter().find(|it| it.node_id == Uuid::from_u128(1));
            let own_end = own.and_then(|own| own.local_committed_offset);
            let known = known.map(|known| known.past_longer_answers(own_end));
            for probe in probes.iter() {
                let peek = ReplicaPeek {
                    node_uuid: probe.node_id,
                    answer: probe.local_committed_offset.map(|offset| PeekedReplica {
                        provable: probe.lineage.is_provable(),
                        next_offset: Some(offset),
                    }),
                    epoch_starts: Vec::new(),
                };
                let is_enough = known.as_ref().is_some_and(|known| known.is_news(&peek));
                peeked.push(peek);
                if is_enough {
                    break;
                }
            }
            peeked
        }
    }

    fn fixed(probes: Vec<crate::promotion::ReplicaProbe>, factor: usize) -> Arc<FixedProbe> {
        Arc::new(FixedProbe {
            probes: std::sync::Mutex::new(probes),
            factor,
            members: None,
            calls: std::sync::atomic::AtomicUsize::new(0),
            fenced_at: std::sync::Mutex::new(Vec::new()),
            adopted: std::sync::Mutex::new(Vec::new()),
            history: std::sync::atomic::AtomicBool::new(false),
            cuts: std::sync::Mutex::new(Vec::new()),
            sent_to: std::sync::Mutex::new(Vec::new()),
            takes_no_fence: std::sync::Mutex::new(Vec::new()),
        })
    }

    /// A probe configured with `members` (`u128`s, this node is 1).
    fn configured(
        probes: Vec<crate::promotion::ReplicaProbe>,
        members: &[u128],
    ) -> Arc<FixedProbe> {
        Arc::new(FixedProbe {
            probes: std::sync::Mutex::new(probes),
            factor: members.len(),
            members: Some(members.iter().copied().map(Uuid::from_u128).collect()),
            calls: std::sync::atomic::AtomicUsize::new(0),
            fenced_at: std::sync::Mutex::new(Vec::new()),
            adopted: std::sync::Mutex::new(Vec::new()),
            history: std::sync::atomic::AtomicBool::new(false),
            cuts: std::sync::Mutex::new(Vec::new()),
            sent_to: std::sync::Mutex::new(Vec::new()),
            takes_no_fence: std::sync::Mutex::new(Vec::new()),
        })
    }

    fn uuids(nodes: &[u128]) -> Vec<Uuid> {
        nodes.iter().copied().map(Uuid::from_u128).collect()
    }

    /// The set of `nodes` as metadata records it the first time.
    fn recorded(nodes: &[u128]) -> AdminRangeReplicaSetView {
        AdminRangeReplicaSetView {
            generation: 1,
            members: uuids(nodes),
            recorded_at_epoch: 0,
        }
    }

    /// #553, the scenario itself: the range's set is recorded as {1,2,3},
    /// and node 1 has been reconfigured for five replicas ahead of the
    /// record. {1,4,5} answering is a majority of what node 1 is configured
    /// with, and shares no node with {2,3}, a majority of the recorded set
    /// that may hold acknowledged records node 1's quorum never saw. It must
    /// refuse before fencing anyone, stand aside, and report nothing (the
    /// epoch stays Pending: granted, never served under).
    #[tokio::test]
    async fn a_candidate_configured_off_the_recorded_replica_set_refuses_to_promote() {
        let recorder = Arc::new(Recorder::default());
        let probe = configured(
            vec![at(1, Some(50)), at(4, Some(50)), at(5, Some(50))],
            &[1, 2, 3, 4, 5],
        );
        let mut verifier = promoter(recorder.clone(), Some(probe.clone()));
        verifier.recorded_replica_set = Some(recorded(&[1, 2, 3]));
        assert!(!verifier.ensure(7).await);
        assert!(verifier.take_stand_aside(), "an eligibility verdict");
        assert!(!verifier.take_quorum_miss(), "not a quorum miss");
        assert_eq!(
            probe.calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no replica is fenced to count a quorum this node may not count"
        );
        assert_eq!(recorder.suspended.lock().unwrap().as_slice(), &[7]);
        assert!(recorder.promoted.lock().unwrap().is_empty());
        assert_eq!(recorder.last_reported(), None);

        // Configured with the recorded set (in any order), the same node
        // promotes.
        let probe = configured(
            vec![at(1, Some(50)), at(2, Some(50)), at(3, Some(40))],
            &[3, 1, 2],
        );
        let mut verifier = promoter(recorder.clone(), Some(probe));
        verifier.recorded_replica_set = Some(recorded(&[1, 2, 3]));
        assert!(verifier.ensure(8).await);
        assert_eq!(
            recorder.promoted.lock().unwrap().last(),
            Some(&(8, Some(50)))
        );
    }

    /// Without a recorded set, the configured set is counted as before
    /// #553; a probe that cannot name its set is refused only once a set
    /// is recorded; and a standalone range's set is the node alone.
    #[tokio::test]
    async fn the_recorded_replica_set_check_covers_unrecorded_unnamed_and_standalone_ranges() {
        let recorder = Arc::new(Recorder::default());
        let probe = configured(
            vec![at(1, Some(10)), at(2, Some(10)), at(3, Some(10))],
            &[1, 2, 3],
        );
        let mut verifier = promoter(recorder.clone(), Some(probe));
        assert!(verifier.ensure(1).await, "no record: counted as configured");

        let unnamed = fixed(vec![at(1, Some(10)), at(2, Some(10)), at(3, Some(10))], 3);
        let mut verifier = promoter(recorder.clone(), Some(unnamed.clone()));
        assert!(
            verifier.ensure(2).await,
            "no record: a probe need not name its set"
        );
        let mut verifier = promoter(recorder.clone(), Some(unnamed));
        verifier.recorded_replica_set = Some(recorded(&[1, 2, 3]));
        assert!(
            !verifier.ensure(3).await,
            "a set it cannot name is not the recorded one"
        );

        let mut standalone = promoter(recorder.clone(), None);
        standalone.recorded_replica_set = Some(recorded(&[1]));
        assert!(
            standalone.ensure(4).await,
            "a standalone range recorded as itself"
        );
        let mut standalone = promoter(recorder.clone(), None);
        standalone.recorded_replica_set = Some(recorded(&[1, 2, 3]));
        assert!(
            !standalone.ensure(5).await,
            "a node configured standalone may not lead a range recorded with replicas"
        );
    }

    fn at(node: u128, offset: Option<u64>) -> crate::promotion::ReplicaProbe {
        crate::promotion::ReplicaProbe {
            node_id: Uuid::from_u128(node),
            local_committed_offset: offset,
            lineage: vtop_meta::AnswerLineage::Agreed,
            holds: None,
        }
    }

    fn at_with(
        node: u128,
        offset: u64,
        lineage: vtop_meta::AnswerLineage,
    ) -> crate::promotion::ReplicaProbe {
        crate::promotion::ReplicaProbe {
            node_id: Uuid::from_u128(node),
            local_committed_offset: Some(offset),
            lineage,
            holds: None,
        }
    }

    /// Review of #566: a promotion's network calls are inside the round, so
    /// the round's budget bounds them. The admin reporter retries five times
    /// with backoff - several renew intervals - and a reporter that never
    /// answers used to hold the round open past the next renewal. Now the
    /// round's end cancels it: the boundary is not exposed (a report that did
    /// not land is a report that did not land) and the epoch is suspended for
    /// the next round to retry.
    #[tokio::test]
    async fn a_promotion_cannot_outlast_its_round() {
        struct Silent;
        #[async_trait::async_trait]
        impl TransitionReporter for Silent {
            async fn report(
                &self,
                _fencing_epoch: u64,
                _outcome: vtop_meta::PromotionOutcome,
                _request_id: Uuid,
            ) -> Result<(), ReportFailure> {
                std::future::pending().await
            }
        }
        let recorder = Arc::new(Recorder::default());
        let mut promoter = promoter_with(recorder.clone(), Arc::new(Silent), None);
        let round = promoter.round.clone();
        let budget = Duration::from_millis(300);
        let _open = round.open(budget);
        let started = tokio::time::Instant::now();
        let held = tokio::time::timeout(Duration::from_secs(10), promoter.ensure(3))
            .await
            .expect("the promotion outlasted its round: the reporter was not bounded by it");
        assert!(!held, "a boundary whose report never landed was exposed");
        // Slack for a loaded runner; far below the reporter's own retries.
        assert!(
            started.elapsed() < budget + Duration::from_secs(1),
            "spent {:?} of a {budget:?} round",
            started.elapsed()
        );
        assert!(recorder.promoted.lock().unwrap().is_empty());
        assert_eq!(*recorder.suspended.lock().unwrap(), vec![3]);
    }

    /// Review of #566: a round can end after an Established report commits
    /// but before its answer arrives. A fresh report next round would be
    /// refused - the outcome is already recorded - and the lease would lapse.
    /// The next round re-sends the SAME request instead, which metadata
    /// answers from its dedup table, and exposes the boundary.
    #[tokio::test]
    async fn an_unanswered_report_is_resolved_as_the_same_request_next_round() {
        use std::sync::Mutex;
        struct Dedup {
            seen: Mutex<Vec<Uuid>>,
        }
        #[async_trait::async_trait]
        impl TransitionReporter for Dedup {
            async fn report(
                &self,
                _fencing_epoch: u64,
                _outcome: vtop_meta::PromotionOutcome,
                request_id: Uuid,
            ) -> Result<(), ReportFailure> {
                let mut seen = self.seen.lock().unwrap();
                seen.push(request_id);
                match seen.len() {
                    // Recorded, but the answer never arrives.
                    1 => Err(ReportFailure::Unanswered("timed out".into())),
                    // The dedup table answers the same request...
                    _ if request_id == seen[0] => Ok(()),
                    // ...and refuses a new one: the outcome is recorded.
                    _ => Err(ReportFailure::Refused("already established".into())),
                }
            }
        }
        let recorder = Arc::new(Recorder::default());
        let reporter = Arc::new(Dedup {
            seen: Mutex::new(Vec::new()),
        });
        let mut promoter = promoter_with(recorder.clone(), reporter.clone(), None);

        assert!(!promoter.ensure(4).await, "unanswered: not exposed");
        assert!(recorder.promoted.lock().unwrap().is_empty());
        assert!(promoter.ensure(4).await, "the same request resolves it");
        assert_eq!(recorder.promoted.lock().unwrap().len(), 1);
        let seen = reporter.seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0], seen[1], "the retry was a new request");
    }

    /// Review of #566: one follower that never answers must not cost the
    /// answers of the rest. The promoter probes with a deadline inside the
    /// round, so the candidate and the healthy follower still make the
    /// 2-of-3 quorum.
    #[tokio::test]
    async fn a_blackholed_follower_does_not_cost_the_quorum_the_others_formed() {
        use std::sync::Mutex;
        struct PartlyBlackholed {
            budget: Mutex<Option<Duration>>,
        }
        #[async_trait::async_trait]
        impl QuorumProbe for PartlyBlackholed {
            async fn probe(&self, _fencing_epoch: u64) -> Vec<crate::promotion::ReplicaProbe> {
                // Without a deadline the third replica is waited on forever.
                std::future::pending().await
            }
            async fn probe_within(
                &self,
                _fencing_epoch: u64,
                budget: Option<Duration>,
                _may_cut: MayCut<'_>,
                _only: Option<&[Uuid]>,
            ) -> Vec<crate::promotion::ReplicaProbe> {
                *self.budget.lock().unwrap() = budget;
                tokio::time::sleep(budget.unwrap()).await;
                vec![at(1, Some(10)), at(2, Some(10)), at(3, None)]
            }
            fn histories(&self, _fencing_epoch: u64) -> Vec<FencedHistory> {
                Vec::new()
            }
            fn replication_factor(&self) -> usize {
                3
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
        let recorder = Arc::new(Recorder::default());
        let probe = Arc::new(PartlyBlackholed {
            budget: Mutex::new(None),
        });
        let mut promoter = promoter(
            Arc::clone(&recorder),
            Some(probe.clone() as Arc<dyn QuorumProbe>),
        );
        let round = promoter.round.clone();
        let total = Duration::from_millis(400);
        let _open = round.open(total);
        assert!(
            promoter.ensure(5).await,
            "the candidate and one follower are a quorum of three"
        );
        let budget = probe
            .budget
            .lock()
            .unwrap()
            .expect("probed with a deadline");
        assert!(
            budget <= total / 2,
            "the probe took {budget:?} of a {total:?} round"
        );
        assert_eq!(recorder.promoted.lock().unwrap().len(), 1);
    }

    /// A refused promotion must PUBLISH the refusal, not merely flip local
    /// state — but as a suspension, not a demotion.
    ///
    /// Two bugs pinned here, one from each direction. Flipping local state
    /// alone left the broker's metadata view live while the agent stopped
    /// renewing — a deposed leader that keeps passing `/readyz`. And demoting
    /// (a release) poisoned the epoch: `clear_lease` records it in
    /// `released_through`, so when the quorum recovered a beat later, the
    /// successful re-promotion at the SAME epoch could never reactivate the
    /// view, wedging the range under its own live lease.
    #[tokio::test]
    async fn a_refused_promotion_suspends_rather_than_stranding_or_poisoning() {
        let recorder = Arc::new(Recorder::default());
        let mut promoter = promoter(
            Arc::clone(&recorder),
            Some(fixed(vec![at(1, Some(10)), at(2, None), at(3, None)], 3)),
        );

        assert!(!promoter.ensure(5).await, "one of three cannot promote");
        assert!(
            recorder.promoted.lock().unwrap().is_empty(),
            "nothing may be published when the quorum refused"
        );
        assert_eq!(
            *recorder.suspended.lock().unwrap(),
            vec![5],
            "the refusal must be published, or the broker keeps advertising a \
             lease it cannot currently serve"
        );
        assert!(
            recorder.demoted.lock().unwrap().is_empty(),
            "a transient quorum miss must not release the epoch — release is \
             permanent, and the coming retry must be able to reactivate it"
        );
    }

    /// A stand-aside must outlast the lease it just gave back (#367).
    ///
    /// This is the length that makes standing aside mean anything. A node
    /// hands the epoch back because it could not serve it; if the hold-off
    /// expired inside the lease duration it would campaign again before any
    /// survivor had an uncontested shot, win — nothing marks it as the node
    /// that just failed — and fail identically. That is the loop this fix
    /// exists to break, and a hold-off measured in rounds rather than time is
    /// only correct if the arithmetic converts between them properly.
    #[test]
    fn a_stand_aside_outlasts_two_lease_lifetimes() {
        let lease = Duration::from_millis(15_000);
        let poll = Duration::from_millis(2_000);
        let rounds = stand_aside_rounds_for(lease, poll);
        assert_eq!(rounds, 15, "30s of hold-off at a 2s cadence");
        assert!(
            u128::from(rounds) * poll.as_millis() >= lease.as_millis() * 2,
            "the hold-off must cover two lease lifetimes in WALL CLOCK, not just \
             in round count: {rounds} rounds x {poll:?} against {lease:?}"
        );

        // A cadence that does not divide the window rounds UP, never down: a
        // hold-off one round short is a hold-off that ends inside the lease.
        assert_eq!(
            stand_aside_rounds_for(lease, Duration::from_millis(4_000)),
            8
        );

        // Degenerate durations must not produce a zero-round hold-off, which
        // would be no hold-off at all.
        assert!(stand_aside_rounds_for(Duration::ZERO, Duration::ZERO) >= 1);
        assert!(stand_aside_rounds_for(lease, Duration::from_secs(3_600)) >= 1);
    }

    /// An eligibility refusal — the quorum answered and this node's log is
    /// the problem — requests a stand-aside, so the agent stops winning
    /// acquisition races away from the replica the refusal named. A quorum
    /// MISS does not: standing aside there would delay recovery for a
    /// verdict nobody reached.
    #[tokio::test]
    async fn an_eligibility_refusal_requests_a_stand_aside_and_a_quorum_miss_does_not() {
        let recorder = Arc::new(Recorder::default());
        // Node 1 answers 100 and holds the floor, but node 2 is ahead at
        // 101: one vote of a required two — the §5.4.1 refusal.
        let mut behind = promoter(
            Arc::clone(&recorder),
            Some(fixed(vec![at(1, Some(100)), at(2, Some(101))], 3)),
        );
        assert!(!behind.ensure(7).await);
        assert!(
            behind.take_stand_aside(),
            "an eligibility verdict must request a stand-aside, or the refused candidate              keeps winning the race away from the replica it named"
        );
        assert!(
            !behind.take_stand_aside(),
            "one verdict funds one hold-off; reading clears it"
        );

        let mut miss = promoter(
            Arc::clone(&recorder),
            Some(fixed(vec![at(1, Some(10)), at(2, None), at(3, None)], 3)),
        );
        assert!(!miss.ensure(8).await);
        assert!(
            !miss.take_stand_aside(),
            "a quorum miss is not an eligibility verdict; standing aside would delay              recovery for nothing"
        );
    }

    /// A quorum miss and an eligibility refusal are told apart, because they
    /// need opposite answers (#375).
    ///
    /// The asymmetry in `stand_aside` was already pinned by the test above;
    /// this pins the other half of it. `publish_held` returned a bare bool, so
    /// the caller treated every refusal alike — stop renewing, let the lease
    /// lapse — and for a quorum miss that lapse is what mints the next epoch
    /// and puts it out of reach of the follower catching up to this one.
    #[tokio::test]
    async fn a_quorum_miss_is_reported_as_one_and_an_eligibility_refusal_is_not() {
        let recorder = Arc::new(Recorder::default());

        let mut miss = promoter(
            Arc::clone(&recorder),
            Some(fixed(vec![at(1, Some(10)), at(2, None), at(3, None)], 3)),
        );
        assert!(!miss.ensure(8).await);
        assert!(
            miss.take_quorum_miss(),
            "too few answers must be reported as a quorum miss, or the caller cannot \
             tell it from a verdict that named a better holder"
        );
        assert!(
            !miss.take_quorum_miss(),
            "and reading clears it: one refusal funds one decision"
        );

        // Node 2 is ahead, so this is the §5.4.1 refusal, not a miss.
        let mut behind = promoter(
            Arc::clone(&recorder),
            Some(fixed(vec![at(1, Some(100)), at(2, Some(101))], 3)),
        );
        assert!(!behind.ensure(9).await);
        assert!(
            !behind.take_quorum_miss(),
            "an eligibility verdict is not a quorum miss; holding the epoch for it would \
             keep the range away from the replica the refusal named"
        );
    }

    /// Holding an epoch through a quorum miss is bounded, latched, and per
    /// epoch (#375).
    ///
    /// Four properties, and they pull against each other. It must HOLD,
    /// because lapsing mints `fencing_epoch + 1` and a replica refuses a fence
    /// for an epoch it has not observed — so the loop sustains itself. It must
    /// be BOUNDED, because a range that is genuinely unservable has to reach a
    /// survivor eventually. The bound must be measured in the unit it is
    /// stated in — counted in poll rounds it was several times longer than
    /// promised, because a probe against blackholed replicas spends the fence
    /// deadline before the poll interval is applied. And it must LATCH, or a
    /// clock that steps backwards reopens a window that had closed.
    #[test]
    fn a_quorum_miss_hold_is_bounded_latched_and_per_epoch() {
        let hold_for = Duration::from_secs(15);

        let opened = quorum_miss_budget(7, 1_000, None, hold_for);
        assert!(opened.hold, "the first miss on an epoch must hold it");
        assert_eq!(
            opened.state,
            Some(QuorumMissHold::Until {
                epoch: 7,
                until_ms: 16_000
            }),
            "the deadline is the hold measured from now, not a round count"
        );

        let inside = quorum_miss_budget(7, 15_999, opened.state, hold_for);
        assert!(inside.hold, "a millisecond before the deadline still holds");
        assert_eq!(
            inside.state, opened.state,
            "and the deadline does not slide forward on each round, or the hold would \
             never end while rounds kept happening"
        );

        let spent = quorum_miss_budget(7, 16_000, opened.state, hold_for);
        assert!(
            !spent.hold,
            "the budget must run out, or an unservable range never reaches a survivor"
        );
        assert_eq!(
            spent.state,
            Some(QuorumMissHold::Spent { epoch: 7 }),
            "and closing it must be LATCHED rather than recomputed"
        );

        // The clock steps backwards — NTP, or a restored snapshot. A spent
        // window must not reopen, which a bare timestamp comparison would do.
        assert!(
            !quorum_miss_budget(7, 1_000, spent.state, hold_for).hold,
            "a clock that moves backwards must not reopen a window that closed; the \
             decision is a fact, not a measurement to repeat"
        );

        // A single round that itself outlasts the hold exhausts it, which is
        // the whole reason this is wall clock and not a count of rounds.
        let one = quorum_miss_budget(9, 0, None, hold_for);
        assert!(
            !quorum_miss_budget(9, 15_001, one.state, hold_for).hold,
            "one slow round can spend the entire window"
        );

        // A NEW epoch is a new window, even carrying a spent one.
        let fresh = quorum_miss_budget(8, 16_000, spent.state, hold_for);
        assert!(
            fresh.hold,
            "a range that recovered and missed again must get a fresh window; inheriting \
             a spent one would make the second outage unrecoverable for no reason"
        );
        assert_eq!(
            fresh.state,
            Some(QuorumMissHold::Until {
                epoch: 8,
                until_ms: 31_000
            }),
            "measured from the new miss, and following the new epoch"
        );
    }

    /// The recovery half of the transient-refusal story, end to end against a
    /// real fencing view: quorum miss, then quorum back, and the broker must
    /// actually serve again at the SAME epoch.
    #[tokio::test]
    async fn a_transient_quorum_miss_does_not_wedge_the_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let broker = Arc::new(test_broker(dir.path(), 0));
        broker.meta_fencing_epoch().suspend(0);
        let publisher: Arc<dyn LeasePublisher> =
            Arc::new(BrokerLeasePublisher::new(Arc::clone(&broker)));
        let probe = fixed(vec![at(1, Some(10)), at(2, None), at(3, None)], 3);
        let mut promoter = promoter_with(
            Arc::clone(&publisher),
            Arc::new(Recorder::default()),
            Some(Arc::clone(&probe) as Arc<dyn QuorumProbe>),
        );

        assert!(!promoter.ensure(5).await);
        let (_, live) = broker.meta_fencing_epoch().try_snapshot().unwrap();
        assert!(!live, "the refusal must fence the broker");

        // The followers come back before the lease lapses.
        *probe.probes.lock().unwrap() = vec![at(1, Some(10)), at(2, Some(10)), at(3, Some(10))];
        assert!(
            promoter.ensure(5).await,
            "the recovered quorum must verify the same epoch"
        );
        let (epoch, live) = broker.meta_fencing_epoch().try_snapshot().unwrap();
        assert_eq!(epoch, 5);
        assert!(
            live,
            "the same live grant must reactivate the broker; anything else wedges \
             the range under its own lease until an external epoch change"
        );
    }

    /// A candidate whose own log does not reach the quorum-proven boundary
    /// must refuse AND publish that refusal: publishing the boundary instead
    /// would let the produce fast path acknowledge writes into offsets
    /// occupied by committed records this node never held. The refusal is a
    /// SUSPENSION, not a demotion — probes are a snapshot, and a stale
    /// follower answer can transiently place the boundary above this node's
    /// disk; releasing the epoch for that would wedge the range under its own
    /// live lease.
    #[tokio::test]
    async fn a_leader_behind_the_boundary_refuses_and_suspends() {
        let recorder = Arc::new(Recorder::default());
        let mut promoter = promoter(
            Arc::clone(&recorder),
            Some(fixed(
                vec![at(1, Some(50)), at(2, Some(90)), at(3, Some(90))],
                3,
            )),
        );
        assert!(!promoter.ensure(5).await);
        assert!(
            recorder.promoted.lock().unwrap().is_empty(),
            "a boundary beyond this node's log must never be published"
        );
        assert_eq!(*recorder.suspended.lock().unwrap(), vec![5]);
        assert!(
            recorder.demoted.lock().unwrap().is_empty(),
            "a possibly-transient refusal must not release the epoch"
        );
    }

    /// The REAL probe, not a double: a follower it cannot fence must come back
    /// absent, so promotion cannot count it.
    ///
    /// The tests above use a `QuorumProbe` double, which means the mapping from
    /// "the fence RPC failed" to "this replica is absent" — the safety property
    /// this whole change exists for — is not exercised by any of them. A future
    /// edit turning a fence failure back into a counted offset would leave them
    /// all green.
    ///
    /// The follower here is an address with nothing listening, which is the
    /// cheapest genuine failure: it exercises the same arm as an older peer, a
    /// refused grant, or a crashed replica. Real TLS material is built because
    /// the client needs it to exist, not because the handshake gets that far.
    #[tokio::test]
    async fn the_real_probe_reports_an_unfenceable_follower_as_absent() {
        let dir = tempfile::tempdir().unwrap();
        let leader_uuid = Uuid::from_u128(1);
        let follower_uuid = Uuid::from_u128(2);
        let broker = Arc::new(test_broker(dir.path(), 5));

        let certified = rcgen::generate_simple_self_signed(vec!["replica".to_owned()]).unwrap();
        let cert = rustls::pki_types::CertificateDer::from(certified.cert.der().to_vec());
        let mut trust_roots = rustls::RootCertStore::empty();
        trust_roots.add(cert.clone()).unwrap();
        let client = vtop_broker::replication::ReplicaStatusClient::new(
            vtop_broker::replication::ReplicaTlsMaterial {
                certificate_chain: vec![cert],
                private_key: rustls::pki_types::PrivatePkcs8KeyDer::from(
                    certified.signing_key.serialize_der(),
                )
                .into(),
                trust_roots,
            },
        )
        .unwrap()
        .with_timeout(std::time::Duration::from_millis(200));

        // Port 1 on loopback: reserved, and nothing this test could race with.
        let unreachable = "127.0.0.1:1".parse().unwrap();
        let probe = ReplicaPlaneProbe::new(
            Arc::clone(&broker) as Arc<dyn CandidateLocalView>,
            leader_uuid,
            client,
            vec![FollowerEndpoint {
                node_uuid: follower_uuid,
                addr: unreachable,
                // A literal address, so the probe uses it verbatim: this test
                // is about an unreachable follower, not about resolution.
                host: None,
                server_name: "replica".to_owned(),
            }],
            broker.range().clone(),
        );

        let probes = probe.probe(6).await;
        assert_eq!(probes.len(), 2, "the leader plus its one follower");
        let follower = probes
            .iter()
            .find(|entry| entry.node_id == follower_uuid)
            .expect("the follower must still appear, as absent");
        assert_eq!(
            follower.local_committed_offset, None,
            "a replica that could not be fenced must be absent from the quorum, \
             not counted at whatever offset it last reported"
        );
        // And the leader still counts itself: it holds the epoch by construction.
        let leader = probes
            .iter()
            .find(|entry| entry.node_id == leader_uuid)
            .expect("the leader probes its own disk");
        assert!(leader.local_committed_offset.is_some());
    }

    // --- #577: lineage verdicts on fenced answers --------------------------

    const LINEAGE_OLD_EPOCH: u64 = 18;
    /// A leadership between the old and the new one that the candidate never
    /// followed.
    const LINEAGE_RIVAL_EPOCH: u64 = 19;
    const LINEAGE_NEW_EPOCH: u64 = 20;

    fn lineage_range() -> vtop_protocol::RangeIdentity {
        vtop_protocol::RangeIdentity {
            topic: "events.v1".to_owned(),
            topic_epoch: 1,
            range_id: Uuid::from_u128(0xC1),
            range_generation: 0,
        }
    }

    /// A replica of `lineage_range` with its epoch journal, holding `records`
    /// records written under the old epoch by the old leader.
    fn lineage_replica(
        dir: &std::path::Path,
        node: Uuid,
        records: u64,
    ) -> (
        Arc<vtop_broker::replication::InProcessFollower>,
        vtop_broker::MetaFencingEpoch,
    ) {
        lineage_replica_at(dir, node, LINEAGE_OLD_EPOCH, records)
    }

    fn lineage_replica_at(
        dir: &std::path::Path,
        node: Uuid,
        epoch: u64,
        records: u64,
    ) -> (
        Arc<vtop_broker::replication::InProcessFollower>,
        vtop_broker::MetaFencingEpoch,
    ) {
        let range = lineage_range();
        let segment = vtop_log::ActiveSegment::create(
            dir.join("range.active"),
            vtop_log::SegmentDescriptor {
                segment_id: Uuid::from_u128(0xE1),
                topic: range.topic.clone(),
                topic_epoch: range.topic_epoch,
                lineage: vtop_log::RangeLineage {
                    range_id: range.range_id,
                    generation: range.range_generation,
                    key_range: vtop_log::KeyRange::full(),
                    parents: Vec::new(),
                },
                base_offset: 0,
            },
            vtop_log::SegmentConfig::default(),
        )
        .unwrap();
        let meta = vtop_broker::MetaFencingEpoch::new(epoch);
        let replica = Arc::new(
            vtop_broker::replication::InProcessFollower::new(
                node,
                segment,
                vtop_broker::ProducerEpochJournal::open(dir.join("epochs")).unwrap(),
                range.clone(),
                epoch,
                meta.clone(),
                vtop_broker::replication::ClusterCommittedOffset::new(0),
            )
            .unwrap(),
        );
        replica.set_fencing_epoch_journal(
            vtop_broker::fencing_epochs::FencingEpochJournal::open(dir.join("fencing-epochs"))
                .unwrap(),
        );
        append_lineage_records(&replica, epoch, 0..records);
        (replica, meta)
    }

    /// Append `offsets` to `replica` as the leader of `epoch` would.
    fn append_lineage_records(
        replica: &vtop_broker::replication::InProcessFollower,
        epoch: u64,
        offsets: std::ops::Range<u64>,
    ) {
        for offset in offsets {
            replica
                .apply_append(&vtop_protocol::ReplicaAppendRequest {
                    range: lineage_range(),
                    fencing_epoch: epoch,
                    leader_node_id: Uuid::from_u128(0xA0 + u128::from(epoch)),
                    expected_base_offset: offset,
                    producer_id: Uuid::from_u128(0xB1),
                    producer_epoch: 1,
                    first_sequence: offset,
                    records: vec![vtop_protocol::ProduceRecord {
                        timestamp_millis: 1_000,
                        key: b"k".to_vec(),
                        value: format!("e{epoch}v{offset}").into_bytes(),
                    }],
                })
                .unwrap();
        }
    }

    /// Replica-plane mTLS for the candidate (the client) and one follower
    /// (the server): the plane names a peer by the UUID in its certificate's
    /// CN, so each end gets its own self-signed identity and trusts both.
    fn lineage_tls(
        candidate: Uuid,
        follower: Uuid,
    ) -> (
        vtop_broker::replication::ReplicaTlsMaterial,
        vtop_broker::replication::ReplicaTlsMaterial,
    ) {
        let identity = |node: Uuid| {
            let key = rcgen::KeyPair::generate().unwrap();
            let mut params = rcgen::CertificateParams::new(vec!["replica".to_owned()]).unwrap();
            params.distinguished_name = rcgen::DistinguishedName::new();
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, node.to_string());
            let cert = params.self_signed(&key).unwrap();
            (cert.der().clone(), key.serialize_der())
        };
        let ours = identity(candidate);
        let theirs = identity(follower);
        let material = |(cert, key): &(rustls::pki_types::CertificateDer<'static>, Vec<u8>)| {
            let mut trust_roots = rustls::RootCertStore::empty();
            trust_roots.add(ours.0.clone()).unwrap();
            trust_roots.add(theirs.0.clone()).unwrap();
            vtop_broker::replication::ReplicaTlsMaterial {
                certificate_chain: vec![cert.clone()],
                private_key: rustls::pki_types::PrivatePkcs8KeyDer::from(key.clone()).into(),
                trust_roots,
            }
        };
        (material(&ours), material(&theirs))
    }

    /// Serve `replica` on the replica plane; the address it listens on.
    async fn serve_replica(
        material: vtop_broker::replication::ReplicaTlsMaterial,
        replica: Arc<dyn vtop_broker::replication::ReplicaPeerHandler>,
    ) -> (std::net::SocketAddr, tokio::sync::oneshot::Sender<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let node_id = replica.node_id();
        let server =
            vtop_broker::replication::ReplicaPeerServer::new(material, node_id, replica).unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let _ = server.serve(listener, stopped).await;
        });
        (addr, stop)
    }

    /// The candidate (node 1, holding 10 records with its epoch history), the
    /// served replica 2, and an unreachable replica 3: a 3-replica range in
    /// which replica 2's answer decides whether a majority answered.
    async fn probe_with_one_reachable_follower(
        candidate: Arc<dyn CandidateLocalView>,
        follower: Arc<vtop_broker::replication::InProcessFollower>,
    ) -> (
        Vec<crate::promotion::ReplicaProbe>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (probe, stop) = one_reachable_follower(candidate, follower).await;
        (probe.probe(LINEAGE_NEW_EPOCH).await, stop)
    }

    async fn one_reachable_follower(
        candidate: Arc<dyn CandidateLocalView>,
        follower: Arc<vtop_broker::replication::InProcessFollower>,
    ) -> (ReplicaPlaneProbe, tokio::sync::oneshot::Sender<()>) {
        let (client_material, server_material) =
            lineage_tls(Uuid::from_u128(1), follower.node_id());
        let follower_uuid = follower.node_id();
        let (addr, stop) = serve_replica(server_material, follower).await;
        let client = vtop_broker::replication::ReplicaStatusClient::new(client_material)
            .unwrap()
            .with_timeout(Duration::from_secs(5));
        let probe = ReplicaPlaneProbe::new(
            candidate,
            Uuid::from_u128(1),
            client,
            vec![
                FollowerEndpoint {
                    node_uuid: follower_uuid,
                    addr,
                    host: None,
                    server_name: "replica".to_owned(),
                },
                FollowerEndpoint {
                    node_uuid: Uuid::from_u128(3),
                    // Port 1 on loopback: reserved, nothing listens.
                    addr: "127.0.0.1:1".parse().unwrap(),
                    host: None,
                    server_name: "replica".to_owned(),
                },
            ],
            lineage_range(),
        );
        (probe, stop)
    }

    /// #727 through the REAL probe and peek: replica 2 holds nothing and
    /// replica 3 is down. While nothing says the range has records, as in a new
    /// range, replica 2 completes the majority. Once the candidate has seen a
    /// mark it does not, and seeing it there is no reason to campaign.
    #[tokio::test]
    async fn the_real_probe_leaves_an_empty_replica_out_once_a_mark_was_seen() {
        let candidate_dir = tempfile::tempdir().unwrap();
        let (candidate, _) = lineage_replica(candidate_dir.path(), Uuid::from_u128(1), 10);
        let follower_dir = tempfile::tempdir().unwrap();
        let (follower, meta) = lineage_replica(follower_dir.path(), Uuid::from_u128(2), 0);
        meta.set(LINEAGE_NEW_EPOCH);
        let view = Arc::clone(&candidate) as Arc<dyn CandidateLocalView>;
        let (probe, _stop) = one_reachable_follower(view, follower).await;
        let recorder = Arc::new(Recorder::default());
        let mut agent = promoter(recorder.clone(), Some(Arc::new(probe)));
        assert!(agent.ensure(LINEAGE_NEW_EPOCH).await, "a new range");
        assert!(agent.outlook(None, WARN_EVERY).await.majority);

        candidate.cluster_committed().advance_to(5);
        meta.set(LINEAGE_NEW_EPOCH + 1);
        assert!(!agent.ensure(LINEAGE_NEW_EPOCH + 1).await);
        assert_eq!(agent.without_records, uuids(&[2]));
        assert_eq!(
            recorder.last_reported(),
            Some(vtop_meta::PromotionOutcome::Refused {
                reason: vtop_meta::PromotionRefusal::LineageUnproven,
            })
        );
        let outlook = agent.outlook(None, WARN_EVERY).await;
        assert!(!outlook.majority, "{outlook:?}");
        // A later look, which knows these answers, still asks everyone. What
        // this node itself holds is not news to it.
        let known = KnownReplicas::of(&outlook.replicas);
        let again = agent.outlook(Some(&known), WARN_EVERY).await;
        assert_eq!(again.replicas.len(), 3, "{again:?}");
    }

    /// #727 through the REAL probe: a promotion is told the history of every
    /// replica it fenced, its own included, and of no other round. Without them
    /// no epoch could be ruled out, and every new leader would wait.
    #[tokio::test]
    async fn the_real_probe_returns_the_histories_its_fences_brought() {
        let candidate_dir = tempfile::tempdir().unwrap();
        let (candidate, _) = lineage_replica(candidate_dir.path(), Uuid::from_u128(1), 10);
        let follower_dir = tempfile::tempdir().unwrap();
        let (follower, meta) = lineage_replica(follower_dir.path(), Uuid::from_u128(2), 7);
        meta.set(LINEAGE_NEW_EPOCH);
        let view = Arc::clone(&candidate) as Arc<dyn CandidateLocalView>;
        let (probe, _stop) = one_reachable_follower(view, follower).await;
        assert_eq!(probe.histories(LINEAGE_NEW_EPOCH), [], "nobody was asked");
        probe.probe(LINEAGE_NEW_EPOCH).await;
        let brought: Vec<_> = probe
            .histories(LINEAGE_NEW_EPOCH)
            .iter()
            .map(|history| {
                (
                    history.node_id.as_u128(),
                    history.next_offset,
                    history.owns_a_record_of(LINEAGE_OLD_EPOCH),
                )
            })
            .collect();
        assert_eq!(
            brought,
            [(1, 10, true), (2, 7, true)],
            "replica 3 was not reached"
        );
        assert_eq!(
            probe.histories(LINEAGE_NEW_EPOCH + 1),
            [],
            "they speak for the epoch they were fenced at"
        );
    }

    /// Through the REAL probe: what a node hears before it asks metadata for
    /// the lease. Replica 2 is served, and names an epoch that is not in its
    /// history. Replica 3's port is closed, and replica 4 accepts and never says
    /// a word. Those who answer are heard, nobody waits longer than the budget, or
    /// than [`HEARD_AS_WELL`] once there is enough, and nobody is fenced.
    #[tokio::test]
    async fn the_real_probe_hears_which_epochs_the_replicas_know() {
        use vtop_broker::fencing_epochs::EpochStart;
        use vtop_broker::replication::HighestEpoch;
        const NAMED: u64 = LINEAGE_NEW_EPOCH + 5;
        let candidate_dir = tempfile::tempdir().unwrap();
        let (candidate, _) = lineage_replica(candidate_dir.path(), Uuid::from_u128(1), 10);
        let follower_dir = tempfile::tempdir().unwrap();
        let (follower, _) = lineage_replica(follower_dir.path(), Uuid::from_u128(2), 7);
        let mut journal = vtop_broker::fencing_epochs::FencingEpochJournal::open(
            follower_dir.path().join("fencing-epochs"),
        )
        .unwrap();
        let mut leader = journal.entries().to_vec();
        let last_epoch = leader.last().map(|last| last.epoch);
        leader.push(EpochStart {
            epoch: NAMED,
            start_offset: 9,
        });
        assert!(journal.take_leader_lineage(NAMED, &leader, 7, 0).unwrap());
        follower.set_fencing_epoch_journal(journal);

        let (client_material, server_material) =
            lineage_tls(Uuid::from_u128(1), follower.node_id());
        let (served, _stop) = serve_replica(server_material, follower.clone()).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let wordless = listener.local_addr().unwrap();
        let silent = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let endpoint = |node: u128, addr: std::net::SocketAddr| FollowerEndpoint {
            node_uuid: Uuid::from_u128(node),
            addr,
            host: None,
            server_name: "replica".to_owned(),
        };
        let mut probe = ReplicaPlaneProbe::new(
            candidate as Arc<dyn CandidateLocalView>,
            Uuid::from_u128(1),
            vtop_broker::replication::ReplicaStatusClient::new(client_material)
                .unwrap()
                .with_timeout(Duration::from_secs(60)),
            vec![
                endpoint(2, served),
                endpoint(3, "127.0.0.1:1".parse().unwrap()),
                endpoint(4, wordless),
            ],
            lineage_range(),
        );
        let expected = [
            EpochAnswer {
                node_uuid: Uuid::from_u128(1),
                next_offset: Some(10),
                last_epoch,
                highest: HighestEpoch::AtLeast(LINEAGE_OLD_EPOCH),
            },
            EpochAnswer {
                node_uuid: Uuid::from_u128(2),
                next_offset: Some(7),
                last_epoch,
                highest: HighestEpoch::AtLeast(NAMED),
            },
        ];
        let everybody = probe.known_epochs(Some(Duration::from_secs(3)), &|_| false);
        assert_eq!(everybody.await, expected);

        let budget = Duration::from_secs(60);
        let started = std::time::Instant::now();
        let enough = |answers: &[EpochAnswer]| answers.len() == 2;
        assert_eq!(probe.known_epochs(Some(budget), &enough).await, expected);
        let took = started.elapsed();
        assert!(took < budget / 4, "it waited {took:?} for replica 4");
        let own = probe.known_epochs(Some(budget), &|_| true).await;
        assert_eq!(own, expected[..1], "it needed nobody else");

        // One more that is well is heard too, whichever of them was enough. A busy
        // machine can be too slow for that, so more than once.
        probe.followers.push(endpoint(2, served));
        let mut heard = 0;
        for _ in 0..50 {
            heard = probe.known_epochs(Some(budget), &enough).await.len();
            if heard == 3 {
                break;
            }
        }
        assert_eq!(heard, 3, "the last one was never heard");
        assert_eq!(follower.held_fencing_epoch(), LINEAGE_OLD_EPOCH);
        silent.abort();
    }

    /// #727 through the REAL peek: what wakes a waiting candidate. Replica 2
    /// is served, replica 3's port is closed, and replica 4 accepts and never
    /// says a word. The answers that come are told apart from the ones that
    /// do not, within the budget; nothing is fenced; and once replica 2 has
    /// the history it lacked, the peek says so without waiting for replica 4.
    #[tokio::test]
    async fn the_real_peek_finds_a_replica_that_became_provable_and_waits_for_no_other() {
        let candidate_dir = tempfile::tempdir().unwrap();
        let (candidate, _) = lineage_replica(candidate_dir.path(), Uuid::from_u128(1), 10);
        let follower_dir = tempfile::tempdir().unwrap();
        let (follower, _) = lineage_replica(follower_dir.path(), Uuid::from_u128(2), 10);
        let empty = tempfile::tempdir().unwrap();
        let journal = |dir: &std::path::Path| {
            vtop_broker::fencing_epochs::FencingEpochJournal::open(dir.join("fencing-epochs"))
                .unwrap()
        };
        follower.set_fencing_epoch_journal(journal(empty.path()));

        let (client_material, server_material) =
            lineage_tls(Uuid::from_u128(1), follower.node_id());
        let (served, _stop) = serve_replica(server_material, follower.clone()).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let wordless = listener.local_addr().unwrap();
        let silent = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let endpoint = |node: u128, addr: std::net::SocketAddr| FollowerEndpoint {
            node_uuid: Uuid::from_u128(node),
            addr,
            host: None,
            server_name: "replica".to_owned(),
        };
        let probe = ReplicaPlaneProbe::new(
            candidate as Arc<dyn CandidateLocalView>,
            Uuid::from_u128(1),
            vtop_broker::replication::ReplicaStatusClient::new(client_material)
                .unwrap()
                .with_timeout(Duration::from_secs(60)),
            vec![
                endpoint(2, served),
                endpoint(3, "127.0.0.1:1".parse().unwrap()),
                endpoint(4, wordless),
            ],
            lineage_range(),
        );
        let answer_of = |peeked: &[ReplicaPeek], node: u128| {
            peeked
                .iter()
                .find(|peek| peek.node_uuid == Uuid::from_u128(node))
                .unwrap_or_else(|| panic!("replica {node} is accounted for: {peeked:?}"))
                .answer
        };
        let held = |provable: bool| {
            Some(PeekedReplica {
                provable,
                next_offset: Some(10),
            })
        };

        let budget = Duration::from_secs(3);
        let first = probe.peek(Some(budget), None).await;
        assert_eq!(answer_of(&first, 1), held(true), "this node itself");
        assert_eq!(answer_of(&first, 2), held(false), "no history to compare");
        assert_eq!(answer_of(&first, 3), None, "unreachable");
        assert_eq!(answer_of(&first, 4), None, "it never answered");
        let known = KnownReplicas::of(&first);
        let again = probe.peek(Some(budget), Some(&known)).await;
        assert!(!again.iter().any(|peek| known.is_news(peek)), "{again:?}");

        // Repaired: its own journal again.
        follower.set_fencing_epoch_journal(journal(follower_dir.path()));
        let budget = Duration::from_secs(60);
        let started = std::time::Instant::now();
        let repaired = probe.peek(Some(budget), Some(&known)).await;
        let took = started.elapsed();
        assert_eq!(answer_of(&repaired, 2), held(true));
        assert!(known.is_news(repaired.last().unwrap()), "{repaired:?}");
        assert!(
            took < budget / 4,
            "the news was there, and the peek waited {took:?} for replica 4"
        );
        assert_eq!(
            follower.held_fencing_epoch(),
            LINEAGE_OLD_EPOCH,
            "a peek fences nobody"
        );
        silent.abort();
    }

    /// Replica 2 has five records that this node does not have, and keeps them in dispute
    /// since this node fenced it. It leaves them out of its status, so that a leader sends
    /// its own in their place. To a node that stands for election they are records that it
    /// lacks, so a look and a campaign go by the disk, as a fence does.
    #[tokio::test]
    async fn the_real_probe_sees_records_that_a_replica_keeps_in_dispute() {
        let candidate_dir = tempfile::tempdir().unwrap();
        let (candidate, _) = lineage_replica(candidate_dir.path(), Uuid::from_u128(1), 5);
        let follower_dir = tempfile::tempdir().unwrap();
        let (follower, meta) = lineage_replica(follower_dir.path(), Uuid::from_u128(2), 10);
        meta.set(LINEAGE_NEW_EPOCH);
        let mut history = candidate.epoch_starts();
        history.push(vtop_broker::fencing_epochs::EpochStart {
            epoch: LINEAGE_NEW_EPOCH,
            start_offset: 5,
        });
        let me = Some(Uuid::from_u128(1));
        let fenced = follower.fence_sent_by(me, LINEAGE_NEW_EPOCH, &history);
        assert_eq!(
            fenced.unwrap().next_offset,
            10,
            "precondition: it keeps them"
        );
        assert_eq!(follower.replication_status(), (5, 5), "precondition");

        let view = Arc::clone(&candidate) as Arc<dyn CandidateLocalView>;
        let (probe, _stop) = one_reachable_follower(view, Arc::clone(&follower)).await;
        let budget = Some(Duration::from_secs(60));
        let seen = probe.peek(budget, None).await;
        let second = seen.iter().find(|it| it.node_uuid == Uuid::from_u128(2));
        let second = second.expect("everybody is listed");
        assert_eq!(second.answer.unwrap().next_offset, Some(10));
        assert_eq!(second.epoch_starts, follower.epoch_starts());

        let heard = probe.known_epochs(budget, &|_| false).await;
        let second = heard.iter().find(|it| it.node_uuid == Uuid::from_u128(2));
        assert_eq!(second.unwrap().next_offset, Some(10));
    }

    /// #577 through the REAL probe and fence: replica 2 holds the same ten
    /// records as the candidate but has no epoch history (records written
    /// before its journal existed, or a journal restarted empty), so its
    /// fence reconciles nothing and it answers 10 regardless of whose
    /// writes those are. Replica 3 is down. By offset, {1, 2} is a majority
    /// of three and the boundary establishes at 10; replica 2's lineage is
    /// Unknown, so it must not.
    #[tokio::test]
    async fn the_real_probe_does_not_count_a_replica_whose_lineage_is_unknown() {
        let candidate_dir = tempfile::tempdir().unwrap();
        let (candidate, _) = lineage_replica(candidate_dir.path(), Uuid::from_u128(1), 10);
        assert!(
            !candidate.epoch_starts().is_empty(),
            "precondition: the candidate can vouch for its own history"
        );
        let follower_dir = tempfile::tempdir().unwrap();
        let (follower, meta) = lineage_replica(follower_dir.path(), Uuid::from_u128(2), 10);
        // Restarted over an empty journal: records without history.
        let empty = tempfile::tempdir().unwrap();
        follower.set_fencing_epoch_journal(
            vtop_broker::fencing_epochs::FencingEpochJournal::open(
                empty.path().join("fencing-epochs"),
            )
            .unwrap(),
        );
        assert!(follower.epoch_starts().is_empty(), "precondition");
        meta.set(LINEAGE_NEW_EPOCH);

        let (probes, _stop) =
            probe_with_one_reachable_follower(candidate as Arc<dyn CandidateLocalView>, follower)
                .await;
        let answer = probes
            .iter()
            .find(|probe| probe.node_id == Uuid::from_u128(2))
            .expect("replica 2 answers");
        assert_eq!(
            answer.local_committed_offset,
            Some(10),
            "precondition: the replica was fenced and answered with the candidate's offset"
        );

        let promotion = crate::promotion::establish(&probes, 3, Uuid::from_u128(1), None);
        assert!(
            matches!(
                promotion,
                crate::promotion::Promotion::LineageUnproven { .. }
            ),
            "an Unknown-lineage replica completed the majority by its offset alone, or the \
             refusal did not name lineage (#636): {promotion:?}"
        );
    }

    /// #577, the control: a replica that took five records from a deposed
    /// leadership is reconciled by the fence. It discards them and then
    /// answers on the candidate's lineage. Reconciled answers count, so the
    /// same majority establishes.
    ///
    /// The discard is proven safe (#611). The candidate holds records from 5
    /// under the rival epoch, a leadership established after the old one,
    /// and they are not the replica's. So the old epoch's records from 5
    /// never reached a quorum.
    #[tokio::test]
    async fn the_real_probe_counts_a_replica_that_reconciled_before_answering() {
        let candidate_dir = tempfile::tempdir().unwrap();
        let (candidate, candidate_meta) =
            lineage_replica(candidate_dir.path(), Uuid::from_u128(1), 5);
        candidate_meta.set(LINEAGE_RIVAL_EPOCH);
        candidate.adopt_fencing_epoch(LINEAGE_RIVAL_EPOCH);
        append_lineage_records(&candidate, LINEAGE_RIVAL_EPOCH, 5..8);
        let follower_dir = tempfile::tempdir().unwrap();
        let (follower, meta) = lineage_replica(follower_dir.path(), Uuid::from_u128(2), 10);
        meta.set(LINEAGE_NEW_EPOCH);

        let (probes, _stop) =
            probe_with_one_reachable_follower(candidate as Arc<dyn CandidateLocalView>, follower)
                .await;
        let answer = probes
            .iter()
            .find(|probe| probe.node_id == Uuid::from_u128(2))
            .expect("replica 2 answers");
        assert_eq!(answer.local_committed_offset, Some(5));
        assert_eq!(
            answer.lineage,
            vtop_meta::AnswerLineage::Reconciled {
                truncated_records: 5
            }
        );
        let promotion = crate::promotion::establish(&probes, 3, Uuid::from_u128(1), None);
        assert!(
            matches!(
                promotion,
                crate::promotion::Promotion::Established {
                    committed_offset: 5,
                    ..
                }
            ),
            "{promotion:?}"
        );
    }

    /// The same two logs, where something recorded speaks against the candidate. It is
    /// asked once its own log stands still. The replica is stopped and answers, and
    /// keeps what it holds. So it does not agree, and is not counted. When the candidate
    /// asks as the leader, the replica is cut as above.
    #[tokio::test]
    async fn the_real_probe_cuts_nobody_until_the_candidate_may() {
        let candidate_dir = tempfile::tempdir().unwrap();
        let (candidate, candidate_meta) =
            lineage_replica(candidate_dir.path(), Uuid::from_u128(1), 5);
        candidate_meta.set(LINEAGE_RIVAL_EPOCH);
        candidate.adopt_fencing_epoch(LINEAGE_RIVAL_EPOCH);
        append_lineage_records(&candidate, LINEAGE_RIVAL_EPOCH, 5..8);
        let follower_dir = tempfile::tempdir().unwrap();
        let (follower, meta) = lineage_replica(follower_dir.path(), Uuid::from_u128(2), 10);
        meta.set(LINEAGE_NEW_EPOCH);
        let view = candidate as Arc<dyn CandidateLocalView>;
        let (probe, _stop) = one_reachable_follower(view, Arc::clone(&follower)).await;

        for (may, holds, lineage) in [
            (false, 10, vtop_meta::AnswerLineage::Unknown),
            (
                true,
                5,
                vtop_meta::AnswerLineage::Reconciled {
                    truncated_records: 5,
                },
            ),
        ] {
            let asked = std::sync::Mutex::new(Vec::new());
            let may_cut = |log_end: u64, history: &[vtop_broker::fencing_epochs::EpochStart]| {
                let newest = history.iter().rfind(|it| it.start_offset < log_end);
                let newest = newest.map(|it| (it.epoch, it.start_offset));
                asked.lock().unwrap().push((log_end, newest));
                may
            };
            let answers = probe
                .probe_within(LINEAGE_NEW_EPOCH, None, &may_cut, None)
                .await;
            let own = (8, Some((LINEAGE_RIVAL_EPOCH, 5)));
            assert_eq!(*asked.lock().unwrap(), vec![own]);
            let answer = answers.iter().find(|it| it.node_id == follower.node_id());
            let answer = answer.expect("replica 2 answers");
            assert_eq!(answer.local_committed_offset, Some(holds));
            assert_eq!(answer.lineage, lineage);
            assert_eq!(follower.next_offset(), holds);
            assert_eq!(probe.histories(LINEAGE_NEW_EPOCH).len(), 2);
        }
        // One that did not answer the first fence is not asked by the second.
        let nobody = probe
            .probe_within(LINEAGE_NEW_EPOCH, None, &|_, _| true, Some(&[]))
            .await;
        assert_eq!(nobody.len(), 1, "{nobody:?}");
        assert_eq!(nobody[0].node_id, Uuid::from_u128(1));
    }

    /// #611: the shape the control above used to have, which is the loss.
    /// The replica took three records from a rival leadership the candidate
    /// never followed. In a three-replica range the rival leader (replica 3,
    /// now down) and this replica are a quorum, so they may be acknowledged.
    /// The candidate holds nothing from 5, so it proves nothing against
    /// them. The replica keeps them and answers 8, its answer counts, and
    /// the vote restriction refuses the candidate. It used to discard them
    /// and promote the candidate at 5.
    #[tokio::test]
    async fn a_replica_holding_a_rival_leaderships_records_refuses_a_candidate_without_them() {
        let candidate_dir = tempfile::tempdir().unwrap();
        let (candidate, _) = lineage_replica(candidate_dir.path(), Uuid::from_u128(1), 5);
        let follower_dir = tempfile::tempdir().unwrap();
        let (follower, meta) = lineage_replica(follower_dir.path(), Uuid::from_u128(2), 5);
        meta.set(LINEAGE_RIVAL_EPOCH);
        follower.adopt_fencing_epoch(LINEAGE_RIVAL_EPOCH);
        append_lineage_records(&follower, LINEAGE_RIVAL_EPOCH, 5..8);
        meta.set(LINEAGE_NEW_EPOCH);
        let follower_view = follower.clone();

        let (probes, _stop) =
            probe_with_one_reachable_follower(candidate as Arc<dyn CandidateLocalView>, follower)
                .await;
        assert_eq!(
            follower_view.next_offset(),
            8,
            "the fence discarded the rival leadership's records"
        );
        let answer = probes
            .iter()
            .find(|probe| probe.node_id == Uuid::from_u128(2))
            .expect("replica 2 answers");
        assert_eq!(answer.local_committed_offset, Some(8));
        assert_eq!(answer.lineage, vtop_meta::AnswerLineage::Agreed);
        let promotion = crate::promotion::establish(&probes, 3, Uuid::from_u128(1), None);
        assert_eq!(
            promotion,
            crate::promotion::Promotion::CandidateBehindVoters {
                candidate_offset: 5,
                votes: 1,
                required: 2,
                most_complete: (Uuid::from_u128(2), 8),
            }
        );
    }

    /// #640 on the lease-driven path (#648 review). The candidate is a
    /// `LocalBroker`, as `run_leader` probes it: its view stops nothing and
    /// adopts the new epoch only when the publisher promotes it, after the
    /// probe. So its own history does not yet name the new epoch when it
    /// fences. The follower behind it must still end with the leader's
    /// history once the leader catches it up: the leader writes under the new
    /// epoch from its tail, 10, and records 5..10 stay epoch 18's.
    #[tokio::test]
    async fn a_lease_driven_leaders_follower_ends_with_the_leaders_history() {
        // The candidate's directory: ten records under 18, written while it
        // was a follower, then reopened as a broker (the role flip).
        let candidate_dir = tempfile::tempdir().unwrap();
        drop(lineage_replica(
            candidate_dir.path(),
            Uuid::from_u128(1),
            10,
        ));
        let candidate = Arc::new(
            LocalBroker::new(
                vtop_log::ActiveSegment::recover(candidate_dir.path().join("range.active"))
                    .unwrap(),
                vtop_broker::ProducerEpochJournal::open(candidate_dir.path().join("epochs"))
                    .unwrap(),
                lineage_range(),
                LINEAGE_OLD_EPOCH,
            )
            .unwrap(),
        );
        candidate.set_fencing_epoch_journal(
            vtop_broker::fencing_epochs::FencingEpochJournal::open(
                candidate_dir.path().join("fencing-epochs"),
            )
            .unwrap(),
        );
        let follower_dir = tempfile::tempdir().unwrap();
        let (follower, meta) = lineage_replica(follower_dir.path(), Uuid::from_u128(2), 5);
        meta.set(LINEAGE_NEW_EPOCH);
        let follower_view = follower.clone();

        let (probes, _stop) = probe_with_one_reachable_follower(
            candidate.clone() as Arc<dyn CandidateLocalView>,
            follower,
        )
        .await;
        assert_eq!(
            probes
                .iter()
                .find(|probe| probe.node_id == Uuid::from_u128(2))
                .and_then(|probe| probe.local_committed_offset),
            Some(5),
            "precondition: the follower was fenced"
        );
        // The publisher's promotion, after the probe.
        candidate.adopt_fencing_epoch(LINEAGE_NEW_EPOCH);
        // The leader catches the follower up on its own records 5..10, then
        // sends its first record under the new epoch.
        for offset in 5..11 {
            let written_under = if offset < 10 {
                LINEAGE_OLD_EPOCH
            } else {
                LINEAGE_NEW_EPOCH
            };
            follower_view
                .apply_append(&vtop_protocol::ReplicaAppendRequest {
                    range: lineage_range(),
                    fencing_epoch: LINEAGE_NEW_EPOCH,
                    leader_node_id: Uuid::from_u128(1),
                    expected_base_offset: offset,
                    producer_id: Uuid::from_u128(0xB1),
                    producer_epoch: 1,
                    first_sequence: offset,
                    records: vec![vtop_protocol::ProduceRecord {
                        timestamp_millis: 1_000,
                        key: b"k".to_vec(),
                        value: format!("e{written_under}v{offset}").into_bytes(),
                    }],
                })
                .unwrap();
        }
        let leader_history = candidate.epoch_starts();
        assert_eq!(
            leader_history,
            vec![
                vtop_broker::fencing_epochs::EpochStart {
                    epoch: LINEAGE_OLD_EPOCH,
                    start_offset: 0,
                },
                vtop_broker::fencing_epochs::EpochStart {
                    epoch: LINEAGE_NEW_EPOCH,
                    start_offset: 10,
                },
            ],
            "precondition: the leader adopted the new epoch at its tail"
        );
        assert_eq!(
            follower_view.epoch_starts(),
            leader_history,
            "the follower must file 5..10 under 18 and 10 on under the new epoch, as the \
             leader does"
        );
    }

    /// #611, through the REAL probe and fence. Safety invariant: a record
    /// acknowledged on a quorum survives every promotion, so no candidate
    /// that lacks it is established.
    ///
    /// RF=3, leader L (replica 3), replicas R (replica 2) and C (the
    /// candidate, node 1). L appended offsets 5..10 under the old epoch and
    /// R acked them, so they reached a quorum {L, R} and L acknowledged the
    /// producer. L died before R learned the commit mark had moved past 5,
    /// so R's high-water mark is still 5. C never got 5..10 and wins the
    /// next epoch.
    ///
    /// C adopts the new epoch at its own tail before it sends its history,
    /// so R sees `[old@0, new@5]` against its own `[old@0, new@10]`. That
    /// is not a disagreement about any record C holds: C holds nothing at
    /// or above 5. R must keep 5..10 and answer 10, which refuses C the
    /// vote (Raft §5.4.1) and names R as the replica that should lead.
    #[tokio::test]
    async fn a_replica_ahead_of_the_candidate_in_its_own_epoch_keeps_its_records_and_refuses() {
        let candidate_dir = tempfile::tempdir().unwrap();
        let (candidate, _) = lineage_replica(candidate_dir.path(), Uuid::from_u128(1), 5);
        let follower_dir = tempfile::tempdir().unwrap();
        let (follower, meta) = lineage_replica(follower_dir.path(), Uuid::from_u128(2), 10);
        // R learned only that 0..5 committed; 5..10 are acknowledged, but
        // the mark that says so never reached it.
        follower.cluster_committed().advance_to(5);
        meta.set(LINEAGE_NEW_EPOCH);
        let follower_view = follower.clone();

        let (probes, _stop) =
            probe_with_one_reachable_follower(candidate as Arc<dyn CandidateLocalView>, follower)
                .await;

        assert_eq!(
            follower_view.next_offset(),
            10,
            "the fence discarded {} acknowledged record(s) from replica 2 to agree \
             with a candidate that simply never received them",
            10 - follower_view.next_offset()
        );
        let answer = probes
            .iter()
            .find(|probe| probe.node_id == Uuid::from_u128(2))
            .expect("replica 2 answers");
        assert_eq!(
            answer.local_committed_offset,
            Some(10),
            "replica 2 must answer with everything it holds: {answer:?}"
        );
        let promotion = crate::promotion::establish(&probes, 3, Uuid::from_u128(1), None);
        assert_eq!(
            promotion,
            crate::promotion::Promotion::CandidateBehindVoters {
                candidate_offset: 5,
                votes: 1,
                required: 2,
                most_complete: (Uuid::from_u128(2), 10),
            },
            "a candidate missing acknowledged records 5..10 must be refused, and \
             the replica holding them named"
        );
    }

    /// #616 review (cubic P1): "the candidate holds nothing at or above the
    /// divergence" must be judged against what the candidate HOLDS (its next
    /// offset), not its durable frontier.
    ///
    /// The candidate holds epoch-18 records to 5 durably and its own epoch-19
    /// records 5..8 not yet durable (fsync held), so it votes 5 but holds
    /// 8. The replica holds epoch-18 records to 5 durably, a different
    /// epoch-18 record at 5 and epoch-19 records 6..10, none durable. It
    /// keeps them (nothing proves them unacknowledged) and answers 5.
    /// Divergence at 5 is inside the candidate's held suffix, so the answer
    /// is NOT proven. Judged against the vote of 5 it came back Agreed and
    /// counted as a grant: a replica holding a different record at 5 than
    /// the candidate would have established it.
    #[tokio::test]
    async fn a_divergence_inside_the_candidates_undurable_suffix_is_not_proven() {
        let candidate_dir = tempfile::tempdir().unwrap();
        let (candidate, candidate_meta) =
            lineage_replica(candidate_dir.path(), Uuid::from_u128(1), 5);
        candidate_meta.set(LINEAGE_RIVAL_EPOCH);
        candidate.adopt_fencing_epoch(LINEAGE_RIVAL_EPOCH);
        candidate.set_hold_fsync(true);
        append_lineage_records(&candidate, LINEAGE_RIVAL_EPOCH, 5..8);
        assert_eq!(
            (candidate.local_committed_offset(), candidate.next_offset()),
            (5, 8),
            "precondition: the candidate holds more than it votes"
        );

        let follower_dir = tempfile::tempdir().unwrap();
        let (follower, meta) = lineage_replica(follower_dir.path(), Uuid::from_u128(2), 5);
        follower.set_hold_fsync(true);
        append_lineage_records(&follower, LINEAGE_OLD_EPOCH, 5..6);
        meta.set(LINEAGE_RIVAL_EPOCH);
        follower.adopt_fencing_epoch(LINEAGE_RIVAL_EPOCH);
        append_lineage_records(&follower, LINEAGE_RIVAL_EPOCH, 6..10);
        meta.set(LINEAGE_NEW_EPOCH);
        let follower_view = follower.clone();

        let (probes, _stop) =
            probe_with_one_reachable_follower(candidate as Arc<dyn CandidateLocalView>, follower)
                .await;
        assert_eq!(
            follower_view.next_offset(),
            10,
            "precondition: the replica kept its records"
        );
        let answer = probes
            .iter()
            .find(|probe| probe.node_id == Uuid::from_u128(2))
            .expect("replica 2 answers");
        assert_eq!(
            answer.lineage,
            vtop_meta::AnswerLineage::Unknown,
            "a replica disagreeing about a record the candidate holds was judged \
             {:?}: {answer:?}",
            answer.lineage
        );
        let promotion = crate::promotion::establish(&probes, 3, Uuid::from_u128(1), None);
        assert!(
            !matches!(promotion, crate::promotion::Promotion::Established { .. }),
            "{promotion:?}"
        );
    }

    /// #577, and what live-chaos scenarios 09 and 11-13 caught in a first
    /// draft: a FRESH range's first promotion. The lease-led leader's broker
    /// sits at epoch 0 with an empty log and no epoch adopted yet, so the
    /// history it sends is empty - and the replica it fences holds nothing
    /// either. Nothing is disputed, so both answers count and the range
    /// promotes at 0, as it always did.
    #[tokio::test]
    async fn a_fresh_ranges_first_promotion_is_not_refused_for_lineage() {
        let candidate_dir = tempfile::tempdir().unwrap();
        let candidate = Arc::new(test_broker(candidate_dir.path(), 0));
        assert!(
            candidate.epoch_starts().is_empty(),
            "precondition: a lease-led broker before its first adoption"
        );
        let follower_dir = tempfile::tempdir().unwrap();
        let (follower, meta) = lineage_replica(follower_dir.path(), Uuid::from_u128(2), 0);
        meta.set(LINEAGE_NEW_EPOCH);

        let (probes, _stop) =
            probe_with_one_reachable_follower(candidate as Arc<dyn CandidateLocalView>, follower)
                .await;
        assert!(
            probes
                .iter()
                .filter(|probe| probe.local_committed_offset.is_some())
                .all(|probe| probe.lineage == vtop_meta::AnswerLineage::Agreed),
            "{probes:?}"
        );
        let promotion = crate::promotion::establish(&probes, 3, Uuid::from_u128(1), None);
        assert!(
            matches!(
                promotion,
                crate::promotion::Promotion::Established {
                    committed_offset: 0,
                    ..
                }
            ),
            "{promotion:?}"
        );
    }

    /// #612 Q3, the shape through the REAL probe and fence: a lease-led
    /// broker on a wiped disk (epoch 0, no records, no history) against a
    /// follower with history and ten records. The follower's answer is
    /// Unknown, because nothing can be compared with an empty vector. The
    /// candidate's own 0 is Agreed. The round is a quorum miss with one
    /// unproven answer, which is the case the promoter now stands aside on.
    #[tokio::test]
    async fn the_real_probe_leaves_an_empty_candidate_unable_to_judge_a_replica_with_records() {
        let candidate_dir = tempfile::tempdir().unwrap();
        let candidate = Arc::new(test_broker(candidate_dir.path(), 0));
        assert!(candidate.epoch_starts().is_empty(), "precondition");
        let follower_dir = tempfile::tempdir().unwrap();
        let (follower, meta) = lineage_replica(follower_dir.path(), Uuid::from_u128(2), 10);
        meta.set(LINEAGE_NEW_EPOCH);

        let (probes, _stop) =
            probe_with_one_reachable_follower(candidate as Arc<dyn CandidateLocalView>, follower)
                .await;
        let own = probes
            .iter()
            .find(|probe| probe.node_id == Uuid::from_u128(1))
            .expect("the candidate answers");
        assert_eq!(
            (own.local_committed_offset, own.lineage),
            (Some(0), vtop_meta::AnswerLineage::Agreed)
        );
        let answer = probes
            .iter()
            .find(|probe| probe.node_id == Uuid::from_u128(2))
            .expect("replica 2 answers");
        assert_eq!(
            (answer.local_committed_offset, answer.lineage),
            (Some(10), vtop_meta::AnswerLineage::Unknown)
        );
        assert_eq!(
            crate::promotion::establish(&probes, 3, Uuid::from_u128(1), None),
            crate::promotion::Promotion::LineageUnproven {
                answered: 1,
                required: 2,
                unproven: 1,
            }
        );
    }

    /// #577: the evidence a promotion reports carries each answer's verdict,
    /// the uncounted Unknown one included, and the vote and boundary are the
    /// counted answers' - so a reader recomputing them from the record gets
    /// what `establish` decided.
    #[tokio::test]
    async fn the_promotion_record_carries_each_answers_lineage() {
        let recorder = Arc::new(Recorder::default());
        let mut promoter = promoter(
            Arc::clone(&recorder),
            Some(fixed(
                vec![
                    at(1, Some(100)),
                    at_with(
                        2,
                        90,
                        vtop_meta::AnswerLineage::Reconciled {
                            truncated_records: 4,
                        },
                    ),
                    at_with(3, 500, vtop_meta::AnswerLineage::Unknown),
                ],
                3,
            )),
        );
        assert!(promoter.ensure(7).await);
        let Some(vtop_meta::PromotionOutcome::Established {
            boundary_offset,
            quorum,
            votes,
            required,
            ..
        }) = recorder.last_reported()
        else {
            panic!("{:?}", recorder.last_reported())
        };
        assert_eq!(boundary_offset, Some(90), "the unknown 500 is not counted");
        assert_eq!((votes, required), (2, 2));
        assert_eq!(
            quorum
                .iter()
                .map(|answer| (answer.node_uuid.as_u128(), answer.offset, answer.lineage))
                .collect::<Vec<_>>(),
            vec![
                (1, 100, Some(vtop_meta::AnswerLineage::Agreed)),
                (
                    2,
                    90,
                    Some(vtop_meta::AnswerLineage::Reconciled {
                        truncated_records: 4
                    })
                ),
                (3, 500, Some(vtop_meta::AnswerLineage::Unknown)),
            ]
        );
    }

    /// An attestation source that answers with what it was given (#636).
    struct FixedAttestation(Result<Option<vtop_meta::PromotionAttestation>, String>);

    #[async_trait::async_trait]
    impl AttestationSource for FixedAttestation {
        async fn read(&self) -> Result<Option<vtop_meta::PromotionAttestation>, String> {
            self.0.clone()
        }
    }

    fn attestation_naming(node: u128) -> vtop_meta::PromotionAttestation {
        vtop_meta::PromotionAttestation {
            attestation_id: Uuid::from_u128(0x636),
            replica_node_uuid: Uuid::from_u128(node),
            operator: "oncall".to_owned(),
            attested_at_ms: 1_700_000_000_000,
            accepted_mark: None,
        }
    }

    /// The #607 shape: every replica holds 100 records and none has epoch
    /// history, so every answer is Unknown.
    fn history_less() -> Arc<FixedProbe> {
        fixed(
            vec![
                at_with(1, 100, vtop_meta::AnswerLineage::Unknown),
                at_with(2, 100, vtop_meta::AnswerLineage::Unknown),
                at_with(3, 100, vtop_meta::AnswerLineage::Unknown),
            ],
            3,
        )
    }

    fn refused_for(promoter: &Promoter, reason: vtop_meta::PromotionRefusal) -> u64 {
        promoter
            .refusals
            .snapshot()
            .into_iter()
            .find(|(counted, _)| *counted == reason)
            .map_or(0, |(_, total)| total)
    }

    /// #636, the safety half: WITHOUT an attestation naming this node,
    /// #607's rule holds exactly - a range whose answers are all Unknown
    /// does not promote, however many answered - whether metadata holds no
    /// attestation, one naming another replica, or cannot be read. The
    /// refusal now says why: lineage, not a shortfall, in the record and the
    /// metric alike.
    #[tokio::test]
    async fn without_an_attestation_naming_it_a_history_less_range_never_promotes() {
        for (case, source) in [
            ("no attestation source", None),
            (
                "no attestation recorded",
                Some(Arc::new(FixedAttestation(Ok(None))) as Arc<dyn AttestationSource>),
            ),
            (
                "an attestation naming another replica",
                Some(Arc::new(FixedAttestation(Ok(Some(attestation_naming(2))))) as _),
            ),
            (
                "an attestation that cannot be read",
                Some(Arc::new(FixedAttestation(Err("metadata unreachable".to_owned()))) as _),
            ),
        ] {
            let recorder = Arc::new(Recorder::default());
            let mut candidate = promoter(Arc::clone(&recorder), Some(history_less()));
            candidate.attestations = source;
            assert!(!candidate.ensure(7).await, "{case}: promoted");
            assert!(
                recorder.promoted.lock().unwrap().is_empty(),
                "{case}: a boundary was exposed"
            );
            assert_eq!(
                recorder.last_reported(),
                Some(vtop_meta::PromotionOutcome::Refused {
                    reason: vtop_meta::PromotionRefusal::LineageUnproven,
                }),
                "{case}: the refusal must name lineage, not a quorum shortfall"
            );
            assert!(candidate.take_stand_aside(), "{case}");
            assert_eq!(
                refused_for(&candidate, vtop_meta::PromotionRefusal::LineageUnproven),
                1,
                "{case}"
            );
            assert_eq!(
                refused_for(&candidate, vtop_meta::PromotionRefusal::QuorumUnavailable),
                0,
                "{case}"
            );
            assert_eq!(candidate.refusals.attested(), 0, "{case}");
        }
    }

    /// #636: an attestation naming another replica makes even a candidate
    /// that HAS history, and so would otherwise hold the lease and retry,
    /// stand aside: the operator chose the other replica's log.
    #[tokio::test]
    async fn an_attestation_naming_another_replica_makes_a_candidate_stand_aside() {
        let probes = || {
            fixed(
                vec![
                    at(1, Some(100)),
                    at_with(2, 100, vtop_meta::AnswerLineage::Unknown),
                    at(3, None),
                ],
                3,
            )
        };
        let mut retrying = promoter(Arc::new(Recorder::default()), Some(probes()));
        assert!(!retrying.ensure(7).await);
        assert!(
            retrying.take_quorum_miss(),
            "no attestation: a retryable miss"
        );
        let mut deferring = promoter(Arc::new(Recorder::default()), Some(probes()));
        deferring.attestations = Some(Arc::new(FixedAttestation(Ok(Some(attestation_naming(2))))));
        assert!(!deferring.ensure(7).await);
        assert!(deferring.take_stand_aside());
        assert!(!deferring.take_quorum_miss());
    }

    /// #636, the override: with a live attestation naming THIS node, the
    /// history-less range promotes, counting the Unknown answers - and the
    /// report carries the attestation and every verdict, so the record shows
    /// what was counted on the operator's word.
    #[tokio::test]
    async fn an_attestation_naming_the_candidate_lets_it_promote_and_is_reported() {
        let recorder = Arc::new(Recorder::default());
        let mut candidate = promoter(Arc::clone(&recorder), Some(history_less()));
        candidate.attestations = Some(Arc::new(FixedAttestation(Ok(Some(attestation_naming(1))))));
        assert!(candidate.ensure(7).await);
        assert_eq!(*recorder.promoted.lock().unwrap(), vec![(7, Some(100))]);
        let Some(vtop_meta::PromotionOutcome::Established {
            boundary_offset,
            quorum,
            votes,
            required,
            attestation,
            ..
        }) = recorder.last_reported()
        else {
            panic!("{:?}", recorder.last_reported())
        };
        assert_eq!(boundary_offset, Some(100));
        assert_eq!((votes, required), (3, 2));
        assert_eq!(attestation, Some(attestation_naming(1)));
        assert!(quorum
            .iter()
            .all(|answer| answer.lineage == Some(vtop_meta::AnswerLineage::Unknown)));
        assert_eq!(candidate.refusals.attested(), 1);
    }

    /// An operator named this node, and it had no majority. Before it asks again at the
    /// same epoch, the operator names another one, whose records then count, or the
    /// attestation is gone. So this node has to stop if it lacks some. A read that
    /// fails says nothing about the choice, which stands.
    #[tokio::test]
    async fn a_node_that_is_named_no_more_leads_as_any_other() {
        let read = |answer| Some(Arc::new(FixedAttestation(answer)) as Arc<dyn AttestationSource>);
        let named = || Ok(Some(attestation_naming(1)));
        for (case, then, expected) in [
            ("still named", named(), Some(7)),
            ("another one", Ok(Some(attestation_naming(2))), None),
            ("nobody", Ok(None), None),
            ("no answer", Err("unreachable".to_owned()), Some(7)),
        ] {
            let alone = fixed(vec![at(1, Some(100)), at(2, None), at(3, None)], 3);
            let mut candidate = promoter(Arc::new(Recorder::default()), Some(alone));
            candidate.lease_view = Some(vtop_broker::MetaFencingEpoch::new(7));
            candidate.attestations = read(named());
            candidate.unchecked_epoch = Some(7);
            assert!(!candidate.ensure(7).await, "{case}");
            assert_eq!(candidate.named_at, Some(7), "{case}");
            let both = vec![at(1, Some(100)), at(2, Some(100)), at(3, None)];
            candidate.probe = Some(fixed(both, 3));
            candidate.attestations = read(then);
            assert!(candidate.ensure(7).await, "{case}");
            assert_eq!(candidate.named_at, expected, "{case}");
        }
    }

    /// #656 review: an attested promotion makes the candidate's log the
    /// range's history - written once metadata recorded the promotion, and
    /// only then - so the replica can prove its lineage at the next failover
    /// and repair can install it on the others. A promotion that proved its
    /// lineage writes nothing.
    #[tokio::test]
    async fn an_attested_promotion_writes_the_candidates_history() {
        let probe = history_less();
        let mut candidate = promoter(
            Arc::new(Recorder::default()),
            Some(Arc::clone(&probe) as Arc<dyn QuorumProbe>),
        );
        candidate.attestations = Some(Arc::new(FixedAttestation(Ok(Some(attestation_naming(1))))));
        assert!(candidate.ensure(7).await);
        assert_eq!(*probe.adopted.lock().unwrap(), vec![7]);

        let proven = fixed(vec![at(1, Some(100)), at(2, Some(100)), at(3, None)], 3);
        let mut ordinary = promoter(
            Arc::new(Recorder::default()),
            Some(Arc::clone(&proven) as Arc<dyn QuorumProbe>),
        );
        assert!(ordinary.ensure(7).await);
        assert!(proven.adopted.lock().unwrap().is_empty());

        // Refused by metadata: nothing is written.
        let refused_probe = history_less();
        let mut refused = promoter_with(
            Arc::new(Recorder::default()) as Arc<dyn LeasePublisher>,
            Arc::new(RefusesEstablished(Recorder::default())) as Arc<dyn TransitionReporter>,
            Some(Arc::clone(&refused_probe) as Arc<dyn QuorumProbe>),
        );
        refused.attestations = Some(Arc::new(FixedAttestation(Ok(Some(attestation_naming(1))))));
        assert!(!refused.ensure(7).await);
        assert!(refused_probe.adopted.lock().unwrap().is_empty());
    }

    /// #656 review: an attested report whose answer was lost and whose retry
    /// recorded it is an attested promotion like any other - counted in the
    /// metric operators alert on, and the history written.
    #[tokio::test]
    async fn an_attested_promotion_recorded_on_retry_is_counted_and_written() {
        let recorder = Arc::new(Recorder::default());
        let probe = history_less();
        let mut candidate = promoter(
            Arc::clone(&recorder),
            Some(Arc::clone(&probe) as Arc<dyn QuorumProbe>),
        );
        candidate.attestations = Some(Arc::new(FixedAttestation(Ok(Some(attestation_naming(1))))));
        recorder
            .refuse_reports
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(
            !candidate.ensure(7).await,
            "an unanswered report is never exposed"
        );
        assert_eq!(candidate.refusals.attested(), 0);
        assert!(probe.adopted.lock().unwrap().is_empty());
        recorder
            .refuse_reports
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(candidate.ensure(7).await, "the retried report was recorded");
        assert_eq!(
            candidate.refusals.attested(),
            1,
            "an attested promotion recorded on retry was not counted"
        );
        assert_eq!(*probe.adopted.lock().unwrap(), vec![7]);
    }

    /// A floor source over a chain whose newest Established promotion is
    /// `newest` (#636 review).
    struct ChainFloor(Option<EstablishedPromotion>);

    #[async_trait::async_trait]
    impl FloorSource for ChainFloor {
        async fn read(
            &self,
            _fencing_epoch: u64,
            _set: Option<&AdminRangeReplicaSetView>,
            _answered: &[Uuid],
        ) -> Result<Option<u64>, String> {
            Ok(None)
        }

        fn newest_established(&self, _fencing_epoch: u64) -> Option<EstablishedPromotion> {
            self.0
        }
    }

    /// #656 review: metadata recorded this node's attested promotion at 7
    /// (the attestation is used up), but the answer was lost and the epoch
    /// moved on before a retry landed, so the post-record step never ran:
    /// no history was written and nothing was counted. The next
    /// verification finds the record in the transition chain and writes the
    /// history then, so repair can install it on the others. It does not
    /// promote on it: the other replicas still cannot prove their lineage.
    /// Nothing is written for a newest promotion that was not attested, was
    /// another node's, or is the epoch being verified.
    #[tokio::test]
    async fn an_attested_promotion_whose_answer_was_lost_still_writes_the_history() {
        let attested_here = EstablishedPromotion {
            epoch: 7,
            holder: Uuid::from_u128(1),
            attested: true,
        };
        let probe = history_less();
        let mut candidate = promoter(
            Arc::new(Recorder::default()),
            Some(Arc::clone(&probe) as Arc<dyn QuorumProbe>),
        );
        candidate.attestations = Some(Arc::new(FixedAttestation(Ok(None))));
        candidate.floor = Some(Arc::new(ChainFloor(Some(attested_here))));
        assert!(
            !candidate.ensure(8).await,
            "the others' lineage is still unproven"
        );
        assert_eq!(
            *probe.adopted.lock().unwrap(),
            vec![7],
            "the recorded attested promotion's history was not written"
        );
        assert_eq!(candidate.refusals.attested(), 1);

        for (case, newest, epoch) in [
            (
                "not attested",
                EstablishedPromotion {
                    attested: false,
                    ..attested_here
                },
                8,
            ),
            (
                "another node's",
                EstablishedPromotion {
                    holder: Uuid::from_u128(2),
                    ..attested_here
                },
                8,
            ),
            ("the epoch being verified", attested_here, 7),
        ] {
            let probe = history_less();
            let mut candidate = promoter(
                Arc::new(Recorder::default()),
                Some(Arc::clone(&probe) as Arc<dyn QuorumProbe>),
            );
            candidate.attestations = Some(Arc::new(FixedAttestation(Ok(None))));
            candidate.floor = Some(Arc::new(ChainFloor(Some(newest))));
            assert!(!candidate.ensure(epoch).await, "{case}");
            assert!(probe.adopted.lock().unwrap().is_empty(), "{case}");
            assert_eq!(candidate.refusals.attested(), 0, "{case}");
        }

        // A candidate that can prove its own lineage has a history already.
        let proven_self = fixed(
            vec![
                at(1, Some(100)),
                at_with(2, 100, vtop_meta::AnswerLineage::Unknown),
                at_with(3, 100, vtop_meta::AnswerLineage::Unknown),
            ],
            3,
        );
        let mut candidate = promoter(
            Arc::new(Recorder::default()),
            Some(Arc::clone(&proven_self) as Arc<dyn QuorumProbe>),
        );
        candidate.floor = Some(Arc::new(ChainFloor(Some(attested_here))));
        assert!(!candidate.ensure(8).await);
        assert!(proven_self.adopted.lock().unwrap().is_empty());
    }

    /// #727: a node that holds records with no epoch history can prove no
    /// answer, whichever replicas give one, so after one refusal it takes no
    /// further epoch. What ends that is exactly what lets it promote: a live
    /// attestation naming IT, or a history.
    #[tokio::test]
    async fn a_candidate_without_history_campaigns_again_only_when_it_could_promote() {
        let probe = history_less();
        let mut candidate = promoter(
            Arc::new(Recorder::default()),
            Some(Arc::clone(&probe) as Arc<dyn QuorumProbe>),
        );
        assert_eq!(
            candidate.prospect(None).await,
            Prospect::Unknown,
            "nothing refused yet: the first campaign is what finds out"
        );
        assert!(!candidate.ensure(7).await);
        let futile = Prospect::Refusal(vtop_meta::PromotionRefusal::LineageUnproven);
        for (case, source) in [
            ("no source", None),
            (
                "none recorded",
                Some(Arc::new(FixedAttestation(Ok(None))) as Arc<dyn AttestationSource>),
            ),
            (
                "another replica's",
                Some(Arc::new(FixedAttestation(Ok(Some(attestation_naming(2))))) as _),
            ),
            (
                "unreadable",
                Some(Arc::new(FixedAttestation(Err("metadata unreachable".to_owned()))) as _),
            ),
        ] {
            candidate.attestations = source;
            // Whoever minted the epoch that lapsed.
            assert_eq!(candidate.prospect(Some(7)).await, futile, "{case}");
            assert_eq!(candidate.prospect(Some(9)).await, futile, "{case}");
        }
        assert_eq!(
            *probe.fenced_at.lock().unwrap(),
            vec![7],
            "its own missing history is known without asking anyone"
        );

        candidate.attestations = Some(Arc::new(FixedAttestation(Ok(Some(attestation_naming(1))))));
        assert_eq!(candidate.prospect(Some(9)).await, Prospect::Unknown);
        // The attestation can be used up by a promotion whose answer is lost.
        // The next refusal is what finds that out, so it must be reached.
        candidate.attestations = Some(Arc::new(FixedAttestation(Ok(None))));
        assert_eq!(candidate.prospect(Some(10)).await, Prospect::Unknown);

        assert!(!candidate.ensure(11).await);
        assert_eq!(candidate.prospect(Some(11)).await, futile);
        probe
            .history
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            candidate.prospect(Some(12)).await,
            Prospect::Promising,
            "a history arrived"
        );
    }

    /// #727, the replica that CAN prove its lineage: refused for want of a
    /// provable majority, it asks the replicas again at the epoch it was
    /// refused at, and mints another only when they answer better. It never
    /// asks at an epoch it was not granted, and never once the lease was
    /// released, when a follower may no longer learn that epoch.
    #[tokio::test]
    async fn a_refused_candidate_asks_at_the_same_epoch_before_it_mints_another() {
        use vtop_meta::{AnswerLineage::Unknown, PromotionRefusal};
        for (case, answers, reason) in [
            (
                "nobody else answers",
                vec![at(1, Some(100)), at(2, None), at(3, None)],
                PromotionRefusal::QuorumUnavailable,
            ),
            (
                "the only other answer is unproven",
                vec![at(1, Some(100)), at_with(2, 100, Unknown), at(3, None)],
                PromotionRefusal::LineageUnproven,
            ),
        ] {
            let probe = fixed(answers, 3);
            probe
                .history
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let mut candidate = promoter(
                Arc::new(Recorder::default()),
                Some(Arc::clone(&probe) as Arc<dyn QuorumProbe>),
            );
            assert!(!candidate.ensure(7).await, "{case}");
            for _ in 0..3 {
                assert_eq!(
                    candidate.prospect(Some(7)).await,
                    Prospect::Refusal(reason),
                    "{case}"
                );
            }
            assert_eq!(*probe.fenced_at.lock().unwrap(), vec![7; 4], "{case}");

            assert_eq!(
                candidate.prospect(Some(8)).await,
                Prospect::Unknown,
                "{case}"
            );
            assert_eq!(candidate.prospect(None).await, Prospect::Unknown, "{case}");
            assert_eq!(
                *probe.fenced_at.lock().unwrap(),
                vec![7; 4],
                "{case}: another node's epoch, or a released one, was fenced"
            );

            *probe.probes.lock().unwrap() =
                vec![at(1, Some(100)), at_with(2, 100, Unknown), at(3, Some(100))];
            assert_eq!(
                candidate.prospect(Some(7)).await,
                Prospect::Promising,
                "{case}: a provable majority answers now"
            );
            assert!(candidate.ensure(8).await, "{case}");
        }
    }

    /// #553 with #727: a node whose configured set is not the recorded one
    /// may not ask the replicas at all, before a campaign either.
    #[tokio::test]
    async fn a_candidate_configured_off_the_recorded_set_does_not_ask_before_campaigning() {
        let probe = configured(vec![at(1, Some(100)), at(2, None), at(3, None)], &[1, 2, 3]);
        let mut candidate = promoter(
            Arc::new(Recorder::default()),
            Some(Arc::clone(&probe) as Arc<dyn QuorumProbe>),
        );
        assert!(!candidate.ensure(7).await);
        candidate.recorded_replica_set = Some(recorded(&[1, 2, 4]));
        assert_eq!(candidate.prospect(Some(7)).await, Prospect::Unknown);
        assert_eq!(*probe.fenced_at.lock().unwrap(), vec![7]);
    }

    /// A probe whose candidate cannot write its attested history yet (a full
    /// disk, say).
    struct CannotWriteHistory(Arc<FixedProbe>);

    #[async_trait::async_trait]
    impl QuorumProbe for CannotWriteHistory {
        async fn probe(&self, fencing_epoch: u64) -> Vec<crate::promotion::ReplicaProbe> {
            self.0.probe(fencing_epoch).await
        }
        fn replication_factor(&self) -> usize {
            self.0.replication_factor()
        }
        fn histories(&self, _fencing_epoch: u64) -> Vec<FencedHistory> {
            Vec::new()
        }
        fn adopt_attested_history(&self, _fencing_epoch: u64) -> Result<bool, String> {
            Err("no space left on device".to_owned())
        }
        fn candidate_history_is_provable(&self) -> bool {
            false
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

    /// #727: replica 2 came back on an empty disk and replica 3 is down, in a
    /// range that published 10. This node may lack what the other two
    /// acknowledged, so it waits: the refusal is counted, asking again finds the
    /// same, and a look at the replicas is no reason to campaign. It ends when
    /// replica 3 is back, when replica 2 holds records again, or when an
    /// operator names this node.
    #[tokio::test]
    async fn an_empty_replica_is_not_counted_until_it_holds_records_again() {
        let lost = vec![at(1, Some(50)), at(2, Some(0)), at(3, None)];
        let refused = || {
            let probe = fixed(lost.clone(), 3);
            let mut candidate = promoter(
                Arc::new(Recorder::default()),
                Some(Arc::clone(&probe) as Arc<dyn QuorumProbe>),
            );
            candidate.published_floor = Some(10);
            probe
                .history
                .store(true, std::sync::atomic::Ordering::SeqCst);
            (probe, candidate)
        };
        let unproven = vtop_meta::PromotionRefusal::LineageUnproven;
        for back in [
            vec![at(1, Some(50)), at(2, Some(0)), at(3, Some(50))],
            vec![at(1, Some(50)), at(2, Some(20)), at(3, None)],
        ] {
            let (probe, mut candidate) = refused();
            assert!(!candidate.ensure(5).await);
            assert_eq!(refused_for(&candidate, unproven), 1);
            assert_eq!(candidate.without_records, uuids(&[2]));
            assert!(candidate.take_quorum_miss() && !candidate.take_stand_aside());
            assert_eq!(
                candidate.prospect(Some(5)).await,
                Prospect::Refusal(unproven)
            );

            // Its lease lapsed and another node's did after it: it may only
            // look, and replica 2 is not news however often it is seen.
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
            assert!(outlook.majority);
            assert!(backoff.learn(&outlook, candidate.counted.as_deref()));
            assert_eq!(candidate.prospect(Some(5)).await, Prospect::Promising);
            assert!(candidate.ensure(6).await);
        }

        let (_, mut candidate) = refused();
        candidate.attestations = Some(Arc::new(FixedAttestation(Ok(Some(attestation_naming(1))))));
        assert!(candidate.ensure(5).await, "the operator's last resort");
    }

    /// #727: a set of three that grew to four. This node was refused while the
    /// new replica 4 was down, because replica 3 holds more. Its lease lapsed
    /// and another node's did after it, so it may only look. Replica 4 starts,
    /// empty, and answers before replica 2. This node can lead now, which only
    /// the answer of replica 2 as well can show.
    #[tokio::test]
    async fn an_empty_replica_that_answers_first_does_not_hide_the_others() {
        let mut set = recorded(&[1, 2, 3, 4]);
        set.generation = 2;
        let listed: Vec<_> = uuids(&[1, 2, 3])
            .into_iter()
            .map(|node_uuid| vtop_meta::QuorumAnswer {
                node_uuid,
                offset: 50,
                lineage: Some(vtop_meta::AnswerLineage::Agreed),
            })
            .collect();
        let mut history = SetHistory::new(&set);
        history.note(&set, set.recorded_at_epoch, Uuid::from_u128(3), &listed, 2);
        let probe = configured(
            vec![
                at(1, Some(50)),
                at(4, None),
                at(2, Some(50)),
                at(3, Some(60)),
            ],
            &[1, 2, 3, 4],
        );
        let mut candidate = promoter(
            Arc::new(Recorder::default()),
            Some(Arc::clone(&probe) as Arc<dyn QuorumProbe>),
        );
        candidate.recorded_replica_set = Some(set);
        candidate.set_history = Some(history);
        candidate.published_floor = Some(10);
        assert!(!candidate.ensure(5).await, "replica 3 holds more");
        let mut backoff = CampaignBackoff::default();
        let outlook = candidate.outlook(None, WARN_EVERY).await;
        backoff.learn(&outlook, candidate.counted.as_deref());

        *probe.probes.lock().unwrap() = vec![
            at(1, Some(50)),
            at(4, Some(0)),
            at(2, Some(50)),
            at(3, Some(60)),
        ];
        let known = backoff.known.as_ref().map(|known| &known.replicas);
        let outlook = candidate.outlook(known, WARN_EVERY).await;
        assert_eq!(outlook.replicas.len(), 4, "everyone was asked: {outlook:?}");
        assert!(outlook.majority);
        assert!(backoff.learn(&outlook, candidate.counted.as_deref()));
        assert!(candidate.ensure(6).await, "with replica 4 it leads");
    }

    /// #727: this node is the one whose disk is new. It cannot lead a range
    /// known to have records, so it leaves the lease to the others, and an
    /// answer from another empty replica does not change that.
    #[tokio::test]
    async fn an_empty_candidate_stands_aside_in_a_range_with_records() {
        for others in [
            vec![at(2, Some(0)), at(3, None)],
            vec![at(2, None), at(3, None)],
            vec![at(2, Some(50)), at(3, None)],
        ] {
            let mut answers = vec![at(1, Some(0))];
            answers.extend(others);
            let mut candidate = promoter(Arc::new(Recorder::default()), Some(fixed(answers, 3)));
            candidate.published_floor = Some(10);
            assert!(!candidate.ensure(5).await);
            assert!(candidate.take_stand_aside() && !candidate.take_quorum_miss());
            assert!(!candidate.outlook(None, WARN_EVERY).await.majority);
        }
    }

    /// A floor source that keeps which answers it was told of.
    #[derive(Default)]
    struct KeepsTheAnswered(std::sync::Mutex<Vec<Uuid>>);

    #[async_trait::async_trait]
    impl FloorSource for KeepsTheAnswered {
        async fn read(
            &self,
            _fencing_epoch: u64,
            _set: Option<&AdminRangeReplicaSetView>,
            answered: &[Uuid],
        ) -> Result<Option<u64>, String> {
            *self.0.lock().unwrap() = answered.to_vec();
            Ok(None)
        }
    }

    /// In a larger set a refusal rules an epoch out if the node that held it is
    /// among the answers (`rivals.rs`). One whose records differ from this
    /// leader's is not among them: it may have led under that epoch after all, and
    /// hold a record in place of one of this leader's.
    #[tokio::test]
    async fn a_replica_whose_records_differ_rules_no_epoch_out() {
        let source = Arc::new(KeepsTheAnswered::default());
        let differs = at_with(4, 100, vtop_meta::AnswerLineage::Unknown);
        let answers = vec![
            at(1, Some(100)),
            at(2, Some(100)),
            at(3, Some(90)),
            differs,
            at(5, None),
        ];
        let mut candidate = promoter(Arc::new(Recorder::default()), Some(fixed(answers, 5)));
        candidate.floor = Some(Arc::clone(&source) as Arc<dyn FloorSource>);
        assert!(candidate.ensure(7).await, "three of five");
        assert_eq!(*source.0.lock().unwrap(), uuids(&[1, 2, 3]));
    }

    /// A floor source whose chain shows the range led under its recorded set.
    struct LedUnderItsSet;

    #[async_trait::async_trait]
    impl FloorSource for LedUnderItsSet {
        async fn read(
            &self,
            _fencing_epoch: u64,
            _set: Option<&AdminRangeReplicaSetView>,
            _answered: &[Uuid],
        ) -> Result<Option<u64>, String> {
            Ok(Some(10))
        }

        fn set_history(&self, _fencing_epoch: u64) -> Option<SetHistory> {
            let set = recorded(&[1, 2]);
            let answers: Vec<_> = uuids(&[1, 2])
                .into_iter()
                .map(|node_uuid| vtop_meta::QuorumAnswer {
                    node_uuid,
                    offset: 10,
                    lineage: Some(vtop_meta::AnswerLineage::Agreed),
                })
                .collect();
            let mut history = SetHistory::new(&set);
            history.note(&set, 1, Uuid::from_u128(1), &answers, 2);
            Some(history)
        }
    }

    /// #727: a recorded pair that lost one disk elects the other, which holds
    /// every acknowledged record. The chain that says so is read only once a
    /// majority answered, so a node refused before that must not take the
    /// empty replica's return for another refusal.
    #[tokio::test]
    async fn a_recorded_pair_elects_the_replica_that_kept_its_disk() {
        let probe = configured(vec![at(1, Some(50)), at(2, None)], &[1, 2]);
        let mut candidate = promoter(
            Arc::new(Recorder::default()),
            Some(Arc::clone(&probe) as Arc<dyn QuorumProbe>),
        );
        candidate.recorded_replica_set = Some(recorded(&[1, 2]));
        candidate.floor = Some(Arc::new(LedUnderItsSet));
        candidate.records_known = true;
        assert!(!candidate.ensure(5).await, "alone");

        *probe.probes.lock().unwrap() = vec![at(1, Some(50)), at(2, Some(0))];
        assert_eq!(candidate.prospect(Some(5)).await, Prospect::Promising);
        assert!(candidate.ensure(6).await);

        // Not recorded, there is nothing to show that the other did not hold
        // records this node lacks.
        candidate.recorded_replica_set = None;
        assert!(!candidate.ensure(7).await);
    }

    /// #656 with #727: the refusal is where an attested promotion's history
    /// is written if its answer was lost. A write that failed can succeed
    /// later, so the node must keep campaigning to reach it.
    #[tokio::test]
    async fn an_attested_history_that_could_not_be_written_does_not_end_the_campaigns() {
        let mut candidate = promoter(
            Arc::new(Recorder::default()),
            Some(Arc::new(CannotWriteHistory(history_less()))),
        );
        candidate.attestations = Some(Arc::new(FixedAttestation(Ok(None))));
        candidate.floor = Some(Arc::new(ChainFloor(Some(EstablishedPromotion {
            epoch: 7,
            holder: Uuid::from_u128(1),
            attested: true,
        }))));
        assert!(!candidate.ensure(8).await);
        assert_eq!(candidate.prospect(Some(8)).await, Prospect::Promising);
        assert_eq!(candidate.prospect(Some(9)).await, Prospect::Unknown);
    }

    /// What there is to see of a range of three.
    fn outlook(answers: &[(u128, Option<(bool, u64)>)]) -> Outlook {
        let provable = |answer: &&(u128, Option<(bool, u64)>)| matches!(answer.1, Some((true, _)));
        Outlook {
            majority: answers.iter().filter(provable).count() >= 2,
            replicas: answers
                .iter()
                .map(|(node, answer)| ReplicaPeek {
                    node_uuid: Uuid::from_u128(*node),
                    answer: answer.map(|(provable, next)| PeekedReplica {
                        provable,
                        next_offset: Some(next),
                    }),
                    epoch_starts: Vec::new(),
                })
                .collect(),
            counts_recorded_set: true,
            attestation: None,
        }
    }

    /// What the Acquire arm makes of [`Prospect::Unknown`].
    fn campaigns(
        backoff: &mut CampaignBackoff,
        outlook: &Outlook,
        now: tokio::time::Instant,
        lease: Duration,
    ) -> bool {
        backoff.hold(Prospect::Unknown, false, lease, now).is_none()
            || backoff.look_ends_the_wait(outlook, None, false, lease, now)
    }

    /// The first `count` waits, in seconds, of a node that sees the same thing
    /// on every poll and is refused each time it campaigns.
    fn waits(count: u64, prospect: Prospect, climbing: bool, lease: Duration) -> Vec<u64> {
        let mut backoff = CampaignBackoff::default();
        let mut now = tokio::time::Instant::now();
        (1..=count)
            .map(|epoch| {
                // A held epoch is refused on every round, and counts once.
                backoff.refused(epoch);
                backoff.refused(epoch);
                let from = now;
                while backoff.hold(prospect, climbing, lease, now).is_some() {
                    now += Duration::from_millis(500);
                }
                (now - from).as_secs()
            })
            .collect()
    }

    /// #727: the waits of each kind. Asking goes on through all of them; these
    /// are how long it takes to campaign with no answer that helps.
    #[test]
    fn a_blind_campaign_comes_after_five_minutes_and_then_ever_more_rarely() {
        const FUTILE: Prospect = Prospect::Refusal(vtop_meta::PromotionRefusal::QuorumUnavailable);
        let lease = Duration::from_secs(6);
        assert_eq!(
            waits(7, FUTILE, false, lease),
            vec![300, 600, 1200, 2400, 3600, 3600, 3600],
            "the replicas answer, and would refuse"
        );
        assert_eq!(
            waits(13, Prospect::Unknown, false, lease),
            vec![0, 6, 12, 24, 48, 96, 192, 300, 600, 1200, 2400, 3600, 3600],
            "the lapsed epoch is another node's"
        );
        assert_eq!(
            waits(7, FUTILE, true, lease),
            vec![300; 7],
            "each epoch brings it nearer the one the replicas hold"
        );
        assert_eq!(
            waits(10, Prospect::Unknown, true, lease),
            vec![0, 6, 12, 24, 48, 96, 192, 300, 300, 300],
        );
        // Answers that promise a promotion are believed at once, and once they
        // have not kept it, only when they last.
        assert_eq!(
            waits(13, Prospect::Promising, false, lease),
            vec![0, 6, 12, 24, 48, 96, 192, 300, 600, 1200, 2400, 3600, 3600],
            "and never more often than a blind campaign comes"
        );
        let mut backoff = CampaignBackoff::default();
        let mut now = tokio::time::Instant::now();
        backoff.refused(1);
        assert_eq!(backoff.hold(Prospect::Promising, false, lease, now), None);
        backoff.refused(2);
        for _ in 0..20 {
            for prospect in [Prospect::Promising, FUTILE] {
                now += lease / 2;
                assert_ne!(backoff.hold(prospect, false, lease, now), None);
            }
        }
    }

    /// #727: a node that cannot ask sees a replica it knows come back as it was.
    /// Once the two have been a majority for one lease lifetime without a gap
    /// it campaigns, however long its blind wait has become.
    #[test]
    fn a_known_replica_that_stays_ends_the_wait_after_a_lease_lifetime() {
        let lease = Duration::from_secs(6);
        let back = outlook(&[(1, Some((true, 9))), (2, None), (3, Some((true, 9)))]);
        let gone = outlook(&[(1, Some((true, 9))), (2, None), (3, None)]);
        let mut now = tokio::time::Instant::now();
        let mut backoff = CampaignBackoff::default();
        backoff.refused(1);
        assert!(!backoff.look_ends_the_wait(&gone, None, false, lease, now));
        assert!(
            backoff.look_ends_the_wait(&back, None, false, lease, now),
            "news"
        );
        for epoch in 2..=14 {
            backoff.refused(epoch);
            while !campaigns(&mut backoff, &gone, now, lease) {
                now += lease;
            }
        }
        backoff.refused(15);
        assert_eq!(backoff.wait(false, false, lease), BLIND_CAMPAIGN_CAP);
        for (seen, ends) in [
            (&back, false),
            (&gone, false),
            (&back, false),
            (&back, false),
            (&back, true),
        ] {
            assert_eq!(campaigns(&mut backoff, seen, now, lease), ends);
            now += lease / 2;
        }
    }

    /// #727: a verification that metadata cut short says nothing about the
    /// replicas, so a short fault delays nobody. One that lasts is paced too.
    #[test]
    fn verifications_that_metadata_keeps_cutting_short_are_paced_after_the_third() {
        let lease = Duration::from_secs(6);
        let mut backoff = CampaignBackoff::default();
        let mut now = tokio::time::Instant::now();
        let mut waits = Vec::new();
        for epoch in 1..=15 {
            backoff.cut_short(epoch);
            backoff.cut_short(epoch);
            let from = now;
            while backoff
                .hold(Prospect::CutShort, false, lease, now)
                .is_some()
            {
                now += Duration::from_secs(1);
            }
            waits.push((now - from).as_secs());
        }
        assert_eq!(
            waits,
            vec![0, 0, 0, 6, 12, 24, 48, 96, 192, 300, 300, 300, 300, 300, 300]
        );
    }

    /// #727: the first look a node takes can already find the replica it was
    /// short of, back while another candidate held the lease.
    #[test]
    fn a_replica_that_did_not_count_is_news_on_the_first_look() {
        let seen = outlook(&[(1, Some((true, 9))), (2, Some((true, 9))), (3, None)]);
        for (nodes, news) in [(vec![1], true), (vec![1, 2], false)] {
            let mut backoff = CampaignBackoff::default();
            let counted = uuids(&nodes);
            assert_eq!(backoff.learn(&seen, Some(&counted)), news, "{nodes:?}");
            assert!(!backoff.learn(&seen, Some(&counted)), "news once");
        }
    }

    /// #727: news that could let this node promote ends the wait on the poll
    /// that sees it, once. Nothing else does: a replica that stops answering,
    /// or whose lineage cannot be proven, helps nobody.
    #[test]
    fn a_wait_ends_early_on_news_that_helps_and_on_nothing_else() {
        let lease = Duration::from_secs(6);
        let off_the_recorded_set = Outlook {
            counts_recorded_set: false,
            majority: false,
            ..outlook(&[(1, Some((true, 9))), (2, None), (3, Some((false, 9)))])
        };
        let now = tokio::time::Instant::now();
        let changed = |answers: &[(u128, Option<(bool, u64)>)]| Outlook {
            counts_recorded_set: false,
            majority: false,
            ..outlook(answers)
        };
        for (case, seen, helps) in [
            (
                "a replica answers",
                changed(&[
                    (1, Some((true, 9))),
                    (2, Some((true, 9))),
                    (3, Some((false, 9))),
                ]),
                true,
            ),
            (
                "a history is comparable",
                changed(&[(1, Some((true, 9))), (2, None), (3, Some((true, 9)))]),
                true,
            ),
            (
                "this node's own log moved",
                changed(&[(1, Some((true, 12))), (2, None), (3, Some((false, 9)))]),
                true,
            ),
            (
                "the recorded set is this node's",
                Outlook {
                    counts_recorded_set: true,
                    ..off_the_recorded_set.clone()
                },
                true,
            ),
            (
                "an operator attested this node",
                Outlook {
                    attestation: Some(Uuid::from_u128(0x636)),
                    ..off_the_recorded_set.clone()
                },
                true,
            ),
            (
                "a replica stopped answering",
                changed(&[(1, Some((true, 9))), (2, None), (3, None)]),
                false,
            ),
            (
                "a replica answers that proves nothing",
                changed(&[
                    (1, Some((true, 9))),
                    (2, Some((false, 9))),
                    (3, Some((false, 9))),
                ]),
                false,
            ),
            ("no replica could be asked in time", changed(&[]), false),
        ] {
            let mut backoff = CampaignBackoff::default();
            let wait_again = |backoff: &mut CampaignBackoff, from: u64| {
                for epoch in from..from + 9 {
                    backoff.refused(epoch);
                }
                campaigns(backoff, &off_the_recorded_set, now, lease)
            };
            assert!(!wait_again(&mut backoff, 1), "{case}: precondition");
            assert_eq!(campaigns(&mut backoff, &seen, now, lease), helps, "{case}");
            // Gone, and back as it was: accounted for already. Not a recorded
            // set, which only an operator changes, nor this node's own log.
            if helps
                && !seen.counts_recorded_set
                && seen.replicas[0] == off_the_recorded_set.replicas[0]
            {
                assert!(!wait_again(&mut backoff, 20), "{case}: waiting again");
                assert!(!campaigns(&mut backoff, &seen, now, lease), "{case}: twice");
            }
        }
    }

    /// The third replica of a range nobody can lead.
    #[derive(Clone, Copy, Debug)]
    enum Third {
        Down,
        /// Answers reads on every other poll, and never counts for a promotion.
        Flaps,
        /// The same, for ten minutes at a time.
        ComesAndGoes,
        /// Answers the fence too on every other poll, and is gone when the
        /// campaign that promised is verified.
        CrashLoops,
    }

    /// The epochs a week adds to a range nobody can lead, at the soak's
    /// pacing, with one or two candidates waiting. Every live replica records
    /// every epoch it observes, so the range's total is what counts.
    fn epochs_in_a_week_without_a_leader(waiting: usize, third: Third) -> u64 {
        let lease = Duration::from_secs(6);
        let poll = Duration::from_millis(500);
        let week = Duration::from_secs(7 * 24 * 3_600);
        let mut candidates: Vec<_> = (0..waiting).map(|_| CampaignBackoff::default()).collect();
        let started = tokio::time::Instant::now();
        let mut now = started;
        let (mut epoch, mut holder, mut answers) = (0_u64, waiting - 1, false);
        while now - started < week {
            answers = match third {
                Third::Down => false,
                Third::Flaps | Third::CrashLoops => !answers,
                Third::ComesAndGoes => (now - started).as_secs() % 1_200 < 600,
            };
            for turn in 1..=waiting {
                let node = (holder + turn) % waiting;
                let backoff = &mut candidates[node];
                // The holder of the lapsed epoch asks at it; another looks.
                let campaigns = if node == holder && epoch > 0 {
                    let prospect = if answers && matches!(third, Third::CrashLoops) {
                        Prospect::Promising
                    } else {
                        Prospect::Refusal(vtop_meta::PromotionRefusal::QuorumUnavailable)
                    };
                    backoff.hold(prospect, false, lease, now).is_none()
                } else {
                    let seen = outlook(&[
                        (node as u128 + 1, Some((true, 9))),
                        (2 - node as u128, None),
                        (3, answers.then_some((true, 9))),
                    ]);
                    campaigns(backoff, &seen, now, lease)
                };
                if campaigns {
                    epoch += 1;
                    holder = node;
                    backoff.refused(epoch);
                    // Held for its budget of one lease lifetime, then lapses.
                    now += 2 * lease;
                    break;
                }
            }
            now += poll;
        }
        epoch
    }

    /// #727: a range nobody can lead adds an epoch an hour for each candidate
    /// that is waiting, once their waits have reached the cap, and a week of it
    /// is a twentieth of a journal for one candidate and a tenth for two. The
    /// soak's loop took under eight hours for the whole journal.
    #[test]
    fn a_week_without_a_leader_adds_an_epoch_an_hour_for_each_waiting_candidate() {
        const HOURS: u64 = 7 * 24;
        // The waits that grow to the cap: eight short ones from the first
        // refusal on, then 5, 10, 20 and 40 minutes.
        const CLIMB: u64 = 8 + 4;
        for waiting in [1, 2] {
            let still = epochs_in_a_week_without_a_leader(waiting, Third::Down);
            let most = waiting as u64 * (HOURS + CLIMB);
            assert!(
                (most * 9 / 10..=most).contains(&still),
                "{waiting} waiting: {still} epochs in a week, where {most} is the most"
            );
            for third in [Third::Flaps, Third::ComesAndGoes, Third::CrashLoops] {
                let epochs = epochs_in_a_week_without_a_leader(waiting, third);
                println!("{waiting} waiting: {still} epochs in a week, {epochs} if it {third:?}");
                // At most one more climb for each candidate.
                let most = most + waiting as u64 * CLIMB;
                assert!(
                    epochs <= most,
                    "{waiting} waiting: {epochs} epochs in a week if the third replica \
                     {third:?}, where {most} is the most"
                );
            }
        }
        let a_day_for_two = 2 * 24;
        assert_eq!(
            vtop_protocol::MAX_REPLICA_EPOCH_STARTS as u64 / a_day_for_two,
            85,
            "days, the figure in docs/PRODUCTION_HA.md"
        );
    }

    /// A reporter that refuses every Established report, as metadata does an
    /// attested one whose attestation is no longer live (#636).
    struct RefusesEstablished(Recorder);

    #[async_trait::async_trait]
    impl TransitionReporter for RefusesEstablished {
        async fn report(
            &self,
            fencing_epoch: u64,
            outcome: vtop_meta::PromotionOutcome,
            request_id: Uuid,
        ) -> Result<(), ReportFailure> {
            if matches!(outcome, vtop_meta::PromotionOutcome::Established { .. }) {
                self.0
                    .reported
                    .lock()
                    .unwrap()
                    .push((fencing_epoch, outcome));
                return Err(ReportFailure::Refused(
                    "attestation is not the range's live attestation (test)".to_owned(),
                ));
            }
            self.0.report(fencing_epoch, outcome, request_id).await
        }
    }

    /// #636: the attestation a candidate read can be used up by the time it
    /// reports (metadata checks and consumes it in one apply). That report is
    /// refused, and the boundary it carried is never exposed.
    #[tokio::test]
    async fn an_attested_promotion_metadata_refuses_is_never_exposed() {
        let publisher = Arc::new(Recorder::default());
        let reporter = Arc::new(RefusesEstablished(Recorder::default()));
        let mut candidate = promoter_with(
            Arc::clone(&publisher) as Arc<dyn LeasePublisher>,
            Arc::clone(&reporter) as Arc<dyn TransitionReporter>,
            Some(history_less()),
        );
        candidate.attestations = Some(Arc::new(FixedAttestation(Ok(Some(attestation_naming(1))))));
        assert!(!candidate.ensure(7).await);
        assert!(publisher.promoted.lock().unwrap().is_empty());
        assert_eq!(
            reporter.0.reported_count(),
            1,
            "the attested report was sent"
        );
        assert_eq!(candidate.refusals.attested(), 0);
    }

    /// #577: an Unknown answer that would have completed the quorum leaves a
    /// quorum MISS (retryable: the replica can be repaired or the missing one
    /// return) - unless the unknown one is the CANDIDATE, which can prove no
    /// one's lineage and so stands aside for a replica that can. Since #636
    /// it is recorded as what it is: lineage unproven.
    #[tokio::test]
    async fn an_unproven_quorum_is_a_miss_and_an_unproven_candidate_stands_aside() {
        let recorder = Arc::new(Recorder::default());
        let mut miss = promoter(
            Arc::clone(&recorder),
            Some(fixed(
                vec![
                    at(1, Some(100)),
                    at_with(2, 100, vtop_meta::AnswerLineage::Unknown),
                    at(3, None),
                ],
                3,
            )),
        );
        assert!(!miss.ensure(7).await);
        assert!(miss.take_quorum_miss());
        assert!(!miss.take_stand_aside());
        assert_eq!(
            recorder.last_reported(),
            Some(vtop_meta::PromotionOutcome::Refused {
                reason: vtop_meta::PromotionRefusal::LineageUnproven,
            })
        );

        let recorder = Arc::new(Recorder::default());
        let mut lost = promoter(
            Arc::clone(&recorder),
            Some(fixed(
                vec![
                    at_with(1, 100, vtop_meta::AnswerLineage::Unknown),
                    at_with(2, 100, vtop_meta::AnswerLineage::Unknown),
                    at_with(3, 100, vtop_meta::AnswerLineage::Unknown),
                ],
                3,
            )),
        );
        assert!(!lost.ensure(7).await);
        assert!(!lost.take_quorum_miss());
        assert!(lost.take_stand_aside(), "an eligibility verdict");
    }

    /// #612 Q3: a candidate that holds NOTHING (a wiped disk, a lease-led
    /// broker at epoch 0) has no history, so every follower holding records
    /// answers Unknown and the round is a quorum miss. Its own answer is
    /// Agreed (0 disputes nothing), so it used to hold the lease for the
    /// quorum-miss budget and could re-win with no hold-off. Before #607
    /// the same round was LeaderBehind and the candidate stood aside. It
    /// stands aside again. The Unknown answers still count for nothing.
    /// They only tell an empty candidate that a replica holding records
    /// exists, and that replica is the one that can prove them.
    #[tokio::test]
    async fn an_empty_candidate_stands_aside_for_a_replica_holding_records_it_cannot_judge() {
        let recorder = Arc::new(Recorder::default());
        let mut empty = promoter(
            Arc::clone(&recorder),
            Some(fixed(
                vec![
                    at(1, Some(0)),
                    at_with(2, 100, vtop_meta::AnswerLineage::Unknown),
                    at(3, None),
                ],
                3,
            )),
        );
        assert!(!empty.ensure(7).await);
        assert!(
            empty.take_stand_aside(),
            "an empty candidate behind a replica holding records must stand aside"
        );
        assert!(
            !empty.take_quorum_miss(),
            "standing aside is an eligibility verdict, not a retryable miss"
        );
        assert_eq!(
            recorder.last_reported(),
            Some(vtop_meta::PromotionOutcome::Refused {
                reason: vtop_meta::PromotionRefusal::LineageUnproven,
            }),
            "recorded as the lineage refusal it is (#636): nothing Unknown was counted"
        );

        // A candidate that holds records is not affected: an unprovable
        // replica beside it is the retryable miss it was.
        let mut holding = promoter(
            Arc::new(Recorder::default()),
            Some(fixed(
                vec![
                    at(1, Some(40)),
                    at_with(2, 100, vtop_meta::AnswerLineage::Unknown),
                    at(3, None),
                ],
                3,
            )),
        );
        assert!(!holding.ensure(7).await);
        assert!(holding.take_quorum_miss());
        assert!(!holding.take_stand_aside());

        // Nor is an empty candidate whose followers are empty too: that is a
        // fresh range, and every answer is Agreed.
        let mut fresh = promoter(
            Arc::new(Recorder::default()),
            Some(fixed(vec![at(1, Some(0)), at(2, Some(0)), at(3, None)], 3)),
        );
        assert!(fresh.ensure(7).await, "a fresh range promotes at 0");
    }

    /// Review of #566: one deadline covers a follower's lookup AND its fence.
    /// A named follower that accepts the connection and never answers, a
    /// client whose own timeout is far longer, and a 300 ms probe budget:
    /// the probe returns inside the budget, the follower absent and the
    /// leader's own vote kept - nothing waits on the client's timeout, and
    /// the answers that did arrive are not discarded by an outer cancel.
    #[tokio::test]
    async fn a_bounded_probe_returns_within_its_budget_with_the_answers_it_has() {
        let dir = tempfile::tempdir().unwrap();
        let leader_uuid = Uuid::from_u128(1);
        let follower_uuid = Uuid::from_u128(2);
        let broker = Arc::new(test_broker(dir.path(), 5));

        let certified = rcgen::generate_simple_self_signed(vec!["replica".to_owned()]).unwrap();
        let cert = rustls::pki_types::CertificateDer::from(certified.cert.der().to_vec());
        let mut trust_roots = rustls::RootCertStore::empty();
        trust_roots.add(cert.clone()).unwrap();
        let client = vtop_broker::replication::ReplicaStatusClient::new(
            vtop_broker::replication::ReplicaTlsMaterial {
                certificate_chain: vec![cert],
                private_key: rustls::pki_types::PrivatePkcs8KeyDer::from(
                    certified.signing_key.serialize_der(),
                )
                .into(),
                trust_roots,
            },
        )
        .unwrap()
        .with_timeout(std::time::Duration::from_secs(30));

        // Accepts, reads nothing back, never closes: a wedged replica.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let silent = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let probe = ReplicaPlaneProbe::new(
            Arc::clone(&broker) as Arc<dyn CandidateLocalView>,
            leader_uuid,
            client,
            vec![FollowerEndpoint {
                node_uuid: follower_uuid,
                addr: "127.0.0.1:1".parse().unwrap(),
                // Named, so the lookup runs inside the same deadline.
                host: Some(format!("localhost:{port}")),
                server_name: "replica".to_owned(),
            }],
            broker.range().clone(),
        );

        let started = std::time::Instant::now();
        let probes = probe
            .probe_within(
                6,
                Some(std::time::Duration::from_millis(300)),
                &|_, _| true,
                None,
            )
            .await;
        let took = started.elapsed();
        assert!(
            took < std::time::Duration::from_millis(1_500),
            "a 300 ms budget, and the probe took {took:?}"
        );
        let follower = probes
            .iter()
            .find(|entry| entry.node_id == follower_uuid)
            .expect("the follower appears, as absent");
        assert_eq!(follower.local_committed_offset, None);
        let leader = probes
            .iter()
            .find(|entry| entry.node_id == leader_uuid)
            .expect("the leader's own answer is kept");
        assert!(leader.local_committed_offset.is_some());
        silent.abort();
    }

    /// The probe must fence at the epoch being promoted, not some other one.
    ///
    /// A fence taken at the wrong epoch stops nothing that matters: the deposed
    /// leader writes under the epoch BELOW the one being granted, so fencing at
    /// anything else leaves it free to keep appending while the new leader
    /// measures. The value is easy to thread wrongly and impossible to notice
    /// from the outside, so it is asserted rather than assumed.
    #[tokio::test]
    async fn the_probe_fences_at_the_epoch_being_promoted() {
        let recorder = Arc::new(Recorder::default());
        let probe = fixed(vec![at(1, Some(10)), at(2, Some(10))], 2);
        let mut promoter = promoter(
            Arc::clone(&recorder),
            Some(Arc::clone(&probe) as Arc<dyn QuorumProbe>),
        );

        assert!(promoter.ensure(19).await);
        assert!(promoter.ensure(20).await);

        assert_eq!(
            *probe.fenced_at.lock().unwrap(),
            vec![19, 20],
            "each promotion must fence at its own epoch"
        );
    }

    /// A replica that could not be fenced does not count toward the quorum.
    ///
    /// This is the safety property the fence exists for. Its offset is a
    /// measurement of something that may still be moving — the deposed leader
    /// can be appending to it right now — so counting it would let promotion
    /// establish a boundary on a moving target, which is what the probe was
    /// doing before.
    #[tokio::test]
    async fn a_replica_that_could_not_be_fenced_is_absent_from_the_quorum() {
        let recorder = Arc::new(Recorder::default());
        // Three replicas, majority 2. The leader is fenced by construction; one
        // follower refused the fence and reports absent.
        let mut promoter = promoter(
            Arc::clone(&recorder),
            Some(fixed(vec![at(1, Some(90)), at(2, None), at(3, None)], 3)),
        );

        assert!(
            !promoter.ensure(19).await,
            "one fenced replica out of three cannot establish a boundary, \
             however high the unfenced ones claim to be"
        );
    }

    /// Verification is once per epoch TRANSITION. Re-probing on every renewal
    /// is pure cost for a leader that has not changed — and it is what made the
    /// promotion log line fire every few seconds for the life of the process.
    #[tokio::test]
    async fn a_held_epoch_is_verified_once_not_on_every_renewal() {
        let recorder = Arc::new(Recorder::default());
        let probe = fixed(vec![at(1, Some(10)), at(2, Some(10))], 2);
        let mut promoter = promoter(
            Arc::clone(&recorder),
            Some(Arc::clone(&probe) as Arc<dyn QuorumProbe>),
        );

        for _ in 0..5 {
            assert!(promoter.ensure(7).await);
        }
        assert_eq!(
            probe.calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "one epoch, one verification"
        );

        // A NEW epoch is a different claim and must be verified again.
        assert!(promoter.ensure(8).await);
        assert_eq!(probe.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    /// The established boundary must reach the broker, or verification was
    /// theatre: the whole point is that fetch stops hiding acknowledged
    /// records after a failover.
    #[tokio::test]
    async fn the_established_boundary_is_published_with_the_epoch() {
        let recorder = Arc::new(Recorder::default());
        let mut promoter = promoter(
            Arc::clone(&recorder),
            Some(fixed(
                vec![at(1, Some(90)), at(2, Some(90)), at(3, Some(50))],
                3,
            )),
        );
        assert!(promoter.ensure(5).await);
        assert_eq!(*recorder.promoted.lock().unwrap(), vec![(5, Some(90))]);
    }

    /// A standalone range has no quorum to establish against and must still
    /// promote; requiring one it cannot form would make single-replica
    /// deployments unleadable.
    #[tokio::test]
    async fn a_standalone_range_promotes_without_a_probe() {
        let recorder = Arc::new(Recorder::default());
        let mut promoter = promoter(Arc::clone(&recorder), None);
        assert!(promoter.ensure(5).await);
        assert_eq!(*recorder.promoted.lock().unwrap(), vec![(5, None)]);
    }

    /// A round's calls share ONE interval. Each call used to get the whole
    /// interval, so a read that took nearly all of it plus a renewal that hung
    /// ran two intervals - past the point the pacing validation proves the
    /// lease survives (review of #566).
    #[tokio::test]
    async fn a_rounds_calls_share_one_interval() {
        // Real (short) time: sleeps never complete early, so every bound below
        // holds however loaded the machine is.
        let clock = RoundClock::default();
        let interval = Duration::from_millis(600);
        assert_eq!(clock.budget(interval), interval, "outside a round: whole");
        {
            let _round = clock.open(interval);
            assert!(clock.budget(interval) <= interval);
            // The read takes 400 ms; the renewal may have at most what is left.
            tokio::time::sleep(Duration::from_millis(400)).await;
            let left = clock.budget(interval);
            assert!(
                left <= Duration::from_millis(200),
                "a call after a slow one gets the remainder, not a fresh interval: {left:?}"
            );
            // A call after the budget is spent gets nothing.
            tokio::time::sleep(Duration::from_millis(250)).await;
            assert_eq!(clock.budget(interval), Duration::ZERO);
        }
        // The round ended: a shutdown release gets a whole interval again.
        assert_eq!(clock.budget(interval), interval);

        // A dropped round (a select! arm) closes its budget too.
        let round = clock.open(interval);
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(round);
        assert_eq!(clock.budget(interval), interval);
    }

    /// Rounds start `delay` apart: a round that took most of its budget leaves
    /// less of the wait, and a very slow one still leaves a pause so a run of
    /// them cannot spin (review of #566).
    #[test]
    fn rounds_start_a_renew_interval_apart_not_a_renew_interval_after_the_last_ended() {
        let s = Duration::from_secs;
        assert_eq!(paced(s(5), Duration::ZERO), s(5));
        assert_eq!(paced(s(5), s(4)), s(1));
        assert_eq!(paced(s(5), s(5)), MIN_ROUND_PAUSE);
        assert_eq!(paced(s(5), s(30)), MIN_ROUND_PAUSE);
        // A delay shorter than the pause is not stretched.
        let tiny = Duration::from_millis(10);
        assert_eq!(paced(tiny, Duration::ZERO), tiny);
    }

    #[test]
    fn a_renew_interval_at_or_past_the_lease_is_rejected() {
        let config = LeaseAgentConfig {
            lease_duration: Duration::from_secs(10),
            renew_interval: Duration::from_secs(10),
            poll_interval: Duration::from_secs(1),
        };
        let error = config.validate().unwrap_err();
        assert!(
            error.contains("must be shorter than"),
            "a renew interval that never beats the deadline loses the range every \
             time: {error}"
        );
    }

    /// One failed round can cost `renew_interval` before it starts, a whole RPC
    /// deadline (also `renew_interval`) while it hangs, and `poll_interval`
    /// before the retry. When that sum reaches the lease a rival can see - the
    /// lease less twice the clock skew metadata tolerates - one lost round trip
    /// costs the range (#555, review of #566).
    #[test]
    fn a_pacing_where_one_failed_renewal_loses_the_range_is_rejected() {
        let config = |lease_s, renew_s, poll_s| LeaseAgentConfig {
            lease_duration: Duration::from_secs(lease_s),
            renew_interval: Duration::from_secs(renew_s),
            poll_interval: Duration::from_secs(poll_s),
        };
        // 4 s to renew, then 9 s to retry: the retry is after the 12 s lease.
        let error = config(12, 4, 9).validate().unwrap_err();
        assert!(error.contains("a single lost round trip"), "{error}");
        // A 5 s renewal hanging for its full 5 s RPC deadline and retried 2 s
        // later lands exactly at the 12 s deadline: too late.
        assert!(config(12, 5, 2).validate().is_err());
        assert!(config(12, 6, 6).validate().is_err());
        assert!(config(12, 3, 9).validate().is_err());
        // The shipped defaults, and the live-chaos pacing, leave room.
        config(15, 5, 2).validate().unwrap();
        LeaseAgentConfig::default().validate().unwrap();
        LeaseAgentConfig {
            lease_duration: Duration::from_millis(6_000),
            renew_interval: Duration::from_millis(2_000),
            poll_interval: Duration::from_millis(500),
        }
        .validate()
        .unwrap();
        // 12 s of 5 s / 2 s pacing needs 14 s of lease once the 1 s skew
        // allowance is taken from each side. 13 s passed before skew was
        // counted (review of #566: with a quarter-lease allowance even the
        // 15 s default left only 7.5 s).
        assert!(
            config(13, 5, 2)
                .validate()
                .unwrap_err()
                .contains("clock skew metadata tolerates"),
            "the skew allowance is not counted"
        );
        config(14, 4, 2).validate().unwrap();
    }

    #[test]
    fn the_default_pacing_leaves_room_for_a_failed_renewal() {
        let config = LeaseAgentConfig::default();
        config.validate().unwrap();
        assert!(
            config.renew_interval * 2 < config.lease_duration,
            "two consecutive renewals must be able to fail without losing the range"
        );
    }

    /// One real metadata node (Raft, a single voter, in this process) behind a
    /// real admin server, with three registered data nodes and one range: the
    /// harness for #881's lease races. Only the replica plane is a double.
    struct LeaseRaceHarness {
        _meta_dir: tempfile::TempDir,
        consensus: Arc<vtop_meta::OpenraftConsensus>,
        endpoint: std::net::SocketAddr,
        serving: tokio::task::JoinHandle<()>,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        dirs: Vec<tempfile::TempDir>,
    }

    const RACE_A: Uuid = Uuid::from_u128(0xA1);
    const RACE_B: Uuid = Uuid::from_u128(0xA2);
    const RACE_C: Uuid = Uuid::from_u128(0xA3);

    impl LeaseRaceHarness {
        async fn start() -> Self {
            use vtop_meta::AdminHandler;
            let topic_uuid = Uuid::from_u128(0x70);
            let range_uuid = Uuid::from_u128(0x71);
            let meta_dir = tempfile::tempdir().unwrap();
            let node = vtop_meta::start_meta_node(
                &vtop_log::env::Env::real(),
                meta_dir.path(),
                Uuid::from_u128(0xC0),
                1,
                vtop_meta::PeerDirectory::new(),
                None,
                vtop_meta::MetaNodeTimers::default(),
            )
            .await
            .unwrap();
            let consensus = Arc::clone(&node.consensus);
            AdminHandler::init(consensus.as_ref(), vec![1])
                .await
                .unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = listener.local_addr().unwrap();
            let serving = Self::serve(&consensus, listener);
            let this = Self {
                _meta_dir: meta_dir,
                consensus,
                endpoint,
                serving,
                topic_uuid,
                range_uuid,
                dirs: (0..3).map(|_| tempfile::tempdir().unwrap()).collect(),
            };
            for (index, node_uuid) in [RACE_A, RACE_B, RACE_C].into_iter().enumerate() {
                let registered = this
                    .propose(MetadataCommand::RegisterNode {
                        env: envelope(),
                        node_uuid,
                        addr: format!("10.0.0.{index}:9400"),
                        expected_generation: None,
                    })
                    .await;
                assert!(
                    matches!(registered, MetadataResponse::Ack { .. }),
                    "{registered:?}"
                );
            }
            let created = this
                .propose(MetadataCommand::CreateTopic {
                    env: envelope(),
                    name: "telemetry".to_owned(),
                    topic_uuid,
                    root_range_uuid: range_uuid,
                })
                .await;
            assert!(
                matches!(created, MetadataResponse::TopicCreated { .. }),
                "{created:?}"
            );
            this
        }

        fn serve(
            consensus: &Arc<vtop_meta::OpenraftConsensus>,
            listener: tokio::net::TcpListener,
        ) -> tokio::task::JoinHandle<()> {
            let server = vtop_meta::AdminServer::plaintext(
                Arc::clone(consensus) as Arc<dyn vtop_meta::AdminHandler>,
                vtop_meta::transport::AdminAuthorizer::permissive(),
            )
            .unwrap();
            tokio::spawn(async move {
                let _ = server.serve(listener).await;
            })
        }

        fn admin(&self) -> AdminClient {
            AdminClient::plaintext(vec![vtop_meta::AdminCandidate {
                node_id: Some(vtop_meta::MetaNodeId(1)),
                endpoint: self.endpoint,
                host: None,
                server_name: String::new(),
                plaintext: true,
            }])
            .unwrap()
        }

        /// Propose through the leader, retrying while it is elected.
        async fn propose(&self, command: MetadataCommand) -> MetadataResponse {
            use vtop_meta::AdminHandler;
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                match AdminHandler::propose(self.consensus.as_ref(), command.clone()).await {
                    Ok(answer) => return answer.response,
                    Err(_) if std::time::Instant::now() < deadline => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(error) => panic!("propose {command:?}: {error}"),
                }
            }
        }

        /// The range's lease as metadata holds it now.
        async fn lease(&self) -> Option<vtop_meta::AdminLeaseView> {
            use vtop_meta::AdminHandler;
            AdminHandler::read_range_lease(
                self.consensus.as_ref(),
                vtop_meta::AdminReadRangeLeaseRequest {
                    topic_uuid: self.topic_uuid,
                    range_uuid: self.range_uuid,
                },
            )
            .await
            .ok()
            .and_then(|view| view.lease)
        }

        /// Start node `index`'s lease agent, with its own broker and `probe`
        /// standing for its replica plane.
        fn agent(
            &self,
            index: usize,
            node_uuid: Uuid,
            config: LeaseAgentConfig,
            probe: Arc<FixedProbe>,
        ) -> (
            tokio::sync::watch::Sender<bool>,
            tokio::task::JoinHandle<()>,
        ) {
            let broker = Arc::new(test_broker(self.dirs[index].path(), 0));
            broker.meta_fencing_epoch().suspend(0);
            let agent = LeaseAgent::new(
                self.admin(),
                config,
                node_uuid,
                self.topic_uuid,
                self.range_uuid,
                Arc::new(BrokerLeasePublisher::new(broker)),
                Some(probe as Arc<dyn QuorumProbe>),
            )
            .unwrap();
            let (release, released) = tokio::sync::watch::channel(false);
            (release, tokio::spawn(agent.run(released)))
        }
    }

    fn race_answer(node: Uuid, offset: Option<u64>) -> crate::promotion::ReplicaProbe {
        crate::promotion::ReplicaProbe {
            node_id: node,
            local_committed_offset: offset,
            lineage: vtop_meta::AnswerLineage::Agreed,
            holds: None,
        }
    }

    /// What the soak's lagging replica saw: only its own answer
    /// (`answered=1 required=2`), every round.
    fn lagging_probe() -> Arc<FixedProbe> {
        fixed(
            vec![
                race_answer(RACE_A, Some(0)),
                race_answer(RACE_B, None),
                race_answer(RACE_C, None),
            ],
            3,
        )
    }

    fn race_config() -> LeaseAgentConfig {
        LeaseAgentConfig {
            lease_duration: Duration::from_millis(2_000),
            renew_interval: Duration::from_millis(400),
            poll_interval: Duration::from_millis(100),
        }
    }

    /// #881, finding 3, at its cause. A candidate that cannot reach a quorum
    /// holds its epoch for one lease lifetime (the quorum-miss budget, #375),
    /// then lets the lease lapse - and re-acquired it on its very next poll,
    /// with nothing to stop it. Its own renewal had set the deadline, so it
    /// reached the lapse at the same point of its polling cycle every time,
    /// and its rivals, polling at the same interval, reached it at a fixed
    /// point of theirs: whoever was first won every race. In the soak the
    /// lagging replica won 21 epochs running and the caught-up replicas never
    /// took the range.
    ///
    /// Invariant: once its budget is spent, the candidate sits out the next
    /// few polls after the lapse, so any replica that can promote reaches the
    /// lapse first - and after that it campaigns on the first poll whose
    /// answers would let it promote, so a range it alone can lead is delayed
    /// by a second or so, never abandoned (#727: not on every poll whatever
    /// the answers, which mints an epoch it must refuse).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_candidate_whose_quorum_miss_budget_is_spent_sits_out_the_next_lease_race() {
        let h = LeaseRaceHarness::start().await;
        let config = race_config();
        let probe = lagging_probe();
        let (release, run) = h.agent(0, RACE_A, config, Arc::clone(&probe));

        // Epoch 1, held through the budget and then let go: its last deadline.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let mut lapsed_at = None;
        while std::time::Instant::now() < deadline {
            if let Some(lease) = h.lease().await {
                if lease.fencing_epoch == 1 {
                    let expires = lease
                        .expires_at_ms
                        .expect("an elected lease has a deadline");
                    if now_ms() >= expires {
                        lapsed_at = Some(expires);
                        break;
                    }
                } else if lease.fencing_epoch > 1 {
                    lapsed_at = Some(0);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let lapsed_at = lapsed_at.expect("A's first epoch must lapse once its budget is spent");

        // For the step-back window - two of its three polls - nobody holds a
        // newer epoch. Without the step-back it re-acquired 30-50 ms after
        // the lapse, on its first poll.
        let sit_out_until = lapsed_at + 2 * duration_ms(config.poll_interval).unwrap() as i64;
        let mut reacquired_early = None;
        while now_ms() < sit_out_until {
            if let Some(lease) = h.lease().await {
                if lease.fencing_epoch > 1 {
                    reacquired_early = Some((lease.fencing_epoch, now_ms() - lapsed_at));
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            reacquired_early, None,
            "a candidate that spent its quorum-miss budget re-acquired the range (epoch, ms \
             after its lapse) before a rival could: it must sit out the next race"
        );

        // And it is not abandoned: still the only candidate, it campaigns
        // again once a second replica answers.
        *probe.probes.lock().unwrap() = vec![
            race_answer(RACE_A, Some(0)),
            race_answer(RACE_B, Some(0)),
            race_answer(RACE_C, None),
        ];
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let mut campaigned_again = false;
        while std::time::Instant::now() < deadline {
            if h.lease().await.is_some_and(|lease| lease.fencing_epoch > 1) {
                campaigned_again = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let _ = release.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(10), run).await;
        h.serving.abort();
        assert!(
            campaigned_again,
            "after sitting out, a candidate nobody else displaced must campaign again"
        );
    }

    /// #881, finding 3, end to end: the soak's shape with three real agents.
    /// A, which cannot reach a quorum, takes the range first; B and C are
    /// caught up and can promote at any epoch they win.
    ///
    /// Invariant (liveness, and no split-brain): a caught-up replica ends up
    /// holding the range, and each epoch has one holder.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_candidate_that_cannot_reach_a_quorum_does_not_keep_the_range_from_caught_up_replicas(
    ) {
        let h = LeaseRaceHarness::start().await;
        let config = race_config();
        let (release_a, run_a) = h.agent(0, RACE_A, config, lagging_probe());
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while h
            .lease()
            .await
            .is_none_or(|lease| lease.holder_node_uuid != RACE_A)
        {
            assert!(
                std::time::Instant::now() < deadline,
                "precondition: A takes the range"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let caught_up = |me: Uuid, other: Uuid| {
            fixed(
                vec![
                    race_answer(me, Some(0)),
                    race_answer(RACE_A, Some(0)),
                    race_answer(other, Some(0)),
                ],
                3,
            )
        };
        let (release_b, run_b) = h.agent(1, RACE_B, config, caught_up(RACE_B, RACE_C));
        let (release_c, run_c) = h.agent(2, RACE_C, config, caught_up(RACE_C, RACE_B));

        // Watched until a caught-up replica has held the range for two lease
        // lifetimes (it is renewing, so it promoted), or 20 seconds.
        let mut holders: Vec<(u64, Uuid)> = Vec::new();
        let mut settled_since: Option<std::time::Instant> = None;
        let watch_until = std::time::Instant::now() + Duration::from_secs(20);
        while std::time::Instant::now() < watch_until {
            if let Some(lease) = h.lease().await {
                if holders.last() != Some(&(lease.fencing_epoch, lease.holder_node_uuid)) {
                    holders.push((lease.fencing_epoch, lease.holder_node_uuid));
                    settled_since =
                        (lease.holder_node_uuid != RACE_A).then(std::time::Instant::now);
                }
                if settled_since.is_some_and(|since| since.elapsed() > 2 * config.lease_duration) {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        for release in [release_a, release_b, release_c] {
            let _ = release.send(true);
        }
        for run in [run_a, run_b, run_c] {
            let _ = tokio::time::timeout(Duration::from_secs(10), run).await;
        }
        h.serving.abort();

        let mut by_epoch: std::collections::BTreeMap<u64, Uuid> = Default::default();
        for (epoch, holder) in &holders {
            let first = by_epoch.entry(*epoch).or_insert(*holder);
            assert_eq!(first, holder, "two holders at epoch {epoch}: {holders:?}");
        }
        assert!(
            holders
                .last()
                .is_some_and(|(_, holder)| *holder == RACE_B || *holder == RACE_C),
            "a caught-up replica must end up holding the range; the holders seen, in order, \
             were {holders:?} (A={RACE_A}, B={RACE_B}, C={RACE_C})"
        );
    }

    /// #727, the soak's wedge: three replicas, C without epoch history since
    /// a full disk, A stopped. B can prove its own lineage, but B alone is no
    /// majority of three and C's answer cannot be counted, so nobody can lead
    /// until A is back. B and C took the lease in turn all that time, 87,000
    /// epochs in 6.5 days. Every one is a transition record metadata keeps,
    /// and an entry in B's epoch journal, whose 4,096 entries ran out: the
    /// loop cost the range its last intact history.
    ///
    /// Invariant: a candidate mints no epoch it can already tell it must
    /// refuse to serve, so the epoch stops moving while nothing changes. And
    /// it is not a delay: once A answers, B takes the range on its next poll.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_range_nobody_can_lead_stops_minting_epochs_until_a_replica_returns() {
        let h = LeaseRaceHarness::start().await;
        let config = race_config();
        let unproven = |node: Uuid| crate::promotion::ReplicaProbe {
            lineage: vtop_meta::AnswerLineage::Unknown,
            ..race_answer(node, Some(0))
        };
        let probe_b = fixed(
            vec![
                race_answer(RACE_B, Some(0)),
                unproven(RACE_C),
                race_answer(RACE_A, None),
            ],
            3,
        );
        probe_b
            .history
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let probe_c = fixed(
            vec![
                unproven(RACE_C),
                unproven(RACE_B),
                race_answer(RACE_A, None),
            ],
            3,
        );
        let (release_b, run_b) = h.agent(1, RACE_B, config, Arc::clone(&probe_b));
        let (release_c, run_c) = h.agent(2, RACE_C, config, probe_c);

        // B, then C, then B again: C's epoch is not one B may ask at. Eight
        // lease lifetimes; the loop needed five to go past this.
        const MOST_EPOCHS: u64 = 3;
        let mut newest = 0;
        let watch_until = std::time::Instant::now() + 8 * config.lease_duration;
        while std::time::Instant::now() < watch_until && newest <= MOST_EPOCHS {
            if let Some(lease) = h.lease().await {
                newest = lease.fencing_epoch;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            (1..=MOST_EPOCHS).contains(&newest),
            "with nobody able to lead, the candidates reached epoch {newest}; at most \
             {MOST_EPOCHS} can tell them anything new"
        );

        // A is back.
        *probe_b.probes.lock().unwrap() = vec![
            race_answer(RACE_B, Some(0)),
            unproven(RACE_C),
            race_answer(RACE_A, Some(0)),
        ];
        let returned = std::time::Instant::now();
        let mut led = false;
        while returned.elapsed() < Duration::from_secs(5) && !led {
            led = h.lease().await.is_some_and(|lease| {
                lease.holder_node_uuid == RACE_B && lease.fencing_epoch > newest
            });
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        for release in [release_b, release_c] {
            let _ = release.send(true);
        }
        for run in [run_b, run_c] {
            let _ = tokio::time::timeout(Duration::from_secs(10), run).await;
        }
        h.serving.abort();
        assert!(
            led,
            "B must take the range as soon as a second provable replica answers"
        );
    }

    /// #727's guard on the other side: a failover that can succeed is what it
    /// was. The leader dies without a word, with a third replica already
    /// down, and the caught-up one takes the range on its first poll after
    /// the lapse, having asked nobody anything before its own epoch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_ordinary_failover_asks_nothing_before_it_campaigns() {
        let h = LeaseRaceHarness::start().await;
        let config = race_config();
        let two_of_three = |me: Uuid, other: Uuid| {
            fixed(
                vec![
                    race_answer(me, Some(0)),
                    race_answer(other, Some(0)),
                    race_answer(RACE_A, None),
                ],
                3,
            )
        };
        let (_release_b, run_b) = h.agent(1, RACE_B, config, two_of_three(RACE_B, RACE_C));
        let held_by = |node: Uuid| {
            let h = &h;
            async move {
                let until = std::time::Instant::now() + Duration::from_secs(10);
                while std::time::Instant::now() < until {
                    if let Some(lease) = h.lease().await {
                        if lease.holder_node_uuid == node {
                            return Some(lease);
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                None
            }
        };
        assert!(held_by(RACE_B).await.is_some(), "precondition: B leads");
        let probe_c = two_of_three(RACE_C, RACE_B);
        let (release_c, run_c) = h.agent(2, RACE_C, config, Arc::clone(&probe_c));
        tokio::time::sleep(config.lease_duration).await;
        run_b.abort();
        let _ = run_b.await;
        let lapses_at = h
            .lease()
            .await
            .and_then(|lease| lease.expires_at_ms)
            .expect("B's lease has a deadline");
        let taken = held_by(RACE_C).await;
        let late_ms = now_ms() - lapses_at;
        tokio::time::sleep(config.renew_interval).await;
        let _ = release_c.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(10), run_c).await;
        h.serving.abort();
        assert_eq!(taken.map(|lease| lease.fencing_epoch), Some(2));
        assert_eq!(
            *probe_c.fenced_at.lock().unwrap(),
            vec![2],
            "C verified its own epoch once and asked nothing before it"
        );
        // One poll is 100 ms; the rest is room for a loaded test machine, and
        // still less than the shortest wait a backoff can impose.
        assert!(
            late_ms < duration_ms(config.lease_duration).unwrap() as i64,
            "C took the range {late_ms} ms after B's lease lapsed"
        );
    }

    mod behind;
    mod leader_waits;
    mod positions;
    mod recorded_positions;
    mod round_epoch;

    /// An operator's grant is held against the replicas' answers once, and not
    /// before a majority of them has answered.
    #[tokio::test(start_paused = true)]
    async fn an_operators_grant_is_judged_in_the_round_that_hears_enough_replicas() {
        let probe = fixed(vec![at(1, Some(5)), at(2, Some(5))], 3);
        let metadata = MetadataOf::new(vtop_meta::SUPPORTED_FEATURE_LEVEL, &[MetadataOf::NODE]);
        let config = LeaseAgentConfig::default();
        let mut agent = LeaseAgent::over(
            Arc::new(metadata),
            config,
            MetadataOf::NODE,
            MetadataOf::TOPIC,
            MetadataOf::RANGE,
            Arc::new(Recorder::default()),
            Some(probe.clone() as Arc<dyn QuorumProbe>),
        )
        .unwrap();
        agent.judge_an_operators_grant(7).await;
        assert!(agent.grant_stands(7));

        let away = probe.probes.lock().unwrap().pop().expect("node 2");
        agent.judge_an_operators_grant(8).await;
        assert!(!agent.grant_stands(8), "judged, and nobody could tell");
        probe.probes.lock().unwrap().push(away);
        agent.judge_an_operators_grant(8).await;
        assert!(agent.grant_stands(8), "never judged");
        assert_eq!(
            agent.promoter.unasked_epoch,
            Some(8),
            "a refusal would be taken for a verdict on the epoch"
        );
    }

    /// What a leader inherits (#727): which older epochs may hold a record it
    /// does not know of, from metadata's own state machine to the broker.
    mod inherited {
        use super::*;
        use vtop_broker::fencing_epochs::EpochStart;
        use vtop_broker::replication::{ReplicaQuorumResult, ReplicaSet};

        const A: Uuid = Uuid::from_u128(1);
        const B: Uuid = Uuid::from_u128(2);
        const C: Uuid = Uuid::from_u128(3);
        const D: Uuid = Uuid::from_u128(4);

        fn granted(holders: &[Uuid]) -> Arc<MetadataOf> {
            let metadata = MetadataOf::new(vtop_meta::SUPPORTED_FEATURE_LEVEL, &[A, B, C, D]);
            for (epoch, holder) in (1..).zip(holders) {
                metadata.grant(epoch, *holder);
            }
            Arc::new(metadata)
        }

        fn chain_of(metadata: &Arc<MetadataOf>, round: &RoundClock) -> Arc<AdminFloorSource> {
            Arc::new(AdminFloorSource {
                admin: Arc::clone(metadata) as Arc<dyn LeaseMetadata>,
                node_uuid: A,
                topic_uuid: MetadataOf::TOPIC,
                range_uuid: MetadataOf::RANGE,
                round: round.clone(),
                rpc_deadline: Duration::from_secs(5),
                scan: std::sync::Mutex::new(None),
            })
        }

        /// A replica whose log is epoch 1's from offset 0 on.
        fn of_epoch_1(node_id: Uuid, fencing_epoch: u64) -> FencedHistory {
            FencedHistory {
                node_id,
                fencing_epoch,
                epoch_starts: vec![EpochStart {
                    epoch: 1,
                    start_offset: 0,
                }],
                next_offset: 5,
            }
        }

        /// The fixed answers, with the histories that came with them.
        struct WithHistories(Arc<FixedProbe>, Vec<FencedHistory>);

        #[async_trait::async_trait]
        impl QuorumProbe for WithHistories {
            async fn probe(&self, fencing_epoch: u64) -> Vec<crate::promotion::ReplicaProbe> {
                self.0.probe(fencing_epoch).await
            }
            fn replication_factor(&self) -> usize {
                self.0.replication_factor()
            }
            fn histories(&self, _fencing_epoch: u64) -> Vec<FencedHistory> {
                self.1.clone()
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

        /// Safety, with four members. A finished scan is used again in the next
        /// round. B answered only then, so what it established after the scan
        /// is not in it, and its earlier refusal proves nothing about it.
        #[tokio::test]
        async fn a_replica_that_answers_after_the_chain_was_read_is_a_rival() {
            let metadata = granted(&[A, B, A]);
            metadata.refuse(2, B);
            let round = RoundClock::default();
            let source = chain_of(&metadata, &round);
            {
                let _round = round.open(Duration::from_secs(5));
                source.read(3, None, &[A, C, D]).await.unwrap();
            }
            metadata.establish(2, B, 5);
            {
                let _round = round.open(Duration::from_secs(5));
                source.read(3, None, &[A, B, C, D]).await.unwrap();
            }
            assert_eq!(
                metadata.pages.load(std::sync::atomic::Ordering::Relaxed),
                1,
                "the case is gone: the second round read the chain again"
            );
            let four = CountedSet {
                configured_size: 4,
                recorded: None,
            };
            let histories = [A, B, C, D].map(|node| of_epoch_1(node, 3));
            let of_scan = |source: &AdminFloorSource| {
                rivals(A, 3, four, source.grants(3).as_ref(), &histories)
            };
            assert_eq!(
                of_scan(&source),
                vec![Rival {
                    epoch: 2,
                    holder: Some(B),
                    history_rules_out: false,
                }],
                "B's epoch was ruled out by a chain read before B answered"
            );

            // Had B answered first, and not been established, nothing waits.
            let metadata = granted(&[A, B, A]);
            metadata.refuse(2, B);
            let source = chain_of(&metadata, &round);
            source.read(3, None, &[A, B, C, D]).await.unwrap();
            assert_eq!(of_scan(&source), vec![]);
        }

        /// Safety: a chain that already holds a newer grant ends the round. The
        /// newer leader's boundary, 9, is no floor of this one: B and C were
        /// shown to hold 5 records, and lifting the boundary to 9 would show
        /// four that are on A alone.
        #[tokio::test]
        async fn a_newer_grant_ends_the_round() {
            let metadata = granted(&[A, B, A, B]);
            metadata.establish(4, B, 9);
            let recorder = Arc::new(Recorder::default());
            let mut verifier = promoter(
                recorder.clone(),
                Some(fixed(
                    vec![at(1, Some(9)), at(2, Some(5)), at(3, Some(5))],
                    3,
                )),
            );
            verifier.floor = Some(chain_of(&metadata, &RoundClock::default()));
            let held = verifier.ensure(3).await;
            assert_eq!(
                recorder.promoted.lock().unwrap().as_slice(),
                &[],
                "epoch 3 was over"
            );
            assert!(!held);
            assert_eq!(recorder.reported_count(), 0);

            // The same candidate at the newest epoch is promoted.
            metadata.grant(5, A);
            assert!(verifier.ensure(5).await);
        }

        /// Safety: a report whose answer was lost is sent again next round, and
        /// the promotion it then allows still names the rivals of the round
        /// that verified it. No other round looks for them.
        #[tokio::test]
        async fn an_unanswered_report_keeps_its_rivals() {
            let metadata = granted(&[A, B, A]);
            metadata.refuse(2, B);
            let recorder = Arc::new(Recorder::default());
            let refuse = |refused| {
                recorder
                    .refuse_reports
                    .store(refused, std::sync::atomic::Ordering::SeqCst);
            };
            let answers = fixed(vec![at(1, Some(5)), at(2, None), at(3, Some(5))], 3);
            let mut verifier = promoter(
                recorder.clone(),
                Some(Arc::new(WithHistories(
                    answers.clone(),
                    vec![of_epoch_1(A, 3), of_epoch_1(C, 3)],
                ))),
            );
            verifier.floor = Some(chain_of(&metadata, &RoundClock::default()));
            refuse(true);
            assert!(!verifier.ensure(3).await, "the report was not answered");
            refuse(false);
            assert!(verifier.ensure(3).await);
            assert_eq!(
                answers.calls.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "the case is gone: the second round verified afresh"
            );
            assert_eq!(
                recorder.rivals.lock().unwrap().as_slice(),
                &[vec![Rival {
                    epoch: 2,
                    holder: Some(B),
                    history_rules_out: true,
                }]]
            );
        }

        /// Followers that acknowledge nothing. Notes how the lease view stands
        /// each time the rule asks for histories.
        struct Asked {
            meta: vtop_broker::MetaFencingEpoch,
            views: Arc<std::sync::Mutex<Vec<(u64, bool)>>>,
        }

        impl ReplicaSet for Asked {
            fn replication_factor(&self) -> usize {
                3
            }
            fn replicate_append_batch(
                &self,
                _requests: &[vtop_protocol::ReplicaAppendRequest],
                _leader_committed_offset: u64,
            ) -> ReplicaQuorumResult {
                ReplicaQuorumResult {
                    follower_acks: 0,
                    replication_factor: 3,
                }
            }
            fn propagate_committed_hwm(&self, _update: &vtop_protocol::CommittedHwmUpdate) {}
            fn follower_histories(&self) -> Vec<FencedHistory> {
                self.views.lock().unwrap().push(self.meta.published());
                Vec::new()
            }
        }

        /// A v1 promotion that may not show the boundary it counted. Safety: the
        /// mark stays, and reads are stopped before the lease is live, or one in
        /// between would be answered as if the log ended at the mark. Liveness:
        /// the node stays ready (readiness looks at `boundary_pending`), since
        /// the write that ends the wait has to reach it, and the gauge is 1.
        #[test]
        fn a_v1_promotion_stops_reads_before_the_lease_is_live() {
            let views = Arc::new(std::sync::Mutex::new(Vec::new()));
            let h = replicated_harness_over(false, |_, meta| {
                Arc::new(Asked {
                    meta,
                    views: Arc::clone(&views),
                })
            });
            // One record of the epoch before, on this leader's disk.
            h.leader.handle(
                vtop_protocol::Role::Producer,
                vtop_protocol::WireFrame {
                    request_id: 1,
                    stream_id: 1,
                    message: vtop_protocol::Message::ProduceRequest(
                        vtop_protocol::ProduceRequest {
                            range: h.leader.range().clone(),
                            fencing_epoch: FENCING_EPOCH - 1,
                            producer_id: Uuid::from_u128(0xBB),
                            producer_epoch: 1,
                            first_sequence: 0,
                            durability: vtop_protocol::Durability::Quorum,
                            records: vec![vtop_protocol::ProduceRecord {
                                timestamp_millis: 1_000,
                                key: b"k".to_vec(),
                                value: b"r".to_vec(),
                            }],
                        },
                    ),
                },
            );
            assert_eq!(h.leader.local_offsets(), (1, 1));
            let publisher = BrokerLeasePublisher::new(Arc::clone(&h.leader));
            let rival = Rival {
                epoch: FENCING_EPOCH - 1,
                holder: Some(Uuid::from_u128(0xA2)),
                history_rules_out: true,
            };
            publisher.promote(FENCING_EPOCH, Some(1), &[rival]);
            assert_eq!(
                views.lock().unwrap().as_slice(),
                &[(FENCING_EPOCH - 1, true)],
                "the boundary was judged with the lease live"
            );
            assert_eq!(h.meta.published(), (FENCING_EPOCH, true));
            assert_eq!(h.cluster_committed.get(), 0, "the boundary was shown");
            assert!(h.leader.inherited_unproven());
            assert!(!h.leader.boundary_pending(), "the node reports not ready");
            let gauge =
                |broker: &LocalBroker| crate::observe::ReplicaObservation::boundary_pending(broker);
            assert!(gauge(&h.leader), "vtop_broker_boundary_pending is 0");

            publisher.demote(FENCING_EPOCH);
            assert!(!gauge(&h.leader), "a follower waits for nothing");
        }
    }

    /// The mark a promotion sends on a range nobody writes to (#727), with the
    /// follower's lease watcher, the metadata node, the replica plane and its
    /// TLS sessions all real. A mark has no answer, so the follower's refusals
    /// are read where it gives them.
    mod quiet_range {
        use super::*;
        use crate::lease_watcher::{FollowerLeasePublisher, LeaseWatcher, LeaseWatcherConfig};
        use vtop_broker::replication::{
            FlowControlConfig, InProcessFollower, LeaderLineage, NetworkFollowerConfig,
            NetworkedReplicaSet, ReplicaPeerHandler,
        };
        use vtop_protocol::{
            CommittedHwmUpdate, ErrorCode, RangeIdentity, ReplicaAppendRequest,
            ReplicaAppendResponse, ReplicaEpochStart, ReplicaFenceResponse, ReplicaStatusResponse,
        };

        type Refusal = (ErrorCode, String);

        const RECORDS: u64 = 3;
        /// More than two repeats of a mark that was not taken.
        const PATIENCE: Duration = Duration::from_secs(30);

        /// The follower's plane, and what it answered.
        struct Follower {
            inner: Arc<InProcessFollower>,
            fences: std::sync::Mutex<Vec<Result<u64, String>>>,
            marks: std::sync::Mutex<Vec<Result<u64, String>>>,
        }

        impl Follower {
            fn fences(&self) -> Vec<Result<u64, String>> {
                self.fences.lock().unwrap().clone()
            }
            fn marks(&self) -> Vec<Result<u64, String>> {
                self.marks.lock().unwrap().clone()
            }
            fn mark(&self) -> u64 {
                self.inner.cluster_committed().get()
            }
        }

        impl ReplicaPeerHandler for Follower {
            fn node_id(&self) -> Uuid {
                self.inner.node_id()
            }
            fn apply_append(
                &self,
                peer: Option<Uuid>,
                request: &ReplicaAppendRequest,
            ) -> Result<ReplicaAppendResponse, Refusal> {
                ReplicaPeerHandler::apply_append(self.inner.as_ref(), peer, request)
            }
            fn apply_append_batch(
                &self,
                peer: Option<Uuid>,
                requests: &[ReplicaAppendRequest],
            ) -> Result<ReplicaAppendResponse, Refusal> {
                ReplicaPeerHandler::apply_append_batch(self.inner.as_ref(), peer, requests)
            }
            fn observe_hwm(
                &self,
                peer: Option<Uuid>,
                update: &CommittedHwmUpdate,
            ) -> Result<(), Refusal> {
                let answer = ReplicaPeerHandler::observe_hwm(self.inner.as_ref(), peer, update);
                self.marks.lock().unwrap().push(match &answer {
                    Ok(()) => Ok(update.committed_high_watermark),
                    Err((_, message)) => Err(message.clone()),
                });
                answer
            }
            fn status(&self, range: &RangeIdentity) -> Result<ReplicaStatusResponse, Refusal> {
                ReplicaPeerHandler::status(self.inner.as_ref(), range)
            }
            fn epoch_history(
                &self,
                range: &RangeIdentity,
            ) -> Result<Vec<ReplicaEpochStart>, Refusal> {
                ReplicaPeerHandler::epoch_history(self.inner.as_ref(), range)
            }
            fn fence(
                &self,
                peer: Option<Uuid>,
                range: &RangeIdentity,
                epoch: u64,
                leader: &[vtop_broker::fencing_epochs::EpochStart],
            ) -> Result<ReplicaFenceResponse, Refusal> {
                let answer =
                    ReplicaPeerHandler::fence(self.inner.as_ref(), peer, range, epoch, leader);
                self.fences.lock().unwrap().push(match &answer {
                    Ok(_) => Ok(epoch),
                    Err((_, message)) => Err(message.clone()),
                });
                answer
            }
        }

        async fn within(limit: Duration, holds: impl Fn() -> bool) -> bool {
            let deadline = std::time::Instant::now() + limit;
            while !holds() {
                if std::time::Instant::now() >= deadline {
                    return false;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            true
        }

        /// Two replicas hold the same three records of epoch 1. Node A has just
        /// been granted epoch 2, no mark ever reached node B, and nobody writes.
        struct QuietRange {
            metadata: LeaseRaceHarness,
            leader: Arc<LocalBroker>,
            _replicas: Arc<NetworkedReplicaSet>,
            follower: Arc<Follower>,
            /// B's view of the lease, which only its watcher moves.
            view: vtop_broker::MetaFencingEpoch,
            stop_watching: tokio::sync::watch::Sender<bool>,
            _serving: tokio::sync::oneshot::Sender<()>,
        }

        impl QuietRange {
            async fn start() -> Self {
                let metadata = LeaseRaceHarness::start().await;
                for epoch in 1..=2 {
                    if epoch > 1 {
                        metadata
                            .propose(MetadataCommand::ReleaseRangeLease {
                                env: envelope(),
                                topic_uuid: metadata.topic_uuid,
                                range_uuid: metadata.range_uuid,
                                expected_fencing_epoch: epoch - 1,
                            })
                            .await;
                    }
                    let granted = metadata
                        .propose(MetadataCommand::AcquireRangeLease {
                            env: envelope(),
                            topic_uuid: metadata.topic_uuid,
                            range_uuid: metadata.range_uuid,
                            holder_node_uuid: RACE_A,
                            // A grant and a release each move it on.
                            expected_range_generation: 2 * (epoch - 1),
                            lease_duration_ms: 120_000,
                        })
                        .await;
                    assert!(
                        matches!(granted, MetadataResponse::LeaseGranted { fencing_epoch }
                            if fencing_epoch == epoch),
                        "{granted:?}"
                    );
                }

                let (replica, view) =
                    lineage_replica_at(metadata.dirs[1].path(), RACE_B, 1, RECORDS);
                let follower = Arc::new(Follower {
                    inner: replica,
                    fences: std::sync::Mutex::default(),
                    marks: std::sync::Mutex::default(),
                });
                let (ours, theirs) = lineage_tls(RACE_A, RACE_B);
                let plane = Arc::clone(&follower) as Arc<dyn ReplicaPeerHandler>;
                let (addr, serving) = serve_replica(theirs, plane).await;

                let dir = metadata.dirs[0].path();
                drop(lineage_replica_at(dir, RACE_A, 1, RECORDS));
                let replicas = Arc::new(
                    NetworkedReplicaSet::start_on_handle(
                        tokio::runtime::Handle::current(),
                        vec![NetworkFollowerConfig {
                            node_id: RACE_B,
                            addr,
                            host: None,
                            server_name: "replica".to_owned(),
                        }],
                        ours,
                        FlowControlConfig {
                            reconnect_backoff: Duration::from_millis(20),
                            ..FlowControlConfig::default()
                        },
                    )
                    .unwrap(),
                );
                let leader =
                    Arc::new(
                        LocalBroker::with_replication(
                            vtop_log::ActiveSegment::recover(dir.join("range.active")).unwrap(),
                            vtop_broker::ProducerEpochJournal::open(dir.join("epochs")).unwrap(),
                            lineage_range(),
                            1,
                            vtop_broker::MetaFencingEpoch::new(1),
                            RACE_A,
                            Some(vtop_broker::replication::ClusterCommittedOffset::new(0)),
                            Some(Arc::clone(&replicas)
                                as Arc<dyn vtop_broker::replication::ReplicaSet>),
                        )
                        .unwrap(),
                    );
                leader.set_fencing_epoch_journal(
                    vtop_broker::fencing_epochs::FencingEpochJournal::open(
                        dir.join("fencing-epochs"),
                    )
                    .unwrap(),
                );
                leader.meta_fencing_epoch().clear_lease(1);
                assert!(leader.adopt_fencing_epoch(2));
                assert!(replicas.reconcile_followers_against(
                    Arc::downgrade(&leader) as std::sync::Weak<dyn LeaderLineage>
                ));
                Self {
                    metadata,
                    leader,
                    _replicas: replicas,
                    follower,
                    view,
                    stop_watching: tokio::sync::watch::channel(false).0,
                    _serving: serving,
                }
            }

            /// Start B's lease watcher.
            fn watch(&self) {
                let watcher = LeaseWatcher::new(
                    self.metadata.admin(),
                    self.metadata.topic_uuid,
                    self.metadata.range_uuid,
                    LeaseWatcherConfig {
                        poll_interval: Duration::from_millis(50),
                        request_timeout: Duration::from_secs(5),
                    },
                    Arc::new(FollowerLeasePublisher::new(Arc::clone(
                        &self.follower.inner,
                    ))),
                    None,
                )
                .unwrap();
                tokio::spawn(watcher.run(self.stop_watching.subscribe()));
            }

            fn promote(&self) {
                BrokerLeasePublisher::new(Arc::clone(&self.leader)).promote(2, Some(RECORDS), &[]);
                assert_eq!(self.leader.cluster_committed().unwrap().get(), RECORDS);
            }
        }

        /// Liveness: the leader is promoted before the follower has read the
        /// grant. The follower refuses its fence, so there is no session, and
        /// the first one after the watcher's read brings the mark.
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn a_follower_that_reads_the_grant_after_the_promotion_gets_the_mark() {
            let range = QuietRange::start().await;
            range.promote();
            let follower = &range.follower;
            assert!(
                within(PATIENCE, || follower.fences().iter().any(Result::is_err)).await,
                "the case is gone, the follower refused no fence: {:?}",
                follower.fences()
            );
            assert_eq!(follower.marks(), [], "a mark went out over no session");

            range.watch();
            assert!(
                within(PATIENCE, || follower.mark() == RECORDS).await,
                "mark {} instead of {RECORDS} after {PATIENCE:?}; fences {:?}, marks {:?}",
                follower.mark(),
                follower.fences(),
                follower.marks()
            );
            let _ = range.stop_watching.send(true);
        }

        /// Liveness: the follower is fenced at the epoch and then loses sight
        /// of the metadata tier, so it refuses the mark. Once its watcher reads
        /// again the mark is sent again, over the session it has.
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn a_follower_that_lost_sight_of_metadata_gets_the_mark_it_refused() {
            let mut range = QuietRange::start().await;
            range.watch();
            let follower = Arc::clone(&range.follower);
            // The sessions open once the lease is live, which is before the
            // mark is announced. Hold the promotion there. A replica set that
            // is given its leader drops the first session once, so wait until
            // there is a session and no new one opens.
            range.leader.meta_fencing_epoch().set(2);
            let mut fences = 0;
            let deadline = std::time::Instant::now() + PATIENCE;
            loop {
                let now = follower.fences().iter().filter(|f| f == &&Ok(2)).count();
                if now > 0 && now == fences {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "no settled session: {:?}",
                    follower.fences()
                );
                fences = now;
                tokio::time::sleep(Duration::from_millis(500)).await;
            }

            range.metadata.serving.abort();
            assert!(
                within(PATIENCE, || range.view.published() == (2, false)).await,
                "the watcher still reads: {:?}",
                range.view.published()
            );
            range.promote();
            assert!(
                within(PATIENCE, || follower.marks().iter().any(Result::is_err)).await,
                "the case is gone, no mark was refused: {:?}",
                follower.marks()
            );
            assert_eq!(follower.mark(), 0);

            let listener = tokio::net::TcpListener::bind(range.metadata.endpoint)
                .await
                .unwrap();
            range.metadata.serving = LeaseRaceHarness::serve(&range.metadata.consensus, listener);
            assert!(
                within(PATIENCE, || follower.mark() == RECORDS).await,
                "mark {} instead of {RECORDS}, refused once and never sent again: {:?}",
                follower.mark(),
                follower.marks()
            );
            let after = follower.fences();
            assert_eq!(
                after.iter().filter(|fence| fence == &&Ok(2)).count(),
                fences,
                "the session was reopened for it: {after:?}"
            );
            let _ = range.stop_watching.send(true);
        }
    }
}
