//! Which metadata commands are audited, and the records the admin endpoint
//! and the state machine hand to the process's auditor (#694).
//!
//! # What is audited
//!
//! An explicit list of operator command kinds ([`command_audit`]), plus every
//! refusal. Not "every cluster-scoped command": that class also holds the
//! consumer-group commands the Kafka gateway proposes at client rate. Not the
//! node-initiated commands either (lease acquire and renew, promotion
//! reports, version reports, the fenced group cursors, a leaseholder's
//! split): they run continuously. A grant and its promotion's outcome are kept
//! as a range transition, from feature level 11 only for a range's newest
//! epochs and for recorded promotions (#727).
//! The match in [`command_audit`] has no wildcard arm, so a command added
//! later does not compile until it is put on one side of the list
//! deliberately.
//!
//! # Where a record comes from
//!
//! Each audited command is recorded twice on the cluster plane, joined by the
//! command's request id:
//!
//! * at the **edge**, by the admin endpoint, which knows the caller's verified
//!   certificate identity, the authorization decision and the outcome;
//! * **applied**, by every replica's state-machine wrapper as it applies the
//!   committed entry, with the log index and term and the entry's own
//!   `issued_at_ms` (never from the pure `apply`, which also runs when a log
//!   is replayed at open, and never from the replica's clock, so every
//!   replica writes the same facts about one entry). Each replica keeps an
//!   audit frontier, `meta.audited`, saved only after its sink accepted the
//!   records (#706): a crash or a failed sink leaves the frontier behind,
//!   and the records above it are delivered again - from the log, marked
//!   `replayed` - at the next apply, by a retry every
//!   [`AUDIT_RETRY_INTERVAL`], and at restart. Delivery is at least once; a
//!   reader dedupes on the engine and the log index and joins on the
//!   request id. What the log no longer holds (a snapshot install, a log
//!   purged past a frontier that fell behind) cannot be re-derived on that
//!   replica: one `audit.gap` record names the range instead.
//!
//! Below feature level 9 the actor is in the edge record only. From level 9
//! the leader commits it with the command (#850), every applied record
//! carries it ([`attribution_params`]), and the cluster state keeps the last
//! [`crate::AUDIT_TAIL_ENTRIES`] of them, which an operator reads back with
//! the audit-tail read ([`tail_subject`] names what each entry is recorded
//! under).
//!
//! A bootstrap or membership change is no command, so below feature level 10
//! its actor is in the endpoint's record only. From level 10 the leader
//! commits who asked for an add-learner or a change of voters first, as an
//! attributed membership intent with the client's request id, and only then
//! starts the change: the intent's applied records name the actor on every
//! replica, and the tail keeps it ([`tail_intent`]). A bootstrap stays edge
//! and applied only: it runs before any level exists.
//!
//! # Why a hook
//!
//! This crate is the deterministic state machine and keeps its dependency
//! surface small (no serde). It builds plain [`AuditRecord`]s; the process
//! installs an [`Auditor`] that turns them into its audit records
//! (`vtop-node` writes `vtop_observe::audit` records). With none installed a
//! record is printed as one line on stderr, so it is never silently lost.

use crate::command::{Attribution, CommandActor, MetadataCommand};
use crate::transport::authz::AdminIdentity;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, RwLock};
use uuid::Uuid;

/// The audit actions of the cluster plane; the same names as
/// `vtop_observe::audit::Action`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuditAction {
    ClusterInit,
    ClusterMembership,
    ClusterEnableFeatures,
    ClusterCreateTopic,
    ClusterPropose,
    PromotionAttest,
    /// A backup of the state, written by the node that leads.
    ClusterBackup,
    /// Applied records this replica owes and cannot re-derive (#706).
    AuditGap,
}

/// How often a node retries delivering applied records its sink refused
/// (#706). Not a config key: the metadata role configs refuse unknown keys,
/// and nothing about it is worth tuning.
pub const AUDIT_RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);

impl AuditAction {
    pub fn as_str(self) -> &'static str {
        match self {
            AuditAction::ClusterInit => "cluster.init",
            AuditAction::ClusterMembership => "cluster.membership",
            AuditAction::ClusterEnableFeatures => "cluster.enable_features",
            AuditAction::ClusterCreateTopic => "cluster.create_topic",
            AuditAction::ClusterPropose => "cluster.propose",
            AuditAction::PromotionAttest => "promotion.attest",
            AuditAction::ClusterBackup => "cluster.backup",
            AuditAction::AuditGap => "audit.gap",
        }
    }
}

/// Where the record was written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuditStage {
    /// The admin endpoint, deciding and forwarding the request.
    Edge,
    /// A replica applying the committed entry.
    Applied,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuditOutcome {
    Success,
    Failure,
    Refused,
}

/// Who the record is about.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuditActor {
    /// The caller at the edge, as its certificate identifies it.
    Caller(AdminIdentity),
    /// The replica applying the entry: this metadata node, when known.
    Replica(Option<u64>),
}

/// What an audited command carries into its record: its action, its name,
/// what it acts on, and its parameters (an allowlist: identifiers and small
/// values, never a URI, a digest or key material).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandAudit {
    pub action: AuditAction,
    pub command: &'static str,
    pub target_kind: &'static str,
    pub target_id: Option<String>,
    pub params: Vec<(&'static str, String)>,
}

/// One record for the auditor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditRecord {
    pub stage: AuditStage,
    pub action: AuditAction,
    pub actor: AuditActor,
    pub target_kind: &'static str,
    pub target_id: Option<String>,
    pub params: Vec<(&'static str, String)>,
    pub outcome: AuditOutcome,
    /// Why, for a failure or a refusal.
    pub reason: Option<String>,
    pub request_id: Option<Uuid>,
    /// The metadata log index the entry was committed at.
    pub log_index: Option<u64>,
    /// An applied record's entry term (#706): with the index, the entry's
    /// identity, the same on every replica.
    pub log_term: Option<u64>,
    /// An applied record's entry time, as its proposer stamped it
    /// (`issued_at_ms`), and the record's time (#706): never the replica's
    /// clock, so every replica writes the same record. `None` for an entry
    /// with no envelope (membership) and for records not about one entry.
    pub issued_at_ms: Option<i64>,
    /// Delivered again after a crash, a failed sink or a restart (#706): it
    /// may duplicate a record this replica already wrote.
    pub replayed: bool,
}

impl AuditRecord {
    /// The record for `command` with `audit`'s description.
    pub fn for_command(
        stage: AuditStage,
        actor: AuditActor,
        command: &MetadataCommand,
        audit: CommandAudit,
        outcome: AuditOutcome,
    ) -> Self {
        let mut params = vec![("command", audit.command.to_owned())];
        params.extend(audit.params);
        AuditRecord {
            stage,
            action: audit.action,
            actor,
            target_kind: audit.target_kind,
            target_id: audit.target_id,
            params,
            outcome,
            reason: None,
            request_id: Some(command.envelope().request_id),
            log_index: None,
            log_term: None,
            issued_at_ms: None,
            replayed: false,
        }
    }

    /// The record of a range of applied records this replica owes and
    /// cannot re-derive (#706): `from..=through`, and why.
    pub fn gap(replica: Option<u64>, from: u64, through: u64, reason: GapReason) -> Self {
        AuditRecord {
            stage: AuditStage::Applied,
            action: AuditAction::AuditGap,
            actor: AuditActor::Replica(replica),
            target_kind: "cluster",
            target_id: None,
            params: vec![
                ("from_index", from.to_string()),
                ("through_index", through.to_string()),
                ("reason", reason.as_str().to_owned()),
            ],
            outcome: AuditOutcome::Failure,
            reason: Some(format!(
                "applied audit records for log indexes {from}..={through} may be missing on this \
                 node ({}); the other replicas' audit files hold theirs: copy them and dedupe on \
                 the log index",
                reason.describe()
            )),
            request_id: None,
            log_index: None,
            log_term: None,
            issued_at_ms: None,
            replayed: false,
        }
    }

    /// The record in place of one that could not be built: which entry or
    /// request it is about, the actor, the command's name and how it ended.
    /// Of the text that comes from outside only the actor's name is kept (for
    /// a request the name in its certificate, for an applied record this
    /// node's id); the rest can be what the record failed on.
    fn substitute(&self) -> Self {
        AuditRecord {
            target_id: None,
            // A fixed string of this build, not text of the request.
            params: self
                .params
                .iter()
                .filter(|(name, _)| *name == "command")
                .cloned()
                .collect(),
            reason: Some(UNBUILT.to_owned()),
            ..self.clone()
        }
    }

    /// A one-line form, for the fallback with no auditor installed.
    pub fn describe(&self) -> String {
        let actor = match &self.actor {
            AuditActor::Caller(identity) => identity.describe(),
            AuditActor::Replica(Some(id)) => format!("replica meta node {id}"),
            AuditActor::Replica(None) => "a replica".to_owned(),
        };
        let mut line = format!(
            "audit: {} {} ({:?}) by {actor} on {} {}",
            self.action.as_str(),
            match self.outcome {
                AuditOutcome::Success => "success",
                AuditOutcome::Failure => "failure",
                AuditOutcome::Refused => "refused",
            },
            self.stage,
            self.target_kind,
            self.target_id.as_deref().unwrap_or("-"),
        );
        for (name, value) in &self.params {
            line.push_str(&format!(" {name}={value}"));
        }
        if let Some(id) = self.request_id {
            line.push_str(&format!(" request_id={id}"));
        }
        if let Some(index) = self.log_index {
            line.push_str(&format!(" log_index={index}"));
        }
        if self.replayed {
            line.push_str(" replayed");
        }
        if let Some(reason) = &self.reason {
            line.push_str(&format!(": {reason}"));
        }
        line
    }
}

/// The reason in a record that stands in the place of one that could not be
/// built.
pub(crate) const UNBUILT: &str = "the record of this command could not be built, and this one \
                                  stands in its place: the target's id, the other parameters \
                                  and the reason are left out";

/// Why a range of applied records cannot be re-derived (#706). Closed: the
/// `reason` label of `vtop_audit_gaps_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GapReason {
    /// A snapshot install moved this replica past entries it never applied
    /// one by one.
    SnapshotInstall,
    /// The audit frontier fell behind (a sink failing for long) and the log
    /// was purged past it.
    LogPurged,
    /// Entries a snapshot brought that the attributed tail no longer holds.
    TailEvicted,
}

impl GapReason {
    pub fn as_str(self) -> &'static str {
        match self {
            GapReason::SnapshotInstall => "snapshot_install",
            GapReason::LogPurged => "log_purged",
            GapReason::TailEvicted => "tail_evicted",
        }
    }

    fn describe(self) -> &'static str {
        match self {
            GapReason::SnapshotInstall => "a snapshot install brought them",
            GapReason::LogPurged => "the log was purged past them before they were delivered",
            GapReason::TailEvicted => "the attributed tail no longer holds them",
        }
    }
}

/// The process's sink for cluster audit records.
pub trait Auditor: Send + Sync {
    /// Record it. Never blocks on the network. `Err` says the record did not
    /// reach every configured sink (an audit file that cannot be written):
    /// an applied record is then delivered again later (#706), and an edge
    /// record is left as the sink already reported it.
    fn record(&self, record: &AuditRecord) -> Result<(), String>;

    /// A record could not be built: [`Auditor::record`] panicked on it. For
    /// the process's counters.
    fn count_unbuilt(&self) {}
}

/// What `run` gives, or `None` when it panics. Writing down what happened must
/// not end what happened: each record is built and written inside this.
///
/// Unwind safety is the caller's: use nothing after a `None` that `run` may
/// have left half done.
pub fn without_panic<T>(run: impl FnOnce() -> T) -> Option<T> {
    catch_unwind(AssertUnwindSafe(run)).ok()
}

/// Hand `record` to `auditor`. A panic in there ends here, and the record
/// counts as one that could not be built.
///
/// A substitute without the record's own text takes the place of a record
/// that panicked, so a delivery in log order goes past it. When that one
/// panics too, the auditor is treated as a sink that refused the record.
pub(crate) fn record_with(auditor: &dyn Auditor, record: &AuditRecord) -> Result<(), String> {
    let attempt = |record: &AuditRecord| without_panic(|| auditor.record(record));
    if let Some(recorded) = attempt(record) {
        return recorded;
    }
    let _ = without_panic(|| auditor.count_unbuilt());
    let which = format!(
        "{} ({:?}, log index {}, term {}, request {})",
        record.action.as_str(),
        record.stage,
        record.log_index.map_or("-".to_owned(), |i| i.to_string()),
        record.log_term.map_or("-".to_owned(), |t| t.to_string()),
        record
            .request_id
            .map_or("-".to_owned(), |id| id.to_string()),
    );
    crate::stderr_line!(
        "error: the audit record of {which} could not be built; a short one takes its place, and \
         the command itself is not affected. Please report this"
    );
    attempt(&record.substitute()).unwrap_or_else(|| {
        let error = format!("the short audit record of {which} could not be built either");
        crate::stderr_line!("error: {error}");
        Err(error)
    })
}

static AUDITOR: RwLock<Option<Arc<dyn Auditor>>> = RwLock::new(None);

/// Install the process's auditor (replacing any earlier one).
pub fn install(auditor: Arc<dyn Auditor>) {
    *AUDITOR.write().unwrap_or_else(|e| e.into_inner()) = Some(auditor);
}

/// [`Auditor::count_unbuilt`] of the installed auditor, if there is one.
pub(crate) fn count_unbuilt() {
    let auditor = AUDITOR.read().unwrap_or_else(|e| e.into_inner()).clone();
    if let Some(auditor) = auditor {
        auditor.count_unbuilt();
    }
}

/// Hand `record` to the installed auditor, or print it on stderr. Best
/// effort: a failing sink reports and counts itself.
pub fn emit(record: &AuditRecord) {
    let _ = deliver(record);
}

/// Hand `record` to the installed auditor (or stderr), saying whether every
/// configured sink accepted it (#706).
pub fn deliver(record: &AuditRecord) -> Result<(), String> {
    let auditor = AUDITOR.read().unwrap_or_else(|e| e.into_inner()).clone();
    match auditor {
        Some(auditor) => record_with(auditor.as_ref(), record),
        None => {
            crate::stderr_line!("{}", record.describe());
            Ok(())
        }
    }
}

/// The command's name, for records and messages. Exhaustive.
pub fn command_name(command: &MetadataCommand) -> &'static str {
    match command {
        MetadataCommand::RegisterNode { .. } => "RegisterNode",
        MetadataCommand::SetNodeState { .. } => "SetNodeState",
        MetadataCommand::CreateTopic { .. } => "CreateTopic",
        MetadataCommand::GrantRangeLease { .. } => "GrantRangeLease",
        MetadataCommand::ReleaseRangeLease { .. } => "ReleaseRangeLease",
        MetadataCommand::ReleaseRangeLeaseAsHolder { .. } => "ReleaseRangeLeaseAsHolder",
        MetadataCommand::AcquireRangeLease { .. } => "AcquireRangeLease",
        MetadataCommand::RenewRangeLease { .. } => "RenewRangeLease",
        MetadataCommand::RenewRangeLeaseWithPositions { .. } => "RenewRangeLeaseWithPositions",
        MetadataCommand::ReportPromotionOutcome { .. } => "ReportPromotionOutcome",
        MetadataCommand::SplitRange { .. } => "SplitRange",
        MetadataCommand::RegisterSealedSegment { .. } => "RegisterSealedSegment",
        MetadataCommand::MarkSegmentVerified { .. } => "MarkSegmentVerified",
        MetadataCommand::PutKeyRecord { .. } => "PutKeyRecord",
        MetadataCommand::CreateConsumerGroup { .. } => "CreateConsumerGroup",
        MetadataCommand::JoinConsumerGroup { .. } => "JoinConsumerGroup",
        MetadataCommand::LeaveConsumerGroup { .. } => "LeaveConsumerGroup",
        MetadataCommand::AssignMemberRanges { .. } => "AssignMemberRanges",
        MetadataCommand::CommitGroupCursor { .. } => "CommitGroupCursor",
        MetadataCommand::HeartbeatMember { .. } => "HeartbeatMember",
        MetadataCommand::EnsureGroupMemberForRange { .. } => "EnsureGroupMemberForRange",
        MetadataCommand::CommitGroupCursorFenced { .. } => "CommitGroupCursorFenced",
        MetadataCommand::CommitGroupCursorCoordinated { .. } => "CommitGroupCursorCoordinated",
        MetadataCommand::EnsureGroupMemberCoordinated { .. } => "EnsureGroupMemberCoordinated",
        MetadataCommand::ExpireStaleMember { .. } => "ExpireStaleMember",
        MetadataCommand::SetNodePlacementAttrs { .. } => "SetNodePlacementAttrs",
        MetadataCommand::CommitSegmentPlacement { .. } => "CommitSegmentPlacement",
        MetadataCommand::CommitReplacementProof { .. } => "CommitReplacementProof",
        MetadataCommand::PlanReplicaRetirement { .. } => "PlanReplicaRetirement",
        MetadataCommand::ConfirmReplicaRetired { .. } => "ConfirmReplicaRetired",
        MetadataCommand::ProposeRebalance { .. } => "ProposeRebalance",
        MetadataCommand::CancelRebalance { .. } => "CancelRebalance",
        MetadataCommand::CommitTierEvidence { .. } => "CommitTierEvidence",
        MetadataCommand::SetTopicRetentionPolicy { .. } => "SetTopicRetentionPolicy",
        MetadataCommand::PlanRetention { .. } => "PlanRetention",
        MetadataCommand::ConfirmRetentionExpired { .. } => "ConfirmRetentionExpired",
        MetadataCommand::CancelRetention { .. } => "CancelRetention",
        MetadataCommand::SetFeatureLevel { .. } => "SetFeatureLevel",
        MetadataCommand::SetRangeReplicaSet { .. } => "SetRangeReplicaSet",
        MetadataCommand::AttestUnprovenPromotion { .. } => "AttestUnprovenPromotion",
        MetadataCommand::AcceptLostRecords { .. } => "AcceptLostRecords",
        MetadataCommand::ReportNodeVersion { .. } => "ReportNodeVersion",
        MetadataCommand::Attributed { .. } => "Attributed",
        MetadataCommand::MembershipIntent { .. } => "MembershipIntent",
    }
}

fn range_target(topic: &Uuid, range: &Uuid) -> Option<String> {
    Some(format!("{topic}/{range}"))
}

/// Whether `command` is audited, and what its record carries. Exhaustive,
/// with no wildcard: see the module docs.
pub fn command_audit(command: &MetadataCommand) -> Option<CommandAudit> {
    let name = command_name(command);
    let propose = |target_kind: &'static str,
                   target_id: Option<String>,
                   params: Vec<(&'static str, String)>| {
        Some(CommandAudit {
            action: AuditAction::ClusterPropose,
            command: name,
            target_kind,
            target_id,
            params,
        })
    };
    match command {
        // An attributed command is audited as what it carries (#706): the
        // record of a command is the same with or without its actor in the
        // log.
        MetadataCommand::Attributed { subject, .. } => command_audit(subject),
        // Who asked for a membership change (#706, level 10): recorded under
        // the action and parameters the endpoint's record of the request
        // carries, so `audit list --action cluster.membership` finds the
        // applied records of the intent beside the edge record.
        MetadataCommand::MembershipIntent { change, .. } => {
            let mut params = vec![("operation", change.operation_name().to_owned())];
            match change {
                crate::command::MembershipChange::AddLearner { node_id } => {
                    params.push(("node_id", node_id.to_string()));
                }
                crate::command::MembershipChange::ChangeMembership {
                    voters,
                    retain_removed_as_learners,
                } => {
                    params.push((
                        "voters",
                        voters
                            .iter()
                            .map(u64::to_string)
                            .collect::<Vec<_>>()
                            .join(","),
                    ));
                    params.push((
                        "retain_removed_as_learners",
                        retain_removed_as_learners.to_string(),
                    ));
                }
            }
            Some(CommandAudit {
                action: AuditAction::ClusterMembership,
                command: name,
                target_kind: "cluster",
                target_id: None,
                params,
            })
        }
        // ---- Audited: what an operator asks the cluster to become ----
        MetadataCommand::SetFeatureLevel { feature_level, .. } => Some(CommandAudit {
            action: AuditAction::ClusterEnableFeatures,
            command: name,
            target_kind: "cluster",
            target_id: None,
            params: vec![("level", feature_level.to_string())],
        }),
        MetadataCommand::CreateTopic {
            name: topic,
            topic_uuid,
            root_range_uuid,
            ..
        } => Some(CommandAudit {
            action: AuditAction::ClusterCreateTopic,
            command: name,
            target_kind: "topic",
            target_id: Some(topic_uuid.to_string()),
            params: vec![
                ("name", topic.clone()),
                ("topic_uuid", topic_uuid.to_string()),
                ("root_range_uuid", root_range_uuid.to_string()),
            ],
        }),
        MetadataCommand::AttestUnprovenPromotion {
            topic_uuid,
            range_uuid,
            replica_node_uuid,
            operator,
            ..
        } => Some(CommandAudit {
            action: AuditAction::PromotionAttest,
            command: name,
            target_kind: "range",
            target_id: range_target(topic_uuid, range_uuid),
            params: vec![
                ("topic_uuid", topic_uuid.to_string()),
                ("range_uuid", range_uuid.to_string()),
                ("replica_node_uuid", replica_node_uuid.to_string()),
                ("operator", operator.clone()),
            ],
        }),
        MetadataCommand::AcceptLostRecords {
            topic_uuid,
            range_uuid,
            replica_node_uuid,
            operator,
            accepted_mark,
            ..
        } => Some(CommandAudit {
            action: AuditAction::PromotionAttest,
            command: name,
            target_kind: "range",
            target_id: range_target(topic_uuid, range_uuid),
            params: vec![
                ("topic_uuid", topic_uuid.to_string()),
                ("range_uuid", range_uuid.to_string()),
                ("replica_node_uuid", replica_node_uuid.to_string()),
                ("operator", operator.clone()),
                ("accepted_mark", accepted_mark.offset.to_string()),
                ("accepted_mark_epoch", accepted_mark.epoch.to_string()),
            ],
        }),
        MetadataCommand::RegisterNode { node_uuid, .. } => propose(
            "node",
            Some(node_uuid.to_string()),
            vec![("node_uuid", node_uuid.to_string())],
        ),
        MetadataCommand::SetNodeState {
            node_uuid, state, ..
        } => propose(
            "node",
            Some(node_uuid.to_string()),
            vec![
                ("node_uuid", node_uuid.to_string()),
                ("state", state.as_str().to_owned()),
            ],
        ),
        MetadataCommand::SetNodePlacementAttrs {
            node_uuid,
            failure_domain,
            ..
        } => propose(
            "node",
            Some(node_uuid.to_string()),
            vec![
                ("node_uuid", node_uuid.to_string()),
                ("failure_domain", failure_domain.clone()),
            ],
        ),
        MetadataCommand::GrantRangeLease {
            topic_uuid,
            range_uuid,
            holder_node_uuid,
            ..
        } => propose(
            "range",
            range_target(topic_uuid, range_uuid),
            vec![
                ("topic_uuid", topic_uuid.to_string()),
                ("range_uuid", range_uuid.to_string()),
                ("node_uuid", holder_node_uuid.to_string()),
            ],
        ),
        // Proposed by the lease agent when a node drains, as well as by an
        // operator: rare either way, and it hands a range's leadership back.
        MetadataCommand::ReleaseRangeLease {
            topic_uuid,
            range_uuid,
            expected_fencing_epoch,
            ..
        } => propose(
            "range",
            range_target(topic_uuid, range_uuid),
            vec![
                ("topic_uuid", topic_uuid.to_string()),
                ("range_uuid", range_uuid.to_string()),
                ("fencing_epoch", expected_fencing_epoch.to_string()),
            ],
        ),
        // The holder's own release (#732): the same hand-back, naming who
        // hands it back.
        MetadataCommand::ReleaseRangeLeaseAsHolder {
            topic_uuid,
            range_uuid,
            holder_node_uuid,
            expected_fencing_epoch,
            ..
        } => propose(
            "range",
            range_target(topic_uuid, range_uuid),
            vec![
                ("topic_uuid", topic_uuid.to_string()),
                ("range_uuid", range_uuid.to_string()),
                ("node_uuid", holder_node_uuid.to_string()),
                ("fencing_epoch", expected_fencing_epoch.to_string()),
            ],
        ),
        MetadataCommand::SetRangeReplicaSet {
            topic_uuid,
            range_uuid,
            members,
            ..
        } => propose(
            "range",
            range_target(topic_uuid, range_uuid),
            vec![
                ("topic_uuid", topic_uuid.to_string()),
                ("range_uuid", range_uuid.to_string()),
                ("members", join(members)),
            ],
        ),
        MetadataCommand::SetTopicRetentionPolicy {
            topic_uuid,
            unarchived_deletion_allowed,
            ..
        } => propose(
            "topic",
            Some(topic_uuid.to_string()),
            vec![
                ("topic_uuid", topic_uuid.to_string()),
                (
                    "unarchived_deletion_allowed",
                    unarchived_deletion_allowed.to_string(),
                ),
            ],
        ),
        // The PutKeyRecord's identifier only: the public material's digest
        // is not for a record.
        MetadataCommand::PutKeyRecord { key_uuid, .. } => propose(
            "key",
            Some(key_uuid.to_string()),
            vec![("key_id", key_uuid.to_string())],
        ),
        MetadataCommand::ProposeRebalance {
            topic_uuid,
            range_uuid,
            segment_uuid,
            from_node_uuid,
            to_node_uuid,
            ..
        } => propose(
            "segment",
            Some(segment_uuid.to_string()),
            vec![
                ("topic_uuid", topic_uuid.to_string()),
                ("range_uuid", range_uuid.to_string()),
                ("segment_uuid", segment_uuid.to_string()),
                ("from_node", from_node_uuid.to_string()),
                ("to_node", to_node_uuid.to_string()),
            ],
        ),
        MetadataCommand::PlanReplicaRetirement {
            topic_uuid,
            range_uuid,
            segment_uuid,
            retiring_node_uuid,
            ..
        }
        | MetadataCommand::ConfirmReplicaRetired {
            topic_uuid,
            range_uuid,
            segment_uuid,
            retiring_node_uuid,
            ..
        } => propose(
            "segment",
            Some(segment_uuid.to_string()),
            vec![
                ("topic_uuid", topic_uuid.to_string()),
                ("range_uuid", range_uuid.to_string()),
                ("segment_uuid", segment_uuid.to_string()),
                ("node_uuid", retiring_node_uuid.to_string()),
            ],
        ),
        MetadataCommand::CommitReplacementProof {
            topic_uuid,
            range_uuid,
            segment_uuid,
            source_node_uuid,
            destination_node_uuid,
            ..
        } => propose(
            "segment",
            Some(segment_uuid.to_string()),
            vec![
                ("topic_uuid", topic_uuid.to_string()),
                ("range_uuid", range_uuid.to_string()),
                ("segment_uuid", segment_uuid.to_string()),
                ("from_node", source_node_uuid.to_string()),
                ("to_node", destination_node_uuid.to_string()),
            ],
        ),
        MetadataCommand::CommitSegmentPlacement {
            topic_uuid,
            range_uuid,
            segment_uuid,
            replica_nodes: members,
            ..
        } => propose(
            "segment",
            Some(segment_uuid.to_string()),
            vec![
                ("topic_uuid", topic_uuid.to_string()),
                ("range_uuid", range_uuid.to_string()),
                ("segment_uuid", segment_uuid.to_string()),
                ("members", join(members)),
            ],
        ),
        // Segment registration, verification and tier evidence are proposed
        // by `vtopctl meta` and `vtopctl tier`, at operator rate. The tier
        // evidence's object URI is never recorded (it can carry a query).
        MetadataCommand::RegisterSealedSegment {
            topic_uuid,
            range_uuid,
            segment_uuid,
            ..
        }
        | MetadataCommand::MarkSegmentVerified {
            topic_uuid,
            range_uuid,
            segment_uuid,
            ..
        }
        | MetadataCommand::CancelRebalance {
            topic_uuid,
            range_uuid,
            segment_uuid,
            ..
        }
        | MetadataCommand::CommitTierEvidence {
            topic_uuid,
            range_uuid,
            segment_uuid,
            ..
        }
        | MetadataCommand::PlanRetention {
            topic_uuid,
            range_uuid,
            segment_uuid,
            ..
        }
        | MetadataCommand::ConfirmRetentionExpired {
            topic_uuid,
            range_uuid,
            segment_uuid,
            ..
        }
        | MetadataCommand::CancelRetention {
            topic_uuid,
            range_uuid,
            segment_uuid,
            ..
        } => propose(
            "segment",
            Some(segment_uuid.to_string()),
            vec![
                ("topic_uuid", topic_uuid.to_string()),
                ("range_uuid", range_uuid.to_string()),
                ("segment_uuid", segment_uuid.to_string()),
            ],
        ),

        // ---- Not audited: node-initiated, continuous, or at client rate ----
        // A node's own lease, its promotion report, its version report and a
        // leaseholder's split: proposed by the nodes themselves, all the
        // time. What a range keeps of its leases is its transitions.
        MetadataCommand::AcquireRangeLease { .. }
        | MetadataCommand::RenewRangeLease { .. }
        | MetadataCommand::RenewRangeLeaseWithPositions { .. }
        | MetadataCommand::ReportPromotionOutcome { .. }
        | MetadataCommand::ReportNodeVersion { .. }
        | MetadataCommand::SplitRange { .. }
        // The consumer-group commands: the Kafka gateway proposes them for
        // its clients, at client rate.
        | MetadataCommand::CreateConsumerGroup { .. }
        | MetadataCommand::JoinConsumerGroup { .. }
        | MetadataCommand::LeaveConsumerGroup { .. }
        | MetadataCommand::AssignMemberRanges { .. }
        | MetadataCommand::CommitGroupCursor { .. }
        | MetadataCommand::HeartbeatMember { .. }
        | MetadataCommand::EnsureGroupMemberForRange { .. }
        | MetadataCommand::CommitGroupCursorFenced { .. }
        | MetadataCommand::CommitGroupCursorCoordinated { .. }
        | MetadataCommand::EnsureGroupMemberCoordinated { .. }
        | MetadataCommand::ExpireStaleMember { .. } => None,
    }
}

/// Whether the serving leader wraps `command` in its caller's actor (#706):
/// an audited command, asked by someone other than a machine.
///
/// Machine traffic is left bare. A data node hands a range back with
/// `ReleaseRangeLeaseAsHolder` (or, below level 9, `ReleaseRangeLease`) when
/// it stops, and a rolling restart of a node that
/// holds hundreds of ranges would otherwise flush the operators' commands out
/// of the bounded tail (see [`crate::state::AUDIT_TAIL_ENTRIES`]); the edge
/// and applied records still name it. An operator's own release is wrapped.
pub fn is_attributed_when_audited(identity: &AdminIdentity, command: &MetadataCommand) -> bool {
    if matches!(command, MetadataCommand::Attributed { .. }) || command_audit(command).is_none() {
        return false;
    }
    !matches!(
        (identity, command),
        (
            AdminIdentity::Node(_),
            MetadataCommand::ReleaseRangeLease { .. }
                | MetadataCommand::ReleaseRangeLeaseAsHolder { .. }
        )
    )
}

/// The action and the command name an exported tail entry (#706) of a
/// command of wire kind `kind` is recorded under: those [`command_audit`]
/// gives the command itself, so an exported entry and the applied records of
/// the same command agree. `None` for a kind this build does not know.
pub fn tail_subject(kind: u16) -> Option<(AuditAction, &'static str)> {
    let name = crate::command::command_kind_name(kind)?;
    Some((action_of(name), name))
}

/// The action the command called `name` is recorded under.
pub(crate) fn action_of(name: &str) -> AuditAction {
    match name {
        "SetFeatureLevel" => AuditAction::ClusterEnableFeatures,
        "CreateTopic" => AuditAction::ClusterCreateTopic,
        "AttestUnprovenPromotion" | "AcceptLostRecords" => AuditAction::PromotionAttest,
        "MembershipIntent" => AuditAction::ClusterMembership,
        _ => AuditAction::ClusterPropose,
    }
}

/// What an exported tail entry of a membership intent (#706, level 10) of
/// `operation` is recorded under: the action and command name
/// [`command_audit`] gives the intent, and the operation's name, so the
/// export, the intent's applied records and the endpoint's record of the
/// request agree. `None` for an operation this build does not know.
pub fn tail_intent(operation: u8) -> Option<(AuditAction, &'static str, &'static str)> {
    let name = crate::command::membership_operation_name(operation)?;
    Some((AuditAction::ClusterMembership, "MembershipIntent", name))
}

/// The parameters an applied record carries when its entry was attributed
/// (#706): who asked, from where, and which node checked the certificate.
///
/// They come from the committed entry, so every replica writes the same
/// values for one entry, and a replica that lost its edge record still names
/// the actor. `requested_by` is `certificate:<name>` for an operator,
/// `node:<uuid>` for a data node, `meta-<id>` for a metadata node and
/// `anonymous` for a plaintext endpoint; `requested_from` is the address the
/// vouching leader saw (omitted when it saw none); `vouched_by` is
/// `meta-<id>`. What the client declared is never among them.
pub fn attribution_params(attribution: &Attribution) -> Vec<(&'static str, String)> {
    let requested_by = match &attribution.actor {
        CommandActor::Named(name) => format!("certificate:{name}"),
        CommandActor::Node(uuid) => format!("node:{uuid}"),
        CommandActor::MetaNode(id) => format!("meta-{id}"),
        CommandActor::Anonymous => "anonymous".to_owned(),
    };
    let mut params = vec![("requested_by", requested_by)];
    if let Some(peer) = attribution.peer {
        params.push(("requested_from", peer.to_string()));
    }
    params.push(("vouched_by", format!("meta-{}", attribution.vouched_by)));
    params
}

/// The record for a refused request, whatever the command: a refusal is
/// audited even for a command whose success is not.
pub fn refusal(identity: &AdminIdentity, command: &MetadataCommand, reason: String) -> AuditRecord {
    let mut record = match command_audit(command) {
        Some(audit) => AuditRecord::for_command(
            AuditStage::Edge,
            AuditActor::Caller(identity.clone()),
            command,
            audit,
            AuditOutcome::Refused,
        ),
        None => AuditRecord {
            stage: AuditStage::Edge,
            action: AuditAction::ClusterPropose,
            actor: AuditActor::Caller(identity.clone()),
            target_kind: "cluster",
            target_id: None,
            params: vec![("command", command_name(command).to_owned())],
            outcome: AuditOutcome::Refused,
            reason: None,
            request_id: Some(command.envelope().request_id),
            log_index: None,
            log_term: None,
            issued_at_ms: None,
            replayed: false,
        },
    };
    record.reason = Some(reason);
    record
}

/// The record for a refused read. A read is no command: it has a name and no
/// request id.
pub fn read_refusal(identity: &AdminIdentity, read: &'static str, reason: String) -> AuditRecord {
    AuditRecord {
        stage: AuditStage::Edge,
        action: AuditAction::ClusterPropose,
        actor: AuditActor::Caller(identity.clone()),
        target_kind: "cluster",
        target_id: None,
        params: vec![("command", read.to_owned())],
        outcome: AuditOutcome::Refused,
        reason: Some(reason),
        request_id: None,
        log_index: None,
        log_term: None,
        issued_at_ms: None,
        replayed: false,
    }
}

fn join(nodes: &[Uuid]) -> String {
    nodes
        .iter()
        .map(Uuid::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

/// A recording auditor for tests: keeps every record. Install one and pick
/// the records of your own request ids; the auditor is process-wide.
#[derive(Default)]
pub struct Recording(std::sync::Mutex<Vec<AuditRecord>>);

impl Recording {
    /// The process's recording auditor, installed on first use.
    pub fn installed() -> Arc<Recording> {
        static RECORDING: std::sync::OnceLock<Arc<Recording>> = std::sync::OnceLock::new();
        RECORDING
            .get_or_init(|| {
                let recording = Arc::new(Recording::default());
                install(recording.clone());
                recording
            })
            .clone()
    }

    /// The records carrying `request_id`.
    pub fn for_request(&self, request_id: Uuid) -> Vec<AuditRecord> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|r| r.request_id == Some(request_id))
            .cloned()
            .collect()
    }

    /// Every record so far.
    pub fn all(&self) -> Vec<AuditRecord> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

impl Auditor for Recording {
    fn record(&self, record: &AuditRecord) -> Result<(), String> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(record.clone());
        Ok(())
    }
}

#[cfg(test)]
mod attribution_param_tests {
    use super::*;

    fn attribution(actor: CommandActor, peer: Option<&str>) -> Attribution {
        Attribution {
            actor,
            peer: peer.map(|p| p.parse().unwrap()),
            vouched_by: 3,
            recorded_at_ms: 1_750_000_000_777,
        }
    }

    /// #706: what an applied record names, for every actor shape. The time
    /// is not among the parameters: it is the leader's clock, audit only.
    #[test]
    fn an_attributed_entry_names_its_actor_the_address_and_the_voucher() {
        let uuid = Uuid::from_u128(0x10);
        let cases = [
            (
                attribution(CommandActor::Named("ops-alice".into()), Some("192.0.2.44")),
                vec![
                    ("requested_by", "certificate:ops-alice".to_owned()),
                    ("requested_from", "192.0.2.44".to_owned()),
                    ("vouched_by", "meta-3".to_owned()),
                ],
            ),
            (
                attribution(CommandActor::Node(uuid), Some("2001:db8::7")),
                vec![
                    ("requested_by", format!("node:{uuid}")),
                    ("requested_from", "2001:db8::7".to_owned()),
                    ("vouched_by", "meta-3".to_owned()),
                ],
            ),
            (
                attribution(CommandActor::MetaNode(2), None),
                vec![
                    ("requested_by", "meta-2".to_owned()),
                    ("vouched_by", "meta-3".to_owned()),
                ],
            ),
            (
                attribution(CommandActor::Anonymous, None),
                vec![
                    ("requested_by", "anonymous".to_owned()),
                    ("vouched_by", "meta-3".to_owned()),
                ],
            ),
        ];
        for (attribution, expected) in cases {
            assert_eq!(attribution_params(&attribution), expected);
        }
    }

    /// #706: an exported tail entry is recorded under the action and the
    /// command name the command's own records carry, for every audited
    /// command, so `audit list --action` finds both.
    #[test]
    fn a_tail_entry_is_recorded_as_its_command_is() {
        let mut audited = 0;
        for command in crate::command::tests::every_command() {
            let Some(audit) = command_audit(&command) else {
                continue;
            };
            if matches!(command, MetadataCommand::Attributed { .. }) {
                continue;
            }
            let encoded = command.encode().unwrap();
            let kind = u16::from_be_bytes([encoded[0], encoded[1]]);
            assert_eq!(
                tail_subject(kind),
                Some((audit.action, audit.command)),
                "{}",
                audit.command
            );
            audited += 1;
        }
        assert!(audited > 10, "only {audited} audited commands were checked");
        assert_eq!(tail_subject(0), None);
        assert_eq!(tail_subject(u16::MAX), None);
    }

    /// #706: an exported tail entry of a membership intent is recorded as
    /// the intent's own records are: the same action, command name and
    /// operation.
    #[test]
    fn a_tail_entry_of_an_intent_is_recorded_as_the_intent_is() {
        use crate::command::{CommandEnvelope, MembershipChange};
        for change in [
            MembershipChange::AddLearner { node_id: 4 },
            MembershipChange::ChangeMembership {
                voters: vec![1, 2, 3],
                retain_removed_as_learners: false,
            },
        ] {
            let intent = MetadataCommand::MembershipIntent {
                env: CommandEnvelope {
                    request_id: Uuid::from_u128(1),
                    issued_at_ms: 0,
                },
                change: change.clone(),
            };
            let audit = command_audit(&intent).expect("an intent is audited");
            assert_eq!(
                tail_intent(change.operation()),
                Some((audit.action, audit.command, change.operation_name()))
            );
            assert_eq!(
                audit.params[0],
                ("operation", change.operation_name().to_owned())
            );
        }
        assert_eq!(tail_intent(0), None);
        assert_eq!(tail_intent(3), None);
    }
}
