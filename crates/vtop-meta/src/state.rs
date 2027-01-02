//! Deterministic metadata state machine.
//!
//! `apply` is a pure function of (current state, apply index, command): it
//! reads no clock, no RNG, and no environment. Every id is proposer-supplied
//! (collisions reject with `AlreadyExists`), optimistic concurrency uses
//! per-record generations, and fencing epochs are strictly monotonic so a
//! stale leaseholder can never publish under a current epoch.
//!
//! Exactly-once semantics: a FIFO dedup table of the last
//! [`DEDUP_CAPACITY`] request ids returns the stored original response for a
//! replayed request, and the table itself is part of the snapshot encoding so
//! dedup survives snapshot/restore identically on every replica.

use crate::command::{
    decode_promotion_outcome, encode_promotion_outcome, AnswerLineage, Attribution,
    MetadataCommand, MetadataError, MetadataResponse, NodeState, PromotionAttestation,
    PromotionOutcome, RangeAssignment, VerificationMethod, MAX_ASSIGNED_RANGES,
    MAX_ATTESTATION_OPERATOR_BYTES, MAX_NODE_ADDR_BYTES, MAX_RELEASE_BYTES,
    MAX_TIER_BACKEND_ID_BYTES, MAX_TIER_OBJECT_URI_BYTES, MAX_TIER_VERSION_ID_BYTES,
    MAX_TRANSITION_QUORUM, NODE_VERSION_REPORTS_FEATURE_LEVEL, TRANSITION_FOLDING_FEATURE_LEVEL,
};
use crate::command::{
    encode_membership_intent, membership_operation_name, COMMAND_KIND_ATTRIBUTED, SUBJECT_COMMAND,
    SUBJECT_MEMBERSHIP_INTENT,
};
use crate::keys::{validate_group_name, validate_topic_name, MetaKey};
use crate::placement::{
    select_replicas, PlacementCandidate, DEFAULT_PLACEMENT_WEIGHT, MAX_FAILURE_DOMAIN_BYTES,
    MAX_REPLICAS, MAX_TRANSIENT_REPLICAS, MIN_PLACEMENT_WEIGHT,
};
use crate::positions::{ConfirmedOffset, PositionReport, RangeReplicaPositionsRecord};
use crate::versions::{ClusterVersions, NodeVersionEntry, NodeVersionRecord};
use crate::wire::{
    put_bounded_str, put_bytes32, put_i64, put_u16, put_u32, put_u64, put_u8, put_uuid, CodecError,
    Reader,
};
use std::collections::{BTreeMap, HashMap, VecDeque};
use uuid::Uuid;

/// FIFO capacity of the request dedup table, evicted in apply order.
pub const DEDUP_CAPACITY: usize = 65_536;

/// How many attributed commands the state remembers: the last 1024, evicted
/// oldest first (#706).
///
/// A COUNT, not a time horizon, so eviction is a function of the log alone
/// and every replica evicts the same entry. And a protocol constant tied to
/// feature level 9, never a configuration key: two builds at one level with
/// different tails would hold different state. A larger tail is a new level.
/// At most about 230 bytes an entry, so the tail is at most about 240 KB of a
/// snapshot, against a dedup table that can already be 2 MB.
pub const AUDIT_TAIL_ENTRIES: usize = 1024;

/// How many of a range's newest epochs keep a transition record of their own
/// from [`TRANSITION_FOLDING_FEATURE_LEVEL`] on, the current one included
/// (#727). Older ones are folded, except those a promotion was established
/// under.
///
/// A count of epochs and a constant tied to the level, for the reasons
/// [`AUDIT_TAIL_ENTRIES`] is: every voter must fold the same records at the
/// same command. A different count is a new level.
pub const RETAINED_TRANSITION_EPOCHS: u64 = 1024;

/// The most attributed entries a snapshot may hold when it is READ. Above
/// [`AUDIT_TAIL_ENTRIES`] on purpose, so a later level can raise the tail it
/// writes without a reader that predates it refusing the snapshot (the lesson
/// of #657, which raised a value bound the same way).
const MAX_SNAPSHOT_AUDIT_ENTRIES: usize = 16_384;

/// Version byte stream prefix of the state-machine snapshot payload.
const SNAPSHOT_PAYLOAD_VERSION: u16 = 1;

const MAX_SNAPSHOT_KEY_BYTES: usize = 256;
/// The largest record value a snapshot carries, enforced on write and on
/// read alike (#657).
///
/// Releases through v0.7.0 enforce 1024 on read, and every record they can
/// decode still fits that (the largest is a tier copy, 972 bytes). The one
/// record over it is a transition whose promotion report carries a
/// reconciled lineage verdict on each of [`MAX_TRANSITION_QUORUM`] answers
/// (1169 bytes): a payload recorded only at
/// [`crate::command::LINEAGE_VERDICTS_FEATURE_LEVEL`], whose outcome tag no
/// reader older than that level can decode at any length. So raising the
/// bound reaches only records older readers already cannot read, and needs no
/// level of its own. `the_largest_record_of_every_kind_fits_the_snapshot_
/// value_bound` pins both halves of that argument. Records added since are
/// pinned there too: a data node's version report (#634) is at most 73
/// bytes, written only at feature level 7.
const MAX_SNAPSHOT_VALUE_BYTES: usize = 2048;
const MAX_SNAPSHOT_RESPONSE_BYTES: usize = 1024;
const MAX_SNAPSHOT_RECORDS: u32 = 1 << 24;

const VALUE_TAG_NODE: u8 = 1;
/// Node records that include failure-domain and placement weight.
const VALUE_TAG_NODE_V2: u8 = 12;
const VALUE_TAG_TOPIC: u8 = 2;
const VALUE_TAG_TOPIC_NAME: u8 = 3;
const VALUE_TAG_RANGE: u8 = 4;
const VALUE_TAG_SEGMENT: u8 = 5;
const VALUE_TAG_KEY: u8 = 6;
const VALUE_TAG_GROUP: u8 = 7;
const VALUE_TAG_GROUP_NAME: u8 = 8;
const VALUE_TAG_GROUP_MEMBER: u8 = 9;
/// Member records that include `last_heartbeat_apply_index`.
const VALUE_TAG_GROUP_MEMBER_V2: u8 = 11;
const VALUE_TAG_GROUP_CURSOR: u8 = 10;
const VALUE_TAG_SEGMENT_PLACEMENT: u8 = 13;
const VALUE_TAG_REPLACEMENT_PROOF: u8 = 14;
const VALUE_TAG_REBALANCE_INTENT: u8 = 15;
const VALUE_TAG_RANGE_V2: u8 = 16;
const VALUE_TAG_SEGMENT_TIER_COPY: u8 = 17;
const VALUE_TAG_TOPIC_RETENTION_POLICY: u8 = 18;
const VALUE_TAG_RANGE_TRANSITION: u8 = 19;
/// A range that carries lineage state (#473): parents, a seal, or both.
/// Records without either keep encoding as the legacy tags byte-for-byte.
const VALUE_TAG_RANGE_V3: u8 = 20;
const VALUE_TAG_LINEAGE_TRANSITION: u8 = 21;
/// The cluster configuration record (#554). Written only once an operator
/// raises the feature level, so a cluster that never does carries no record
/// a v0.6 node cannot read.
const VALUE_TAG_CLUSTER_CONFIG: u8 = 22;
/// A range's recorded replica set (#553); written only by a command gated at
/// feature level 5, so a cluster that never records one carries no tag an
/// older node cannot read.
const VALUE_TAG_RANGE_REPLICA_SET: u8 = 23;
/// A data node's version report (#634); written only by a command gated at
/// [`NODE_VERSION_REPORTS_FEATURE_LEVEL`], so a cluster below it carries no
/// tag an older node cannot read.
const VALUE_TAG_NODE_VERSION: u8 = 24;
/// An operator's live promotion attestation (#636); written only by a
/// command gated at feature level 8.
const VALUE_TAG_PROMOTION_ATTESTATION: u8 = 25;
/// One entry of the tail of attributed commands (#706, feature level 9).
const VALUE_TAG_AUDIT_ENTRY: u8 = 26;
/// What a range's replicas confirmed; written only by a command gated at
/// feature level 12.
const VALUE_TAG_RANGE_REPLICA_POSITIONS: u8 = 27;
/// An attestation whose operator also accepts lost records. Under the key of
/// the plain one, since a range has one live attestation, and under a tag of
/// its own, so that neither is ever read as the other.
const VALUE_TAG_LOST_RECORDS_ATTESTATION: u8 = 28;

const OUTCOME_APPLIED: u8 = 1;
const OUTCOME_REJECTED: u8 = 2;
/// A membership intent's outcome (#706, level 10): recorded. The change
/// itself is the membership entry after it.
const OUTCOME_RECORDED: u8 = 3;

/// Derive-key context of the digest that binds an actor to exactly one
/// command after the log entry is purged.
const AUDIT_SUBJECT_CONTEXT: &str = "vtop-meta attributed-subject v1";

/// The replica set a range's quorum is counted over (#553).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeReplicaSetRecord {
    /// Bumped by every change; the next change names it.
    pub generation: u64,
    /// Sorted, distinct.
    pub members: Vec<Uuid>,
    /// The range's fencing epoch when this set was recorded. The change
    /// cleared the lease, so the next grant is above it: a promotion
    /// established at a later epoch was proven under this set.
    pub recorded_at_epoch: u64,
}

/// The durable cluster configuration (#554): today, the metadata feature
/// level the cluster runs at. Absent means
/// [`crate::command::BASELINE_FEATURE_LEVEL`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterConfigRecord {
    pub feature_level: u32,
}

/// A registered broker/controller node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeRecord {
    pub addr: String,
    pub state: NodeState,
    pub generation: u64,
    /// Failure-domain attribute used by distinct-domain placement filters.
    /// Empty until [`MetadataCommand::SetNodePlacementAttrs`] sets it.
    pub failure_domain: String,
    /// Relative capacity weight for weighted rendezvous scoring.
    pub placement_weight: u32,
}

/// A topic incarnation. `topic_epoch` is allocated by the state machine as
/// `prior epoch for this name + 1`, so recreating a name always fences every
/// earlier incarnation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicRecord {
    pub name: String,
    pub topic_epoch: u64,
    pub generation: u64,
}

/// The name index entry: which incarnation currently owns a topic name and
/// the highest epoch ever allocated for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicNameRecord {
    pub topic_uuid: Uuid,
    pub latest_epoch: u64,
}

/// An outstanding range lease. `granted_apply_index` records *when* in log
/// order the lease was granted — the only place the apply index enters state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseRecord {
    pub holder_node_uuid: Uuid,
    pub fencing_epoch: u64,
    pub granted_apply_index: u64,
    /// Absolute deadline in milliseconds, derived from the acquiring
    /// command's `issued_at_ms` plus its requested duration (#223).
    ///
    /// `None` means "never expires": that is what an administrative
    /// [`MetadataCommand::GrantRangeLease`] mints, and it is also how a lease
    /// written before expiry existed decodes — the conservative reading of a
    /// record from a version that had no concept of one.
    ///
    /// The deadline is derived from data in the replicated log, never from a
    /// local clock, so every replica computes the same expiry. It is a
    /// LIVENESS mechanism, not a safety one: safety comes from the fencing
    /// epoch, which a grant always advances. A clock-skewed candidate can
    /// therefore acquire early and be disruptive, but can never produce two
    /// brokers that both believe they may write.
    pub expires_at_ms: Option<i64>,
}

impl LeaseRecord {
    /// Whether this lease is still live at `now_ms`.
    ///
    /// A lease with no deadline is always live; it can only be replaced by an
    /// explicit release or an administrative grant.
    pub fn is_live_at(&self, now_ms: i64) -> bool {
        match self.expires_at_ms {
            None => true,
            Some(deadline) => now_ms < deadline,
        }
    }
}

/// A key range of a topic. `fencing_epoch` only ever moves forward: every
/// grant increments it, and a release never rewinds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeRecord {
    /// Metadata CAS token: bumps on every mutation of this record (grants,
    /// segment registrations, ...). Never a lineage signal.
    pub generation: u64,
    pub key_prefix: u64,
    pub key_prefix_bits: u8,
    pub fencing_epoch: u64,
    /// Lineage version of the key interval itself. Bumps only on an actual
    /// lineage transition (split/merge); unrelated metadata updates that
    /// advance `generation` leave it untouched, so cursor lineage checks
    /// survive CAS churn. A split (#473) mints children at the parent's
    /// version plus one; the parent keeps its own — its interval did not
    /// change, it was retired.
    pub lineage_generation: u64,
    /// The range(s) this one was split (one) or merged (two) from (#473).
    /// Empty for a root. The format rule is vtop_log::RangeLineage's: a
    /// generation-zero lineage is the parentless full keyspace.
    pub parents: Vec<Uuid>,
    /// Set once this range has been split (#473): its offset space is
    /// sealed at the barrier and its key interval carried by the children
    /// the transition record names. A sealed range stays readable — and
    /// leasable, for serving those reads — until retention and cursors
    /// permit retirement; what it refuses is a second split and any sealed
    /// segment reaching above the barrier.
    pub sealed_at: Option<SealedParent>,
    pub lease: Option<LeaseRecord>,
}

/// Where a split sealed its parent (#473): the barrier offset the
/// leaseholder named, and the transition that consumed the range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SealedParent {
    pub barrier_offset: u64,
    pub transition_id: Uuid,
}

/// Verification lifecycle of a sealed segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentState {
    SealedUnverified,
    Verified,
    /// Replacement verification in progress; still not retireable.
    Repairing,
    /// Retirement authorized by a committed ReplacementProof.
    RetirePlanned,
    /// Physical retirement effect confirmed and no durable local placement
    /// remains. A per-replica retirement with surviving replicas returns the
    /// segment to `Verified`.
    Retired,
    /// Bytes failed verification; must not be served.
    Quarantined,
    /// Whole-segment deletion authorized; local bytes still present. Distinct
    /// from `RetirePlanned`, which is the *per-replica* move/repair state — a
    /// single-replica replacement proof must never authorize whole-segment
    /// deletion. TIER_VERIFIED is deliberately not a state: it is the derived
    /// condition `Verified` + committed `SegmentTierCopy` record, so tiered
    /// segments stay eligible for placement and repair.
    RetentionPlanned,
    /// Physical deletion of all local replicas confirmed. The segment and
    /// tier-copy records are retained forever as the rehydration pointer and
    /// corruption-audit anchor.
    RetentionExpired,
}

/// A sealed segment registered against a range under a fencing epoch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentRecord {
    pub segment_generation: u64,
    pub base_offset: u64,
    pub next_offset: u64,
    pub content_root: [u8; 32],
    pub state: SegmentState,
    pub sealed_by_epoch: u64,
}

/// Lifecycle of a public-key record. Only `Active` exists in this slice;
/// revocation arrives with the security slice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyState {
    Active,
}

/// A registered public-key record. Immutable once written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyRecord {
    pub scheme: u16,
    pub public_material_digest: [u8; 32],
    pub state: KeyState,
}

/// A consumer group incarnation. `generation` bumps on join/leave/assign.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsumerGroupRecord {
    pub name: String,
    pub generation: u64,
}

/// Name index entry for consumer groups.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupNameRecord {
    pub group_uuid: Uuid,
}

/// A joined consumer-group member and its durable range assignment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupMemberRecord {
    pub generation: u64,
    /// Apply-index of the most recent join or heartbeat. Ephemeral liveness
    /// only — durable cursors outlive member expiry.
    pub last_heartbeat_apply_index: u64,
    pub assigned: Vec<RangeAssignment>,
}

/// Lineage-aware durable cursor checkpoint for one group/topic/range. A nil
/// `segment_uuid` is an UNPINNED cursor (#457 slice 2b): bound to the topic
/// epoch and the range's lineage generation, its record offset the position,
/// no segment named — what a Kafka gateway commits at the head, before the
/// segment holding that offset has sealed. Cursors protect their group's
/// unread data from retention and authorize nothing; the bound on how far
/// ahead an unpinned cursor may be committed belongs where the head is known,
/// at the gateway, which refuses a commit past its watermark.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorCheckpointRecord {
    pub topic_epoch: u64,
    /// The range's [`RangeRecord::lineage_generation`] the cursor was
    /// committed under — not the record's CAS `generation`.
    pub range_generation: u64,
    pub segment_uuid: Uuid,
    pub segment_generation: u64,
    pub segment_root: [u8; 32],
    pub record_offset: u64,
    pub record_index: u64,
    pub lineage_transition_id: Option<Uuid>,
    pub checkpoint_generation: u64,
    pub committed_by_member: Uuid,
}

/// Where one consumer group's durable cursor stands on one range (#571).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupCursorPosition {
    pub topic_uuid: Uuid,
    /// `None` when the topic record is gone (the cursor outlived its topic).
    pub topic_name: Option<String>,
    pub range_uuid: Uuid,
    pub group_uuid: Uuid,
    pub group_name: Option<String>,
    /// The next offset the group will read.
    pub record_offset: u64,
}

/// Durable ordered replica set for a verified segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentPlacementRecord {
    pub generation: u64,
    /// Declared replication factor — the durability target. Preserved across
    /// every placement mutation: `replica_nodes.len()` may temporarily exceed
    /// it while a rebalance intent is in flight (RF + 1) and drops below it
    /// only after a plain retirement, pending repair. It is never inferred
    /// from the list length.
    pub declared_replication_factor: u8,
    pub replica_nodes: Vec<Uuid>,
    pub committed_apply_index: u64,
}

/// The single in-flight rebalance move for a segment. Present from
/// `ProposeRebalance` until `ConfirmReplicaRetired` completes the move (or
/// `CancelRebalance` abandons it); its presence blocks a second proposal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RebalanceIntentRecord {
    pub from_node_uuid: Uuid,
    pub to_node_uuid: Uuid,
    pub proposed_at_apply_index: u64,
    pub placement_generation_at_proposal: u64,
}

/// Authenticated evidence that a replacement replica matches sealed identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplacementProofRecord {
    pub generation: u64,
    pub segment_generation: u64,
    pub content_root: [u8; 32],
    pub expected_length_bytes: u64,
    pub source_node_uuid: Uuid,
    pub destination_node_uuid: Uuid,
    pub fencing_epoch: u64,
    pub verification_method: VerificationMethod,
    pub verifier_node_uuid: Uuid,
    pub verified_at_apply_index: u64,
    pub verified_term: u64,
}

/// Verified cold-tier copy of a sealed segment. One per segment in this
/// slice; committed only after out-of-band upload plus read-back verification
/// of the authenticated content root. There is no `verified` flag: the state
/// machine records only verified facts (an unverified upload is external,
/// idempotent, and re-runnable).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TierCopyRecord {
    /// CAS token, starts at 0.
    pub generation: u64,
    /// Segment generation pinned at commit time, like `ReplacementProof`.
    pub segment_generation: u64,
    /// Must equal `SegmentRecord.content_root` at commit and at plan time.
    pub content_root: [u8; 32],
    pub byte_length: u64,
    /// 1..=[`MAX_TIER_BACKEND_ID_BYTES`] bytes ("s3-native", "localfs", ...).
    pub backend_id: String,
    /// 1..=[`MAX_TIER_OBJECT_URI_BYTES`] bytes; the manifest object is
    /// `object_uri + ".manifest.json"` by convention.
    pub object_uri: String,
    /// Immutable version of the segment object itself. Without this pin a
    /// later overwrite of `object_uri` could redirect rehydration after local
    /// replicas have been retired. Stays `Option` for stored-record and
    /// legacy-snapshot compatibility; `plan_retention` refuses deletion
    /// authority on unpinned evidence unless the topic's explicit
    /// unarchived-deletion policy opts out.
    pub object_version_id: Option<String>,
    /// 0..=[`MAX_TIER_VERSION_ID_BYTES`] bytes; the #135 immutable-version pin.
    pub manifest_version_id: Option<String>,
    /// Pins the canonical v2 manifest bytes with the commit statement
    /// stripped (the verifier's manifest-digest pin).
    pub manifest_core_digest: [u8; 32],
    /// Only `AuthenticatedContentRoot` may authorize retention.
    pub verification_method: VerificationMethod,
    pub verifier_node_uuid: Uuid,
    pub verified_at_apply_index: u64,
    pub verified_term: u64,
    pub fencing_epoch: u64,
}

/// Per-topic retention policy. Minimal and clock-free: the deterministic
/// state machine cannot judge age or size, so retention is proposed
/// externally and this record only widens (never replaces) the evidence gate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicRetentionPolicyRecord {
    pub generation: u64,
    /// Explicit operator opt-out: sealed segments of this topic may be
    /// retention-planned WITHOUT tier evidence. An absent record means false.
    pub unarchived_deletion_allowed: bool,
}

/// A typed record value stored under an encoded [`MetaKey`].
/// How an epoch came to be minted (#240 item 5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrantKind {
    /// [`MetadataCommand::AcquireRangeLease`]: a candidate won the election.
    Election,
    /// [`MetadataCommand::GrantRangeLease`]: an operator named the holder.
    Administrative,
}

/// What the holder reported about its grant, if anything yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransitionOutcome {
    /// Minted, never reported on. An epoch that was granted and never
    /// served under looks exactly like this — deliberately visible rather
    /// than absent, so a gap in the chain can only ever mean a missing
    /// record, never a legitimate silence.
    Pending,
    Reported {
        outcome: PromotionOutcome,
        reported_at_ms: i64,
        reported_apply_index: u64,
    },
}

/// A range's split into two children (#473), written with the seal of the
/// parent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LineageTransitionRecord {
    /// The range whose key interval the children now carry.
    pub parent_range_uuid: Uuid,
    /// The parent leader's committed tail at seal time: where the parent's
    /// readable history ends and the cursor carry's mapping begins.
    pub barrier_offset: u64,
    /// The ordered children: left carries the parent's prefix with the new
    /// bit clear, right with it set — vtop_log::KeyRange::children's order,
    /// which is the format's, not this record's, to define.
    pub left_range_uuid: Uuid,
    pub right_range_uuid: Uuid,
    /// The fencing epoch the split was fenced by.
    pub sealed_by_epoch: u64,
    /// The splitting command's `issued_at_ms` — data in the replicated
    /// log, never a local clock.
    pub issued_at_ms: i64,
}

/// One epoch transition of a range (#240 item 5): minted by the state
/// machine at the moment the epoch is, so the chain of a range's records is
/// gapless by construction — every grant has one, whether or not anyone
/// ever served under it. The evidence the promotion computed (the fenced
/// quorum, the boundary adopted, the §5.4.1 vote) arrives afterwards from
/// the holder and is kept here rather than logged and lost.
///
/// What it asserts is checkable afterwards by anyone holding the record and
/// the replicas: `epoch_to > epoch_from` and the chain has no gaps; the
/// boundary is at or below what a majority in the quorum reported; the vote
/// recomputes from the quorum. What it does NOT claim, stated plainly: it
/// prevents nothing, it does not attest the outgoing holder's final state
/// (`holder_from` is who metadata believed held the range, usually dead by
/// then), and an unfenced replica's offset never appears in it.
///
/// The canonical encoding — [`MetaValue::encode`] — is the signing input
/// for the transition statement; a MAC over these bytes is computed where
/// the record is served, not inside `apply`, because the replicated state
/// machine must stay deterministic without a secret every voter shares.
///
/// Minted for one epoch: `epoch_to`, which the record is stored under, is
/// `epoch_from + 1`. From [`TRANSITION_FOLDING_FEATURE_LEVEL`] on, a run of old
/// epochs with no recorded promotion is folded into one record (#727). It covers
/// exactly `epoch_to - epoch_from` epochs, since only records that meet are
/// folded and each stands for that many grants. Its `epoch_from`,
/// `holder_from`, `granted_at_ms` and `granted_apply_index` are the first
/// epoch's; its `epoch_to`, `holder_to`, `grant` and `outcome` the last one's.
/// Who held the epochs between, and why each was refused, is gone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeTransitionRecord {
    pub epoch_from: u64,
    pub epoch_to: u64,
    /// Who metadata believed held the range when the epoch was minted;
    /// `None` when nobody did.
    pub holder_from: Option<Uuid>,
    pub holder_to: Uuid,
    pub grant: GrantKind,
    /// The granting command's `issued_at_ms` — data in the replicated log,
    /// never a local clock.
    pub granted_at_ms: i64,
    pub granted_apply_index: u64,
    pub outcome: TransitionOutcome,
}

impl RangeTransitionRecord {
    fn is_established(&self) -> bool {
        matches!(
            self.outcome,
            TransitionOutcome::Reported {
                outcome: PromotionOutcome::Established { .. },
                ..
            }
        )
    }

    /// This record and the one after it as one (#727), if neither is an
    /// established promotion and no epoch is missing between them.
    fn folded_with(&self, next: &Self) -> Option<Self> {
        if self.is_established() || next.is_established() || self.epoch_to != next.epoch_from {
            return None;
        }
        Some(Self {
            epoch_from: self.epoch_from,
            holder_from: self.holder_from,
            granted_at_ms: self.granted_at_ms,
            granted_apply_index: self.granted_apply_index,
            ..next.clone()
        })
    }

    /// The record's canonical encoding — the same bytes the snapshot
    /// carries — which is the signing input for the transition statement.
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, CodecError> {
        MetaValue::RangeTransition(self.clone()).encode()
    }

    /// The bytes the transition statement's MAC is computed over: the
    /// record's KEY — topic, range, and the epoch it establishes — followed
    /// by its canonical value bytes. The key is part of the statement
    /// because a MAC over the value alone would vouch for "this transition
    /// happened" without saying WHERE: a signed record lifted from one
    /// range's chain would verify when presented as another range's, and
    /// a reader checking an archived chain offline has nothing but the
    /// MAC to tell it the record belongs to the chain it is checking.
    pub fn signing_input(&self, topic_uuid: Uuid, range_uuid: Uuid) -> Result<Vec<u8>, CodecError> {
        let mut input = MetaKey::RangeTransition {
            topic_uuid,
            range_uuid,
            fencing_epoch: self.epoch_to,
        }
        .encode();
        input.extend_from_slice(&self.canonical_bytes()?);
        Ok(input)
    }

    /// The transition statement's MAC (#240 item 5): a keyed BLAKE3 hash
    /// over [`Self::signing_input`], computed where the record is SERVED —
    /// never inside `apply`, which must stay deterministic across voters
    /// whose keys may differ. A reader holding the key, the record, and
    /// the range identity it was read for verifies it without the cluster;
    /// a reader holding none of these has only the cluster's word, which
    /// is what the MAC exists to improve on.
    pub fn mac(
        &self,
        key: &[u8; 32],
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> Result<[u8; 32], CodecError> {
        Ok(*blake3::keyed_hash(key, &self.signing_input(topic_uuid, range_uuid)?).as_bytes())
    }
}

/// What applying an attributed command came to (#706).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttributedOutcome {
    /// The command was applied.
    Applied,
    /// The state machine rejected it deterministically; `error_kind` is the
    /// rejection's wire kind. The actor is recorded all the same: an
    /// operator who tried is as much a fact as one who succeeded.
    Rejected { error_kind: u16 },
    /// A membership intent was recorded (feature level 10): who asked for
    /// the change the leader then started. Whether the change committed is
    /// the membership entry's to say, not the intent's.
    Recorded,
}

/// What an entry of the tail attributes (#706).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuditSubject {
    /// A command (subject tag 1), by its wire kind.
    Command { kind: u16 },
    /// A membership change the leader was asked for (subject tag 2, feature
    /// level 10), by its operation: 1 add-learner, 2 change-membership
    /// ([`crate::command::membership_operation_name`]).
    MembershipIntent { operation: u8 },
}

/// One entry of the bounded tail of attributed commands (#706): who asked for
/// the command applied at the entry's key, and what became of it.
///
/// A FROZEN layout, deliberately not the output of
/// [`crate::audit::command_audit`], whose parameter list may change between
/// builds: two replicas at one level must store the same bytes. The command's
/// parameters are not here: they are in the committed log while it is
/// retained, in the state the command changed, and in the applied audit
/// record written when it applied.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditEntryRecord {
    /// The command's request id: the key a client, an edge record and an
    /// applied record already share.
    pub request_id: Uuid,
    /// The proposer's own clock, as the command carried it (0 when it
    /// stamped none).
    pub issued_at_ms: i64,
    /// Who asked, from where, who checked and when.
    pub attribution: Attribution,
    /// What was attributed: a command's wire kind, or a membership intent's
    /// operation.
    pub subject: AuditSubject,
    /// BLAKE3 derive-key (`vtop-meta attributed-subject v1`) of the command's
    /// encoded bytes (for an intent, of its bytes after the subject tag): the
    /// actor stays bound to exactly one command after the log is purged.
    pub subject_digest: [u8; 32],
    pub outcome: AttributedOutcome,
}

impl AuditEntryRecord {
    /// The entry's bytes after its value tag: what a snapshot stores under
    /// value tag 26, and what the audit-tail read carries for each entry
    /// (#706), so the two can never drift apart.
    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) -> Result<(), CodecError> {
        put_uuid(out, self.request_id);
        put_i64(out, self.issued_at_ms);
        self.attribution.encode_into(out)?;
        // `subject tag | u16 code`: a command's kind, or an intent's
        // operation (#706, level 10), so both shapes have one layout.
        match self.subject {
            AuditSubject::Command { kind } => {
                put_u8(out, SUBJECT_COMMAND);
                put_u16(out, kind);
            }
            AuditSubject::MembershipIntent { operation } => {
                put_u8(out, SUBJECT_MEMBERSHIP_INTENT);
                put_u16(out, u16::from(operation));
            }
        }
        put_bytes32(out, &self.subject_digest);
        match self.outcome {
            AttributedOutcome::Applied => put_u8(out, OUTCOME_APPLIED),
            AttributedOutcome::Rejected { error_kind } => {
                put_u8(out, OUTCOME_REJECTED);
                put_u16(out, error_kind);
            }
            AttributedOutcome::Recorded => put_u8(out, OUTCOME_RECORDED),
        }
        Ok(())
    }

    pub(crate) fn decode_from(reader: &mut Reader<'_>) -> Result<Self, CodecError> {
        let request_id = reader.uuid("audit entry request id")?;
        let issued_at_ms = reader.i64("audit entry issued-at millis")?;
        let attribution = Attribution::decode_from(reader)?;
        let subject = match reader.u8("attribution subject")? {
            SUBJECT_COMMAND => {
                let kind = reader.u16("audit entry subject kind")?;
                // Depth one, as in the log: apply never attributes an
                // attribution, so a record naming one was not written by it.
                if kind == 0 || kind == COMMAND_KIND_ATTRIBUTED {
                    return Err(CodecError::InvalidValue {
                        what: "audit entry",
                        reason: "the attributed command's kind is not a command's",
                    });
                }
                AuditSubject::Command { kind }
            }
            SUBJECT_MEMBERSHIP_INTENT => {
                let code = reader.u16("audit entry membership operation")?;
                // An operation this build does not know is a later level's,
                // as in the log entry.
                match u8::try_from(code)
                    .ok()
                    .filter(|operation| membership_operation_name(*operation).is_some())
                {
                    Some(operation) => AuditSubject::MembershipIntent { operation },
                    None => {
                        return Err(CodecError::UnknownTag {
                            what: "membership operation",
                            tag: u32::from(code),
                        })
                    }
                }
            }
            other => {
                return Err(CodecError::UnknownTag {
                    what: "attribution subject",
                    tag: u32::from(other),
                });
            }
        };
        let subject_digest = reader.bytes32("audit entry subject digest")?;
        let outcome = match reader.u8("audit outcome")? {
            OUTCOME_APPLIED => AttributedOutcome::Applied,
            OUTCOME_RECORDED => AttributedOutcome::Recorded,
            OUTCOME_REJECTED => {
                let error_kind = reader.u16("audit entry error kind")?;
                if error_kind == 0 {
                    return Err(CodecError::InvalidValue {
                        what: "audit entry",
                        reason: "a rejection names no error kind",
                    });
                }
                AttributedOutcome::Rejected { error_kind }
            }
            other => {
                return Err(CodecError::UnknownTag {
                    what: "audit outcome",
                    tag: u32::from(other),
                });
            }
        };
        // Apply records an intent as recorded and a command as applied or
        // rejected, never the other way: a record that pairs them was not
        // written by it.
        let intent = matches!(subject, AuditSubject::MembershipIntent { .. });
        if intent != (outcome == AttributedOutcome::Recorded) {
            return Err(CodecError::InvalidValue {
                what: "audit entry",
                reason: "only a membership intent is recorded, and an intent is only recorded",
            });
        }
        Ok(AuditEntryRecord {
            request_id,
            issued_at_ms,
            attribution,
            subject,
            subject_digest,
            outcome,
        })
    }
}

/// The digest an [`AuditEntryRecord`] keeps of what it attributes, and what
/// that is: a command's wire kind, or a membership intent's operation (#706,
/// level 10), whose digest is over its bytes after the subject tag. `None`
/// for a subject that cannot be encoded (never one a log holds).
fn attributed_subject(subject: &MetadataCommand) -> Option<(AuditSubject, [u8; 32])> {
    let (what, encoded) = match subject {
        MetadataCommand::Attributed { .. } => return None,
        MetadataCommand::MembershipIntent { env, change } => {
            let mut encoded = Vec::new();
            encode_membership_intent(&mut encoded, env, change).ok()?;
            (
                AuditSubject::MembershipIntent {
                    operation: change.operation(),
                },
                encoded,
            )
        }
        command => {
            let encoded = command.encode().ok()?;
            let kind = u16::from_be_bytes([*encoded.first()?, *encoded.get(1)?]);
            (AuditSubject::Command { kind }, encoded)
        }
    };
    let mut hasher = blake3::Hasher::new_derive_key(AUDIT_SUBJECT_CONTEXT);
    hasher.update(&encoded);
    Some((what, *hasher.finalize().as_bytes()))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetaValue {
    Node(NodeRecord),
    Topic(TopicRecord),
    TopicName(TopicNameRecord),
    Range(RangeRecord),
    Segment(SegmentRecord),
    Key(KeyRecord),
    Group(ConsumerGroupRecord),
    GroupName(GroupNameRecord),
    GroupMember(GroupMemberRecord),
    GroupCursor(CursorCheckpointRecord),
    SegmentPlacement(SegmentPlacementRecord),
    ReplacementProof(ReplacementProofRecord),
    RebalanceIntent(RebalanceIntentRecord),
    TierCopy(TierCopyRecord),
    TopicRetentionPolicy(TopicRetentionPolicyRecord),
    RangeTransition(RangeTransitionRecord),
    LineageTransition(LineageTransitionRecord),
    ClusterConfig(ClusterConfigRecord),
    RangeReplicaSet(RangeReplicaSetRecord),
    NodeVersion(NodeVersionRecord),
    PromotionAttestation(PromotionAttestation),
    AuditEntry(AuditEntryRecord),
    RangeReplicaPositions(RangeReplicaPositionsRecord),
}

impl MetaValue {
    fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::with_capacity(64);
        match self {
            MetaValue::Node(node) => {
                put_u8(&mut out, VALUE_TAG_NODE_V2);
                put_bounded_str(&mut out, &node.addr, MAX_NODE_ADDR_BYTES, "node address")?;
                put_u8(&mut out, node_state_tag(node.state));
                put_u64(&mut out, node.generation);
                put_bounded_str(
                    &mut out,
                    &node.failure_domain,
                    MAX_FAILURE_DOMAIN_BYTES,
                    "failure domain",
                )?;
                put_u32(&mut out, node.placement_weight);
            }
            MetaValue::Topic(topic) => {
                put_u8(&mut out, VALUE_TAG_TOPIC);
                put_bounded_str(
                    &mut out,
                    &topic.name,
                    crate::keys::MAX_TOPIC_NAME_BYTES,
                    "topic name",
                )?;
                put_u64(&mut out, topic.topic_epoch);
                put_u64(&mut out, topic.generation);
            }
            MetaValue::TopicName(name) => {
                put_u8(&mut out, VALUE_TAG_TOPIC_NAME);
                put_uuid(&mut out, name.topic_uuid);
                put_u64(&mut out, name.latest_epoch);
            }
            MetaValue::Range(range) => {
                // A range that has never seen a lineage transition encodes as
                // the legacy tag byte-for-byte, so pinned snapshot vectors and
                // mixed-version replicas stay stable; the v2 tag appears only
                // once a transition actually bumps `lineage_generation`, and
                // the v3 tag (#473) only once a range carries parents or a
                // seal — a child, or a split parent.
                let lineage_bearing = !range.parents.is_empty() || range.sealed_at.is_some();
                if lineage_bearing {
                    put_u8(&mut out, VALUE_TAG_RANGE_V3);
                } else if range.lineage_generation == 0 {
                    put_u8(&mut out, VALUE_TAG_RANGE);
                } else {
                    put_u8(&mut out, VALUE_TAG_RANGE_V2);
                }
                put_u64(&mut out, range.generation);
                put_u64(&mut out, range.key_prefix);
                put_u8(&mut out, range.key_prefix_bits);
                put_u64(&mut out, range.fencing_epoch);
                if lineage_bearing {
                    // v3 writes the lineage generation unconditionally — a
                    // split parent legitimately sits at zero — where v2's
                    // presence-by-tag rule forbids the zero.
                    put_u64(&mut out, range.lineage_generation);
                    put_u8(&mut out, range.parents.len() as u8);
                    for parent in &range.parents {
                        put_uuid(&mut out, *parent);
                    }
                    match &range.sealed_at {
                        None => put_u8(&mut out, 0),
                        Some(sealed) => {
                            put_u8(&mut out, 1);
                            put_u64(&mut out, sealed.barrier_offset);
                            put_uuid(&mut out, sealed.transition_id);
                        }
                    }
                } else if range.lineage_generation != 0 {
                    put_u64(&mut out, range.lineage_generation);
                }
                // Presence byte 1 is the pre-#223 lease and is still emitted
                // whenever there is no deadline, so pinned snapshot vectors
                // and mixed-version replicas stay byte-exact. Tag 2 appears
                // only once a lease actually carries an expiry.
                match &range.lease {
                    None => put_u8(&mut out, 0),
                    Some(lease) => {
                        match lease.expires_at_ms {
                            None => put_u8(&mut out, 1),
                            Some(_) => put_u8(&mut out, 2),
                        }
                        put_uuid(&mut out, lease.holder_node_uuid);
                        put_u64(&mut out, lease.fencing_epoch);
                        put_u64(&mut out, lease.granted_apply_index);
                        if let Some(expires_at_ms) = lease.expires_at_ms {
                            put_i64(&mut out, expires_at_ms);
                        }
                    }
                }
            }
            MetaValue::Segment(segment) => {
                put_u8(&mut out, VALUE_TAG_SEGMENT);
                put_u64(&mut out, segment.segment_generation);
                put_u64(&mut out, segment.base_offset);
                put_u64(&mut out, segment.next_offset);
                put_bytes32(&mut out, &segment.content_root);
                put_u8(
                    &mut out,
                    match segment.state {
                        SegmentState::SealedUnverified => 1,
                        SegmentState::Verified => 2,
                        SegmentState::Repairing => 3,
                        SegmentState::RetirePlanned => 4,
                        SegmentState::Retired => 5,
                        SegmentState::Quarantined => 6,
                        SegmentState::RetentionPlanned => 7,
                        SegmentState::RetentionExpired => 8,
                    },
                );
                put_u64(&mut out, segment.sealed_by_epoch);
            }
            MetaValue::Key(key) => {
                put_u8(&mut out, VALUE_TAG_KEY);
                put_u16(&mut out, key.scheme);
                put_bytes32(&mut out, &key.public_material_digest);
                put_u8(
                    &mut out,
                    match key.state {
                        KeyState::Active => 1,
                    },
                );
            }
            MetaValue::Group(group) => {
                put_u8(&mut out, VALUE_TAG_GROUP);
                put_bounded_str(
                    &mut out,
                    &group.name,
                    crate::keys::MAX_GROUP_NAME_BYTES,
                    "group name",
                )?;
                put_u64(&mut out, group.generation);
            }
            MetaValue::GroupName(name) => {
                put_u8(&mut out, VALUE_TAG_GROUP_NAME);
                put_uuid(&mut out, name.group_uuid);
            }
            MetaValue::GroupMember(member) => {
                put_u8(&mut out, VALUE_TAG_GROUP_MEMBER_V2);
                put_u64(&mut out, member.generation);
                put_u64(&mut out, member.last_heartbeat_apply_index);
                encode_assigned_ranges(&mut out, &member.assigned)?;
            }
            MetaValue::GroupCursor(cursor) => {
                put_u8(&mut out, VALUE_TAG_GROUP_CURSOR);
                put_u64(&mut out, cursor.topic_epoch);
                put_u64(&mut out, cursor.range_generation);
                put_uuid(&mut out, cursor.segment_uuid);
                put_u64(&mut out, cursor.segment_generation);
                put_bytes32(&mut out, &cursor.segment_root);
                put_u64(&mut out, cursor.record_offset);
                put_u64(&mut out, cursor.record_index);
                match cursor.lineage_transition_id {
                    None => put_u8(&mut out, 0),
                    Some(id) => {
                        put_u8(&mut out, 1);
                        put_uuid(&mut out, id);
                    }
                }
                put_u64(&mut out, cursor.checkpoint_generation);
                put_uuid(&mut out, cursor.committed_by_member);
            }
            MetaValue::SegmentPlacement(placement) => {
                put_u8(&mut out, VALUE_TAG_SEGMENT_PLACEMENT);
                put_u64(&mut out, placement.generation);
                put_u8(&mut out, placement.declared_replication_factor);
                put_u64(&mut out, placement.committed_apply_index);
                encode_replica_nodes(&mut out, &placement.replica_nodes)?;
            }
            MetaValue::ReplacementProof(proof) => {
                put_u8(&mut out, VALUE_TAG_REPLACEMENT_PROOF);
                put_u64(&mut out, proof.generation);
                put_u64(&mut out, proof.segment_generation);
                put_bytes32(&mut out, &proof.content_root);
                put_u64(&mut out, proof.expected_length_bytes);
                put_uuid(&mut out, proof.source_node_uuid);
                put_uuid(&mut out, proof.destination_node_uuid);
                put_u64(&mut out, proof.fencing_epoch);
                put_u8(
                    &mut out,
                    match proof.verification_method {
                        VerificationMethod::AuthenticatedContentRoot => 1,
                    },
                );
                put_uuid(&mut out, proof.verifier_node_uuid);
                put_u64(&mut out, proof.verified_at_apply_index);
                put_u64(&mut out, proof.verified_term);
            }
            MetaValue::RebalanceIntent(intent) => {
                put_u8(&mut out, VALUE_TAG_REBALANCE_INTENT);
                put_uuid(&mut out, intent.from_node_uuid);
                put_uuid(&mut out, intent.to_node_uuid);
                put_u64(&mut out, intent.proposed_at_apply_index);
                put_u64(&mut out, intent.placement_generation_at_proposal);
            }
            MetaValue::TierCopy(tier) => {
                put_u8(&mut out, VALUE_TAG_SEGMENT_TIER_COPY);
                put_u64(&mut out, tier.generation);
                put_u64(&mut out, tier.segment_generation);
                put_bytes32(&mut out, &tier.content_root);
                put_u64(&mut out, tier.byte_length);
                put_bounded_str(
                    &mut out,
                    &tier.backend_id,
                    MAX_TIER_BACKEND_ID_BYTES,
                    "tier backend id",
                )?;
                put_bounded_str(
                    &mut out,
                    &tier.object_uri,
                    MAX_TIER_OBJECT_URI_BYTES,
                    "tier object uri",
                )?;
                match &tier.manifest_version_id {
                    None => put_u8(&mut out, 0),
                    Some(version_id) => {
                        put_u8(&mut out, 1);
                        put_bounded_str(
                            &mut out,
                            version_id,
                            MAX_TIER_VERSION_ID_BYTES,
                            "tier manifest version id",
                        )?;
                    }
                }
                put_bytes32(&mut out, &tier.manifest_core_digest);
                put_u8(
                    &mut out,
                    match tier.verification_method {
                        VerificationMethod::AuthenticatedContentRoot => 1,
                    },
                );
                put_uuid(&mut out, tier.verifier_node_uuid);
                put_u64(&mut out, tier.verified_at_apply_index);
                put_u64(&mut out, tier.verified_term);
                put_u64(&mut out, tier.fencing_epoch);
                if let Some(version_id) = &tier.object_version_id {
                    put_u8(&mut out, 1);
                    put_bounded_str(
                        &mut out,
                        version_id,
                        MAX_TIER_VERSION_ID_BYTES,
                        "tier object version id",
                    )?;
                }
            }
            MetaValue::LineageTransition(transition) => {
                put_u8(&mut out, VALUE_TAG_LINEAGE_TRANSITION);
                put_uuid(&mut out, transition.parent_range_uuid);
                put_u64(&mut out, transition.barrier_offset);
                put_uuid(&mut out, transition.left_range_uuid);
                put_uuid(&mut out, transition.right_range_uuid);
                put_u64(&mut out, transition.sealed_by_epoch);
                put_i64(&mut out, transition.issued_at_ms);
            }
            MetaValue::RangeTransition(transition) => {
                put_u8(&mut out, VALUE_TAG_RANGE_TRANSITION);
                put_u64(&mut out, transition.epoch_from);
                put_u64(&mut out, transition.epoch_to);
                match transition.holder_from {
                    None => put_u8(&mut out, 0),
                    Some(holder) => {
                        put_u8(&mut out, 1);
                        put_uuid(&mut out, holder);
                    }
                }
                put_uuid(&mut out, transition.holder_to);
                put_u8(
                    &mut out,
                    match transition.grant {
                        GrantKind::Election => 1,
                        GrantKind::Administrative => 2,
                    },
                );
                put_i64(&mut out, transition.granted_at_ms);
                put_u64(&mut out, transition.granted_apply_index);
                match &transition.outcome {
                    TransitionOutcome::Pending => put_u8(&mut out, 0),
                    TransitionOutcome::Reported {
                        outcome,
                        reported_at_ms,
                        reported_apply_index,
                    } => {
                        put_u8(&mut out, 1);
                        encode_promotion_outcome(&mut out, outcome)?;
                        put_i64(&mut out, *reported_at_ms);
                        put_u64(&mut out, *reported_apply_index);
                    }
                }
            }
            MetaValue::TopicRetentionPolicy(policy) => {
                put_u8(&mut out, VALUE_TAG_TOPIC_RETENTION_POLICY);
                put_u64(&mut out, policy.generation);
                put_u8(&mut out, u8::from(policy.unarchived_deletion_allowed));
            }
            MetaValue::ClusterConfig(config) => {
                put_u8(&mut out, VALUE_TAG_CLUSTER_CONFIG);
                put_u32(&mut out, config.feature_level);
            }
            MetaValue::RangeReplicaSet(set) => {
                // The decoder's bound, not the transient one a placement may
                // hold during a rebalance (#657): a recorded set is never
                // above MAX_REPLICAS, and one written above it would be a
                // snapshot no voter could restore.
                if set.members.len() > MAX_REPLICAS {
                    return Err(CodecError::BoundExceeded {
                        what: "replica set members",
                        actual: set.members.len(),
                        maximum: MAX_REPLICAS,
                    });
                }
                put_u8(&mut out, VALUE_TAG_RANGE_REPLICA_SET);
                put_u64(&mut out, set.generation);
                put_u64(&mut out, set.recorded_at_epoch);
                encode_replica_nodes(&mut out, &set.members)?;
            }
            MetaValue::PromotionAttestation(attestation) => {
                put_u8(
                    &mut out,
                    match attestation.accepted_mark {
                        None => VALUE_TAG_PROMOTION_ATTESTATION,
                        Some(_) => VALUE_TAG_LOST_RECORDS_ATTESTATION,
                    },
                );
                attestation.encode_into(&mut out)?;
            }
            MetaValue::NodeVersion(report) => {
                put_u8(&mut out, VALUE_TAG_NODE_VERSION);
                put_bounded_str(&mut out, &report.release, MAX_RELEASE_BYTES, "release")?;
                put_u16(&mut out, report.max_replica_protocol);
                put_u32(&mut out, report.supported_feature_level);
            }
            MetaValue::AuditEntry(entry) => {
                put_u8(&mut out, VALUE_TAG_AUDIT_ENTRY);
                entry.encode_into(&mut out)?;
            }
            MetaValue::RangeReplicaPositions(record) => {
                put_u8(&mut out, VALUE_TAG_RANGE_REPLICA_POSITIONS);
                record.encode_into(&mut out)?;
            }
        }
        Ok(out)
    }

    fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let tag = reader.u8("record value tag")?;
        let value = match tag {
            VALUE_TAG_NODE => MetaValue::Node(NodeRecord {
                addr: reader.bounded_str(MAX_NODE_ADDR_BYTES, "node address")?,
                state: NodeState::from_wire(reader.u8("node state")?)?,
                generation: reader.u64("node generation")?,
                // Pre-placement node records omit attrs; defaults keep them
                // registerable while requiring SetNodePlacementAttrs before
                // multi-replica distinct-domain placement can succeed.
                failure_domain: String::new(),
                placement_weight: DEFAULT_PLACEMENT_WEIGHT,
            }),
            VALUE_TAG_NODE_V2 => MetaValue::Node(NodeRecord {
                addr: reader.bounded_str(MAX_NODE_ADDR_BYTES, "node address")?,
                state: NodeState::from_wire(reader.u8("node state")?)?,
                generation: reader.u64("node generation")?,
                failure_domain: reader.bounded_str(MAX_FAILURE_DOMAIN_BYTES, "failure domain")?,
                placement_weight: reader.u32("placement weight")?,
            }),
            VALUE_TAG_TOPIC => MetaValue::Topic(TopicRecord {
                name: reader.bounded_str(crate::keys::MAX_TOPIC_NAME_BYTES, "topic name")?,
                topic_epoch: reader.u64("topic epoch")?,
                generation: reader.u64("topic generation")?,
            }),
            VALUE_TAG_TOPIC_NAME => MetaValue::TopicName(TopicNameRecord {
                topic_uuid: reader.uuid("topic uuid")?,
                latest_epoch: reader.u64("latest topic epoch")?,
            }),
            VALUE_TAG_RANGE | VALUE_TAG_RANGE_V2 | VALUE_TAG_RANGE_V3 => {
                let generation = reader.u64("range generation")?;
                let key_prefix = reader.u64("key prefix")?;
                let key_prefix_bits = reader.u8("key prefix bits")?;
                let fencing_epoch = reader.u64("fencing epoch")?;
                // Legacy range records predate lineage transitions, so their
                // lineage version is the initial one. The v2 tag exists only
                // for transitioned ranges; a zero there is non-canonical (it
                // would re-encode as the legacy tag) and must be rejected.
                // v3 (#473) writes it unconditionally — a split parent
                // legitimately sits at zero, made canonical by its seal.
                let lineage_generation = if tag == VALUE_TAG_RANGE_V2 || tag == VALUE_TAG_RANGE_V3 {
                    let lineage_generation = reader.u64("lineage generation")?;
                    if lineage_generation == 0 && tag == VALUE_TAG_RANGE_V2 {
                        return Err(CodecError::InvalidValue {
                            what: "range lineage generation",
                            reason: "v2 range records must carry a nonzero lineage generation",
                        });
                    }
                    lineage_generation
                } else {
                    0
                };
                let (parents, sealed_at) = if tag == VALUE_TAG_RANGE_V3 {
                    let parent_count = reader.u8("parent count")?;
                    // The format rule (vtop_log::RangeLineage): one split
                    // parent or two merge parents; zero of either belongs
                    // to the legacy tags, and more is no record this build
                    // wrote.
                    if parent_count > 2 {
                        return Err(CodecError::InvalidValue {
                            what: "range parents",
                            reason: "a range has at most two parents (a merge)",
                        });
                    }
                    let mut parents = Vec::with_capacity(parent_count as usize);
                    for _ in 0..parent_count {
                        parents.push(reader.uuid("parent range uuid")?);
                    }
                    let sealed_at = match reader.u8("seal presence")? {
                        0 => None,
                        1 => Some(SealedParent {
                            barrier_offset: reader.u64("barrier offset")?,
                            transition_id: reader.uuid("transition id")?,
                        }),
                        _ => {
                            return Err(CodecError::InvalidValue {
                                what: "range seal presence",
                                reason: "seal presence must be 0 or 1",
                            })
                        }
                    };
                    if parents.is_empty() && sealed_at.is_none() {
                        return Err(CodecError::InvalidValue {
                            what: "range lineage state",
                            reason: "v3 range records must carry parents or a seal; \
                                     without either the record re-encodes as a legacy tag",
                        });
                    }
                    (parents, sealed_at)
                } else {
                    (Vec::new(), None)
                };
                // 0 = no lease, 1 = lease with no deadline (the pre-#223
                // encoding, still emitted for administrative grants), 2 =
                // lease carrying an expiry. Anything else is a record this
                // build cannot interpret, and guessing at it would be worse
                // than refusing.
                let lease = match reader.u8("lease presence")? {
                    0 => None,
                    presence @ (1 | 2) => Some(LeaseRecord {
                        holder_node_uuid: reader.uuid("lease holder uuid")?,
                        fencing_epoch: reader.u64("lease fencing epoch")?,
                        granted_apply_index: reader.u64("lease apply index")?,
                        expires_at_ms: match presence {
                            2 => Some(reader.i64("lease expiry ms")?),
                            _ => None,
                        },
                    }),
                    other => {
                        return Err(CodecError::UnknownTag {
                            what: "lease presence",
                            tag: u32::from(other),
                        })
                    }
                };
                MetaValue::Range(RangeRecord {
                    generation,
                    key_prefix,
                    key_prefix_bits,
                    fencing_epoch,
                    lineage_generation,
                    parents,
                    sealed_at,
                    lease,
                })
            }
            VALUE_TAG_LINEAGE_TRANSITION => MetaValue::LineageTransition(LineageTransitionRecord {
                parent_range_uuid: reader.uuid("parent range uuid")?,
                barrier_offset: reader.u64("barrier offset")?,
                left_range_uuid: reader.uuid("left range uuid")?,
                right_range_uuid: reader.uuid("right range uuid")?,
                sealed_by_epoch: reader.u64("sealed-by epoch")?,
                issued_at_ms: reader.i64("issued-at ms")?,
            }),
            VALUE_TAG_SEGMENT => MetaValue::Segment(SegmentRecord {
                segment_generation: reader.u64("segment generation")?,
                base_offset: reader.u64("base offset")?,
                next_offset: reader.u64("next offset")?,
                content_root: reader.bytes32("content root")?,
                state: match reader.u8("segment state")? {
                    1 => SegmentState::SealedUnverified,
                    2 => SegmentState::Verified,
                    3 => SegmentState::Repairing,
                    4 => SegmentState::RetirePlanned,
                    5 => SegmentState::Retired,
                    6 => SegmentState::Quarantined,
                    7 => SegmentState::RetentionPlanned,
                    8 => SegmentState::RetentionExpired,
                    other => {
                        return Err(CodecError::UnknownTag {
                            what: "segment state",
                            tag: u32::from(other),
                        });
                    }
                },
                sealed_by_epoch: reader.u64("sealed-by epoch")?,
            }),
            VALUE_TAG_KEY => MetaValue::Key(KeyRecord {
                scheme: reader.u16("key scheme")?,
                public_material_digest: reader.bytes32("public material digest")?,
                state: match reader.u8("key state")? {
                    1 => KeyState::Active,
                    other => {
                        return Err(CodecError::UnknownTag {
                            what: "key state",
                            tag: u32::from(other),
                        });
                    }
                },
            }),
            VALUE_TAG_GROUP => MetaValue::Group(ConsumerGroupRecord {
                name: reader.bounded_str(crate::keys::MAX_GROUP_NAME_BYTES, "group name")?,
                generation: reader.u64("group generation")?,
            }),
            VALUE_TAG_GROUP_NAME => MetaValue::GroupName(GroupNameRecord {
                group_uuid: reader.uuid("group uuid")?,
            }),
            VALUE_TAG_GROUP_MEMBER => MetaValue::GroupMember(GroupMemberRecord {
                generation: reader.u64("member generation")?,
                // Pre-heartbeat member records omit liveness; treat as never
                // heartbeated so ExpireStaleMember can reclaim them.
                last_heartbeat_apply_index: 0,
                assigned: decode_assigned_ranges(&mut reader)?,
            }),
            VALUE_TAG_GROUP_MEMBER_V2 => MetaValue::GroupMember(GroupMemberRecord {
                generation: reader.u64("member generation")?,
                last_heartbeat_apply_index: reader.u64("member last heartbeat apply index")?,
                assigned: decode_assigned_ranges(&mut reader)?,
            }),
            VALUE_TAG_GROUP_CURSOR => {
                let topic_epoch = reader.u64("topic epoch")?;
                let range_generation = reader.u64("range generation")?;
                let segment_uuid = reader.uuid("segment uuid")?;
                let segment_generation = reader.u64("segment generation")?;
                let segment_root = reader.bytes32("segment root")?;
                let record_offset = reader.u64("record offset")?;
                let record_index = reader.u64("record index")?;
                let lineage_transition_id = if reader.flag("lineage transition presence")? {
                    Some(reader.uuid("lineage transition id")?)
                } else {
                    None
                };
                MetaValue::GroupCursor(CursorCheckpointRecord {
                    topic_epoch,
                    range_generation,
                    segment_uuid,
                    segment_generation,
                    segment_root,
                    record_offset,
                    record_index,
                    lineage_transition_id,
                    checkpoint_generation: reader.u64("checkpoint generation")?,
                    committed_by_member: reader.uuid("committed-by member")?,
                })
            }
            VALUE_TAG_SEGMENT_PLACEMENT => MetaValue::SegmentPlacement(SegmentPlacementRecord {
                generation: reader.u64("placement generation")?,
                declared_replication_factor: reader.u8("replication factor")?,
                committed_apply_index: reader.u64("placement apply index")?,
                replica_nodes: decode_replica_nodes(&mut reader)?,
            }),
            VALUE_TAG_REPLACEMENT_PROOF => MetaValue::ReplacementProof(ReplacementProofRecord {
                generation: reader.u64("proof generation")?,
                segment_generation: reader.u64("proof segment generation")?,
                content_root: reader.bytes32("proof content root")?,
                expected_length_bytes: reader.u64("proof expected length")?,
                source_node_uuid: reader.uuid("proof source node")?,
                destination_node_uuid: reader.uuid("proof destination node")?,
                fencing_epoch: reader.u64("proof fencing epoch")?,
                verification_method: VerificationMethod::from_wire(
                    reader.u8("proof verification method")?,
                )?,
                verifier_node_uuid: reader.uuid("proof verifier node")?,
                verified_at_apply_index: reader.u64("proof verified apply index")?,
                verified_term: reader.u64("proof verified term")?,
            }),
            VALUE_TAG_REBALANCE_INTENT => MetaValue::RebalanceIntent(RebalanceIntentRecord {
                from_node_uuid: reader.uuid("rebalance source node")?,
                to_node_uuid: reader.uuid("rebalance destination node")?,
                proposed_at_apply_index: reader.u64("rebalance proposed apply index")?,
                placement_generation_at_proposal: reader
                    .u64("rebalance placement generation at proposal")?,
            }),
            VALUE_TAG_SEGMENT_TIER_COPY => {
                let generation = reader.u64("tier generation")?;
                let segment_generation = reader.u64("tier segment generation")?;
                let content_root = reader.bytes32("tier content root")?;
                let byte_length = reader.u64("tier byte length")?;
                if byte_length == 0 {
                    return Err(CodecError::InvalidValue {
                        what: "tier byte length",
                        reason: "must be > 0",
                    });
                }
                let backend_id =
                    reader.bounded_str(MAX_TIER_BACKEND_ID_BYTES, "tier backend id")?;
                if backend_id.is_empty() {
                    return Err(CodecError::InvalidValue {
                        what: "tier backend id",
                        reason: "must not be empty",
                    });
                }
                let object_uri =
                    reader.bounded_str(MAX_TIER_OBJECT_URI_BYTES, "tier object uri")?;
                if object_uri.is_empty() {
                    return Err(CodecError::InvalidValue {
                        what: "tier object uri",
                        reason: "must not be empty",
                    });
                }
                let manifest_version_id = if reader.flag("tier manifest version presence")? {
                    Some(
                        reader
                            .bounded_str(MAX_TIER_VERSION_ID_BYTES, "tier manifest version id")?,
                    )
                } else {
                    None
                };
                let manifest_core_digest = reader.bytes32("tier manifest core digest")?;
                let verification_method =
                    VerificationMethod::from_wire(reader.u8("tier verification method")?)?;
                let verifier_node_uuid = reader.uuid("tier verifier node")?;
                let verified_at_apply_index = reader.u64("tier verified apply index")?;
                let verified_term = reader.u64("tier verified term")?;
                let fencing_epoch = reader.u64("tier fencing epoch")?;
                let object_version_id = if reader.remaining() == 0 {
                    None
                } else if reader.flag("tier object version presence")? {
                    Some(reader.bounded_str(MAX_TIER_VERSION_ID_BYTES, "tier object version id")?)
                } else {
                    return Err(CodecError::InvalidValue {
                        what: "tier object version presence",
                        reason: "legacy None must omit the extension",
                    });
                };
                MetaValue::TierCopy(TierCopyRecord {
                    generation,
                    segment_generation,
                    content_root,
                    byte_length,
                    backend_id,
                    object_uri,
                    object_version_id,
                    manifest_version_id,
                    manifest_core_digest,
                    verification_method,
                    verifier_node_uuid,
                    verified_at_apply_index,
                    verified_term,
                    fencing_epoch,
                })
            }
            VALUE_TAG_RANGE_TRANSITION => MetaValue::RangeTransition(RangeTransitionRecord {
                epoch_from: reader.u64("transition epoch from")?,
                epoch_to: reader.u64("transition epoch to")?,
                holder_from: if reader.flag("transition holder-from presence")? {
                    Some(reader.uuid("transition holder from")?)
                } else {
                    None
                },
                holder_to: reader.uuid("transition holder to")?,
                grant: match reader.u8("transition grant kind")? {
                    1 => GrantKind::Election,
                    2 => GrantKind::Administrative,
                    other => {
                        return Err(CodecError::UnknownTag {
                            what: "transition grant kind",
                            tag: u32::from(other),
                        })
                    }
                },
                granted_at_ms: reader.i64("transition granted at")?,
                granted_apply_index: reader.u64("transition granted apply index")?,
                outcome: if reader.flag("transition outcome presence")? {
                    TransitionOutcome::Reported {
                        outcome: decode_promotion_outcome(&mut reader)?,
                        reported_at_ms: reader.i64("transition reported at")?,
                        reported_apply_index: reader.u64("transition reported apply index")?,
                    }
                } else {
                    TransitionOutcome::Pending
                },
            }),
            VALUE_TAG_TOPIC_RETENTION_POLICY => {
                MetaValue::TopicRetentionPolicy(TopicRetentionPolicyRecord {
                    generation: reader.u64("retention policy generation")?,
                    unarchived_deletion_allowed: reader.flag("unarchived deletion allowed")?,
                })
            }
            VALUE_TAG_CLUSTER_CONFIG => MetaValue::ClusterConfig(ClusterConfigRecord {
                feature_level: reader.u32("feature level")?,
            }),
            VALUE_TAG_RANGE_REPLICA_SET => {
                let generation = reader.u64("replica set generation")?;
                let recorded_at_epoch = reader.u64("replica set recorded-at epoch")?;
                let members = decode_replica_nodes(&mut reader)?;
                // The apply path only ever writes a set that is non-empty,
                // sorted, distinct and within MAX_REPLICAS; a decoded one that
                // is not was not written by it, and `established_under` would
                // count a duplicate as two voters (review).
                if members.is_empty()
                    || members.len() > crate::placement::MAX_REPLICAS
                    || members.windows(2).any(|pair| pair[0] >= pair[1])
                {
                    return Err(CodecError::InvalidValue {
                        what: "replica set members",
                        reason: "must be 1 to MAX_REPLICAS distinct node ids, sorted",
                    });
                }
                MetaValue::RangeReplicaSet(RangeReplicaSetRecord {
                    generation,
                    members,
                    recorded_at_epoch,
                })
            }
            VALUE_TAG_PROMOTION_ATTESTATION => {
                MetaValue::PromotionAttestation(decode_stored_attestation(&mut reader, false)?)
            }
            VALUE_TAG_LOST_RECORDS_ATTESTATION => {
                MetaValue::PromotionAttestation(decode_stored_attestation(&mut reader, true)?)
            }
            VALUE_TAG_RANGE_REPLICA_POSITIONS => MetaValue::RangeReplicaPositions(
                RangeReplicaPositionsRecord::decode_from(&mut reader)?,
            ),
            VALUE_TAG_NODE_VERSION => {
                let report = NodeVersionRecord {
                    release: reader.bounded_str(MAX_RELEASE_BYTES, "release")?,
                    max_replica_protocol: reader.u16("max replica protocol")?,
                    supported_feature_level: reader.u32("supported feature level")?,
                };
                // Apply refuses all three, so a record holding one was not
                // written by it (#634): refused here, and therefore by
                // `encode_snapshot` too (#657). Safe because the tag is new
                // at level 7 - no older log or snapshot holds one.
                if report.release.is_empty()
                    || report.max_replica_protocol == 0
                    || report.supported_feature_level < NODE_VERSION_REPORTS_FEATURE_LEVEL
                {
                    return Err(CodecError::InvalidValue {
                        what: "node version report",
                        reason: "needs a release, a replica protocol above 0, and a supported \
                                 level at or above the report level",
                    });
                }
                MetaValue::NodeVersion(report)
            }
            VALUE_TAG_AUDIT_ENTRY => {
                MetaValue::AuditEntry(AuditEntryRecord::decode_from(&mut reader)?)
            }
            other => {
                return Err(CodecError::UnknownTag {
                    what: "record value tag",
                    tag: u32::from(other),
                });
            }
        };
        reader.finish()?;
        Ok(value)
    }
}

/// Where the log of `holder` ended that it filed as a whole under the epoch of
/// this promotion, if it did. It wrote none of those records.
///
/// Only a holder without an epoch history does that, and only under an
/// attestation (`seed_attested_history` leaves a history as it is). Its own
/// answer says so: it is the one that cannot prove its lineage. One with a
/// history keeps the epochs that were recorded, whichever other answers the
/// attestation made count.
fn filed_as_a_whole(outcome: &PromotionOutcome, holder: Uuid) -> Option<u64> {
    let PromotionOutcome::Established {
        quorum,
        attestation: Some(_),
        ..
    } = outcome
    else {
        return None;
    };
    quorum
        .iter()
        .find(|answer| answer.node_uuid == holder)
        .filter(|answer| !answer.lineage.is_some_and(AnswerLineage::is_provable))
        .map(|answer| answer.offset)
}

/// Apply refuses a blank operator, so a record holding one was not written by
/// it (#636 review), as with a node's version report. Only the stored record is
/// checked: a logged command carrying one must still decode on replay, and apply
/// refuses it there. Safe because the tags are new at levels 8 and 12.
fn decode_stored_attestation(
    reader: &mut Reader<'_>,
    accepts_a_loss: bool,
) -> Result<PromotionAttestation, CodecError> {
    let attestation = PromotionAttestation::decode_from(reader, accepts_a_loss)?;
    if attestation.operator.trim().is_empty() {
        return Err(CodecError::InvalidValue {
            what: "promotion attestation",
            reason: "names no operator",
        });
    }
    Ok(attestation)
}

fn node_state_tag(state: NodeState) -> u8 {
    match state {
        NodeState::Active => 1,
        NodeState::Draining => 2,
        NodeState::Dead => 3,
    }
}

/// The deterministic metadata state machine.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MetaStateMachine {
    records: BTreeMap<Vec<u8>, MetaValue>,
    dedup_order: VecDeque<Uuid>,
    dedup_responses: HashMap<Uuid, MetadataResponse>,
}

impl MetaStateMachine {
    pub fn new() -> Self {
        Self::default()
    }

    /// The metadata feature level the cluster runs at (#554).
    pub fn feature_level(&self) -> u32 {
        match self.record(&MetaKey::ClusterConfig) {
            Some(MetaValue::ClusterConfig(config)) => config.feature_level,
            _ => crate::command::BASELINE_FEATURE_LEVEL,
        }
    }

    /// A state machine whose recorded level is `level`, whatever this build
    /// supports: what a newer release's snapshot holds, for tests that open,
    /// install or replay one.
    #[cfg(test)]
    pub(crate) fn at_feature_level_for_test(level: u32) -> Self {
        let mut machine = Self::new();
        machine.records.insert(
            MetaKey::ClusterConfig.encode(),
            MetaValue::ClusterConfig(ClusterConfigRecord {
                feature_level: level,
            }),
        );
        machine
    }

    /// A state with `count` consumer groups as a gateway makes them, each under
    /// a name of the greatest length, with one member and one position.
    #[cfg(test)]
    pub(crate) fn with_groups_for_test(count: u128) -> Self {
        let mut machine = Self::new();
        let (topic_uuid, range_uuid) = (Uuid::from_u128(1), Uuid::from_u128(2));
        for nth in 0..count {
            let group_uuid = Uuid::from_u128(nth);
            let member_uuid = Uuid::from_u128(!nth);
            let name = format!("{nth:0>width$}", width = crate::keys::MAX_GROUP_NAME_BYTES);
            let assigned = vec![RangeAssignment {
                topic_uuid,
                range_uuid,
            }];
            let records = [
                (
                    MetaKey::GroupByName { name: name.clone() },
                    MetaValue::GroupName(GroupNameRecord { group_uuid }),
                ),
                (
                    MetaKey::Group { group_uuid },
                    MetaValue::Group(ConsumerGroupRecord {
                        name,
                        generation: 1,
                    }),
                ),
                (
                    MetaKey::GroupMember {
                        group_uuid,
                        member_uuid,
                    },
                    MetaValue::GroupMember(GroupMemberRecord {
                        generation: 0,
                        last_heartbeat_apply_index: 1,
                        assigned,
                    }),
                ),
                (
                    MetaKey::GroupCursor {
                        group_uuid,
                        topic_uuid,
                        range_uuid,
                    },
                    MetaValue::GroupCursor(CursorCheckpointRecord {
                        topic_epoch: 1,
                        range_generation: 0,
                        segment_uuid: Uuid::nil(),
                        segment_generation: 0,
                        segment_root: [0; 32],
                        record_offset: 1,
                        record_index: 0,
                        lineage_transition_id: None,
                        checkpoint_generation: 1,
                        committed_by_member: member_uuid,
                    }),
                ),
            ];
            for (key, value) in records {
                machine.records.insert(key.encode(), value);
            }
        }
        machine
    }

    /// The range's recorded replica set, if one was ever recorded (#553).
    pub fn range_replica_set(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> Option<&RangeReplicaSetRecord> {
        match self.record(&MetaKey::RangeReplicaSet {
            topic_uuid,
            range_uuid,
        }) {
            Some(MetaValue::RangeReplicaSet(set)) => Some(set),
            _ => None,
        }
    }

    /// The range's live promotion attestation, if an operator recorded one
    /// that no promotion has used yet (#636).
    pub fn promotion_attestation(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> Option<&PromotionAttestation> {
        match self.record(&MetaKey::PromotionAttestation {
            topic_uuid,
            range_uuid,
        }) {
            Some(MetaValue::PromotionAttestation(attestation)) => Some(attestation),
            _ => None,
        }
    }

    /// What the range's replicas confirmed, if a leader ever reported it.
    pub fn range_replica_positions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> Option<&RangeReplicaPositionsRecord> {
        match self.record(&MetaKey::RangeReplicaPositions {
            topic_uuid,
            range_uuid,
        }) {
            Some(MetaValue::RangeReplicaPositions(record)) => Some(record),
            _ => None,
        }
    }

    /// Record an operator's attestation that `replica_node_uuid`'s log may
    /// become the range's canonical history unproven (#636). Nothing is
    /// promoted here: the attestation only lets the replica it names count
    /// Unknown answers at ITS next promotion, which uses it up. With
    /// `accepted_mark`, that promotion may also lack records a majority
    /// confirmed. That is refused while the range is led, by the clock of the one who
    /// sends it, as a campaign is.
    #[allow(clippy::too_many_arguments)]
    fn attest_unproven_promotion(
        &mut self,
        request_id: Uuid,
        issued_at_ms: i64,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        replica_node_uuid: Uuid,
        operator: &str,
        accepted_mark: Option<ConfirmedOffset>,
    ) -> MetadataResponse {
        let Some(MetaValue::Range(range)) = self.record(&MetaKey::Range {
            topic_uuid,
            range_uuid,
        }) else {
            return reject(MetadataError::NotFound);
        };
        let fencing_epoch = range.fencing_epoch;
        let live = range.lease.clone();
        let live = live.filter(|lease| lease.is_live_at(issued_at_ms));
        if operator.trim().is_empty() || operator.len() > MAX_ATTESTATION_OPERATOR_BYTES {
            return reject(MetadataError::invalid_transition(format!(
                "an attestation names the operator who made it, in 1 to \
                 {MAX_ATTESTATION_OPERATOR_BYTES} bytes"
            )));
        }
        if self
            .record(&MetaKey::Node {
                node_uuid: replica_node_uuid,
            })
            .is_none()
        {
            return reject(MetadataError::invalid_transition(format!(
                "attested replica {replica_node_uuid} is not a registered node"
            )));
        }
        if let Some(set) = self.range_replica_set(topic_uuid, range_uuid) {
            if !set.members.contains(&replica_node_uuid) {
                return reject(MetadataError::invalid_transition(format!(
                    "attested replica {replica_node_uuid} is not in the range's recorded replica \
                     set"
                )));
            }
        }
        // An operator accepts the loss that was shown, not a greater one.
        if let Some(accepted) = accepted_mark {
            let known = self.acknowledged_through(topic_uuid, range_uuid);
            if accepted != known {
                return reject(MetadataError::invalid_transition(format!(
                    "the loss of records up to offset {} of epoch {} was accepted, but this \
                     range's records are known to be acknowledged up to {} of epoch {}; read it \
                     again and decide on that",
                    accepted.offset, accepted.epoch, known.offset, known.epoch
                )));
            }
            // What the range has is what its leader has, and the word would be left for
            // a later failure. A holder that was not promoted may be one that waits for
            // just this.
            if let Some(lease) = live
                .filter(|lease| self.is_established(topic_uuid, range_uuid, lease.fencing_epoch))
            {
                let until = lease.expires_at_ms.map_or(
                    "has no end: if that node is gone, release it first".to_owned(),
                    |deadline| format!("runs until {deadline} ms"),
                );
                return reject(MetadataError::invalid_transition(format!(
                    "{} leads the range at epoch {}, so there is no loss to accept. Its lease \
                     {until}",
                    lease.holder_node_uuid, lease.fencing_epoch
                )));
            }
        }
        let attestation = PromotionAttestation {
            attestation_id: request_id,
            replica_node_uuid,
            operator: operator.to_owned(),
            attested_at_ms: issued_at_ms,
            accepted_mark,
        };
        // The newest statement replaces a live one: an operator who named
        // the wrong replica corrects it by naming the right one.
        self.records.insert(
            MetaKey::PromotionAttestation {
                topic_uuid,
                range_uuid,
            }
            .encode(),
            MetaValue::PromotionAttestation(attestation),
        );
        MetadataResponse::Ack {
            generation: fencing_epoch,
        }
    }

    /// Whether the promotion of `fencing_epoch` is on record.
    fn is_established(&self, topic_uuid: Uuid, range_uuid: Uuid, fencing_epoch: u64) -> bool {
        let transition = self.record(&MetaKey::RangeTransition {
            topic_uuid,
            range_uuid,
            fencing_epoch,
        });
        matches!(
            transition,
            Some(MetaValue::RangeTransition(RangeTransitionRecord {
                outcome: TransitionOutcome::Reported {
                    outcome: PromotionOutcome::Established { .. },
                    ..
                },
                ..
            }))
        )
    }

    /// What an operator has to accept the loss of: see
    /// [`crate::positions::acknowledged_through`]. It reads the whole chain of the
    /// range, for a command that an operator sends.
    fn acknowledged_through(&self, topic_uuid: Uuid, range_uuid: Uuid) -> ConfirmedOffset {
        let chain = self.range_transitions(topic_uuid, range_uuid, 1, usize::MAX);
        let outcomes = chain.iter().map(|it| (it.epoch_to, &it.outcome));
        let published = crate::positions::published_boundaries(outcomes);
        let recorded = self.range_replica_positions(topic_uuid, range_uuid);
        crate::positions::acknowledged_through(recorded, &published)
    }

    /// The range's recorded mark; offset and epoch 0 when none is recorded.
    fn recorded_mark(&self, topic_uuid: Uuid, range_uuid: Uuid) -> ConfirmedOffset {
        self.range_replica_positions(topic_uuid, range_uuid).map_or(
            ConfirmedOffset::default(),
            |record| ConfirmedOffset {
                offset: record.mark.offset,
                epoch: record.mark.epoch,
            },
        )
    }

    fn set_range_replica_set(
        &mut self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        members: &[Uuid],
        expected_generation: u64,
    ) -> MetadataResponse {
        let range_key = MetaKey::Range {
            topic_uuid,
            range_uuid,
        }
        .encode();
        let Some(MetaValue::Range(range)) = self.records.get(&range_key) else {
            return reject(MetadataError::NotFound);
        };
        let fencing_epoch = range.fencing_epoch;
        let mut sorted = members.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        if sorted.is_empty() || sorted.len() != members.len() {
            return reject(MetadataError::invalid_transition(
                "a replica set names one or more distinct nodes",
            ));
        }
        // The command codec already refuses more, so through the log this
        // never fires; a command that never crossed the codec would
        // otherwise leave a record the snapshot reader refuses (#657).
        if sorted.len() > MAX_REPLICAS {
            return reject(MetadataError::limit(format!(
                "a replica set names at most {MAX_REPLICAS} nodes, not {}",
                sorted.len()
            )));
        }
        if let Some(missing) = sorted
            .iter()
            .find(|node| self.record(&MetaKey::Node { node_uuid: **node }).is_none())
        {
            return reject(MetadataError::invalid_transition(format!(
                "replica set member {missing} is not a registered node"
            )));
        }
        let current = self.range_replica_set(topic_uuid, range_uuid).cloned();
        let actual_generation = current.as_ref().map_or(0, |set| set.generation);
        if expected_generation != actual_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_generation,
                actual: actual_generation,
            });
        }
        if let Some(current) = &current {
            if current.members == sorted {
                return MetadataResponse::Ack {
                    generation: current.generation,
                };
            }
            // ONE member at a time: any majority of a set and any majority
            // of the set one member away share a node, so whatever a quorum
            // of the old set acknowledged, a quorum of the new set includes
            // a holder of it. Two members at once can split them.
            let changed = sorted
                .iter()
                .filter(|node| !current.members.contains(node))
                .count()
                + current
                    .members
                    .iter()
                    .filter(|node| !sorted.contains(node))
                    .count();
            if changed != 1 {
                return reject(MetadataError::invalid_transition(format!(
                    "a replica set changes by one member at a time; this change adds or \
                     removes {changed}"
                )));
            }
            // ...and only once the range has been led under the current set
            // with its whole log on a majority of it: until then, records
            // acknowledged under the set before it may sit on that older
            // set's majority alone, which the next set need not intersect.
            if !self.established_under(topic_uuid, range_uuid, current) {
                return reject(MetadataError::invalid_transition(format!(
                    "the range has not been led under the current replica set (recorded at \
                     fencing epoch {}) with its leader's whole log on a majority of it; wait \
                     for a promotion under it, and if one was established while its leader \
                     was ahead of the replicas, restart that leader once it has caught them \
                     up so the next promotion proves it, then retry",
                    current.recorded_at_epoch
                )));
            }
        }
        // The lease is cleared, as a release clears it: the range is re-won,
        // and the winner promotes under the set recorded here.
        let Some(MetaValue::Range(range)) = self.records.get_mut(&range_key) else {
            unreachable!("the range was read above and apply is single-threaded");
        };
        if range.lease.take().is_some() {
            range.generation += 1;
        }
        // A member that leaves takes its position with it. If it comes back it is
        // a new member, whose disk may be a new one, and what it confirmed once
        // says nothing about it. The mark stays: it is the range's, and the new
        // set holds what the old one acknowledged. A renewal of the old leader
        // that is still under way finds no lease, so it cannot put the position
        // back.
        if let Some(MetaValue::RangeReplicaPositions(record)) = self.records.get_mut(
            &MetaKey::RangeReplicaPositions {
                topic_uuid,
                range_uuid,
            }
            .encode(),
        ) {
            record
                .positions
                .retain(|position| sorted.contains(&position.node_uuid));
        }
        let generation = actual_generation + 1;
        self.records.insert(
            MetaKey::RangeReplicaSet {
                topic_uuid,
                range_uuid,
            }
            .encode(),
            MetaValue::RangeReplicaSet(RangeReplicaSetRecord {
                generation,
                members: sorted,
                recorded_at_epoch: fencing_epoch,
            }),
        );
        MetadataResponse::Ack { generation }
    }

    /// Whether the range has been led under `set` with its WHOLE log on a
    /// majority of `set` - the condition for the set to be replaced.
    ///
    /// Read from a promotion's evidence rather than trusted to the reporter:
    /// an Established transition at an epoch above the one `set` was
    /// recorded at, in which a majority of `set`'s members answered the
    /// fence at or above the holder's own offset. Why the holder's offset and
    /// not the boundary: promotion truncates nothing, and the election
    /// restriction makes the holder hold every record acknowledged under the
    /// set BEFORE this one - one member away, so their majorities intersect -
    /// but until its marker is proven, the part of its log above the boundary
    /// may sit on that older set's majority alone. The next set is one member
    /// away from `set`, not from the one before it, so only a log already on
    /// a majority of `set` is safe to carry into it. And because the evidence
    /// is checked here, a data node that predates the recorded set - and
    /// counted whatever it was configured with - cannot vouch for a set it
    /// never counted. A standalone promotion (no quorum) counts only for a
    /// set of its holder alone. Transition keys end in the big-endian epoch,
    /// so a range's chain is one contiguous key range.
    fn established_under(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        set: &RangeReplicaSetRecord,
    ) -> bool {
        let Some(from) = set.recorded_at_epoch.checked_add(1) else {
            return false;
        };
        let majority = set.members.len() / 2 + 1;
        let start = MetaKey::RangeTransition {
            topic_uuid,
            range_uuid,
            fencing_epoch: from,
        }
        .encode();
        let end = MetaKey::RangeTransition {
            topic_uuid,
            range_uuid,
            fencing_epoch: u64::MAX,
        }
        .encode();
        self.records.range(start..=end).any(|(_, value)| {
            let MetaValue::RangeTransition(RangeTransitionRecord {
                holder_to,
                outcome:
                    TransitionOutcome::Reported {
                        outcome: crate::command::PromotionOutcome::Established { quorum, .. },
                        ..
                    },
                ..
            }) = value
            else {
                return false;
            };
            if quorum.is_empty() {
                return set.members.as_slice() == [*holder_to];
            }
            // The leader is one of the set it led under (review): a holder
            // outside it was not configured with this set, whatever the
            // offsets say.
            if !set.members.contains(holder_to) {
                return false;
            }
            // ONLY ANSWERS WHOSE LINEAGE WAS PROVEN COUNT (#577). An offset
            // is a count of records, not an identity: a replica whose
            // history could not be compared with the holder's answered with
            // a number that says nothing about whether it holds the
            // holder's log, and counting it here would let the set change
            // while that log is on a minority of the set. A record written
            // before verdicts existed carries none and is judged as it
            // always was (`QuorumAnswer::counts`).
            let Some(own) = quorum
                .iter()
                .find(|answer| answer.node_uuid == *holder_to && answer.counts())
                .map(|answer| answer.offset)
            else {
                return false;
            };
            let holding = set
                .members
                .iter()
                .filter(|member| {
                    quorum.iter().any(|answer| {
                        answer.node_uuid == **member && answer.counts() && answer.offset >= own
                    })
                })
                .count();
            holding >= majority
        })
    }

    /// A raise above this build's level is rejected here, but the durable
    /// store never lets one reach this point: `MetaStorage` refuses a log
    /// entry that raises above [`crate::command::SUPPORTED_FEATURE_LEVEL`]
    /// before it applies (a rejection would leave this voter at a level the
    /// other voters are not at, and the directory would still open). The
    /// rejection stays for callers that apply to a bare state machine.
    fn set_feature_level(&mut self, requested: u32) -> MetadataResponse {
        self.raise_feature_level(requested, crate::command::SUPPORTED_FEATURE_LEVEL)
    }

    /// [`Self::set_feature_level`] for a build that supports `supported`:
    /// separate so the data-node gate (#634), which only a level above this
    /// release's can exercise, is tested as the release that adds one will
    /// run it.
    fn raise_feature_level(&mut self, requested: u32, supported: u32) -> MetadataResponse {
        if requested > supported {
            return reject(MetadataError::invalid_transition(format!(
                "feature level {requested} is newer than this release supports ({supported})"
            )));
        }
        let current = self.feature_level();
        // Monotonic: never a downgrade. A level at or below the current one
        // is already in force - an idempotent Ack, so a retried enable is
        // not an error.
        if requested > current {
            // Not before every live range member reports it (#634). Judged
            // HERE as well as by the CLI that proposed it: a node that became
            // a member, or reported, between the CLI's read and this apply is
            // judged too, because this is the one place nothing can change
            // underneath the decision. Deterministic, since every voter that
            // accepts a level above the report level runs this check (an
            // older release refuses the level outright, above).
            let blockers = if requested > NODE_VERSION_REPORTS_FEATURE_LEVEL {
                self.cluster_versions().blockers(requested)
            } else {
                Vec::new()
            };
            if !blockers.is_empty() {
                return reject(MetadataError::invalid_transition(
                    crate::versions::describe_blockers(requested, &blockers),
                ));
            }
            self.records.insert(
                MetaKey::ClusterConfig.encode(),
                MetaValue::ClusterConfig(ClusterConfigRecord {
                    feature_level: requested,
                }),
            );
            if current < TRANSITION_FOLDING_FEATURE_LEVEL
                && requested >= TRANSITION_FOLDING_FEATURE_LEVEL
            {
                self.fold_every_old_transition();
            }
        }
        MetadataResponse::Ack {
            generation: u64::from(self.feature_level()),
        }
    }

    /// Record what a data node runs (#634), replacing its previous report.
    ///
    /// Only a REGISTERED node's report is kept. A node metadata has no record
    /// of could not be marked dead, so a report from one that then vanished
    /// would hold every later raise back with nothing an operator could do.
    /// Answers with the cluster's feature level as the generation, so the
    /// reporter learns the level in force from the same round trip.
    fn report_node_version(
        &mut self,
        node_uuid: Uuid,
        release: &str,
        max_replica_protocol: u16,
        supported_feature_level: u32,
    ) -> MetadataResponse {
        if release.is_empty() || release.len() > MAX_RELEASE_BYTES {
            return reject(MetadataError::limit(format!(
                "a release must be 1..={MAX_RELEASE_BYTES} bytes, got {}",
                release.len()
            )));
        }
        // A node that implements less than the level that lets it report
        // could not have sent this; a protocol of 0 is no protocol.
        if supported_feature_level < NODE_VERSION_REPORTS_FEATURE_LEVEL || max_replica_protocol == 0
        {
            return reject(MetadataError::invalid_transition(format!(
                "a version report needs a supported level of at least \
                 {NODE_VERSION_REPORTS_FEATURE_LEVEL} and a replica protocol above 0, got level \
                 {supported_feature_level} and protocol {max_replica_protocol}"
            )));
        }
        if !matches!(
            self.record(&MetaKey::Node { node_uuid }),
            Some(MetaValue::Node(_))
        ) {
            return reject(MetadataError::NotFound);
        }
        self.records.insert(
            MetaKey::NodeVersion { node_uuid }.encode(),
            MetaValue::NodeVersion(NodeVersionRecord {
                release: release.to_owned(),
                max_replica_protocol,
                supported_feature_level,
            }),
        );
        MetadataResponse::Ack {
            generation: u64::from(self.feature_level()),
        }
    }

    /// Every registered node, whether metadata can name it as a range
    /// member, and what it last reported (#634): what a feature raise is
    /// judged on.
    ///
    /// A range member is a node holding a range's lease or named in a
    /// range's recorded replica set. Walks only the four categories that
    /// say so - nodes, ranges, recorded sets, reports - never the segments,
    /// cursors and transitions beside them: the caller holds the store lock
    /// that apply also takes (review).
    pub fn cluster_versions(&self) -> ClusterVersions {
        let mut members = std::collections::BTreeSet::new();
        let mut nodes = Vec::new();
        let mut reports = BTreeMap::new();
        let nil = Uuid::nil();
        let prefixes = [
            MetaKey::Node { node_uuid: nil },
            MetaKey::Range {
                topic_uuid: nil,
                range_uuid: nil,
            },
            MetaKey::RangeReplicaSet {
                topic_uuid: nil,
                range_uuid: nil,
            },
            MetaKey::NodeVersion { node_uuid: nil },
        ]
        .map(|key| key.encode()[..3].to_vec());
        let records = prefixes.iter().flat_map(|prefix| {
            self.records
                .range(prefix.clone()..)
                .take_while(move |(key, _)| key.starts_with(prefix))
        });
        for (key, value) in records {
            match value {
                MetaValue::Range(range) => {
                    if let Some(lease) = &range.lease {
                        members.insert(lease.holder_node_uuid);
                    }
                }
                MetaValue::RangeReplicaSet(set) => members.extend(set.members.iter().copied()),
                MetaValue::Node(node) => {
                    if let Ok(MetaKey::Node { node_uuid }) = MetaKey::decode(key) {
                        nodes.push((node_uuid, node.state));
                    }
                }
                MetaValue::NodeVersion(report) => {
                    if let Ok(MetaKey::NodeVersion { node_uuid }) = MetaKey::decode(key) {
                        reports.insert(node_uuid, report.clone());
                    }
                }
                _ => {}
            }
        }
        ClusterVersions {
            feature_level: self.feature_level(),
            nodes: nodes
                .into_iter()
                .map(|(node_uuid, state)| NodeVersionEntry {
                    node_uuid,
                    state,
                    range_member: members.contains(&node_uuid),
                    report: reports.remove(&node_uuid),
                })
                .collect(),
        }
    }

    /// Look up a record by typed key.
    pub fn record(&self, key: &MetaKey) -> Option<&MetaValue> {
        self.records.get(&key.encode())
    }

    /// Every durable consumer-group cursor, for observability (#571): at
    /// most `limit` of them, in key order, and whether there were more. Group
    /// cursor keys are contiguous (shard, category, then group, topic and
    /// range), so this walks the cursors and nothing else - and stops one
    /// past the limit: the caller holds the store lock, and counting every
    /// remaining cursor would make a scrape hold it for as long as the
    /// whole set takes to walk (review of #574).
    pub fn group_cursor_positions(&self, limit: usize) -> (Vec<GroupCursorPosition>, bool) {
        let prefix = MetaKey::GroupCursor {
            group_uuid: Uuid::nil(),
            topic_uuid: Uuid::nil(),
            range_uuid: Uuid::nil(),
        }
        .encode()[..3]
            .to_vec();
        let mut positions = Vec::new();
        for (key, value) in self
            .records
            .range(prefix.clone()..)
            .take_while(|(key, _)| key.starts_with(&prefix))
        {
            let (
                Ok(MetaKey::GroupCursor {
                    group_uuid,
                    topic_uuid,
                    range_uuid,
                }),
                MetaValue::GroupCursor(cursor),
            ) = (MetaKey::decode(key), value)
            else {
                continue;
            };
            if positions.len() >= limit {
                return (positions, true);
            }
            let topic_name = match self.record(&MetaKey::Topic { topic_uuid }) {
                Some(MetaValue::Topic(topic)) => Some(topic.name.clone()),
                _ => None,
            };
            let group_name = match self.record(&MetaKey::Group { group_uuid }) {
                Some(MetaValue::Group(group)) => Some(group.name.clone()),
                _ => None,
            };
            positions.push(GroupCursorPosition {
                topic_uuid,
                topic_name,
                range_uuid,
                group_uuid,
                group_name,
                record_offset: cursor.record_offset,
            });
        }
        (positions, false)
    }

    pub fn record_count(&self) -> usize {
        self.records.len()
    }

    pub fn dedup_len(&self) -> usize {
        self.dedup_order.len()
    }

    /// Whether `request_id` is in the dedup table: a command with this id was
    /// applied and its response is still remembered, so applying it again
    /// returns that response rather than doing anything.
    pub fn has_applied_request(&self, request_id: Uuid) -> bool {
        self.dedup_responses.contains_key(&request_id)
    }

    /// The response a request with this id was applied with, while the
    /// dedup table still remembers it.
    pub fn applied_response(&self, request_id: Uuid) -> Option<&MetadataResponse> {
        self.dedup_responses.get(&request_id)
    }

    /// Apply one command at `apply_index`. Pure and deterministic: identical
    /// (state, index, command) triples always produce identical responses
    /// and identical successor states on every replica.
    pub fn apply(&mut self, apply_index: u64, command: &MetadataCommand) -> MetadataResponse {
        let request_id = command.envelope().request_id;
        if let Some(original) = self.dedup_responses.get(&request_id) {
            // A membership change runs outside the state machine, so a
            // repeated intent is not harmless the way a repeated command is:
            // the leader starts the change on this answer. It is answered as
            // a retry only when it is one, and rejected otherwise (review of
            // #1014). A rejection is not remembered: the id keeps its answer.
            if let MetadataCommand::Attributed {
                attribution,
                subject,
            } = command
            {
                if let MetadataCommand::MembershipIntent { change, .. } = &**subject {
                    if let Some(Err(why)) =
                        self.membership_intent_retry(request_id, &attribution.actor, change)
                    {
                        return MetadataResponse::Rejected(MetadataError::invalid_transition(why));
                    }
                }
            }
            return original.clone();
        }
        let response = match command {
            // The subject is applied exactly as it would be bare, and then
            // who asked is recorded. A retry that hit the dedup table above
            // returned before this point: it records nothing, so a retry,
            // even one from another identity, never rewrites who acted.
            // A membership intent (#706, level 10) changes nothing but the
            // tail: the membership entry the leader commits after it is the
            // change. Answered with the index it was recorded at.
            MetadataCommand::Attributed {
                attribution,
                subject,
            } if matches!(**subject, MetadataCommand::MembershipIntent { .. }) => {
                let response = MetadataResponse::Ack {
                    generation: apply_index,
                };
                self.record_attribution(apply_index, attribution, subject, &response);
                response
            }
            MetadataCommand::Attributed {
                attribution,
                subject,
            } => {
                let response = self.apply_inner(apply_index, subject);
                self.record_attribution(apply_index, attribution, subject, &response);
                response
            }
            _ => self.apply_inner(apply_index, command),
        };
        self.remember(request_id, response.clone());
        response
    }

    /// Whether `actor` asking for `change` under `request_id` repeats the
    /// membership intent recorded under that id (#706, level 10). `None` when
    /// the id is unused as far as this state knows; the index the intent is
    /// recorded at when this is a retry of it; otherwise why it is not one.
    ///
    /// The dedup table is keyed by request id alone, and the change itself
    /// runs outside the state machine: a leader that took any answer for a
    /// used id as "recorded" would run a change the tail attributes to
    /// someone else, or to nobody. So a retry has the recorded actor and the
    /// recorded change, and no intent was recorded after it: re-running an
    /// older change would leave the newest intent naming voters that are no
    /// longer the ones in force (review of #1014).
    ///
    /// A function of the replicated state, so apply judges by it, and the
    /// leader judges by it first to refuse before anything is proposed. The
    /// refusal names no other actor. It must fit an error's bounded detail.
    pub fn membership_intent_retry(
        &self,
        request_id: Uuid,
        actor: &crate::command::CommandActor,
        change: &crate::command::MembershipChange,
    ) -> Option<Result<u64, String>> {
        let answered = self.dedup_responses.get(&request_id)?;
        let recorded = match answered {
            MetadataResponse::Ack { generation } => self
                .records
                .get(
                    &MetaKey::AuditEntry {
                        apply_index: *generation,
                    }
                    .encode(),
                )
                .and_then(|value| match value {
                    MetaValue::AuditEntry(entry)
                        if entry.request_id == request_id
                            && matches!(entry.subject, AuditSubject::MembershipIntent { .. }) =>
                    {
                        Some((*generation, entry))
                    }
                    _ => None,
                }),
            _ => None,
        };
        let Some((index, entry)) = recorded else {
            return Some(Err(format!(
                "request {request_id} was already used, and the audit tail holds no membership \
                 change under it: it was another command, or its entry has left the tail. Send a \
                 new request id"
            )));
        };
        if entry.attribution.actor != *actor {
            return Some(Err(format!(
                "request {request_id} already recorded another caller's membership change at log \
                 index {index}. Send a new request id"
            )));
        }
        // The digest is over the whole intent, envelope included, so it is
        // rebuilt with the recorded envelope (a retry stamps its own time).
        let asked = MetadataCommand::MembershipIntent {
            env: crate::command::CommandEnvelope {
                request_id,
                issued_at_ms: entry.issued_at_ms,
            },
            change: change.clone(),
        };
        if attributed_subject(&asked) != Some((entry.subject, entry.subject_digest)) {
            return Some(Err(format!(
                "request {request_id} already recorded a different membership change at log index \
                 {index}. Send a new request id"
            )));
        }
        if self
            .audit_tail_after(index)
            .any(|(_, later)| matches!(later.subject, AuditSubject::MembershipIntent { .. }))
        {
            return Some(Err(format!(
                "request {request_id} was recorded at log index {index}, and another membership \
                 change was asked for after it. Send a new request id"
            )));
        }
        Some(Ok(index))
    }

    /// What the entry holding `command` at `index` was answered, for its
    /// applied record written again from the log: the dedup table's answer,
    /// or `None` when that is not known to be this entry's.
    ///
    /// A membership intent's own answer is its own index. Any other answer
    /// is the first use of the request id, and whether this entry was a
    /// retry or a refused reuse depended on the state it was applied to,
    /// which has moved on: a refusal must never be written again as a
    /// success (review of #1014).
    pub fn replayed_response(
        &self,
        index: u64,
        command: &MetadataCommand,
    ) -> Option<&MetadataResponse> {
        let answer = self.applied_response(command.envelope().request_id)?;
        let intent = matches!(command.subject(), MetadataCommand::MembershipIntent { .. });
        if intent && *answer != (MetadataResponse::Ack { generation: index }) {
            return None;
        }
        Some(answer)
    }

    /// The tail of attributed commands, oldest first (#706): at most
    /// [`AUDIT_TAIL_ENTRIES`] entries, each with the apply index it was
    /// recorded at.
    pub fn audit_tail(&self) -> impl Iterator<Item = (u64, &AuditEntryRecord)> {
        self.records
            .range(
                MetaKey::AuditEntry { apply_index: 0 }.encode()..=MetaKey::AuditEntry {
                    apply_index: u64::MAX,
                }
                .encode(),
            )
            .filter_map(|(key, value)| match (MetaKey::decode(key), value) {
                (Ok(MetaKey::AuditEntry { apply_index }), MetaValue::AuditEntry(entry)) => {
                    Some((apply_index, entry))
                }
                _ => None,
            })
    }

    /// The tail's entries recorded above `after_index`, oldest first (#706):
    /// what the audit-tail read pages through. Starts at the key, so a page
    /// near the top of the tail does not walk the entries below it.
    pub fn audit_tail_after(
        &self,
        after_index: u64,
    ) -> impl Iterator<Item = (u64, &AuditEntryRecord)> {
        // Above u64::MAX there is nothing: an empty range, not a wrap to 0.
        let low = after_index
            .checked_add(1)
            .map(|apply_index| MetaKey::AuditEntry { apply_index }.encode());
        let high = MetaKey::AuditEntry {
            apply_index: u64::MAX,
        }
        .encode();
        low.into_iter()
            .flat_map(move |low| self.records.range(low..=high.clone()))
            .filter_map(|(key, value)| match (MetaKey::decode(key), value) {
                (Ok(MetaKey::AuditEntry { apply_index }), MetaValue::AuditEntry(entry)) => {
                    Some((apply_index, entry))
                }
                _ => None,
            })
    }

    fn record_attribution(
        &mut self,
        apply_index: u64,
        attribution: &Attribution,
        subject: &MetadataCommand,
        response: &MetadataResponse,
    ) {
        // Apply records what a log can hold; a command that cannot encode
        // never reached one.
        let Some((what, subject_digest)) = attributed_subject(subject) else {
            return;
        };
        let outcome = match (what, response) {
            (AuditSubject::MembershipIntent { .. }, _) => AttributedOutcome::Recorded,
            (_, MetadataResponse::Rejected(error)) => AttributedOutcome::Rejected {
                error_kind: error.wire_kind(),
            },
            _ => AttributedOutcome::Applied,
        };
        self.records.insert(
            MetaKey::AuditEntry { apply_index }.encode(),
            MetaValue::AuditEntry(AuditEntryRecord {
                request_id: subject.envelope().request_id,
                issued_at_ms: subject.envelope().issued_at_ms,
                attribution: attribution.clone(),
                subject: what,
                subject_digest,
                outcome,
            }),
        );
        let low = MetaKey::AuditEntry { apply_index: 0 }.encode();
        let high = MetaKey::AuditEntry {
            apply_index: u64::MAX,
        }
        .encode();
        let held = self.records.range(low.clone()..=high.clone()).count();
        if held > AUDIT_TAIL_ENTRIES {
            let evicted: Vec<Vec<u8>> = self
                .records
                .range(low..=high)
                .take(held - AUDIT_TAIL_ENTRIES)
                .map(|(key, _)| key.clone())
                .collect();
            for key in evicted {
                self.records.remove(&key);
            }
        }
    }

    fn remember(&mut self, request_id: Uuid, response: MetadataResponse) {
        if self.dedup_order.len() == DEDUP_CAPACITY {
            if let Some(evicted) = self.dedup_order.pop_front() {
                self.dedup_responses.remove(&evicted);
            }
        }
        self.dedup_order.push_back(request_id);
        self.dedup_responses.insert(request_id, response);
    }

    fn apply_inner(&mut self, apply_index: u64, command: &MetadataCommand) -> MetadataResponse {
        // Check order is fixed and part of the contract: existence, then
        // epoch fencing, then generation CAS, then semantic guards.
        match command {
            MetadataCommand::RegisterNode {
                node_uuid,
                addr,
                expected_generation,
                ..
            } => self.register_node(*node_uuid, addr, *expected_generation),
            MetadataCommand::SetNodeState {
                node_uuid,
                state,
                expected_generation,
                ..
            } => self.set_node_state(*node_uuid, *state, *expected_generation),
            MetadataCommand::CreateTopic {
                name,
                topic_uuid,
                root_range_uuid,
                ..
            } => self.create_topic(name, *topic_uuid, *root_range_uuid),
            MetadataCommand::GrantRangeLease {
                env,
                topic_uuid,
                range_uuid,
                holder_node_uuid,
                expected_range_generation,
            } => self.grant_range_lease(
                apply_index,
                env.issued_at_ms,
                *topic_uuid,
                *range_uuid,
                *holder_node_uuid,
                *expected_range_generation,
            ),
            MetadataCommand::ReportPromotionOutcome {
                env,
                topic_uuid,
                range_uuid,
                holder_node_uuid,
                fencing_epoch,
                outcome,
            } => self.report_promotion_outcome(
                apply_index,
                env.issued_at_ms,
                *topic_uuid,
                *range_uuid,
                *holder_node_uuid,
                *fencing_epoch,
                outcome,
            ),
            MetadataCommand::AcquireRangeLease {
                env,
                topic_uuid,
                range_uuid,
                holder_node_uuid,
                expected_range_generation,
                lease_duration_ms,
            } => self.acquire_range_lease(
                apply_index,
                env.issued_at_ms,
                *topic_uuid,
                *range_uuid,
                *holder_node_uuid,
                *expected_range_generation,
                *lease_duration_ms,
            ),
            MetadataCommand::RenewRangeLease {
                env,
                topic_uuid,
                range_uuid,
                holder_node_uuid,
                expected_fencing_epoch,
                lease_duration_ms,
            } => self.renew_range_lease(
                env.issued_at_ms,
                *topic_uuid,
                *range_uuid,
                *holder_node_uuid,
                *expected_fencing_epoch,
                *lease_duration_ms,
                None,
            ),
            MetadataCommand::RenewRangeLeaseWithPositions {
                env,
                topic_uuid,
                range_uuid,
                holder_node_uuid,
                expected_fencing_epoch,
                lease_duration_ms,
                holder_log_end,
                mark,
                followers,
            } => self.renew_range_lease(
                env.issued_at_ms,
                *topic_uuid,
                *range_uuid,
                *holder_node_uuid,
                *expected_fencing_epoch,
                *lease_duration_ms,
                Some(PositionReport {
                    holder_node_uuid: *holder_node_uuid,
                    fencing_epoch: *expected_fencing_epoch,
                    issued_at_ms: env.issued_at_ms,
                    holder_log_end: *holder_log_end,
                    mark: *mark,
                    followers,
                }),
            ),
            MetadataCommand::ReleaseRangeLease {
                topic_uuid,
                range_uuid,
                expected_fencing_epoch,
                ..
            } => self.release_range_lease(*topic_uuid, *range_uuid, None, *expected_fencing_epoch),
            MetadataCommand::ReleaseRangeLeaseAsHolder {
                topic_uuid,
                range_uuid,
                holder_node_uuid,
                expected_fencing_epoch,
                ..
            } => self.release_range_lease(
                *topic_uuid,
                *range_uuid,
                Some(*holder_node_uuid),
                *expected_fencing_epoch,
            ),
            MetadataCommand::SetFeatureLevel { feature_level, .. } => {
                self.set_feature_level(*feature_level)
            }
            MetadataCommand::ReportNodeVersion {
                node_uuid,
                release,
                max_replica_protocol,
                supported_feature_level,
                ..
            } => self.report_node_version(
                *node_uuid,
                release,
                *max_replica_protocol,
                *supported_feature_level,
            ),
            MetadataCommand::SetRangeReplicaSet {
                topic_uuid,
                range_uuid,
                members,
                expected_generation,
                ..
            } => {
                self.set_range_replica_set(*topic_uuid, *range_uuid, members, *expected_generation)
            }
            // Reached only by an attribution inside an attribution, which no
            // log holds (the codec refuses it) and `apply` never builds.
            MetadataCommand::Attributed { .. } => reject(MetadataError::invalid_transition(
                "an attributed command cannot carry an attributed command",
            )),
            // A bare intent: no log holds one (it has no encoding of its
            // own), and `apply` handles the attributed one before here.
            MetadataCommand::MembershipIntent { .. } => reject(MetadataError::invalid_transition(
                "a membership intent is applied only as the subject of an attributed entry",
            )),
            MetadataCommand::AttestUnprovenPromotion {
                env,
                topic_uuid,
                range_uuid,
                replica_node_uuid,
                operator,
            } => self.attest_unproven_promotion(
                env.request_id,
                env.issued_at_ms,
                *topic_uuid,
                *range_uuid,
                *replica_node_uuid,
                operator,
                None,
            ),
            MetadataCommand::AcceptLostRecords {
                env,
                topic_uuid,
                range_uuid,
                replica_node_uuid,
                operator,
                accepted_mark,
            } => self.attest_unproven_promotion(
                env.request_id,
                env.issued_at_ms,
                *topic_uuid,
                *range_uuid,
                *replica_node_uuid,
                operator,
                Some(*accepted_mark),
            ),
            MetadataCommand::SplitRange {
                env,
                topic_uuid,
                parent_range_uuid,
                left_range_uuid,
                right_range_uuid,
                transition_id,
                barrier_offset,
                expected_range_generation,
                holder_node_uuid,
                fencing_epoch,
            } => self.split_range(SplitRangeArgs {
                issued_at_ms: env.issued_at_ms,
                topic_uuid: *topic_uuid,
                parent_range_uuid: *parent_range_uuid,
                left_range_uuid: *left_range_uuid,
                right_range_uuid: *right_range_uuid,
                transition_id: *transition_id,
                barrier_offset: *barrier_offset,
                expected_range_generation: *expected_range_generation,
                holder_node_uuid: *holder_node_uuid,
                fencing_epoch: *fencing_epoch,
            }),
            MetadataCommand::RegisterSealedSegment {
                topic_uuid,
                range_uuid,
                segment_uuid,
                segment_generation,
                base_offset,
                next_offset,
                content_root,
                sealed_by_epoch,
                expected_range_generation,
                ..
            } => self.register_sealed_segment(
                *topic_uuid,
                *range_uuid,
                *segment_uuid,
                *segment_generation,
                *base_offset,
                *next_offset,
                *content_root,
                *sealed_by_epoch,
                *expected_range_generation,
            ),
            MetadataCommand::MarkSegmentVerified {
                topic_uuid,
                range_uuid,
                segment_uuid,
                content_root,
                expected_generation,
                ..
            } => self.mark_segment_verified(
                *topic_uuid,
                *range_uuid,
                *segment_uuid,
                *content_root,
                *expected_generation,
            ),
            MetadataCommand::PutKeyRecord {
                key_uuid,
                scheme,
                public_material_digest,
                ..
            } => self.put_key_record(*key_uuid, *scheme, *public_material_digest),
            MetadataCommand::CreateConsumerGroup {
                name, group_uuid, ..
            } => self.create_consumer_group(name, *group_uuid),
            MetadataCommand::JoinConsumerGroup {
                group_uuid,
                member_uuid,
                expected_group_generation,
                ..
            } => self.join_consumer_group(
                apply_index,
                *group_uuid,
                *member_uuid,
                *expected_group_generation,
            ),
            MetadataCommand::LeaveConsumerGroup {
                group_uuid,
                member_uuid,
                expected_member_generation,
                ..
            } => self.leave_consumer_group(*group_uuid, *member_uuid, *expected_member_generation),
            MetadataCommand::AssignMemberRanges {
                group_uuid,
                member_uuid,
                ranges,
                expected_member_generation,
                ..
            } => self.assign_member_ranges(
                *group_uuid,
                *member_uuid,
                ranges,
                *expected_member_generation,
            ),
            MetadataCommand::CommitGroupCursor {
                group_uuid,
                member_uuid,
                topic_uuid,
                range_uuid,
                topic_epoch,
                range_generation,
                segment_uuid,
                segment_generation,
                segment_root,
                record_offset,
                record_index,
                lineage_transition_id,
                expected_checkpoint_generation,
                ..
            } => self.commit_group_cursor(CommitCursorArgs {
                group_uuid: *group_uuid,
                member_uuid: *member_uuid,
                topic_uuid: *topic_uuid,
                range_uuid: *range_uuid,
                topic_epoch: *topic_epoch,
                range_generation: *range_generation,
                segment_uuid: *segment_uuid,
                segment_generation: *segment_generation,
                segment_root: *segment_root,
                record_offset: *record_offset,
                record_index: *record_index,
                lineage_transition_id: *lineage_transition_id,
                expected_checkpoint_generation: *expected_checkpoint_generation,
            }),
            MetadataCommand::EnsureGroupMemberForRange {
                name,
                group_uuid,
                member_uuid,
                topic_uuid,
                range_uuid,
                holder_node_uuid,
                fencing_epoch,
                ..
            } => {
                if let Some(refusal) = self.not_the_leaseholder(
                    *topic_uuid,
                    *range_uuid,
                    *holder_node_uuid,
                    *fencing_epoch,
                ) {
                    return refusal;
                }
                self.ensure_group_member_for_range(
                    apply_index,
                    name,
                    *group_uuid,
                    *member_uuid,
                    *topic_uuid,
                    *range_uuid,
                )
            }
            MetadataCommand::CommitGroupCursorFenced {
                group_uuid,
                member_uuid,
                topic_uuid,
                range_uuid,
                topic_epoch,
                range_generation,
                segment_uuid,
                segment_generation,
                segment_root,
                record_offset,
                record_index,
                lineage_transition_id,
                expected_checkpoint_generation,
                holder_node_uuid,
                fencing_epoch,
                ..
            } => {
                if let Some(refusal) = self.not_the_leaseholder(
                    *topic_uuid,
                    *range_uuid,
                    *holder_node_uuid,
                    *fencing_epoch,
                ) {
                    return refusal;
                }
                self.commit_group_cursor(CommitCursorArgs {
                    group_uuid: *group_uuid,
                    member_uuid: *member_uuid,
                    topic_uuid: *topic_uuid,
                    range_uuid: *range_uuid,
                    topic_epoch: *topic_epoch,
                    range_generation: *range_generation,
                    segment_uuid: *segment_uuid,
                    segment_generation: *segment_generation,
                    segment_root: *segment_root,
                    record_offset: *record_offset,
                    record_index: *record_index,
                    lineage_transition_id: *lineage_transition_id,
                    expected_checkpoint_generation: *expected_checkpoint_generation,
                })
            }
            MetadataCommand::EnsureGroupMemberCoordinated {
                name,
                group_uuid,
                member_uuid,
                topic_uuid,
                range_uuid,
                coordinator_topic_uuid,
                coordinator_range_uuid,
                holder_node_uuid,
                fencing_epoch,
                ..
            } => {
                // The lease the coordinator DOES hold (#457 slice 4). It
                // leads `coordinator_range_uuid` under its own
                // `coordinator_topic_uuid`, and is registering a member
                // against `range_uuid`, a partition it never leads. The pair
                // is carried whole because a Kafka partition is a range under
                // a topic of its own: the coordinator's lease is not found
                // under the topic the cursor lands on.
                if let Some(refusal) = self.not_the_leaseholder(
                    *coordinator_topic_uuid,
                    *coordinator_range_uuid,
                    *holder_node_uuid,
                    *fencing_epoch,
                ) {
                    return refusal;
                }
                self.ensure_group_member_for_range(
                    apply_index,
                    name,
                    *group_uuid,
                    *member_uuid,
                    *topic_uuid,
                    *range_uuid,
                )
            }
            MetadataCommand::CommitGroupCursorCoordinated {
                group_uuid,
                member_uuid,
                topic_uuid,
                range_uuid,
                coordinator_topic_uuid,
                coordinator_range_uuid,
                topic_epoch,
                range_generation,
                segment_uuid,
                segment_generation,
                segment_root,
                record_offset,
                record_index,
                lineage_transition_id,
                expected_checkpoint_generation,
                holder_node_uuid,
                fencing_epoch,
                ..
            } => {
                if let Some(refusal) = self.not_the_leaseholder(
                    *coordinator_topic_uuid,
                    *coordinator_range_uuid,
                    *holder_node_uuid,
                    *fencing_epoch,
                ) {
                    return refusal;
                }
                // Everything past the fence is the ordinary commit: the
                // cursor is still bound to the TARGET range's lineage and
                // still moves under the same compare-and-set, so a
                // coordinator holding a stale view of a partition it does not
                // lead is refused by the lineage, exactly as its leader would
                // have been.
                self.commit_group_cursor(CommitCursorArgs {
                    group_uuid: *group_uuid,
                    member_uuid: *member_uuid,
                    topic_uuid: *topic_uuid,
                    range_uuid: *range_uuid,
                    topic_epoch: *topic_epoch,
                    range_generation: *range_generation,
                    segment_uuid: *segment_uuid,
                    segment_generation: *segment_generation,
                    segment_root: *segment_root,
                    record_offset: *record_offset,
                    record_index: *record_index,
                    lineage_transition_id: *lineage_transition_id,
                    expected_checkpoint_generation: *expected_checkpoint_generation,
                })
            }
            MetadataCommand::HeartbeatMember {
                group_uuid,
                member_uuid,
                ..
            } => self.heartbeat_member(apply_index, *group_uuid, *member_uuid),
            MetadataCommand::ExpireStaleMember {
                group_uuid,
                member_uuid,
                stale_before_apply_index,
                ..
            } => self.expire_stale_member(*group_uuid, *member_uuid, *stale_before_apply_index),
            MetadataCommand::SetNodePlacementAttrs {
                node_uuid,
                failure_domain,
                placement_weight,
                expected_generation,
                ..
            } => self.set_node_placement_attrs(
                *node_uuid,
                failure_domain,
                *placement_weight,
                *expected_generation,
            ),
            MetadataCommand::CommitSegmentPlacement {
                topic_uuid,
                range_uuid,
                segment_uuid,
                replication_factor,
                replica_nodes,
                expected_segment_generation,
                expected_placement_generation,
                ..
            } => self.commit_segment_placement(
                apply_index,
                *topic_uuid,
                *range_uuid,
                *segment_uuid,
                *replication_factor,
                replica_nodes,
                *expected_segment_generation,
                *expected_placement_generation,
            ),
            MetadataCommand::CommitReplacementProof {
                topic_uuid,
                range_uuid,
                segment_uuid,
                expected_segment_generation,
                content_root,
                expected_length_bytes,
                source_node_uuid,
                destination_node_uuid,
                fencing_epoch,
                verification_method,
                verifier_node_uuid,
                verified_term,
                ..
            } => self.commit_replacement_proof(
                apply_index,
                CommitReplacementProofArgs {
                    topic_uuid: *topic_uuid,
                    range_uuid: *range_uuid,
                    segment_uuid: *segment_uuid,
                    expected_segment_generation: *expected_segment_generation,
                    content_root: *content_root,
                    expected_length_bytes: *expected_length_bytes,
                    source_node_uuid: *source_node_uuid,
                    destination_node_uuid: *destination_node_uuid,
                    fencing_epoch: *fencing_epoch,
                    verification_method: *verification_method,
                    verifier_node_uuid: *verifier_node_uuid,
                    verified_term: *verified_term,
                },
            ),
            MetadataCommand::PlanReplicaRetirement {
                topic_uuid,
                range_uuid,
                segment_uuid,
                retiring_node_uuid,
                expected_segment_generation,
                fencing_epoch,
                ..
            } => self.plan_replica_retirement(
                *topic_uuid,
                *range_uuid,
                *segment_uuid,
                *retiring_node_uuid,
                *expected_segment_generation,
                *fencing_epoch,
            ),
            MetadataCommand::ConfirmReplicaRetired {
                topic_uuid,
                range_uuid,
                segment_uuid,
                retiring_node_uuid,
                expected_segment_generation,
                ..
            } => self.confirm_replica_retired(
                apply_index,
                *topic_uuid,
                *range_uuid,
                *segment_uuid,
                *retiring_node_uuid,
                *expected_segment_generation,
            ),
            MetadataCommand::ProposeRebalance {
                topic_uuid,
                range_uuid,
                segment_uuid,
                from_node_uuid,
                to_node_uuid,
                expected_placement_generation,
                ..
            } => self.propose_rebalance(
                apply_index,
                *topic_uuid,
                *range_uuid,
                *segment_uuid,
                *from_node_uuid,
                *to_node_uuid,
                *expected_placement_generation,
            ),
            MetadataCommand::CancelRebalance {
                topic_uuid,
                range_uuid,
                segment_uuid,
                expected_placement_generation,
                ..
            } => self.cancel_rebalance(
                apply_index,
                *topic_uuid,
                *range_uuid,
                *segment_uuid,
                *expected_placement_generation,
            ),
            MetadataCommand::CommitTierEvidence {
                topic_uuid,
                range_uuid,
                segment_uuid,
                expected_segment_generation,
                content_root,
                byte_length,
                backend_id,
                object_uri,
                object_version_id,
                manifest_version_id,
                manifest_core_digest,
                verification_method,
                verifier_node_uuid,
                fencing_epoch,
                verified_term,
                ..
            } => self.commit_tier_evidence(
                apply_index,
                CommitTierEvidenceArgs {
                    topic_uuid: *topic_uuid,
                    range_uuid: *range_uuid,
                    segment_uuid: *segment_uuid,
                    expected_segment_generation: *expected_segment_generation,
                    content_root: *content_root,
                    byte_length: *byte_length,
                    backend_id: backend_id.clone(),
                    object_uri: object_uri.clone(),
                    object_version_id: object_version_id.clone(),
                    manifest_version_id: manifest_version_id.clone(),
                    manifest_core_digest: *manifest_core_digest,
                    verification_method: *verification_method,
                    verifier_node_uuid: *verifier_node_uuid,
                    fencing_epoch: *fencing_epoch,
                    verified_term: *verified_term,
                },
            ),
            MetadataCommand::SetTopicRetentionPolicy {
                topic_uuid,
                unarchived_deletion_allowed,
                expected_generation,
                ..
            } => self.set_topic_retention_policy(
                *topic_uuid,
                *unarchived_deletion_allowed,
                *expected_generation,
            ),
            MetadataCommand::PlanRetention {
                topic_uuid,
                range_uuid,
                segment_uuid,
                expected_segment_generation,
                fencing_epoch,
                ..
            } => self.plan_retention(
                *topic_uuid,
                *range_uuid,
                *segment_uuid,
                *expected_segment_generation,
                *fencing_epoch,
            ),
            MetadataCommand::ConfirmRetentionExpired {
                topic_uuid,
                range_uuid,
                segment_uuid,
                expected_segment_generation,
                ..
            } => self.confirm_retention_expired(
                apply_index,
                *topic_uuid,
                *range_uuid,
                *segment_uuid,
                *expected_segment_generation,
            ),
            MetadataCommand::CancelRetention {
                topic_uuid,
                range_uuid,
                segment_uuid,
                expected_segment_generation,
                ..
            } => self.cancel_retention(
                *topic_uuid,
                *range_uuid,
                *segment_uuid,
                *expected_segment_generation,
            ),
        }
    }

    fn register_node(
        &mut self,
        node_uuid: Uuid,
        addr: &str,
        expected_generation: Option<u64>,
    ) -> MetadataResponse {
        if addr.is_empty() || addr.len() > MAX_NODE_ADDR_BYTES {
            return reject(MetadataError::limit(format!(
                "node address must be 1..={MAX_NODE_ADDR_BYTES} bytes, got {}",
                addr.len()
            )));
        }
        let key = MetaKey::Node { node_uuid }.encode();
        match (self.records.get_mut(&key), expected_generation) {
            (None, None) => {
                self.records.insert(
                    key,
                    MetaValue::Node(NodeRecord {
                        addr: addr.to_owned(),
                        state: NodeState::Active,
                        generation: 0,
                        failure_domain: String::new(),
                        placement_weight: DEFAULT_PLACEMENT_WEIGHT,
                    }),
                );
                MetadataResponse::Ack { generation: 0 }
            }
            (None, Some(_)) => reject(MetadataError::NotFound),
            (Some(_), None) => reject(MetadataError::AlreadyExists),
            (Some(MetaValue::Node(node)), Some(expected)) => {
                if node.generation != expected {
                    return reject(MetadataError::GenerationMismatch {
                        expected,
                        actual: node.generation,
                    });
                }
                node.addr = addr.to_owned();
                node.state = NodeState::Active;
                node.generation += 1;
                MetadataResponse::Ack {
                    generation: node.generation,
                }
            }
            (Some(_), Some(_)) => unreachable!("node keys only ever hold node records"),
        }
    }

    fn set_node_state(
        &mut self,
        node_uuid: Uuid,
        target: NodeState,
        expected_generation: u64,
    ) -> MetadataResponse {
        let key = MetaKey::Node { node_uuid }.encode();
        let Some(MetaValue::Node(node)) = self.records.get_mut(&key) else {
            return reject(MetadataError::NotFound);
        };
        if node.generation != expected_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_generation,
                actual: node.generation,
            });
        }
        // Guarded transitions, vtop-core style: Dead is terminal (rejoining
        // is RegisterNode's CAS path), and same-state writes are rejected so
        // a lost-then-retried command cannot silently burn a generation.
        let allowed = matches!(
            (node.state, target),
            (NodeState::Active, NodeState::Draining)
                | (NodeState::Active, NodeState::Dead)
                | (NodeState::Draining, NodeState::Active)
                | (NodeState::Draining, NodeState::Dead)
        );
        if !allowed {
            return reject(MetadataError::invalid_transition(format!(
                "node state {} -> {} is not allowed",
                node.state, target
            )));
        }
        node.state = target;
        node.generation += 1;
        MetadataResponse::Ack {
            generation: node.generation,
        }
    }

    fn create_topic(
        &mut self,
        name: &str,
        topic_uuid: Uuid,
        root_range_uuid: Uuid,
    ) -> MetadataResponse {
        if validate_topic_name(name).is_err() {
            return reject(MetadataError::limit(format!(
                "topic name must be 1..={} bytes, got {}",
                crate::keys::MAX_TOPIC_NAME_BYTES,
                name.len()
            )));
        }
        let topic_key = MetaKey::Topic { topic_uuid }.encode();
        if self.records.contains_key(&topic_key) {
            return reject(MetadataError::AlreadyExists);
        }
        let range_key = MetaKey::Range {
            topic_uuid,
            range_uuid: root_range_uuid,
        }
        .encode();
        if self.records.contains_key(&range_key) {
            return reject(MetadataError::AlreadyExists);
        }
        // Epoch allocation is the one piece of state the SM computes itself:
        // the highest epoch ever used for this name, plus one. Recreating a
        // name therefore fences every earlier incarnation, which is why the
        // name record survives and is rebound rather than treated as a
        // conflict.
        let name_key = MetaKey::TopicByName {
            name: name.to_owned(),
        }
        .encode();
        let prior_epoch = match self.records.get(&name_key) {
            Some(MetaValue::TopicName(record)) => record.latest_epoch,
            Some(_) => unreachable!("topic-name keys only ever hold name records"),
            None => 0,
        };
        let topic_epoch = prior_epoch + 1;
        self.records.insert(
            name_key,
            MetaValue::TopicName(TopicNameRecord {
                topic_uuid,
                latest_epoch: topic_epoch,
            }),
        );
        self.records.insert(
            topic_key,
            MetaValue::Topic(TopicRecord {
                name: name.to_owned(),
                topic_epoch,
                generation: 0,
            }),
        );
        // The root range covers the full key interval: prefix 0 with 0
        // prefix bits, generation 0, no fencing or lineage history yet.
        self.records.insert(
            range_key,
            MetaValue::Range(RangeRecord {
                generation: 0,
                key_prefix: 0,
                key_prefix_bits: 0,
                fencing_epoch: 0,
                lineage_generation: 0,
                parents: Vec::new(),
                sealed_at: None,
                lease: None,
            }),
        );
        MetadataResponse::TopicCreated {
            topic_uuid,
            topic_epoch,
            root_range_uuid,
        }
    }

    fn grant_range_lease(
        &mut self,
        apply_index: u64,
        now_ms: i64,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        holder_node_uuid: Uuid,
        expected_range_generation: u64,
    ) -> MetadataResponse {
        match self.record(&MetaKey::Node {
            node_uuid: holder_node_uuid,
        }) {
            None => return reject(MetadataError::NotFound),
            Some(MetaValue::Node(node)) => {
                if node.state != NodeState::Active {
                    return reject(MetadataError::invalid_transition(format!(
                        "lease holder {holder_node_uuid} is {}, not active",
                        node.state
                    )));
                }
            }
            Some(_) => unreachable!("node keys only ever hold node records"),
        }
        let range_key = MetaKey::Range {
            topic_uuid,
            range_uuid,
        }
        .encode();
        let Some(MetaValue::Range(range)) = self.records.get_mut(&range_key) else {
            return reject(MetadataError::NotFound);
        };
        if range.generation != expected_range_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_range_generation,
                actual: range.generation,
            });
        }
        // Strict monotonicity is the fencing invariant: a grant always mints
        // a fresh, higher epoch, even when it steals the lease from a live
        // holder.
        let Some(fencing_epoch) = range.fencing_epoch.checked_add(1) else {
            return reject(MetadataError::limit("fencing epoch space is exhausted"));
        };
        let epoch_from = range.fencing_epoch;
        let holder_from = range.lease.as_ref().map(|lease| lease.holder_node_uuid);
        range.fencing_epoch = fencing_epoch;
        range.lease = Some(LeaseRecord {
            holder_node_uuid,
            fencing_epoch,
            granted_apply_index: apply_index,
            // Administrative grants never expire: an operator asked for this
            // holder explicitly, and silently handing the range to an election
            // later would undo their decision.
            expires_at_ms: None,
        });
        range.generation += 1;
        self.mint_transition(
            topic_uuid,
            range_uuid,
            RangeTransitionRecord {
                epoch_from,
                epoch_to: fencing_epoch,
                holder_from,
                holder_to: holder_node_uuid,
                grant: GrantKind::Administrative,
                granted_at_ms: now_ms,
                granted_apply_index: apply_index,
                outcome: TransitionOutcome::Pending,
            },
        );
        MetadataResponse::LeaseGranted { fencing_epoch }
    }

    /// Record the transition an epoch mint IS (#240 item 5), in the same
    /// apply as the mint, so the chain can never have a legitimate gap: an
    /// epoch no record covers means a missing record.
    fn mint_transition(
        &mut self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        transition: RangeTransitionRecord,
    ) {
        let minted = transition.epoch_to;
        self.records.insert(
            transition_key(topic_uuid, range_uuid, minted),
            MetaValue::RangeTransition(transition),
        );
        // One epoch a mint, so one record becomes old with it.
        if self.feature_level() >= TRANSITION_FOLDING_FEATURE_LEVEL {
            if let Some(epoch) = newest_old_epoch(minted) {
                self.fold_transition(topic_uuid, range_uuid, epoch);
            }
        }
    }

    /// Fold the record of `epoch`, which has just become old, into the one
    /// before it (#727). That one already covers every epoch of its run,
    /// because each was folded here in its turn, or at the raise.
    fn fold_transition(&mut self, topic_uuid: Uuid, range_uuid: Uuid, epoch: u64) {
        let key = transition_key(topic_uuid, range_uuid, epoch);
        let Some(MetaValue::RangeTransition(transition)) = self.records.get(&key) else {
            return;
        };
        let first = transition_key(topic_uuid, range_uuid, 0);
        let Some((run_key, MetaValue::RangeTransition(run))) =
            self.records.range(first..key.clone()).next_back()
        else {
            return;
        };
        let Some(folded) = run.folded_with(transition) else {
            return;
        };
        let run_key = run_key.clone();
        self.records.remove(&run_key);
        self.records.insert(key, MetaValue::RangeTransition(folded));
    }

    /// Fold what every range left behind below
    /// [`TRANSITION_FOLDING_FEATURE_LEVEL`] (#727), once, when the level is
    /// raised to it: the state [`Self::fold_transition`] would have left, had
    /// it run at every mint. One pass over the old records, in one apply.
    fn fold_every_old_transition(&mut self) {
        let prefix = MetaKey::Range {
            topic_uuid: Uuid::nil(),
            range_uuid: Uuid::nil(),
        }
        .encode()[..3]
            .to_vec();
        let ranges: Vec<(Uuid, Uuid, u64)> = self
            .records
            .range(prefix.clone()..)
            .take_while(|(key, _)| key.starts_with(&prefix))
            .filter_map(|(key, value)| match (MetaKey::decode(key), value) {
                (
                    Ok(MetaKey::Range {
                        topic_uuid,
                        range_uuid,
                    }),
                    MetaValue::Range(range),
                ) => Some((
                    topic_uuid,
                    range_uuid,
                    newest_old_epoch(range.fencing_epoch)?,
                )),
                _ => None,
            })
            .collect();
        for (topic_uuid, range_uuid, newest_old) in ranges {
            let old = transition_key(topic_uuid, range_uuid, 0)
                ..=transition_key(topic_uuid, range_uuid, newest_old);
            let mut runs: Vec<RangeTransitionRecord> = Vec::new();
            for (_, value) in self.records.extract_if(old, |_, value| {
                matches!(value, MetaValue::RangeTransition(transition) if !transition.is_established())
            }) {
                let MetaValue::RangeTransition(transition) = value else {
                    unreachable!("only transitions are taken out");
                };
                match runs.last().and_then(|run| run.folded_with(&transition)) {
                    Some(folded) => *runs.last_mut().expect("just read") = folded,
                    None => runs.push(transition),
                }
            }
            for run in runs {
                self.records.insert(
                    transition_key(topic_uuid, range_uuid, run.epoch_to),
                    MetaValue::RangeTransition(run),
                );
            }
        }
    }

    /// The holder of an epoch reports what its promotion established or why
    /// it stood aside (#240 item 5).
    ///
    /// Argument list mirrors the command's fields, as every other apply
    /// method here does.
    #[allow(clippy::too_many_arguments)]
    fn report_promotion_outcome(
        &mut self,
        apply_index: u64,
        now_ms: i64,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        holder_node_uuid: Uuid,
        fencing_epoch: u64,
        outcome: &PromotionOutcome,
    ) -> MetadataResponse {
        if let PromotionOutcome::Established { quorum, .. } = outcome {
            if quorum.len() > MAX_TRANSITION_QUORUM {
                return reject(MetadataError::limit(format!(
                    "a promotion report may carry at most {MAX_TRANSITION_QUORUM} quorum answers"
                )));
            }
        }
        // An old epoch is closed, folded or not (#727): the record its report
        // would go to may cover others as well, or be gone. Nobody serves
        // under such an epoch, and a holder this refuses exposes nothing.
        if self.feature_level() >= TRANSITION_FOLDING_FEATURE_LEVEL {
            if let Some(MetaValue::Range(range)) = self.record(&MetaKey::Range {
                topic_uuid,
                range_uuid,
            }) {
                let current = range.fencing_epoch;
                if newest_old_epoch(current).is_some_and(|old| fencing_epoch <= old) {
                    return reject(MetadataError::invalid_transition(format!(
                        "epoch {fencing_epoch} is {RETAINED_TRANSITION_EPOCHS} or more epochs \
                         behind the range's current epoch {current}; its transition takes no more \
                         reports"
                    )));
                }
            }
        }
        let key = MetaKey::RangeTransition {
            topic_uuid,
            range_uuid,
            fencing_epoch,
        }
        .encode();
        let Some(MetaValue::RangeTransition(transition)) = self.records.get_mut(&key) else {
            return reject(MetadataError::NotFound);
        };
        // Only the node the epoch was granted to has evidence about it; a
        // report from anyone else is at best confusion and at worst a
        // forgery, and either way not this record's to keep.
        if transition.holder_to != holder_node_uuid {
            return reject(MetadataError::invalid_transition(format!(
                "epoch {fencing_epoch} was granted to {}, not {holder_node_uuid}",
                transition.holder_to
            )));
        }
        // An established transition is final: what a quorum proved cannot
        // be rewritten by a later report. A refusal may be superseded — a
        // quorum miss is retryable, and the retry that succeeds at the same
        // epoch is exactly the report that should stand.
        //
        // The holder is refused too, also with the same outcome: a node is one
        // process after the other, and only the one that got its report in may
        // lead under this grant. A data node that is restarted within its lease
        // rests on that (`led_grant.rs` in vtop-node): it takes the process that
        // led under the old grant for gone without waiting. Do not loosen this.
        if let TransitionOutcome::Reported {
            outcome: PromotionOutcome::Established { .. },
            ..
        } = &transition.outcome
        {
            return reject(MetadataError::invalid_transition(format!(
                "epoch {fencing_epoch} is already recorded as established; an established \
                 transition is final"
            )));
        }
        // Whether this report is about the range's CURRENT epoch (#656
        // review). A report for an epoch the range has moved past is
        // evidence about history, but it is not the recovery an attestation
        // was made for: an ordinary one is still recorded and retires
        // nothing (it would erase the override the current recovery needs);
        // an attested one is refused (it can never serve, so it may not use
        // an attestation up).
        let current = matches!(
            self.record(&MetaKey::Range {
                topic_uuid,
                range_uuid,
            }),
            Some(MetaValue::Range(range)) if range.fencing_epoch == fencing_epoch
        );
        let attestation_key = MetaKey::PromotionAttestation {
            topic_uuid,
            range_uuid,
        }
        .encode();
        let live = self.promotion_attestation(topic_uuid, range_uuid);
        // THE OVERRIDE IS SINGLE-USE AND CHECKED HERE (#636). A promotion
        // that counted Unknown answers is recorded only if the attestation
        // it names is the range's live one, and names this holder. The
        // same apply removes it, so the check and the use are one atomic
        // step: no second promotion, of this replica or any other, can
        // count Unknown answers on it. A report this refuses is never
        // exposed, because a boundary is exposed only once its report
        // lands.
        if let Some(used) = outcome.attestation() {
            if !current {
                return reject(MetadataError::invalid_transition(format!(
                    "promotion of epoch {fencing_epoch} counted answers of unproven lineage, but \
                     the range has moved past that epoch; a superseded promotion may not use an \
                     attestation"
                )));
            }
            if live != Some(used) {
                return reject(MetadataError::invalid_transition(format!(
                    "promotion of epoch {fencing_epoch} counted answers of unproven lineage \
                     under attestation {}, which is not the range's live attestation (it was \
                     used by an earlier promotion, replaced, or never recorded); record a new \
                     one with `vtopctl node promote-unproven`",
                    used.attestation_id
                )));
            }
            if used.replica_node_uuid != holder_node_uuid {
                return reject(MetadataError::invalid_transition(format!(
                    "attestation {} names {}, not the holder {holder_node_uuid}",
                    used.attestation_id, used.replica_node_uuid
                )));
            }
        }
        // AN ACCEPTED LOSS IS THE HOLDER'S WHETHER ITS REPORT NAMES IT OR NOT. A
        // promotion without a quorum has no room for an attestation, and one
        // that proved its lineage did not ask for one. Each would otherwise use
        // the operator's word up, keep the old mark, and be refused at its first
        // renewal, at every grant from then on.
        let confirmed = self.recorded_mark(topic_uuid, range_uuid).offset;
        let accepted = live
            .filter(|live| current && live.replica_node_uuid == holder_node_uuid)
            .and_then(|live| Some((live, live.accepted_mark?)));
        let accepted_loss = accepted
            .filter(|(_, mark)| mark.offset >= confirmed)
            .map(|(live, _)| live.clone());
        // A PROMOTION MUST HOLD WHAT A MAJORITY CONFIRMED, as far as metadata
        // knows it: against the mark as it is when the promotion is recorded,
        // and for a candidate of any build. Only an operator's word that the
        // records are lost sets it aside, and that word is about the mark the
        // operator saw. A promotion without a quorum states no offset, so its
        // holder is judged at its first renewal with positions.
        if let (true, None, PromotionOutcome::Established { quorum, .. }) =
            (current, &accepted_loss, outcome)
        {
            let held = quorum
                .iter()
                .find(|answer| answer.node_uuid == holder_node_uuid)
                .map(|answer| answer.offset);
            let too_old = accepted.filter(|_| {
                outcome.attestation().is_some() || held.is_some_and(|at| at < confirmed)
            });
            if let Some((_, mark)) = too_old {
                return reject(MetadataError::invalid_transition(format!(
                    "the live attestation accepts the loss of records up to offset {}, and a \
                     majority has confirmed up to {confirmed} since; record a new one if those \
                     are lost as well",
                    mark.offset
                )));
            }
            match held {
                Some(held) if held < confirmed => {
                    return reject(MetadataError::RecordsMissing { held, confirmed });
                }
                None if confirmed > 0 && !quorum.is_empty() => {
                    return reject(MetadataError::invalid_transition(format!(
                        "the promotion names a quorum without the answer of its holder \
                         {holder_node_uuid}, and a majority has confirmed up to {confirmed}: \
                         nothing shows that the holder has those records"
                    )));
                }
                _ => {}
            }
        }
        // Every later leader tells of these records what it got from this one. An
        // epoch recorded before is then another name for the same records, and
        // would one day set aside a replica that has them.
        let epochs_end = current
            && accepted_loss.is_none()
            && filed_as_a_whole(outcome, holder_node_uuid).is_some();
        let established = matches!(outcome, PromotionOutcome::Established { .. });
        let Some(MetaValue::RangeTransition(transition)) = self.records.get_mut(&key) else {
            unreachable!("the transition was read above and apply is single-threaded");
        };
        let reported = TransitionOutcome::Reported {
            outcome: match &accepted_loss {
                Some(accepted) => outcome.with_accepted_loss(accepted),
                None => outcome.clone(),
            },
            reported_at_ms: now_ms,
            reported_apply_index: apply_index,
        };
        // The only record whose size the reporter chooses (#657), so the one
        // checked here: the state never holds a record a snapshot cannot
        // carry. Encoding is a pure function of the record, so every voter
        // reaches the same verdict. Through the log this never refuses - the
        // command codec bounds the answers and the largest record fits - but
        // a command that never crossed the codec could carry a record that
        // cannot be encoded at all, and accepting it would fail every
        // snapshot after it.
        let candidate = MetaValue::RangeTransition(RangeTransitionRecord {
            outcome: reported.clone(),
            ..transition.clone()
        });
        match candidate.encode() {
            Ok(bytes) if bytes.len() <= MAX_SNAPSHOT_VALUE_BYTES => {}
            Ok(bytes) => {
                return reject(MetadataError::limit(format!(
                    "the report would make epoch {fencing_epoch}'s transition record {} bytes, \
                     above the {MAX_SNAPSHOT_VALUE_BYTES}-byte snapshot value bound",
                    bytes.len()
                )))
            }
            Err(error) => {
                return reject(MetadataError::invalid_transition(format!(
                    "the report would make a transition record a snapshot cannot carry: {error}"
                )))
            }
        }
        transition.outcome = reported;
        // An established promotion AT THE CURRENT EPOCH ends the
        // attestation's life: the one that used it, or one that proved its
        // lineage without it - a range that recovered on its own must not
        // keep an override lying around for some later failure to pick up
        // unasked. A report for a past epoch retires nothing (#656 review).
        if established && current {
            self.records.remove(&attestation_key);
            let positions_key = MetaKey::RangeReplicaPositions {
                topic_uuid,
                range_uuid,
            }
            .encode();
            if accepted_loss.is_some() {
                // The range begins again from what this holder has. The old
                // mark would refuse it at its first renewal, and the old
                // positions would set every other replica aside.
                self.records.remove(&positions_key);
            } else if epochs_end {
                if let Some(MetaValue::RangeReplicaPositions(record)) =
                    self.records.get_mut(&positions_key)
                {
                    record.forget_epochs();
                }
            }
        }
        MetadataResponse::TransitionRecorded { fencing_epoch }
    }

    /// A range's transition chain from `from_epoch` upward, at most `limit`
    /// records, in epoch order (#240 item 5).
    pub fn range_transitions(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        from_epoch: u64,
        limit: usize,
    ) -> Vec<RangeTransitionRecord> {
        let start = MetaKey::RangeTransition {
            topic_uuid,
            range_uuid,
            fencing_epoch: from_epoch,
        }
        .encode();
        let end = MetaKey::RangeTransition {
            topic_uuid,
            range_uuid,
            fencing_epoch: u64::MAX,
        }
        .encode();
        self.records
            .range(start..=end)
            .take(limit)
            .filter_map(|(_, value)| match value {
                MetaValue::RangeTransition(transition) => Some(transition.clone()),
                _ => None,
            })
            .collect()
    }

    /// Election path (#223): take the lease unless someone else still holds a
    /// live one.
    ///
    /// Argument list mirrors the command's fields, as every other apply method
    /// here does; grouping them into a struct would only move the same list one
    /// indirection away from the dispatch that builds it.
    #[allow(clippy::too_many_arguments)]
    fn acquire_range_lease(
        &mut self,
        apply_index: u64,
        now_ms: i64,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        holder_node_uuid: Uuid,
        expected_range_generation: u64,
        lease_duration_ms: u64,
    ) -> MetadataResponse {
        if lease_duration_ms == 0 {
            return reject(MetadataError::invalid_transition(
                "lease duration must be greater than zero; a zero-length lease \
                 would expire before its holder could renew it",
            ));
        }
        match self.record(&MetaKey::Node {
            node_uuid: holder_node_uuid,
        }) {
            None => return reject(MetadataError::NotFound),
            Some(MetaValue::Node(node)) => {
                if node.state != NodeState::Active {
                    return reject(MetadataError::invalid_transition(format!(
                        "lease candidate {holder_node_uuid} is {}, not active",
                        node.state
                    )));
                }
            }
            Some(_) => unreachable!("node keys only ever hold node records"),
        }
        let Some(expires_at_ms) = now_ms.checked_add_unsigned(lease_duration_ms) else {
            return reject(MetadataError::limit(
                "lease deadline overflows the representable time range",
            ));
        };
        let range_key = MetaKey::Range {
            topic_uuid,
            range_uuid,
        }
        .encode();
        let Some(MetaValue::Range(range)) = self.records.get_mut(&range_key) else {
            return reject(MetadataError::NotFound);
        };
        if range.generation != expected_range_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_range_generation,
                actual: range.generation,
            });
        }
        // A live lease held by SOMEONE ELSE is refused. This is politeness,
        // not safety — the epoch mint below would fence the old holder anyway
        // — but without it any candidate could take a healthy leader's range
        // at will and the cluster would flap.
        //
        // The holder renewing through this path is allowed: it is how a leader
        // that lost track of its own epoch recovers, and it still pays a new
        // epoch for the privilege.
        if let Some(existing) = range.lease.as_ref() {
            // An administrative grant is off-limits to elections entirely —
            // even to its own holder. Letting the holder "re-acquire" it would
            // trade the operator's permanent, deadline-less lease for an
            // expiring one, which a rival could then take once it lapses. The
            // same reasoning already forbids renewing such a lease; the only
            // ways out are an explicit release or a fresh administrative grant.
            if existing.expires_at_ms.is_none() {
                return reject(MetadataError::invalid_transition(
                    "range holds an administrative lease with no deadline; it cannot \
                     be acquired by election, only released or re-granted",
                ));
            }
            if existing.holder_node_uuid != holder_node_uuid && existing.is_live_at(now_ms) {
                return reject(MetadataError::invalid_transition(format!(
                    "range lease is held by {} and is still live",
                    existing.holder_node_uuid
                )));
            }
        }
        // Strict monotonicity is the fencing invariant: acquisition always
        // mints a fresh, higher epoch, so the previous holder is fenced by
        // construction rather than by any timing assumption.
        let Some(fencing_epoch) = range.fencing_epoch.checked_add(1) else {
            return reject(MetadataError::limit("fencing epoch space is exhausted"));
        };
        let epoch_from = range.fencing_epoch;
        let holder_from = range.lease.as_ref().map(|lease| lease.holder_node_uuid);
        range.fencing_epoch = fencing_epoch;
        range.lease = Some(LeaseRecord {
            holder_node_uuid,
            fencing_epoch,
            granted_apply_index: apply_index,
            expires_at_ms: Some(expires_at_ms),
        });
        range.generation += 1;
        self.mint_transition(
            topic_uuid,
            range_uuid,
            RangeTransitionRecord {
                epoch_from,
                epoch_to: fencing_epoch,
                holder_from,
                holder_to: holder_node_uuid,
                grant: GrantKind::Election,
                granted_at_ms: now_ms,
                granted_apply_index: apply_index,
                outcome: TransitionOutcome::Pending,
            },
        );
        MetadataResponse::LeaseGranted { fencing_epoch }
    }

    /// Extend the current holder's deadline without minting a new epoch
    /// (#223), so a live leader keeps serving across renewals. With a `report`,
    /// what the range's replicas confirmed is recorded in the same step, or
    /// neither is.
    #[allow(clippy::too_many_arguments)]
    fn renew_range_lease(
        &mut self,
        now_ms: i64,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        holder_node_uuid: Uuid,
        expected_fencing_epoch: u64,
        lease_duration_ms: u64,
        report: Option<PositionReport<'_>>,
    ) -> MetadataResponse {
        if lease_duration_ms == 0 {
            return reject(MetadataError::invalid_transition(
                "lease duration must be greater than zero",
            ));
        }
        let Some(expires_at_ms) = now_ms.checked_add_unsigned(lease_duration_ms) else {
            return reject(MetadataError::limit(
                "lease deadline overflows the representable time range",
            ));
        };
        let range_key = MetaKey::Range {
            topic_uuid,
            range_uuid,
        }
        .encode();
        let Some(MetaValue::Range(range)) = self.records.get_mut(&range_key) else {
            return reject(MetadataError::NotFound);
        };
        let Some(lease) = range.lease.as_ref() else {
            return reject(MetadataError::invalid_transition(
                "range holds no lease to renew",
            ));
        };
        // Both identity AND epoch must match. Checking only identity would let
        // a partitioned old leader — already fenced by a newer grant to itself
        // after a restart — keep extending a lease it no longer holds.
        if lease.holder_node_uuid != holder_node_uuid {
            return reject(MetadataError::invalid_transition(format!(
                "range lease is held by {}, not {holder_node_uuid}",
                lease.holder_node_uuid
            )));
        }
        if lease.fencing_epoch != expected_fencing_epoch {
            return reject(MetadataError::EpochMismatch {
                expected: expected_fencing_epoch,
                actual: lease.fencing_epoch,
            });
        }
        // An administrative grant has no deadline and must not acquire one:
        // renewing it would convert an operator's explicit, permanent choice
        // into an expiring lease that an election could take later — exactly
        // the outcome `GrantRangeLease` exists to prevent.
        let Some(current_deadline) = lease.expires_at_ms else {
            return reject(MetadataError::invalid_transition(
                "range holds an administrative lease with no deadline; it cannot be \
                 renewed, only released or re-granted",
            ));
        };
        // An ALREADY-EXPIRED lease cannot be renewed back to life. Without
        // this a stale holder could keep pushing the deadline forward forever
        // and postpone takeover indefinitely — never advancing the epoch, so
        // no rival could ever win. That would defeat the whole point of
        // expiry. Once a lease lapses the only way back is acquisition, which
        // mints a new epoch and fences whoever held it before.
        if now_ms >= current_deadline {
            return reject(MetadataError::invalid_transition(format!(
                "range lease expired at {current_deadline}; acquire it instead of \
                 renewing"
            )));
        }
        // The holder must still be a node the cluster considers usable. Grant
        // and acquire both check this; renewal skipping it would let a node
        // marked Dead hold its range forever through heartbeats alone.
        match self.record(&MetaKey::Node {
            node_uuid: holder_node_uuid,
        }) {
            None => return reject(MetadataError::NotFound),
            Some(MetaValue::Node(node)) => {
                if node.state != NodeState::Active {
                    return reject(MetadataError::invalid_transition(format!(
                        "lease holder {holder_node_uuid} is {}, not active",
                        node.state
                    )));
                }
            }
            Some(_) => unreachable!("node keys only ever hold node records"),
        }
        let positions = match report
            .map(|report| self.positions_after(topic_uuid, range_uuid, &report))
            .transpose()
        {
            Ok(positions) => positions.flatten(),
            Err(error) => return reject(error),
        };
        // Never shorten: a renewal that arrived out of order behind a longer
        // one must not pull the deadline back in and trigger an election.
        let extended = current_deadline.max(expires_at_ms);
        let Some(MetaValue::Range(range)) = self.records.get_mut(&range_key) else {
            unreachable!("the range was present a moment ago")
        };
        let Some(lease) = range.lease.as_mut() else {
            unreachable!("the lease was present a moment ago")
        };
        lease.expires_at_ms = Some(extended);
        // Deliberately NOT bumping `range.generation`. A renewal changes
        // neither the holder nor the epoch — nothing another command's CAS
        // token could be stale ABOUT — and it returns no generation for the
        // caller to re-learn. Bumping here would make steady heartbeats
        // silently invalidate the leader's own in-flight range CAS operations
        // (a `RegisterSealedSegment` prepared before the renewal landed would
        // be refused with a GenerationMismatch it could never anticipate).
        if let Some(positions) = positions {
            self.records.insert(
                MetaKey::RangeReplicaPositions {
                    topic_uuid,
                    range_uuid,
                }
                .encode(),
                MetaValue::RangeReplicaPositions(positions),
            );
        }
        MetadataResponse::LeaseGranted {
            fencing_epoch: expected_fencing_epoch,
        }
    }

    /// The range's positions after a renewal that reports some, or why it is
    /// refused. `None` while nothing of the range was ever confirmed.
    fn positions_after(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        report: &PositionReport<'_>,
    ) -> Result<Option<RangeReplicaPositionsRecord>, MetadataError> {
        // Before its promotion is recorded, a holder has shown nobody that its
        // log is the range's. A leader serves only after that, so this refuses
        // no renewal of one.
        //
        // A promotion without a quorum is one too: the range has one replica,
        // and its mark is what that one has synced. It may report. Metadata never
        // saw where its log ends. Such a replica compares itself with the record
        // before it leads, and does not if its disk went back. This is the second
        // look, for one that did not, and `AcceptLostRecords` is its way on.
        let Some(MetaValue::RangeTransition(RangeTransitionRecord {
            outcome:
                TransitionOutcome::Reported {
                    outcome: outcome @ PromotionOutcome::Established { .. },
                    ..
                },
            ..
        })) = self.record(&MetaKey::RangeTransition {
            topic_uuid,
            range_uuid,
            fencing_epoch: report.fencing_epoch,
        })
        else {
            return Err(MetadataError::invalid_transition(format!(
                "epoch {} has no established promotion on record; until it has, its holder \
                 renews without positions",
                report.fencing_epoch
            )));
        };
        let filed_below = filed_as_a_whole(outcome, report.holder_node_uuid).unwrap_or(0);
        RangeReplicaPositionsRecord::after_renewal(
            self.range_replica_positions(topic_uuid, range_uuid),
            self.range_replica_set(topic_uuid, range_uuid)
                .map(|set| set.members.as_slice()),
            filed_below,
            report,
        )
    }

    /// Clear a range's lease. `holder` is the node a holder's own release
    /// names (#732): it applies only while that node holds the lease, so a
    /// node cannot release another's lease even at the right epoch. `None`
    /// is the holder-less release, which names no one.
    fn release_range_lease(
        &mut self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        holder: Option<Uuid>,
        expected_fencing_epoch: u64,
    ) -> MetadataResponse {
        let range_key = MetaKey::Range {
            topic_uuid,
            range_uuid,
        }
        .encode();
        let Some(MetaValue::Range(range)) = self.records.get_mut(&range_key) else {
            return reject(MetadataError::NotFound);
        };
        if range.fencing_epoch != expected_fencing_epoch {
            return reject(MetadataError::EpochMismatch {
                expected: expected_fencing_epoch,
                actual: range.fencing_epoch,
            });
        }
        let Some(lease) = range.lease.as_ref() else {
            return reject(MetadataError::invalid_transition(
                "range holds no lease to release",
            ));
        };
        if let Some(holder) = holder {
            if lease.holder_node_uuid != holder {
                return reject(MetadataError::invalid_transition(format!(
                    "range lease is held by {}, not {holder}",
                    lease.holder_node_uuid
                )));
            }
        }
        // Release clears the lease but never rewinds the fencing epoch.
        range.lease = None;
        range.generation += 1;
        MetadataResponse::Ack {
            generation: range.generation,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn register_sealed_segment(
        &mut self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        segment_uuid: Uuid,
        segment_generation: u64,
        base_offset: u64,
        next_offset: u64,
        content_root: [u8; 32],
        sealed_by_epoch: u64,
        expected_range_generation: u64,
    ) -> MetadataResponse {
        // The nil segment id is reserved (#457 slice 2b, review): it marks an
        // UNPINNED cursor in CommitGroupCursor, so no segment may register
        // under it — a registered nil segment could never be pinned, and a
        // commit naming it would be read as unpinned.
        if segment_uuid.is_nil() {
            return reject(MetadataError::invalid_transition(
                "the nil segment id is reserved for unpinned cursors; a segment cannot register under it",
            ));
        }
        let segment_key = MetaKey::Segment {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let range_key = MetaKey::Range {
            topic_uuid,
            range_uuid,
        }
        .encode();
        let Some(MetaValue::Range(range)) = self.records.get(&range_key) else {
            return reject(MetadataError::NotFound);
        };
        // Sealing is an act of the current leaseholder. Without a live
        // lease there is no authority to publish at all: a fresh range and
        // a just-released range both sit at a "matching" epoch with no
        // holder, and neither may accept a segment.
        let Some(lease) = range.lease.as_ref() else {
            return reject(MetadataError::invalid_transition(
                "range holds no active lease to seal under",
            ));
        };
        // The epoch gate: a sealer fenced by a newer grant must not be able
        // to publish, however stale or fresh its CAS token is.
        if sealed_by_epoch != lease.fencing_epoch {
            return reject(MetadataError::EpochMismatch {
                expected: sealed_by_epoch,
                actual: lease.fencing_epoch,
            });
        }
        if range.generation != expected_range_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_range_generation,
                actual: range.generation,
            });
        }
        if next_offset < base_offset {
            return reject(MetadataError::invalid_transition(format!(
                "segment offsets regress: next {next_offset} < base {base_offset}"
            )));
        }
        // A SEALED PARENT PUBLISHES NOTHING PAST ITS BARRIER (#473, review —
        // the design said so and the first cut forgot it): the barrier is
        // where the transition declared the parent's history ends, and a
        // segment reaching past it would hold durable records the cursor
        // carry will never walk. Ending exactly AT the barrier is the
        // legitimate final segment.
        if let Some(sealed) = &range.sealed_at {
            if next_offset > sealed.barrier_offset {
                return reject(MetadataError::invalid_transition(format!(
                    "range is sealed at barrier {}: a segment ending at {next_offset} \
                     would publish past the lineage transition",
                    sealed.barrier_offset
                )));
            }
        }
        if self.records.contains_key(&segment_key) {
            return reject(MetadataError::AlreadyExists);
        }
        self.records.insert(
            segment_key,
            MetaValue::Segment(SegmentRecord {
                segment_generation,
                base_offset,
                next_offset,
                content_root,
                state: SegmentState::SealedUnverified,
                sealed_by_epoch,
            }),
        );
        let Some(MetaValue::Range(range)) = self.records.get_mut(&range_key) else {
            unreachable!("range record was present above and apply is single-threaded");
        };
        range.generation += 1;
        MetadataResponse::Ack {
            generation: range.generation,
        }
    }

    fn mark_segment_verified(
        &mut self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        segment_uuid: Uuid,
        content_root: [u8; 32],
        expected_generation: u64,
    ) -> MetadataResponse {
        let segment_key = MetaKey::Segment {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let Some(MetaValue::Segment(segment)) = self.records.get_mut(&segment_key) else {
            return reject(MetadataError::NotFound);
        };
        if segment.segment_generation != expected_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_generation,
                actual: segment.segment_generation,
            });
        }
        if segment.content_root != content_root {
            return reject(MetadataError::invalid_transition(
                "content root does not match the sealed segment",
            ));
        }
        if segment.state != SegmentState::SealedUnverified {
            return reject(MetadataError::invalid_transition(
                "verification requires SEALED_UNVERIFIED",
            ));
        }
        // The registration accepts any proposer-supplied generation, so the
        // ceiling must be rejected deterministically here rather than
        // wrapping (or panicking every replica in checked builds).
        let Some(next_generation) = segment.segment_generation.checked_add(1) else {
            return reject(MetadataError::limit(
                "segment generation space is exhausted",
            ));
        };
        segment.state = SegmentState::Verified;
        segment.segment_generation = next_generation;
        MetadataResponse::Ack {
            generation: next_generation,
        }
    }

    fn put_key_record(
        &mut self,
        key_uuid: Uuid,
        scheme: u16,
        public_material_digest: [u8; 32],
    ) -> MetadataResponse {
        let key = MetaKey::Key { key_uuid }.encode();
        if self.records.contains_key(&key) {
            return reject(MetadataError::AlreadyExists);
        }
        self.records.insert(
            key,
            MetaValue::Key(KeyRecord {
                scheme,
                public_material_digest,
                state: KeyState::Active,
            }),
        );
        MetadataResponse::Ack { generation: 0 }
    }

    fn create_consumer_group(&mut self, name: &str, group_uuid: Uuid) -> MetadataResponse {
        if validate_group_name(name).is_err() {
            return reject(MetadataError::limit(format!(
                "group name must be 1..={} bytes, got {}",
                crate::keys::MAX_GROUP_NAME_BYTES,
                name.len()
            )));
        }
        let group_key = MetaKey::Group { group_uuid }.encode();
        if self.records.contains_key(&group_key) {
            return reject(MetadataError::AlreadyExists);
        }
        let name_key = MetaKey::GroupByName {
            name: name.to_owned(),
        }
        .encode();
        if self.records.contains_key(&name_key) {
            return reject(MetadataError::AlreadyExists);
        }
        self.records.insert(
            name_key,
            MetaValue::GroupName(GroupNameRecord { group_uuid }),
        );
        self.records.insert(
            group_key,
            MetaValue::Group(ConsumerGroupRecord {
                name: name.to_owned(),
                generation: 0,
            }),
        );
        MetadataResponse::GroupCreated {
            group_uuid,
            generation: 0,
        }
    }

    fn join_consumer_group(
        &mut self,
        apply_index: u64,
        group_uuid: Uuid,
        member_uuid: Uuid,
        expected_group_generation: u64,
    ) -> MetadataResponse {
        let group_key = MetaKey::Group { group_uuid }.encode();
        let Some(MetaValue::Group(group)) = self.records.get(&group_key) else {
            return reject(MetadataError::NotFound);
        };
        if group.generation != expected_group_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_group_generation,
                actual: group.generation,
            });
        }
        let member_key = MetaKey::GroupMember {
            group_uuid,
            member_uuid,
        }
        .encode();
        if self.records.contains_key(&member_key) {
            return reject(MetadataError::AlreadyExists);
        }
        let Some(next_group_generation) = group.generation.checked_add(1) else {
            return reject(MetadataError::limit("group generation space is exhausted"));
        };
        self.records.insert(
            member_key,
            MetaValue::GroupMember(GroupMemberRecord {
                generation: 0,
                last_heartbeat_apply_index: apply_index,
                assigned: Vec::new(),
            }),
        );
        let Some(MetaValue::Group(group)) = self.records.get_mut(&group_key) else {
            unreachable!("group record was present above");
        };
        group.generation = next_group_generation;
        MetadataResponse::MemberJoined {
            member_generation: 0,
            group_generation: next_group_generation,
        }
    }

    fn leave_consumer_group(
        &mut self,
        group_uuid: Uuid,
        member_uuid: Uuid,
        expected_member_generation: u64,
    ) -> MetadataResponse {
        let group_key = MetaKey::Group { group_uuid }.encode();
        let Some(MetaValue::Group(group)) = self.records.get(&group_key) else {
            return reject(MetadataError::NotFound);
        };
        let Some(next_group_generation) = group.generation.checked_add(1) else {
            return reject(MetadataError::limit("group generation space is exhausted"));
        };
        let member_key = MetaKey::GroupMember {
            group_uuid,
            member_uuid,
        }
        .encode();
        let Some(MetaValue::GroupMember(member)) = self.records.get(&member_key) else {
            return reject(MetadataError::NotFound);
        };
        if member.generation != expected_member_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_member_generation,
                actual: member.generation,
            });
        }
        self.records.remove(&member_key);
        let Some(MetaValue::Group(group)) = self.records.get_mut(&group_key) else {
            unreachable!("group record was present above");
        };
        group.generation = next_group_generation;
        MetadataResponse::Ack {
            generation: next_group_generation,
        }
    }

    fn assign_member_ranges(
        &mut self,
        group_uuid: Uuid,
        member_uuid: Uuid,
        ranges: &[RangeAssignment],
        expected_member_generation: u64,
    ) -> MetadataResponse {
        if ranges.len() > MAX_ASSIGNED_RANGES {
            return reject(MetadataError::limit(format!(
                "assigned ranges must be <= {MAX_ASSIGNED_RANGES}, got {}",
                ranges.len()
            )));
        }
        let mut seen = BTreeMap::new();
        for assignment in ranges {
            let range_key = MetaKey::Range {
                topic_uuid: assignment.topic_uuid,
                range_uuid: assignment.range_uuid,
            }
            .encode();
            if !matches!(self.records.get(&range_key), Some(MetaValue::Range(_))) {
                return reject(MetadataError::NotFound);
            }
            if seen
                .insert((assignment.topic_uuid, assignment.range_uuid), ())
                .is_some()
            {
                return reject(MetadataError::invalid_transition(
                    "assigned ranges contain a duplicate topic/range pair",
                ));
            }
        }
        // Exclusive ownership: a range may be assigned to at most one live
        // member of the group. Overlapping assignment during rebalance is
        // rejected rather than allowing concurrent cursor commits.
        for (other_member, other) in self.group_members(group_uuid) {
            if other_member == member_uuid {
                continue;
            }
            for assignment in ranges {
                if other.assigned.iter().any(|held| {
                    held.topic_uuid == assignment.topic_uuid
                        && held.range_uuid == assignment.range_uuid
                }) {
                    return reject(MetadataError::invalid_transition(
                        "range is already assigned to another group member",
                    ));
                }
            }
        }
        let group_key = MetaKey::Group { group_uuid }.encode();
        if !matches!(self.records.get(&group_key), Some(MetaValue::Group(_))) {
            return reject(MetadataError::NotFound);
        }
        let member_key = MetaKey::GroupMember {
            group_uuid,
            member_uuid,
        }
        .encode();
        let Some(MetaValue::GroupMember(member)) = self.records.get_mut(&member_key) else {
            return reject(MetadataError::NotFound);
        };
        if member.generation != expected_member_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_member_generation,
                actual: member.generation,
            });
        }
        let Some(next_member_generation) = member.generation.checked_add(1) else {
            return reject(MetadataError::limit("member generation space is exhausted"));
        };
        member.assigned = ranges.to_vec();
        member.generation = next_member_generation;
        let Some(MetaValue::Group(group)) = self.records.get_mut(&group_key) else {
            unreachable!("group record was present above");
        };
        let Some(next_group_generation) = group.generation.checked_add(1) else {
            return reject(MetadataError::limit("group generation space is exhausted"));
        };
        group.generation = next_group_generation;
        MetadataResponse::Ack {
            generation: next_member_generation,
        }
    }

    /// The lease gate (#457 slice 2b), as `RegisterSealedSegment` has it: the
    /// range must be held, by this node, at this epoch. `Some(refusal)` when
    /// it is not — a leader whose lease moved on, stolen or lapsed and
    /// re-granted, whatever CAS token it learned.
    /// Split a range at a barrier (#473 slice 1): seal the parent, create
    /// the two children that halve its key interval, and mint the lineage
    /// transition record the cursor carry will check.
    ///
    /// Every refusal precedes every mutation, so a refused split leaves the
    /// keyspace untouched — the same all-or-nothing shape as every other
    /// apply, made trivial here by doing all the reads first.
    fn split_range(&mut self, args: SplitRangeArgs) -> MetadataResponse {
        let SplitRangeArgs {
            issued_at_ms,
            topic_uuid,
            parent_range_uuid,
            left_range_uuid,
            right_range_uuid,
            transition_id,
            barrier_offset,
            expected_range_generation,
            holder_node_uuid,
            fencing_epoch,
        } = args;
        // Nil ids are reserved everywhere on this plane; a nil child or
        // transition would collide with the unpinned-cursor conventions.
        if left_range_uuid.is_nil() || right_range_uuid.is_nil() || transition_id.is_nil() {
            return reject(MetadataError::invalid_transition(
                "split names a nil id; child and transition ids must be real",
            ));
        }
        if left_range_uuid == right_range_uuid
            || left_range_uuid == parent_range_uuid
            || right_range_uuid == parent_range_uuid
        {
            return reject(MetadataError::invalid_transition(
                "split ids must be three distinct ranges: a parent and two children",
            ));
        }
        let parent_key = MetaKey::Range {
            topic_uuid,
            range_uuid: parent_range_uuid,
        }
        .encode();
        let Some(MetaValue::Range(parent)) = self.records.get(&parent_key) else {
            return reject(MetadataError::NotFound);
        };
        // IDEMPOTENT REPLAY FIRST (review bar for every retryable command):
        // the same transition id finding the seal it wrote is a lost answer
        // being re-asked, and must Ack without touching anything — before
        // the CAS check, because the original apply bumped the generation
        // the retry still names.
        if let Some(sealed) = &parent.sealed_at {
            if sealed.transition_id == transition_id {
                // A replay must BE a replay (review): the same id with
                // different children or a different barrier is not a lost
                // answer being re-asked, it is a second, different split
                // wearing the first one's name — and an Ack would tell the
                // caller ITS values took effect while the durable record
                // holds the originals.
                let transition_key = MetaKey::LineageTransition {
                    topic_uuid,
                    transition_id,
                }
                .encode();
                let Some(MetaValue::LineageTransition(recorded)) =
                    self.records.get(&transition_key)
                else {
                    unreachable!("a seal always writes its transition in the same apply");
                };
                if recorded.left_range_uuid != left_range_uuid
                    || recorded.right_range_uuid != right_range_uuid
                    || recorded.barrier_offset != barrier_offset
                {
                    return reject(MetadataError::invalid_transition(format!(
                        "transition {transition_id} is recorded with different \
                         children or barrier; a replay must match what it replays"
                    )));
                }
                return MetadataResponse::Ack {
                    generation: parent.generation,
                };
            }
            return reject(MetadataError::invalid_transition(format!(
                "range is already split under transition {}; its key interval has moved on",
                sealed.transition_id
            )));
        }
        // The lease fence, exactly as RegisterSealedSegment has it: the
        // barrier offset is a claim about the parent leader's own log, and
        // only the holder of the current epoch may make it.
        if let Some(refusal) = self.not_the_leaseholder(
            topic_uuid,
            parent_range_uuid,
            holder_node_uuid,
            fencing_epoch,
        ) {
            return refusal;
        }
        let Some(MetaValue::Range(parent)) = self.records.get(&parent_key) else {
            unreachable!("parent was present above and apply is single-threaded");
        };
        if parent.generation != expected_range_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_range_generation,
                actual: parent.generation,
            });
        }
        // A BARRIER BELOW REGISTERED COVERAGE STRANDS RECORDS PAST THE SEAL
        // (review): the seal gate refuses future registrations above the
        // barrier, but a barrier named below what is ALREADY registered
        // would leave durable segments past the transition's declared end —
        // the same records, stranded from the other direction.
        let segments_start = MetaKey::Segment {
            topic_uuid,
            range_uuid: parent_range_uuid,
            segment_uuid: Uuid::nil(),
        }
        .encode();
        let segments_end = MetaKey::Segment {
            topic_uuid,
            range_uuid: parent_range_uuid,
            segment_uuid: Uuid::from_u128(u128::MAX),
        }
        .encode();
        let registered_end = self
            .records
            .range(segments_start..=segments_end)
            .filter_map(|(_, value)| match value {
                MetaValue::Segment(segment) => Some(segment.next_offset),
                _ => None,
            })
            .max()
            .unwrap_or(0);
        if barrier_offset < registered_end {
            return reject(MetadataError::invalid_transition(format!(
                "barrier {barrier_offset} sits below already-registered segment \
                 coverage ending at {registered_end}; the split would strand \
                 durable records past the seal"
            )));
        }
        // AND BELOW NO DURABLE CURSOR (review): an unpinned head commit
        // deliberately accepts arbitrary offsets, so a group can stand
        // committed past every registered segment — and a barrier under
        // such a checkpoint would retire history the group's durable
        // position still names, before the carry (slice 2) has anything to
        // map it onto. A full scan of the cursor category, deliberately:
        // cursor keys lead with the group, not the range, and a split is
        // an operator-grade event that can afford one pass over the
        // records rather than a second index maintained forever.
        let mut cursor_end = 0_u64;
        for (key, value) in &self.records {
            let MetaValue::GroupCursor(cursor) = value else {
                continue;
            };
            let Ok(MetaKey::GroupCursor {
                topic_uuid: cursor_topic,
                range_uuid: cursor_range,
                ..
            }) = MetaKey::decode(key)
            else {
                continue;
            };
            if cursor_topic == topic_uuid && cursor_range == parent_range_uuid {
                cursor_end = cursor_end.max(cursor.record_offset);
            }
        }
        if barrier_offset < cursor_end {
            return reject(MetadataError::invalid_transition(format!(
                "barrier {barrier_offset} sits below a group's durable cursor at \
                 {cursor_end}; the split would retire history a committed \
                 position still names"
            )));
        }
        // The FORMAT owns the halving rule: vtop_log::KeyRange::children is
        // what descriptors validate against, so the plane derives the
        // children from the same code rather than restating the arithmetic.
        let parent_interval = vtop_log::KeyRange {
            prefix: parent.key_prefix,
            prefix_bits: parent.key_prefix_bits,
        };
        let (left_interval, right_interval) = match parent_interval.children() {
            Ok(children) => children,
            Err(error) => {
                return reject(MetadataError::invalid_transition(format!(
                    "the parent's key interval cannot split: {error}"
                )));
            }
        };
        let child_lineage_generation = parent.lineage_generation + 1;
        let parent_generation = parent.generation + 1;
        let left_key = MetaKey::Range {
            topic_uuid,
            range_uuid: left_range_uuid,
        }
        .encode();
        let right_key = MetaKey::Range {
            topic_uuid,
            range_uuid: right_range_uuid,
        }
        .encode();
        let transition_key = MetaKey::LineageTransition {
            topic_uuid,
            transition_id,
        }
        .encode();
        if self.records.contains_key(&left_key)
            || self.records.contains_key(&right_key)
            || self.records.contains_key(&transition_key)
        {
            return reject(MetadataError::AlreadyExists);
        }
        // The children are served by the parent's replicas, so they count
        // their quorums over the parent's recorded set (#553, review): a
        // child with no record would fall back to each node's configuration,
        // and a rolling change could again count majorities with no node in
        // common. Recorded at the children's starting epoch (zero).
        let inherited_set = self
            .range_replica_set(topic_uuid, parent_range_uuid)
            .map(|set| set.members.clone());
        // Every read is done; from here the split happens whole.
        let Some(MetaValue::Range(parent)) = self.records.get_mut(&parent_key) else {
            unreachable!("parent was present above and apply is single-threaded");
        };
        parent.generation = parent_generation;
        parent.sealed_at = Some(SealedParent {
            barrier_offset,
            transition_id,
        });
        let child = |interval: vtop_log::KeyRange| {
            // Children elect leaders through the existing acquisition path:
            // epoch zero, no lease, a fresh CAS history of their own.
            MetaValue::Range(RangeRecord {
                generation: 0,
                key_prefix: interval.prefix,
                key_prefix_bits: interval.prefix_bits,
                fencing_epoch: 0,
                lineage_generation: child_lineage_generation,
                parents: vec![parent_range_uuid],
                sealed_at: None,
                lease: None,
            })
        };
        self.records.insert(left_key, child(left_interval));
        self.records.insert(right_key, child(right_interval));
        if let Some(members) = inherited_set {
            for range_uuid in [left_range_uuid, right_range_uuid] {
                self.records.insert(
                    MetaKey::RangeReplicaSet {
                        topic_uuid,
                        range_uuid,
                    }
                    .encode(),
                    MetaValue::RangeReplicaSet(RangeReplicaSetRecord {
                        generation: 1,
                        members: members.clone(),
                        recorded_at_epoch: 0,
                    }),
                );
            }
        }
        self.records.insert(
            transition_key,
            MetaValue::LineageTransition(LineageTransitionRecord {
                parent_range_uuid,
                barrier_offset,
                left_range_uuid,
                right_range_uuid,
                sealed_by_epoch: fencing_epoch,
                issued_at_ms,
            }),
        );
        MetadataResponse::Ack {
            generation: parent_generation,
        }
    }

    fn not_the_leaseholder(
        &self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        holder_node_uuid: Uuid,
        fencing_epoch: u64,
    ) -> Option<MetadataResponse> {
        let range_key = MetaKey::Range {
            topic_uuid,
            range_uuid,
        }
        .encode();
        let Some(MetaValue::Range(range)) = self.records.get(&range_key) else {
            return Some(reject(MetadataError::NotFound));
        };
        let held = matches!(
            range.lease.as_ref(),
            Some(lease)
                if lease.holder_node_uuid == holder_node_uuid
                    && lease.fencing_epoch == fencing_epoch
        );
        (!held).then(|| {
            reject(MetadataError::invalid_transition(
                crate::command::NOT_LEASEHOLDER,
            ))
        })
    }

    /// The members of one group. Keys sort by kind, then group, so this reads
    /// those of the group alone, however many records the state holds.
    fn group_members(&self, group_uuid: Uuid) -> impl Iterator<Item = (Uuid, &GroupMemberRecord)> {
        let key = |member: u128| {
            MetaKey::GroupMember {
                group_uuid,
                member_uuid: Uuid::from_u128(member),
            }
            .encode()
        };
        self.records
            .range(key(0)..=key(u128::MAX))
            .filter_map(|(key, value)| match (MetaKey::decode(key), value) {
                (Ok(MetaKey::GroupMember { member_uuid, .. }), MetaValue::GroupMember(member)) => {
                    Some((member_uuid, member))
                }
                _ => None,
            })
    }

    /// The membership a range's gateway needs, made so in one step (#457
    /// slice 2b): the group exists under its name, this member is in it, and
    /// it holds this range. Every part is idempotent — what already stands is
    /// left alone — so a gateway needs no compare-and-set of its own and a
    /// retry after a lost answer changes nothing. The group's generation
    /// moves only when the membership actually changed, so a stock consumer's
    /// reconnect does not churn it.
    fn ensure_group_member_for_range(
        &mut self,
        apply_index: u64,
        name: &str,
        group_uuid: Uuid,
        member_uuid: Uuid,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> MetadataResponse {
        if validate_group_name(name).is_err() {
            return reject(MetadataError::limit(format!(
                "group name must be 1..={} bytes, got {}",
                crate::keys::MAX_GROUP_NAME_BYTES,
                name.len()
            )));
        }
        let range_key = MetaKey::Range {
            topic_uuid,
            range_uuid,
        }
        .encode();
        if !matches!(self.records.get(&range_key), Some(MetaValue::Range(_))) {
            return reject(MetadataError::NotFound);
        }
        let group_key = MetaKey::Group { group_uuid }.encode();
        let name_key = MetaKey::GroupByName {
            name: name.to_owned(),
        }
        .encode();
        // The name is the group's identity to a client (review): if it names
        // another group, this is not the group the caller thinks it is.
        if let Some(MetaValue::GroupName(record)) = self.records.get(&name_key) {
            if record.group_uuid != group_uuid {
                return reject(MetadataError::AlreadyExists);
            }
        }
        if !matches!(self.records.get(&group_key), Some(MetaValue::Group(_))) {
            self.records.insert(
                name_key,
                MetaValue::GroupName(GroupNameRecord { group_uuid }),
            );
            self.records.insert(
                group_key.clone(),
                MetaValue::Group(ConsumerGroupRecord {
                    name: name.to_owned(),
                    generation: 0,
                }),
            );
        }
        // Exclusive ownership, as `AssignMemberRanges` has it: a range belongs
        // to at most one live member of the group.
        for (other_member, other) in self.group_members(group_uuid) {
            if other_member == member_uuid {
                continue;
            }
            if other
                .assigned
                .iter()
                .any(|held| held.topic_uuid == topic_uuid && held.range_uuid == range_uuid)
            {
                return reject(MetadataError::invalid_transition(
                    "range is already assigned to another group member",
                ));
            }
        }
        let member_key = MetaKey::GroupMember {
            group_uuid,
            member_uuid,
        }
        .encode();
        let assignment = RangeAssignment {
            topic_uuid,
            range_uuid,
        };
        let changed = match self.records.get_mut(&member_key) {
            Some(MetaValue::GroupMember(member)) => {
                member.last_heartbeat_apply_index = apply_index;
                let holds = member
                    .assigned
                    .iter()
                    .any(|held| held.topic_uuid == topic_uuid && held.range_uuid == range_uuid);
                if holds {
                    false
                } else {
                    if member.assigned.len() >= MAX_ASSIGNED_RANGES {
                        return reject(MetadataError::limit(format!(
                            "assigned ranges must be <= {MAX_ASSIGNED_RANGES}"
                        )));
                    }
                    let Some(next) = member.generation.checked_add(1) else {
                        return reject(MetadataError::limit(
                            "member generation space is exhausted",
                        ));
                    };
                    member.assigned.push(assignment);
                    member.generation = next;
                    true
                }
            }
            _ => {
                self.records.insert(
                    member_key,
                    MetaValue::GroupMember(GroupMemberRecord {
                        generation: 0,
                        last_heartbeat_apply_index: apply_index,
                        assigned: vec![assignment],
                    }),
                );
                true
            }
        };
        let Some(MetaValue::Group(group)) = self.records.get_mut(&group_key) else {
            unreachable!("the group record was made or found above");
        };
        if changed {
            let Some(next) = group.generation.checked_add(1) else {
                return reject(MetadataError::limit("group generation space is exhausted"));
            };
            group.generation = next;
        }
        MetadataResponse::Ack {
            generation: group.generation,
        }
    }

    fn commit_group_cursor(&mut self, args: CommitCursorArgs) -> MetadataResponse {
        let group_key = MetaKey::Group {
            group_uuid: args.group_uuid,
        }
        .encode();
        if !matches!(self.records.get(&group_key), Some(MetaValue::Group(_))) {
            return reject(MetadataError::NotFound);
        }
        let member_key = MetaKey::GroupMember {
            group_uuid: args.group_uuid,
            member_uuid: args.member_uuid,
        }
        .encode();
        let Some(MetaValue::GroupMember(member)) = self.records.get(&member_key) else {
            return reject(MetadataError::NotFound);
        };
        let owns_range = member.assigned.iter().any(|assignment| {
            assignment.topic_uuid == args.topic_uuid && assignment.range_uuid == args.range_uuid
        });
        if !owns_range {
            return reject(MetadataError::invalid_transition(
                crate::command::NOT_ASSIGNED,
            ));
        }

        let topic_key = MetaKey::Topic {
            topic_uuid: args.topic_uuid,
        }
        .encode();
        let Some(MetaValue::Topic(topic)) = self.records.get(&topic_key) else {
            return reject(MetadataError::NotFound);
        };
        if topic.topic_epoch != args.topic_epoch {
            return reject(MetadataError::EpochMismatch {
                expected: args.topic_epoch,
                actual: topic.topic_epoch,
            });
        }

        let range_key = MetaKey::Range {
            topic_uuid: args.topic_uuid,
            range_uuid: args.range_uuid,
        }
        .encode();
        let Some(MetaValue::Range(range)) = self.records.get(&range_key) else {
            return reject(MetadataError::NotFound);
        };
        let cursor_key = MetaKey::GroupCursor {
            group_uuid: args.group_uuid,
            topic_uuid: args.topic_uuid,
            range_uuid: args.range_uuid,
        }
        .encode();
        let existing_cursor = self.records.get(&cursor_key).cloned();
        let legacy_cursor_generation = matches!(
            &existing_cursor,
            Some(MetaValue::GroupCursor(existing))
                if range.lineage_generation == 0
                    && args.range_generation != 0
                    && existing.range_generation == args.range_generation
        );
        // The cursor pins the range's lineage version, not its CAS token:
        // unrelated metadata updates (grants, segment registrations) bump
        // `generation` without moving the key interval, and must not strand
        // an otherwise valid checkpoint. Snapshots from the pre-lineage
        // release stored that CAS token in existing cursor records; accept
        // exactly that previously committed value once, then normalize the
        // rewritten checkpoint to lineage generation zero.
        if range.lineage_generation != args.range_generation && !legacy_cursor_generation {
            return reject(MetadataError::LineageMismatch {
                expected: args.range_generation,
                actual: range.lineage_generation,
            });
        }
        let committed_range_generation = range.lineage_generation;

        // An UNPINNED cursor (#457 slice 2b): a nil segment id says the cursor
        // names no segment. It is bound to the topic epoch and the range's
        // lineage generation — the identity that keeps "the same integer
        // means a different record after a recreation or a range evolution"
        // from ever being confused — and its record offset is the position,
        // the way a Kafka gateway commits what its consumers tell it before
        // any segment holding that offset has sealed and been registered. It
        // carries no segment generation, root or index, and within its
        // lineage it moves either way — a rewind is the group's decision, and
        // the CAS below fences a stale writer. A pinned cursor still needs its
        // segment registered, generation and root matching, and the offset
        // inside it, and keeps the forward rule.
        if args.segment_uuid.is_nil() {
            // A segment registered under nil before nil was reserved (review)
            // is named, not silently read as unpinned: it can be pinned by
            // nobody, and this says so.
            let nil_segment_key = MetaKey::Segment {
                topic_uuid: args.topic_uuid,
                range_uuid: args.range_uuid,
                segment_uuid: Uuid::nil(),
            }
            .encode();
            if self.records.contains_key(&nil_segment_key) {
                return reject(MetadataError::invalid_transition(
                    "a segment registered under the reserved nil id cannot be pinned; nil marks an unpinned cursor",
                ));
            }
            if args.segment_generation != 0
                || args.segment_root != [0; 32]
                || args.record_index != 0
            {
                return reject(MetadataError::invalid_transition(
                    "an unpinned cursor (nil segment) carries no segment generation, root or record index",
                ));
            }
        } else {
            let segment_key = MetaKey::Segment {
                topic_uuid: args.topic_uuid,
                range_uuid: args.range_uuid,
                segment_uuid: args.segment_uuid,
            }
            .encode();
            let Some(MetaValue::Segment(segment)) = self.records.get(&segment_key) else {
                return reject(MetadataError::NotFound);
            };
            if segment.segment_generation != args.segment_generation {
                return reject(MetadataError::GenerationMismatch {
                    expected: args.segment_generation,
                    actual: segment.segment_generation,
                });
            }
            if segment.content_root != args.segment_root {
                return reject(MetadataError::invalid_transition(
                    "segment root does not match the registered segment",
                ));
            }
            if args.record_offset < segment.base_offset || args.record_offset > segment.next_offset
            {
                return reject(MetadataError::invalid_transition(format!(
                    "record offset {} is outside sealed segment [{}, {}]",
                    args.record_offset, segment.base_offset, segment.next_offset
                )));
            }
        }
        match (existing_cursor, args.expected_checkpoint_generation) {
            (None, None) => {
                self.records.insert(
                    cursor_key,
                    MetaValue::GroupCursor(CursorCheckpointRecord {
                        topic_epoch: args.topic_epoch,
                        range_generation: committed_range_generation,
                        segment_uuid: args.segment_uuid,
                        segment_generation: args.segment_generation,
                        segment_root: args.segment_root,
                        record_offset: args.record_offset,
                        record_index: args.record_index,
                        lineage_transition_id: args.lineage_transition_id,
                        checkpoint_generation: 0,
                        committed_by_member: args.member_uuid,
                    }),
                );
                MetadataResponse::CursorCommitted {
                    checkpoint_generation: 0,
                }
            }
            (None, Some(_)) => reject(MetadataError::NotFound),
            (Some(_), None) => reject(MetadataError::AlreadyExists),
            (Some(MetaValue::GroupCursor(existing)), Some(expected)) => {
                if existing.checkpoint_generation != expected {
                    return reject(MetadataError::GenerationMismatch {
                        expected,
                        actual: existing.checkpoint_generation,
                    });
                }
                if existing.topic_epoch != args.topic_epoch {
                    return reject(MetadataError::EpochMismatch {
                        expected: args.topic_epoch,
                        actual: existing.topic_epoch,
                    });
                }
                // An unpinned cursor does not cross a lineage change on its
                // own (review): the same integer is a different position on
                // the other side of a split or merge, and the transition rule
                // that carries a cursor across is not served yet. The one
                // mismatch that is NOT a lineage change is the pre-lineage
                // snapshot's CAS token, accepted once above (review): a group
                // upgrading from it commits its head offset unpinned, and the
                // record normalizes to lineage zero as a pinned one would. The
                // guard holds whichever side is unpinned (review): a pinned
                // commit in a new lineage over a stored unpinned cursor would
                // otherwise cross on the segment-identity rule alone.
                if (args.segment_uuid.is_nil() || existing.segment_uuid.is_nil())
                    && !legacy_cursor_generation
                    && existing.range_generation != committed_range_generation
                {
                    return reject(MetadataError::invalid_transition(
                        "an unpinned cursor does not advance across a lineage change; the transition rule that carries it is not served yet",
                    ));
                }
                // A pin change — unpinned to pinned once the segment holding
                // the offset seals, pinned to unpinned, the legacy
                // normalization among them — within one lineage and epoch
                // (review): both offsets are positions in the same lineage,
                // so the same offset is the same position and is accepted;
                // only backward is refused. The segment-identity rule below,
                // which asks for a strictly higher offset across identities,
                // is for two SEGMENTS.
                // A head cursor moves either way within its lineage (#457
                // slice 2b): a rewind is the group's own decision — Kafka's
                // consumer may seek and commit where it seeks — and what
                // fences a stale writer is the CAS on the checkpoint
                // generation, not the offset. A pinned cursor keeps the
                // forward rule: it is the recovery protocol's, committed with
                // a segment's proof.
                let both_unpinned = args.segment_uuid.is_nil() && existing.segment_uuid.is_nil();
                let pin_change = args.segment_uuid.is_nil() != existing.segment_uuid.is_nil();
                if both_unpinned {
                    // Judged above: no segment field on an unpinned cursor.
                } else if pin_change {
                    if args.record_offset < existing.record_offset {
                        return reject(MetadataError::invalid_transition(
                            "cursor moved backward across a pin change",
                        ));
                    }
                } else if let Err(error) = cursor_is_forward_or_equal(&existing, &args) {
                    return reject(error);
                }
                let Some(next_generation) = existing.checkpoint_generation.checked_add(1) else {
                    return reject(MetadataError::limit(
                        "checkpoint generation space is exhausted",
                    ));
                };
                self.records.insert(
                    cursor_key,
                    MetaValue::GroupCursor(CursorCheckpointRecord {
                        topic_epoch: args.topic_epoch,
                        range_generation: committed_range_generation,
                        segment_uuid: args.segment_uuid,
                        segment_generation: args.segment_generation,
                        segment_root: args.segment_root,
                        record_offset: args.record_offset,
                        record_index: args.record_index,
                        lineage_transition_id: args.lineage_transition_id,
                        checkpoint_generation: next_generation,
                        committed_by_member: args.member_uuid,
                    }),
                );
                MetadataResponse::CursorCommitted {
                    checkpoint_generation: next_generation,
                }
            }
            (Some(_), Some(_)) => unreachable!("cursor keys only hold cursor records"),
        }
    }

    fn heartbeat_member(
        &mut self,
        apply_index: u64,
        group_uuid: Uuid,
        member_uuid: Uuid,
    ) -> MetadataResponse {
        let group_key = MetaKey::Group { group_uuid }.encode();
        if !matches!(self.records.get(&group_key), Some(MetaValue::Group(_))) {
            return reject(MetadataError::NotFound);
        }
        let member_key = MetaKey::GroupMember {
            group_uuid,
            member_uuid,
        }
        .encode();
        let Some(MetaValue::GroupMember(member)) = self.records.get_mut(&member_key) else {
            return reject(MetadataError::NotFound);
        };
        // Heartbeats are monotonic in apply order and never rewind. A replayed
        // lower index cannot appear because apply indices advance, but guard
        // anyway so identical state machines stay locked.
        if apply_index < member.last_heartbeat_apply_index {
            return reject(MetadataError::invalid_transition(
                "heartbeat apply index would rewind member liveness",
            ));
        }
        member.last_heartbeat_apply_index = apply_index;
        MetadataResponse::Ack {
            generation: member.generation,
        }
    }

    fn expire_stale_member(
        &mut self,
        group_uuid: Uuid,
        member_uuid: Uuid,
        stale_before_apply_index: u64,
    ) -> MetadataResponse {
        let group_key = MetaKey::Group { group_uuid }.encode();
        let Some(MetaValue::Group(group)) = self.records.get(&group_key) else {
            return reject(MetadataError::NotFound);
        };
        let Some(next_group_generation) = group.generation.checked_add(1) else {
            return reject(MetadataError::limit("group generation space is exhausted"));
        };
        let member_key = MetaKey::GroupMember {
            group_uuid,
            member_uuid,
        }
        .encode();
        let Some(MetaValue::GroupMember(member)) = self.records.get(&member_key) else {
            return reject(MetadataError::NotFound);
        };
        if member.last_heartbeat_apply_index >= stale_before_apply_index {
            return reject(MetadataError::invalid_transition(
                "member heartbeat is still within the live window",
            ));
        }
        // Drop membership and assignment only. Durable cursors remain so a
        // replacement member can resume lineage-aware progress.
        self.records.remove(&member_key);
        let Some(MetaValue::Group(group)) = self.records.get_mut(&group_key) else {
            unreachable!("group record was present above");
        };
        group.generation = next_group_generation;
        MetadataResponse::Ack {
            generation: next_group_generation,
        }
    }

    fn set_node_placement_attrs(
        &mut self,
        node_uuid: Uuid,
        failure_domain: &str,
        placement_weight: u32,
        expected_generation: u64,
    ) -> MetadataResponse {
        if failure_domain.len() > MAX_FAILURE_DOMAIN_BYTES {
            return reject(MetadataError::limit(format!(
                "failure domain must be 0..={MAX_FAILURE_DOMAIN_BYTES} bytes, got {}",
                failure_domain.len()
            )));
        }
        if placement_weight < MIN_PLACEMENT_WEIGHT {
            return reject(MetadataError::limit(format!(
                "placement weight must be >= {MIN_PLACEMENT_WEIGHT}"
            )));
        }
        let key = MetaKey::Node { node_uuid }.encode();
        let Some(MetaValue::Node(node)) = self.records.get_mut(&key) else {
            return reject(MetadataError::NotFound);
        };
        if node.generation != expected_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_generation,
                actual: node.generation,
            });
        }
        node.failure_domain = failure_domain.to_owned();
        node.placement_weight = placement_weight;
        node.generation += 1;
        MetadataResponse::Ack {
            generation: node.generation,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_segment_placement(
        &mut self,
        apply_index: u64,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        segment_uuid: Uuid,
        replication_factor: u8,
        replica_nodes: &[Uuid],
        expected_segment_generation: u64,
        expected_placement_generation: Option<u64>,
    ) -> MetadataResponse {
        let rf = usize::from(replication_factor);
        if !(1..=MAX_REPLICAS).contains(&rf) {
            return reject(MetadataError::limit(format!(
                "replication factor must be 1..={MAX_REPLICAS}, got {replication_factor}"
            )));
        }
        // RF is an independent durability claim: never infer it from the list
        // length alone, so an undersized proposal cannot silently drop
        // intended redundancy.
        if replica_nodes.len() != rf {
            return reject(MetadataError::invalid_transition(format!(
                "replica set length {} does not match replication_factor {replication_factor}",
                replica_nodes.len()
            )));
        }
        let mut seen = replica_nodes.to_vec();
        seen.sort_unstable();
        seen.dedup();
        if seen.len() != replica_nodes.len() {
            return reject(MetadataError::invalid_transition(
                "replica set contains duplicate node ids",
            ));
        }

        let segment_key = MetaKey::Segment {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let Some(MetaValue::Segment(segment)) = self.records.get(&segment_key) else {
            return reject(MetadataError::NotFound);
        };
        if segment.segment_generation != expected_segment_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_segment_generation,
                actual: segment.segment_generation,
            });
        }
        if segment.state != SegmentState::Verified {
            return reject(MetadataError::invalid_transition(
                "placement requires a verified segment",
            ));
        }

        // A placement under an active rebalance intent is locked: re-running
        // the deterministic assignment would clobber the temporary RF + 1 set
        // and orphan the intent. Cancel or complete the move first.
        let intent_key = MetaKey::SegmentRebalanceIntent {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        if self.records.contains_key(&intent_key) {
            return reject(MetadataError::invalid_transition(
                "placement is locked by an active rebalance intent",
            ));
        }

        let candidates = self.active_placement_candidates();
        let require_distinct = rf > 1;
        let expected = match select_replicas(segment_uuid, &candidates, rf, require_distinct) {
            Ok(nodes) => nodes,
            Err(error) => {
                return reject(MetadataError::invalid_transition(error.to_string()));
            }
        };
        if replica_nodes != expected.as_slice() {
            return reject(MetadataError::invalid_transition(
                "proposed replica set does not match deterministic placement",
            ));
        }

        let placement_key = MetaKey::SegmentPlacement {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        match (
            self.records.get(&placement_key),
            expected_placement_generation,
        ) {
            (None, None) => {
                self.records.insert(
                    placement_key,
                    MetaValue::SegmentPlacement(SegmentPlacementRecord {
                        generation: 0,
                        declared_replication_factor: replication_factor,
                        replica_nodes: replica_nodes.to_vec(),
                        committed_apply_index: apply_index,
                    }),
                );
                MetadataResponse::Ack { generation: 0 }
            }
            (None, Some(_)) => reject(MetadataError::NotFound),
            (Some(_), None) => reject(MetadataError::AlreadyExists),
            (Some(MetaValue::SegmentPlacement(existing)), Some(expected_generation)) => {
                if existing.generation != expected_generation {
                    return reject(MetadataError::GenerationMismatch {
                        expected: expected_generation,
                        actual: existing.generation,
                    });
                }
                let Some(next_generation) = existing.generation.checked_add(1) else {
                    return reject(MetadataError::limit(
                        "placement generation space is exhausted",
                    ));
                };
                self.records.insert(
                    placement_key,
                    MetaValue::SegmentPlacement(SegmentPlacementRecord {
                        generation: next_generation,
                        declared_replication_factor: replication_factor,
                        replica_nodes: replica_nodes.to_vec(),
                        committed_apply_index: apply_index,
                    }),
                );
                MetadataResponse::Ack {
                    generation: next_generation,
                }
            }
            (Some(_), Some(_)) => {
                unreachable!("placement keys only ever hold placement records")
            }
        }
    }

    fn commit_replacement_proof(
        &mut self,
        apply_index: u64,
        args: CommitReplacementProofArgs,
    ) -> MetadataResponse {
        if args.source_node_uuid == args.destination_node_uuid {
            return reject(MetadataError::invalid_transition(
                "replacement source and destination must differ",
            ));
        }
        if args.expected_length_bytes == 0 {
            return reject(MetadataError::limit(
                "replacement expected length must be > 0",
            ));
        }
        // Only authenticated content-root verification may authorize retirement.
        if args.verification_method != VerificationMethod::AuthenticatedContentRoot {
            return reject(MetadataError::invalid_transition(
                "unsupported verification method for replacement proof",
            ));
        }

        let range_key = MetaKey::Range {
            topic_uuid: args.topic_uuid,
            range_uuid: args.range_uuid,
        }
        .encode();
        let Some(MetaValue::Range(range)) = self.records.get(&range_key) else {
            return reject(MetadataError::NotFound);
        };
        let Some(lease) = range.lease.as_ref() else {
            return reject(MetadataError::invalid_transition(
                "range holds no active lease for replacement proof",
            ));
        };
        if args.fencing_epoch != lease.fencing_epoch {
            return reject(MetadataError::EpochMismatch {
                expected: args.fencing_epoch,
                actual: lease.fencing_epoch,
            });
        }

        let segment_key = MetaKey::Segment {
            topic_uuid: args.topic_uuid,
            range_uuid: args.range_uuid,
            segment_uuid: args.segment_uuid,
        }
        .encode();
        let Some(MetaValue::Segment(segment)) = self.records.get(&segment_key) else {
            return reject(MetadataError::NotFound);
        };
        if segment.segment_generation != args.expected_segment_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: args.expected_segment_generation,
                actual: segment.segment_generation,
            });
        }
        if !matches!(
            segment.state,
            SegmentState::Verified | SegmentState::Repairing
        ) {
            return reject(MetadataError::invalid_transition(
                "replacement proof requires a verified or repairing segment",
            ));
        }
        if segment.content_root != args.content_root {
            return reject(MetadataError::invalid_transition(
                "replacement proof content root does not match sealed segment",
            ));
        }

        for node_uuid in [
            args.source_node_uuid,
            args.destination_node_uuid,
            args.verifier_node_uuid,
        ] {
            let node_key = MetaKey::Node { node_uuid }.encode();
            let Some(MetaValue::Node(node)) = self.records.get(&node_key) else {
                return reject(MetadataError::NotFound);
            };
            if node.state == NodeState::Dead {
                return reject(MetadataError::invalid_transition(
                    "replacement proof references a dead node",
                ));
            }
        }

        // During an active rebalance intent only the intended move may be
        // proven; an unrelated proof would let retirement race the rebalance
        // and strand the intent.
        let intent_key = MetaKey::SegmentRebalanceIntent {
            topic_uuid: args.topic_uuid,
            range_uuid: args.range_uuid,
            segment_uuid: args.segment_uuid,
        }
        .encode();
        if let Some(MetaValue::RebalanceIntent(intent)) = self.records.get(&intent_key) {
            if intent.from_node_uuid != args.source_node_uuid
                || intent.to_node_uuid != args.destination_node_uuid
            {
                return reject(MetadataError::invalid_transition(
                    "replacement proof does not match the active rebalance intent",
                ));
            }
        }

        let proof_key = MetaKey::SegmentReplacementProof {
            topic_uuid: args.topic_uuid,
            range_uuid: args.range_uuid,
            segment_uuid: args.segment_uuid,
        }
        .encode();
        let proof_generation = match self.records.get(&proof_key) {
            None => 0,
            Some(MetaValue::ReplacementProof(existing)) => {
                if existing.fencing_epoch == args.fencing_epoch {
                    return reject(MetadataError::AlreadyExists);
                }
                if existing.segment_generation != args.expected_segment_generation
                    || existing.content_root != args.content_root
                    || existing.expected_length_bytes != args.expected_length_bytes
                    || existing.source_node_uuid != args.source_node_uuid
                    || existing.destination_node_uuid != args.destination_node_uuid
                    || existing.verification_method != args.verification_method
                {
                    return reject(MetadataError::invalid_transition(
                        "stale replacement proof identity does not match the new proof",
                    ));
                }
                let Some(next_generation) = existing.generation.checked_add(1) else {
                    return reject(MetadataError::limit(
                        "replacement proof generation space is exhausted",
                    ));
                };
                next_generation
            }
            Some(_) => unreachable!("replacement-proof keys only hold proof records"),
        };
        self.records.insert(
            proof_key,
            MetaValue::ReplacementProof(ReplacementProofRecord {
                generation: proof_generation,
                segment_generation: args.expected_segment_generation,
                content_root: args.content_root,
                expected_length_bytes: args.expected_length_bytes,
                source_node_uuid: args.source_node_uuid,
                destination_node_uuid: args.destination_node_uuid,
                fencing_epoch: args.fencing_epoch,
                verification_method: args.verification_method,
                verifier_node_uuid: args.verifier_node_uuid,
                verified_at_apply_index: apply_index,
                verified_term: args.verified_term,
            }),
        );
        MetadataResponse::Ack {
            generation: proof_generation,
        }
    }

    fn plan_replica_retirement(
        &mut self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        segment_uuid: Uuid,
        retiring_node_uuid: Uuid,
        expected_segment_generation: u64,
        fencing_epoch: u64,
    ) -> MetadataResponse {
        let range_key = MetaKey::Range {
            topic_uuid,
            range_uuid,
        }
        .encode();
        let Some(MetaValue::Range(range)) = self.records.get(&range_key) else {
            return reject(MetadataError::NotFound);
        };
        let Some(lease) = range.lease.as_ref() else {
            return reject(MetadataError::invalid_transition(
                "range holds no active lease for retirement planning",
            ));
        };
        if fencing_epoch != lease.fencing_epoch {
            return reject(MetadataError::EpochMismatch {
                expected: fencing_epoch,
                actual: lease.fencing_epoch,
            });
        }

        // While a rebalance intent is in flight, the only replica that may be
        // retired is the intent's source: retiring any other node would drop
        // the segment below its declared replication factor mid-move.
        let intent_key = MetaKey::SegmentRebalanceIntent {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        if let Some(MetaValue::RebalanceIntent(intent)) = self.records.get(&intent_key) {
            if intent.from_node_uuid != retiring_node_uuid {
                return reject(MetadataError::invalid_transition(
                    "segment has an active rebalance intent for a different node",
                ));
            }
        }

        let proof_key = MetaKey::SegmentReplacementProof {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let Some(MetaValue::ReplacementProof(proof)) = self.records.get(&proof_key) else {
            return reject(MetadataError::invalid_transition(
                "replica retirement requires a committed replacement proof",
            ));
        };
        if proof.segment_generation != expected_segment_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_segment_generation,
                actual: proof.segment_generation,
            });
        }
        if proof.fencing_epoch != fencing_epoch {
            return reject(MetadataError::EpochMismatch {
                expected: fencing_epoch,
                actual: proof.fencing_epoch,
            });
        }
        if proof.destination_node_uuid == retiring_node_uuid {
            return reject(MetadataError::invalid_transition(
                "cannot retire the verified replacement destination",
            ));
        }
        if proof.source_node_uuid != retiring_node_uuid {
            return reject(MetadataError::invalid_transition(
                "retiring node is not the replacement proof source",
            ));
        }
        let proof_content_root = proof.content_root;
        let placement_key = MetaKey::SegmentPlacement {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let Some(MetaValue::SegmentPlacement(placement)) = self.records.get(&placement_key) else {
            return reject(MetadataError::invalid_transition(
                "replica retirement requires a committed segment placement",
            ));
        };
        if !placement
            .replica_nodes
            .contains(&proof.destination_node_uuid)
        {
            return reject(MetadataError::invalid_transition(
                "placement does not contain the verified replacement destination",
            ));
        }
        if !placement.replica_nodes.contains(&retiring_node_uuid) {
            return reject(MetadataError::invalid_transition(
                "placement does not contain the retiring source replica",
            ));
        }

        let segment_key = MetaKey::Segment {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let Some(MetaValue::Segment(segment)) = self.records.get_mut(&segment_key) else {
            return reject(MetadataError::NotFound);
        };
        if segment.segment_generation != expected_segment_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_segment_generation,
                actual: segment.segment_generation,
            });
        }
        if segment.content_root != proof_content_root {
            return reject(MetadataError::invalid_transition(
                "segment content root no longer matches replacement proof",
            ));
        }
        if segment.state != SegmentState::Verified {
            return reject(MetadataError::invalid_transition(
                "retirement planning requires a verified segment",
            ));
        }
        let Some(next_generation) = segment.segment_generation.checked_add(1) else {
            return reject(MetadataError::limit(
                "segment generation space is exhausted",
            ));
        };
        segment.state = SegmentState::RetirePlanned;
        segment.segment_generation = next_generation;
        MetadataResponse::Ack {
            generation: next_generation,
        }
    }

    fn confirm_replica_retired(
        &mut self,
        apply_index: u64,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        segment_uuid: Uuid,
        retiring_node_uuid: Uuid,
        expected_segment_generation: u64,
    ) -> MetadataResponse {
        let proof_key = MetaKey::SegmentReplacementProof {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let Some(MetaValue::ReplacementProof(proof)) = self.records.get(&proof_key) else {
            return reject(MetadataError::invalid_transition(
                "replica retirement confirmation requires a committed replacement proof",
            ));
        };
        if proof.source_node_uuid != retiring_node_uuid {
            return reject(MetadataError::invalid_transition(
                "retiring node is not the replacement proof source",
            ));
        }
        let destination = proof.destination_node_uuid;

        // A rebalance intent matching the proof completes with this
        // confirmation: the intent record is removed in the same apply so the
        // whole move commits or rejects as one unit.
        let intent_key = MetaKey::SegmentRebalanceIntent {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let completes_rebalance = matches!(
            self.records.get(&intent_key),
            Some(MetaValue::RebalanceIntent(intent))
                if intent.from_node_uuid == retiring_node_uuid
                    && intent.to_node_uuid == destination
        );

        // Apply is all-or-nothing: validate every rejection path — segment
        // AND placement — before mutating either record, so a rejected
        // command never leaves the segment half-retired and unretryable.
        let segment_key = MetaKey::Segment {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let Some(MetaValue::Segment(segment)) = self.records.get(&segment_key) else {
            return reject(MetadataError::NotFound);
        };
        if segment.segment_generation != expected_segment_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_segment_generation,
                actual: segment.segment_generation,
            });
        }
        if segment.state != SegmentState::RetirePlanned {
            return reject(MetadataError::invalid_transition(
                "retirement confirmation requires RETIRE_PLANNED",
            ));
        }
        let Some(next_generation) = segment.segment_generation.checked_add(1) else {
            return reject(MetadataError::limit(
                "segment generation space is exhausted",
            ));
        };

        let placement_key = MetaKey::SegmentPlacement {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let (next_placement_generation, has_surviving_placement) =
            match self.records.get(&placement_key) {
                Some(MetaValue::SegmentPlacement(placement)) => {
                    if !placement.replica_nodes.contains(&destination) {
                        return reject(MetadataError::invalid_transition(
                            "placement no longer contains the verified replacement destination",
                        ));
                    }
                    if !placement.replica_nodes.contains(&retiring_node_uuid) {
                        return reject(MetadataError::invalid_transition(
                            "placement no longer contains the retiring source replica",
                        ));
                    }
                    let Some(next) = placement.generation.checked_add(1) else {
                        return reject(MetadataError::limit(
                            "placement generation space is exhausted",
                        ));
                    };
                    (Some(next), true)
                }
                _ => (None, false),
            };

        // Every rejection has been ruled out; mutate both records. Replica
        // retirement consumes its proof so a later repair/rebalance can
        // commit fresh evidence under the segment's new CAS generation.
        if let Some(MetaValue::Segment(segment)) = self.records.get_mut(&segment_key) {
            segment.state = if has_surviving_placement {
                SegmentState::Verified
            } else {
                SegmentState::Retired
            };
            segment.segment_generation = next_generation;
        }
        if let Some(next_placement_generation) = next_placement_generation {
            if let Some(MetaValue::SegmentPlacement(placement)) =
                self.records.get_mut(&placement_key)
            {
                // Drop the retiring replica; the verified destination remains.
                // The declared replication factor is a durability target and
                // is deliberately preserved — never rewritten from the list
                // length — so a shrunken set stays visibly below target.
                placement
                    .replica_nodes
                    .retain(|node| *node != retiring_node_uuid);
                placement.generation = next_placement_generation;
                placement.committed_apply_index = apply_index;
            }
        }
        if completes_rebalance {
            self.records.remove(&intent_key);
        }
        self.records.remove(&proof_key);

        MetadataResponse::Ack {
            generation: next_generation,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn propose_rebalance(
        &mut self,
        apply_index: u64,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        segment_uuid: Uuid,
        from_node_uuid: Uuid,
        to_node_uuid: Uuid,
        expected_placement_generation: u64,
    ) -> MetadataResponse {
        // Existence first: segment, placement, then the destination node.
        let segment_key = MetaKey::Segment {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let Some(MetaValue::Segment(segment)) = self.records.get(&segment_key) else {
            return reject(MetadataError::NotFound);
        };
        let placement_key = MetaKey::SegmentPlacement {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let Some(MetaValue::SegmentPlacement(placement)) = self.records.get(&placement_key) else {
            return reject(MetadataError::NotFound);
        };
        let Some(MetaValue::Node(to_node)) = self.records.get(
            &MetaKey::Node {
                node_uuid: to_node_uuid,
            }
            .encode(),
        ) else {
            return reject(MetadataError::NotFound);
        };
        // Generation CAS on the placement record being mutated.
        if placement.generation != expected_placement_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_placement_generation,
                actual: placement.generation,
            });
        }
        // One in-flight rebalance per segment: a live intent blocks a second
        // proposal outright.
        let intent_key = MetaKey::SegmentRebalanceIntent {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        if self.records.contains_key(&intent_key) {
            return reject(MetadataError::AlreadyExists);
        }
        // Semantic guards, all validated before any mutation.
        if segment.state != SegmentState::Verified {
            return reject(MetadataError::invalid_transition(
                "rebalance requires a verified segment",
            ));
        }
        // A pre-existing proof belongs to a repair/retirement already under
        // way; the rebalance lifecycle must start before its proof.
        let proof_key = MetaKey::SegmentReplacementProof {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        if self.records.contains_key(&proof_key) {
            return reject(MetadataError::invalid_transition(
                "segment already has a committed replacement proof",
            ));
        }
        if from_node_uuid == to_node_uuid {
            return reject(MetadataError::invalid_transition(
                "rebalance source and destination must differ",
            ));
        }
        if !placement.replica_nodes.contains(&from_node_uuid) {
            return reject(MetadataError::invalid_transition(
                "rebalance source is not in the current placement",
            ));
        }
        if placement.replica_nodes.contains(&to_node_uuid) {
            return reject(MetadataError::invalid_transition(
                "rebalance destination is already in the placement",
            ));
        }
        if to_node.state != NodeState::Active {
            return reject(MetadataError::invalid_transition(format!(
                "rebalance destination {to_node_uuid} is {}, not active",
                to_node.state
            )));
        }
        if to_node.placement_weight < MIN_PLACEMENT_WEIGHT {
            return reject(MetadataError::invalid_transition(
                "rebalance destination has no placement weight",
            ));
        }
        // The temporary set may hold exactly one replica above the declared
        // bound (add-before-retire); a second concurrent expansion is
        // impossible because the intent record is exclusive.
        if placement.replica_nodes.len() >= MAX_TRANSIENT_REPLICAS {
            return reject(MetadataError::limit(format!(
                "placement already holds {MAX_TRANSIENT_REPLICAS} replicas"
            )));
        }
        // Preserve the distinct-failure-domain durability constraint that
        // deterministic placement enforced: when RF > 1, the destination
        // must not share a domain with any replica that SURVIVES the move
        // (the source is leaving, so its domain is free to reuse).
        if usize::from(placement.declared_replication_factor) > 1 {
            for survivor in placement
                .replica_nodes
                .iter()
                .filter(|node| **node != from_node_uuid)
            {
                let survivor_key = MetaKey::Node {
                    node_uuid: *survivor,
                }
                .encode();
                let Some(MetaValue::Node(survivor_node)) = self.records.get(&survivor_key) else {
                    return reject(MetadataError::invalid_transition(format!(
                        "surviving replica {survivor} has no node record"
                    )));
                };
                if survivor_node.failure_domain == to_node.failure_domain {
                    return reject(MetadataError::invalid_transition(format!(
                        "rebalance destination shares failure domain {:?} with surviving replica {survivor}",
                        to_node.failure_domain
                    )));
                }
            }
        }
        let Some(next_placement_generation) = placement.generation.checked_add(1) else {
            return reject(MetadataError::limit(
                "placement generation space is exhausted",
            ));
        };

        // Every rejection has been ruled out; record the intent and add the
        // destination so the segment never runs below its declared RF.
        self.records.insert(
            intent_key,
            MetaValue::RebalanceIntent(RebalanceIntentRecord {
                from_node_uuid,
                to_node_uuid,
                proposed_at_apply_index: apply_index,
                placement_generation_at_proposal: expected_placement_generation,
            }),
        );
        let Some(MetaValue::SegmentPlacement(placement)) = self.records.get_mut(&placement_key)
        else {
            unreachable!("placement record was present above and apply is single-threaded");
        };
        placement.replica_nodes.push(to_node_uuid);
        placement.generation = next_placement_generation;
        placement.committed_apply_index = apply_index;
        MetadataResponse::Ack {
            generation: next_placement_generation,
        }
    }

    fn cancel_rebalance(
        &mut self,
        apply_index: u64,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        segment_uuid: Uuid,
        expected_placement_generation: u64,
    ) -> MetadataResponse {
        let intent_key = MetaKey::SegmentRebalanceIntent {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let Some(MetaValue::RebalanceIntent(intent)) = self.records.get(&intent_key) else {
            return reject(MetadataError::NotFound);
        };
        let intent = intent.clone();
        let placement_key = MetaKey::SegmentPlacement {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let Some(MetaValue::SegmentPlacement(placement)) = self.records.get(&placement_key) else {
            return reject(MetadataError::NotFound);
        };
        if placement.generation != expected_placement_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_placement_generation,
                actual: placement.generation,
            });
        }
        // Once the move's replacement proof is committed the copy is verified
        // evidence; the move must complete via retirement, not be cancelled.
        let proof_key = MetaKey::SegmentReplacementProof {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        if let Some(MetaValue::ReplacementProof(proof)) = self.records.get(&proof_key) {
            if proof.source_node_uuid == intent.from_node_uuid
                && proof.destination_node_uuid == intent.to_node_uuid
            {
                return reject(MetadataError::invalid_transition(
                    "cannot cancel a rebalance whose replacement proof is committed",
                ));
            }
        }
        let Some(next_placement_generation) = placement.generation.checked_add(1) else {
            return reject(MetadataError::limit(
                "placement generation space is exhausted",
            ));
        };

        // Every rejection has been ruled out; drop the intent and the
        // destination replica it added (a no-op retain if an unrelated
        // retirement already removed it).
        self.records.remove(&intent_key);
        let Some(MetaValue::SegmentPlacement(placement)) = self.records.get_mut(&placement_key)
        else {
            unreachable!("placement record was present above and apply is single-threaded");
        };
        placement
            .replica_nodes
            .retain(|node| *node != intent.to_node_uuid);
        placement.generation = next_placement_generation;
        placement.committed_apply_index = apply_index;
        MetadataResponse::Ack {
            generation: next_placement_generation,
        }
    }

    fn commit_tier_evidence(
        &mut self,
        apply_index: u64,
        args: CommitTierEvidenceArgs,
    ) -> MetadataResponse {
        // Bounds first: the codec already rejects these, but apply re-checks
        // them so a hand-constructed command cannot bypass the invariants.
        if args.byte_length == 0 {
            return reject(MetadataError::limit("tier byte length must be > 0"));
        }
        if args.backend_id.is_empty() || args.backend_id.len() > MAX_TIER_BACKEND_ID_BYTES {
            return reject(MetadataError::limit(format!(
                "tier backend id must be 1..={MAX_TIER_BACKEND_ID_BYTES} bytes, got {}",
                args.backend_id.len()
            )));
        }
        if args.object_uri.is_empty() || args.object_uri.len() > MAX_TIER_OBJECT_URI_BYTES {
            return reject(MetadataError::limit(format!(
                "tier object uri must be 1..={MAX_TIER_OBJECT_URI_BYTES} bytes, got {}",
                args.object_uri.len()
            )));
        }
        if let Some(version_id) = &args.manifest_version_id {
            if version_id.len() > MAX_TIER_VERSION_ID_BYTES {
                return reject(MetadataError::limit(format!(
                    "tier manifest version id must be <= {MAX_TIER_VERSION_ID_BYTES} bytes, got {}",
                    version_id.len()
                )));
            }
        }
        if let Some(version_id) = &args.object_version_id {
            if version_id.is_empty() || version_id.len() > MAX_TIER_VERSION_ID_BYTES {
                return reject(MetadataError::limit(format!(
                    "tier object version id must be 1..={MAX_TIER_VERSION_ID_BYTES} bytes, got {}",
                    version_id.len()
                )));
            }
        }
        // Only authenticated content-root verification may become deletion
        // authority (the ADR rule: object-store replication by itself is not
        // VTOP verification).
        if args.verification_method != VerificationMethod::AuthenticatedContentRoot {
            return reject(MetadataError::invalid_transition(
                "unsupported verification method for tier evidence",
            ));
        }

        let range_key = MetaKey::Range {
            topic_uuid: args.topic_uuid,
            range_uuid: args.range_uuid,
        }
        .encode();
        let Some(MetaValue::Range(range)) = self.records.get(&range_key) else {
            return reject(MetadataError::NotFound);
        };
        let Some(lease) = range.lease.as_ref() else {
            return reject(MetadataError::invalid_transition(
                "range holds no active lease for tier evidence",
            ));
        };
        if args.fencing_epoch != lease.fencing_epoch {
            return reject(MetadataError::EpochMismatch {
                expected: args.fencing_epoch,
                actual: lease.fencing_epoch,
            });
        }

        let segment_key = MetaKey::Segment {
            topic_uuid: args.topic_uuid,
            range_uuid: args.range_uuid,
            segment_uuid: args.segment_uuid,
        }
        .encode();
        let Some(MetaValue::Segment(segment)) = self.records.get(&segment_key) else {
            return reject(MetadataError::NotFound);
        };
        if segment.segment_generation != args.expected_segment_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: args.expected_segment_generation,
                actual: segment.segment_generation,
            });
        }
        if segment.state != SegmentState::Verified {
            return reject(MetadataError::invalid_transition(
                "tier evidence requires a verified segment",
            ));
        }
        if segment.content_root != args.content_root {
            return reject(MetadataError::invalid_transition(
                "tier evidence content root does not match the sealed segment",
            ));
        }

        let verifier_key = MetaKey::Node {
            node_uuid: args.verifier_node_uuid,
        }
        .encode();
        let Some(MetaValue::Node(verifier)) = self.records.get(&verifier_key) else {
            return reject(MetadataError::NotFound);
        };
        if verifier.state == NodeState::Dead {
            return reject(MetadataError::invalid_transition(
                "tier evidence verifier node is dead",
            ));
        }

        let tier_key = MetaKey::SegmentTierCopy {
            topic_uuid: args.topic_uuid,
            range_uuid: args.range_uuid,
            segment_uuid: args.segment_uuid,
        }
        .encode();
        if self.records.contains_key(&tier_key) {
            return reject(MetadataError::AlreadyExists);
        }
        // The segment record itself is NOT mutated (same as
        // CommitReplacementProof), so the pinned generation still matches at
        // PlanRetention time unless something else moved the segment.
        self.records.insert(
            tier_key,
            MetaValue::TierCopy(TierCopyRecord {
                generation: 0,
                segment_generation: args.expected_segment_generation,
                content_root: args.content_root,
                byte_length: args.byte_length,
                backend_id: args.backend_id,
                object_uri: args.object_uri,
                object_version_id: args.object_version_id,
                manifest_version_id: args.manifest_version_id,
                manifest_core_digest: args.manifest_core_digest,
                verification_method: args.verification_method,
                verifier_node_uuid: args.verifier_node_uuid,
                verified_at_apply_index: apply_index,
                verified_term: args.verified_term,
                fencing_epoch: args.fencing_epoch,
            }),
        );
        MetadataResponse::Ack { generation: 0 }
    }

    fn set_topic_retention_policy(
        &mut self,
        topic_uuid: Uuid,
        unarchived_deletion_allowed: bool,
        expected_generation: Option<u64>,
    ) -> MetadataResponse {
        let topic_key = MetaKey::Topic { topic_uuid }.encode();
        if !matches!(self.records.get(&topic_key), Some(MetaValue::Topic(_))) {
            return reject(MetadataError::NotFound);
        }
        let policy_key = MetaKey::TopicRetentionPolicy { topic_uuid }.encode();
        match (self.records.get_mut(&policy_key), expected_generation) {
            (None, None) => {
                self.records.insert(
                    policy_key,
                    MetaValue::TopicRetentionPolicy(TopicRetentionPolicyRecord {
                        generation: 0,
                        unarchived_deletion_allowed,
                    }),
                );
                MetadataResponse::Ack { generation: 0 }
            }
            (None, Some(_)) => reject(MetadataError::NotFound),
            (Some(_), None) => reject(MetadataError::AlreadyExists),
            (Some(MetaValue::TopicRetentionPolicy(policy)), Some(expected)) => {
                if policy.generation != expected {
                    return reject(MetadataError::GenerationMismatch {
                        expected,
                        actual: policy.generation,
                    });
                }
                let Some(next_generation) = policy.generation.checked_add(1) else {
                    return reject(MetadataError::limit(
                        "retention policy generation space is exhausted",
                    ));
                };
                policy.unarchived_deletion_allowed = unarchived_deletion_allowed;
                policy.generation = next_generation;
                MetadataResponse::Ack {
                    generation: next_generation,
                }
            }
            (Some(_), Some(_)) => {
                unreachable!("retention policy keys only ever hold policy records")
            }
        }
    }

    fn plan_retention(
        &mut self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        segment_uuid: Uuid,
        expected_segment_generation: u64,
        fencing_epoch: u64,
    ) -> MetadataResponse {
        // Retention is an act of current leaseholder authority, mirroring
        // plan_replica_retirement: no lease, no deletion authorization.
        let range_key = MetaKey::Range {
            topic_uuid,
            range_uuid,
        }
        .encode();
        let Some(MetaValue::Range(range)) = self.records.get(&range_key) else {
            return reject(MetadataError::NotFound);
        };
        let Some(lease) = range.lease.as_ref() else {
            return reject(MetadataError::invalid_transition(
                "range holds no active lease for retention planning",
            ));
        };
        if fencing_epoch != lease.fencing_epoch {
            return reject(MetadataError::EpochMismatch {
                expected: fencing_epoch,
                actual: lease.fencing_epoch,
            });
        }

        let segment_key = MetaKey::Segment {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let Some(MetaValue::Segment(segment)) = self.records.get(&segment_key) else {
            return reject(MetadataError::NotFound);
        };
        if segment.segment_generation != expected_segment_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_segment_generation,
                actual: segment.segment_generation,
            });
        }
        // This alone excludes retention during repair, after quarantine, and
        // during a replica retirement.
        if segment.state != SegmentState::Verified {
            return reject(MetadataError::invalid_transition(
                "retention planning requires a verified segment",
            ));
        }
        let segment_content_root = segment.content_root;
        let segment_next_offset = segment.next_offset;

        // Planning retention mid-move would strand the intent, violating the
        // add-before-retire discipline.
        let intent_key = MetaKey::SegmentRebalanceIntent {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        if self.records.contains_key(&intent_key) {
            return reject(MetadataError::invalid_transition(
                "segment has an active rebalance intent",
            ));
        }
        // Mirrors propose_rebalance's guard: retention must not race an
        // in-flight verified move.
        let proof_key = MetaKey::SegmentReplacementProof {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        if self.records.contains_key(&proof_key) {
            return reject(MetadataError::invalid_transition(
                "segment has a committed replacement proof; complete or resolve the replica retirement first",
            ));
        }

        // The evidence gate — the point of this slice. A present-but-
        // mismatched tier copy REJECTS; it never falls through to the policy
        // branch (fail-closed).
        let tier_key = MetaKey::SegmentTierCopy {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let archived = match self.records.get(&tier_key) {
            Some(MetaValue::TierCopy(evidence)) => {
                // Tier evidence is bound to immutable segment identity (the
                // key's segment UUID plus the sealed content root), not the
                // lifecycle CAS token. Planning/cancelling retention or a
                // replica move may bump `segment_generation` without changing
                // a byte, and must not strand a still-valid cold copy.
                if evidence.content_root != segment_content_root {
                    return reject(MetadataError::invalid_transition(
                        "tier evidence content root does not match the sealed segment",
                    ));
                }
                // Deletion authority requires an immutable cold copy: without
                // the object version pin a later overwrite of `object_uri`
                // could redirect rehydration after the local replicas are
                // retired. The CLI refuses to commit unpinned evidence, but
                // the state machine is the trust boundary — a hand-built
                // admin proposal, or a legacy snapshot record, can carry
                // `object_version_id: None`. Unpinned evidence counts as NO
                // archive evidence (the record itself stays as the audit
                // anchor); the policy branch below is the operator escape
                // hatch, exactly as if no evidence existed.
                evidence.object_version_id.is_some()
            }
            Some(_) => unreachable!("tier-copy keys only ever hold tier-copy records"),
            None => false,
        };
        if !archived {
            let policy_key = MetaKey::TopicRetentionPolicy { topic_uuid }.encode();
            let allowed = matches!(
                self.records.get(&policy_key),
                Some(MetaValue::TopicRetentionPolicy(policy))
                    if policy.unarchived_deletion_allowed
            );
            // An absent policy record is the fail-closed default.
            if !allowed {
                return reject(MetadataError::invalid_transition(
                    "retention requires pinned tier evidence or an explicit unarchived-deletion policy",
                ));
            }
        }

        // Cursor protection over stage-7 state: only *durable committed
        // cursors* protect data. A member assigned the range that has never
        // committed holds no durable claim (stage 7: durable cursors are the
        // ownership; membership is ephemeral). Offsets are logical and
        // monotonic within a range's lineage stream, so one comparison covers
        // both a cursor inside this segment and a cursor in an older segment
        // that will still need this one; a cursor at exactly `next_offset`
        // has fully consumed the segment and does not block.
        for (key_bytes, value) in &self.records {
            let Ok(MetaKey::GroupCursor {
                group_uuid,
                topic_uuid: cursor_topic,
                range_uuid: cursor_range,
            }) = MetaKey::decode(key_bytes)
            else {
                continue;
            };
            if cursor_topic != topic_uuid || cursor_range != range_uuid {
                continue;
            }
            let MetaValue::GroupCursor(cursor) = value else {
                continue;
            };
            if cursor.record_offset < segment_next_offset {
                return reject(MetadataError::invalid_transition(format!(
                    "group cursor {group_uuid} at offset {} is below segment end {}",
                    cursor.record_offset, segment_next_offset
                )));
            }
        }

        let Some(MetaValue::Segment(segment)) = self.records.get_mut(&segment_key) else {
            unreachable!("segment record was present above and apply is single-threaded");
        };
        let Some(next_generation) = segment.segment_generation.checked_add(1) else {
            return reject(MetadataError::limit(
                "segment generation space is exhausted",
            ));
        };
        segment.state = SegmentState::RetentionPlanned;
        segment.segment_generation = next_generation;
        MetadataResponse::Ack {
            generation: next_generation,
        }
    }

    fn confirm_retention_expired(
        &mut self,
        apply_index: u64,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        segment_uuid: Uuid,
        expected_segment_generation: u64,
    ) -> MetadataResponse {
        // Apply is all-or-nothing: validate every rejection path — segment
        // AND placement — before mutating either record.
        let segment_key = MetaKey::Segment {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let Some(MetaValue::Segment(segment)) = self.records.get(&segment_key) else {
            return reject(MetadataError::NotFound);
        };
        if segment.segment_generation != expected_segment_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_segment_generation,
                actual: segment.segment_generation,
            });
        }
        if segment.state != SegmentState::RetentionPlanned {
            return reject(MetadataError::invalid_transition(
                "retention confirmation requires RETENTION_PLANNED",
            ));
        }
        let Some(next_generation) = segment.segment_generation.checked_add(1) else {
            return reject(MetadataError::limit(
                "segment generation space is exhausted",
            ));
        };

        let placement_key = MetaKey::SegmentPlacement {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let next_placement_generation = match self.records.get(&placement_key) {
            Some(MetaValue::SegmentPlacement(placement)) => {
                let Some(next) = placement.generation.checked_add(1) else {
                    return reject(MetadataError::limit(
                        "placement generation space is exhausted",
                    ));
                };
                Some(next)
            }
            _ => None,
        };

        // Every rejection has been ruled out; mutate both records in one
        // apply. The segment and tier-copy records are retained forever: the
        // durable audit reads "target RF n, zero local replicas, tier
        // evidence at key X" — the full-circle record.
        if let Some(MetaValue::Segment(segment)) = self.records.get_mut(&segment_key) {
            segment.state = SegmentState::RetentionExpired;
            segment.segment_generation = next_generation;
        }
        if let Some(next_placement_generation) = next_placement_generation {
            if let Some(MetaValue::SegmentPlacement(placement)) =
                self.records.get_mut(&placement_key)
            {
                // Empty the replica set but preserve the declared replication
                // factor verbatim: the durability target is never rewritten
                // from the list length.
                placement.replica_nodes.clear();
                placement.generation = next_placement_generation;
                placement.committed_apply_index = apply_index;
            }
        }
        MetadataResponse::Ack {
            generation: next_generation,
        }
    }

    fn cancel_retention(
        &mut self,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        segment_uuid: Uuid,
        expected_segment_generation: u64,
    ) -> MetadataResponse {
        let segment_key = MetaKey::Segment {
            topic_uuid,
            range_uuid,
            segment_uuid,
        }
        .encode();
        let Some(MetaValue::Segment(segment)) = self.records.get(&segment_key) else {
            return reject(MetadataError::NotFound);
        };
        if segment.segment_generation != expected_segment_generation {
            return reject(MetadataError::GenerationMismatch {
                expected: expected_segment_generation,
                actual: segment.segment_generation,
            });
        }
        if segment.state != SegmentState::RetentionPlanned {
            return reject(MetadataError::invalid_transition(
                "retention cancellation requires RETENTION_PLANNED",
            ));
        }
        // PlanRetention is the durable deletion authorization. The state
        // machine has no proof that workers have not already removed one or
        // more replicas, so restoring Verified here would make possibly
        // deleted replicas readable again. Recovery must complete retention
        // or establish fresh verified placement evidence through repair.
        // The command is deprecated — retained on the wire for
        // compatibility only — and every path below fails closed.
        reject(MetadataError::invalid_transition(
            "retention cannot be cancelled after deletion is authorized",
        ))
    }

    /// The nodes a placement may be built from, as the state machine sees them.
    ///
    /// `pub(crate)` so a linearizable read can compute the placement the
    /// algorithm WOULD choose (#308). An operator can see neither this set nor
    /// the rendezvous, and `commit_segment_placement` compares their proposal
    /// against it positionally — so without a way to ask, a first placement
    /// could only be reached by guessing an order and resubmitting until one
    /// was accepted.
    pub(crate) fn active_placement_candidates(&self) -> Vec<PlacementCandidate> {
        let mut candidates = Vec::new();
        for (key_bytes, value) in &self.records {
            let Ok(MetaKey::Node { node_uuid }) = MetaKey::decode(key_bytes) else {
                continue;
            };
            let MetaValue::Node(node) = value else {
                continue;
            };
            if node.state != NodeState::Active {
                continue;
            }
            if node.placement_weight < MIN_PLACEMENT_WEIGHT {
                continue;
            }
            candidates.push(PlacementCandidate {
                node_uuid,
                failure_domain: node.failure_domain.clone(),
                weight: node.placement_weight,
            });
        }
        candidates
    }

    /// Encode the full state — sorted records plus the dedup FIFO — as one
    /// canonical byte string. Identical states always produce identical
    /// bytes, which the snapshot determinism tests pin.
    pub fn encode_snapshot(&self) -> Result<Vec<u8>, CodecError> {
        let payload = self.encode_unchecked()?;
        Self::check_snapshot(&payload)?;
        Ok(payload)
    }

    /// The payload without the [`Self::check_snapshot`] it needs before it is
    /// used: a caller that holds a lock on the state checks it afterwards.
    pub(crate) fn encode_unchecked(&self) -> Result<Vec<u8>, CodecError> {
        let mut out = Vec::with_capacity(64 + self.records.len() * 64);
        put_u16(&mut out, SNAPSHOT_PAYLOAD_VERSION);
        let record_count = u32::try_from(self.records.len())
            .ok()
            .filter(|count| *count <= MAX_SNAPSHOT_RECORDS)
            .ok_or(CodecError::BoundExceeded {
                what: "snapshot record count",
                actual: self.records.len(),
                maximum: MAX_SNAPSHOT_RECORDS as usize,
            })?;
        put_u32(&mut out, record_count);
        for (key, value) in &self.records {
            if key.len() > MAX_SNAPSHOT_KEY_BYTES {
                return Err(CodecError::BoundExceeded {
                    what: "snapshot key",
                    actual: key.len(),
                    maximum: MAX_SNAPSHOT_KEY_BYTES,
                });
            }
            put_u16(&mut out, key.len() as u16);
            out.extend_from_slice(key);
            let encoded = value.encode()?;
            put_u32(&mut out, encoded.len() as u32);
            out.extend_from_slice(&encoded);
        }
        put_u32(&mut out, self.dedup_order.len() as u32);
        for request_id in &self.dedup_order {
            let response = self
                .dedup_responses
                .get(request_id)
                .expect("dedup order and dedup responses always agree");
            put_uuid(&mut out, *request_id);
            let encoded = response.encode()?;
            put_u32(&mut out, encoded.len() as u32);
            out.extend_from_slice(&encoded);
        }
        Ok(out)
    }

    /// Read a payload back exactly as [`Self::decode_snapshot`] will (#657).
    /// A record the reader refuses fails HERE, where it was written, and not
    /// on the restart of a voter or the catch-up of a follower that is sent
    /// it - each of which costs the metadata tier a member.
    pub(crate) fn check_snapshot(bytes: &[u8]) -> Result<(), CodecError> {
        read_snapshot(bytes, |_, _| {}).map(drop)
    }

    /// A state whose payload no reader takes: a range with three parents.
    #[cfg(test)]
    pub(crate) fn refused_by_its_reader_for_test() -> Self {
        let mut machine = Self::new();
        let topic_uuid = Uuid::from_u128(20);
        let key = MetaKey::Range {
            topic_uuid,
            range_uuid: Uuid::from_u128(21),
        };
        let range = RangeRecord {
            generation: 1,
            key_prefix: 0,
            key_prefix_bits: 0,
            fencing_epoch: 0,
            lineage_generation: 0,
            parents: (100..103).map(Uuid::from_u128).collect(),
            sealed_at: None,
            lease: None,
        };
        machine
            .records
            .insert(key.encode(), MetaValue::Range(range));
        machine
    }

    /// Decode a snapshot payload, enforcing canonical form: strictly
    /// ascending unique keys, value tags that match their key category,
    /// bounded lengths, and no trailing bytes.
    pub fn decode_snapshot(bytes: &[u8]) -> Result<Self, CodecError> {
        let mut records = BTreeMap::new();
        let (dedup_order, dedup_responses) = read_snapshot(bytes, |key, value| {
            records.insert(key.to_vec(), value);
        })?;
        Ok(Self {
            records,
            dedup_order,
            dedup_responses,
        })
    }
}

/// What is in a snapshot payload, counted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotSummary {
    pub feature_level: u32,
    /// All records, of every kind.
    pub records: u64,
    pub ranges: u64,
}

/// Check a payload as [`MetaStateMachine::decode_snapshot`] does, and count what
/// it holds. The records go by one at a time, so a large state is not built a
/// second time beside the one that runs.
pub(crate) fn summarize_snapshot(bytes: &[u8]) -> Result<SnapshotSummary, CodecError> {
    let mut summary = SnapshotSummary {
        feature_level: crate::command::BASELINE_FEATURE_LEVEL,
        records: 0,
        ranges: 0,
    };
    read_snapshot(bytes, |_, value| {
        summary.records += 1;
        match value {
            MetaValue::ClusterConfig(config) => summary.feature_level = config.feature_level,
            MetaValue::Range(_) => summary.ranges += 1,
            _ => {}
        }
    })?;
    Ok(summary)
}

type DedupTail = (VecDeque<Uuid>, HashMap<Uuid, MetadataResponse>);

/// Read a snapshot payload, handing each record to `on_record` in key order.
fn read_snapshot(
    bytes: &[u8],
    mut on_record: impl FnMut(&[u8], MetaValue),
) -> Result<DedupTail, CodecError> {
    let mut reader = Reader::new(bytes);
    let version = reader.u16("snapshot payload version")?;
    if version != SNAPSHOT_PAYLOAD_VERSION {
        return Err(CodecError::UnknownTag {
            what: "snapshot payload version",
            tag: u32::from(version),
        });
    }
    let record_count = reader.u32("snapshot record count")?;
    if record_count > MAX_SNAPSHOT_RECORDS {
        return Err(CodecError::BoundExceeded {
            what: "snapshot record count",
            actual: record_count as usize,
            maximum: MAX_SNAPSHOT_RECORDS as usize,
        });
    }
    let mut previous_key: Option<&[u8]> = None;
    let mut audit_entries = 0usize;
    for _ in 0..record_count {
        let key_len = reader.u16("snapshot key length")? as usize;
        if key_len > MAX_SNAPSHOT_KEY_BYTES {
            return Err(CodecError::BoundExceeded {
                what: "snapshot key",
                actual: key_len,
                maximum: MAX_SNAPSHOT_KEY_BYTES,
            });
        }
        let key = reader.take(key_len, "snapshot key")?;
        if previous_key.is_some_and(|prior| prior >= key) {
            return Err(CodecError::InvalidValue {
                what: "snapshot key order",
                reason: "keys must be strictly ascending",
            });
        }
        let typed_key = MetaKey::decode(key)?;
        count_audit_entry(&typed_key, &mut audit_entries)?;
        let value_len = reader.u32("snapshot value length")? as usize;
        check_snapshot_value_len(value_len)?;
        let value = read_snapshot_record(&typed_key, reader.take(value_len, "snapshot value")?)?;
        previous_key = Some(key);
        on_record(key, value);
    }
    let dedup_count = reader.u32("dedup entry count")?;
    if dedup_count as usize > DEDUP_CAPACITY {
        return Err(CodecError::BoundExceeded {
            what: "dedup entry count",
            actual: dedup_count as usize,
            maximum: DEDUP_CAPACITY,
        });
    }
    let mut dedup_order = VecDeque::with_capacity(dedup_count as usize);
    let mut dedup_responses = HashMap::with_capacity(dedup_count as usize);
    for _ in 0..dedup_count {
        let request_id = reader.uuid("dedup request id")?;
        let response_len = reader.u32("dedup response length")? as usize;
        check_snapshot_response_len(response_len)?;
        let response = read_snapshot_response(reader.take(response_len, "dedup response")?)?;
        if dedup_responses.insert(request_id, response).is_some() {
            return Err(CodecError::InvalidValue {
                what: "dedup entry",
                reason: "request id appears twice in the FIFO",
            });
        }
        dedup_order.push_back(request_id);
    }
    reader.finish()?;
    Ok((dedup_order, dedup_responses))
}

/// Count one entry of the attributed tail, refusing a snapshot that holds more
/// than a reader will ever accept (#706): the tail is bounded on write by
/// `apply` and on read here, and the read bound is the larger.
fn count_audit_entry(key: &MetaKey, held: &mut usize) -> Result<(), CodecError> {
    if matches!(key, MetaKey::AuditEntry { .. }) {
        *held += 1;
        if *held > MAX_SNAPSHOT_AUDIT_ENTRIES {
            return Err(CodecError::BoundExceeded {
                what: "audit entry count",
                actual: *held,
                maximum: MAX_SNAPSHOT_AUDIT_ENTRIES,
            });
        }
    }
    Ok(())
}

fn check_snapshot_value_len(len: usize) -> Result<(), CodecError> {
    if len > MAX_SNAPSHOT_VALUE_BYTES {
        return Err(CodecError::BoundExceeded {
            what: "snapshot value",
            actual: len,
            maximum: MAX_SNAPSHOT_VALUE_BYTES,
        });
    }
    Ok(())
}

fn check_snapshot_response_len(len: usize) -> Result<(), CodecError> {
    if len > MAX_SNAPSHOT_RESPONSE_BYTES {
        return Err(CodecError::BoundExceeded {
            what: "dedup response",
            actual: len,
            maximum: MAX_SNAPSHOT_RESPONSE_BYTES,
        });
    }
    Ok(())
}

/// Everything `decode_snapshot` demands of one record, in one place so the
/// writer can demand it too (#657): a writer that checked less than the
/// reader once produced snapshots no voter could restore.
fn read_snapshot_record(typed_key: &MetaKey, bytes: &[u8]) -> Result<MetaValue, CodecError> {
    check_snapshot_value_len(bytes.len())?;
    let value = MetaValue::decode(bytes)?;
    if !key_matches_value(typed_key, &value) {
        return Err(CodecError::InvalidValue {
            what: "snapshot record",
            reason: "value type does not match its key category",
        });
    }
    // A transition's invariants are part of its canonical form (review):
    // the key names the epoch it minted, and a mint only ever moves the
    // epoch forward. A snapshot that disagrees with either was not written
    // by this state machine.
    if let (
        MetaKey::RangeTransition { fencing_epoch, .. },
        MetaValue::RangeTransition(transition),
    ) = (typed_key, &value)
    {
        if transition.epoch_to != *fencing_epoch || transition.epoch_to <= transition.epoch_from {
            return Err(CodecError::InvalidValue {
                what: "snapshot record",
                reason: "transition epochs disagree with the key or do not advance",
            });
        }
    }
    Ok(value)
}

/// What `decode_snapshot` demands of one dedup response, shared with the
/// writer for the same reason as [`read_snapshot_record`].
fn read_snapshot_response(bytes: &[u8]) -> Result<MetadataResponse, CodecError> {
    check_snapshot_response_len(bytes.len())?;
    MetadataResponse::decode(bytes)
}

fn key_matches_value(key: &MetaKey, value: &MetaValue) -> bool {
    matches!(
        (key, value),
        (MetaKey::Node { .. }, MetaValue::Node(_))
            | (MetaKey::Topic { .. }, MetaValue::Topic(_))
            | (MetaKey::TopicByName { .. }, MetaValue::TopicName(_))
            | (MetaKey::Range { .. }, MetaValue::Range(_))
            | (MetaKey::Segment { .. }, MetaValue::Segment(_))
            | (MetaKey::Key { .. }, MetaValue::Key(_))
            | (MetaKey::Group { .. }, MetaValue::Group(_))
            | (MetaKey::GroupByName { .. }, MetaValue::GroupName(_))
            | (MetaKey::GroupMember { .. }, MetaValue::GroupMember(_))
            | (MetaKey::GroupCursor { .. }, MetaValue::GroupCursor(_))
            | (
                MetaKey::SegmentPlacement { .. },
                MetaValue::SegmentPlacement(_)
            )
            | (
                MetaKey::SegmentReplacementProof { .. },
                MetaValue::ReplacementProof(_)
            )
            | (
                MetaKey::SegmentRebalanceIntent { .. },
                MetaValue::RebalanceIntent(_)
            )
            | (
                MetaKey::LineageTransition { .. },
                MetaValue::LineageTransition(_)
            )
            | (MetaKey::SegmentTierCopy { .. }, MetaValue::TierCopy(_))
            | (
                MetaKey::TopicRetentionPolicy { .. },
                MetaValue::TopicRetentionPolicy(_)
            )
            | (
                MetaKey::RangeTransition { .. },
                MetaValue::RangeTransition(_)
            )
            | (MetaKey::ClusterConfig, MetaValue::ClusterConfig(_))
            | (
                MetaKey::RangeReplicaSet { .. },
                MetaValue::RangeReplicaSet(_)
            )
            | (
                MetaKey::PromotionAttestation { .. },
                MetaValue::PromotionAttestation(_)
            )
            | (
                MetaKey::RangeReplicaPositions { .. },
                MetaValue::RangeReplicaPositions(_)
            )
            | (MetaKey::NodeVersion { .. }, MetaValue::NodeVersion(_))
            | (MetaKey::AuditEntry { .. }, MetaValue::AuditEntry(_))
    )
}

/// `SplitRange`'s fields, bundled so the apply arm stays a projection
/// (#473) — the same shape CommitCursorArgs takes for the same clippy
/// reason: a dozen positional arguments is how two u64s swap silently.
struct SplitRangeArgs {
    issued_at_ms: i64,
    topic_uuid: Uuid,
    parent_range_uuid: Uuid,
    left_range_uuid: Uuid,
    right_range_uuid: Uuid,
    transition_id: Uuid,
    barrier_offset: u64,
    expected_range_generation: u64,
    holder_node_uuid: Uuid,
    fencing_epoch: u64,
}

struct CommitCursorArgs {
    group_uuid: Uuid,
    member_uuid: Uuid,
    topic_uuid: Uuid,
    range_uuid: Uuid,
    topic_epoch: u64,
    range_generation: u64,
    segment_uuid: Uuid,
    segment_generation: u64,
    segment_root: [u8; 32],
    record_offset: u64,
    record_index: u64,
    lineage_transition_id: Option<Uuid>,
    expected_checkpoint_generation: Option<u64>,
}

struct CommitReplacementProofArgs {
    topic_uuid: Uuid,
    range_uuid: Uuid,
    segment_uuid: Uuid,
    expected_segment_generation: u64,
    content_root: [u8; 32],
    expected_length_bytes: u64,
    source_node_uuid: Uuid,
    destination_node_uuid: Uuid,
    fencing_epoch: u64,
    verification_method: VerificationMethod,
    verifier_node_uuid: Uuid,
    verified_term: u64,
}

struct CommitTierEvidenceArgs {
    topic_uuid: Uuid,
    range_uuid: Uuid,
    segment_uuid: Uuid,
    expected_segment_generation: u64,
    content_root: [u8; 32],
    byte_length: u64,
    backend_id: String,
    object_uri: String,
    object_version_id: Option<String>,
    manifest_version_id: Option<String>,
    manifest_core_digest: [u8; 32],
    verification_method: VerificationMethod,
    verifier_node_uuid: Uuid,
    fencing_epoch: u64,
    verified_term: u64,
}

fn cursor_is_forward_or_equal(
    existing: &CursorCheckpointRecord,
    args: &CommitCursorArgs,
) -> Result<(), MetadataError> {
    if args.segment_uuid == existing.segment_uuid {
        if args.segment_generation != existing.segment_generation
            || args.segment_root != existing.segment_root
        {
            return Err(MetadataError::invalid_transition(
                "same segment identity changed generation or root",
            ));
        }
        if args.record_offset < existing.record_offset
            || (args.record_offset == existing.record_offset
                && args.record_index < existing.record_index)
        {
            return Err(MetadataError::invalid_transition(
                "cursor moved backward within the same segment",
            ));
        }
        return Ok(());
    }
    // Different segment: require a strictly increasing record offset as a
    // coarse forward signal until split/merge transition evidence lands in
    // a later slice. Equal offsets across segment identity changes are
    // rejected — the same numeric offset in a different segment is not
    // proven to represent forward progress.
    if args.record_offset <= existing.record_offset {
        return Err(MetadataError::invalid_transition(
            "cursor did not advance across segment identity change",
        ));
    }
    Ok(())
}

fn encode_assigned_ranges(out: &mut Vec<u8>, ranges: &[RangeAssignment]) -> Result<(), CodecError> {
    if ranges.len() > MAX_ASSIGNED_RANGES {
        return Err(CodecError::BoundExceeded {
            what: "assigned ranges",
            actual: ranges.len(),
            maximum: MAX_ASSIGNED_RANGES,
        });
    }
    put_u16(out, ranges.len() as u16);
    for range in ranges {
        put_uuid(out, range.topic_uuid);
        put_uuid(out, range.range_uuid);
    }
    Ok(())
}

fn decode_assigned_ranges(reader: &mut Reader<'_>) -> Result<Vec<RangeAssignment>, CodecError> {
    let count = reader.u16("assigned range count")? as usize;
    if count > MAX_ASSIGNED_RANGES {
        return Err(CodecError::BoundExceeded {
            what: "assigned ranges",
            actual: count,
            maximum: MAX_ASSIGNED_RANGES,
        });
    }
    let mut ranges = Vec::with_capacity(count);
    for _ in 0..count {
        ranges.push(RangeAssignment {
            topic_uuid: reader.uuid("assigned topic uuid")?,
            range_uuid: reader.uuid("assigned range uuid")?,
        });
    }
    Ok(ranges)
}

fn encode_replica_nodes(out: &mut Vec<u8>, nodes: &[Uuid]) -> Result<(), CodecError> {
    // Must match decode_replica_nodes: a snapshot taken while a rebalance
    // intent holds the transient RF + 1 set has to encode, or Raft snapshot
    // creation and follower recovery stall for the whole move.
    if nodes.len() > MAX_TRANSIENT_REPLICAS {
        return Err(CodecError::BoundExceeded {
            what: "replica nodes",
            actual: nodes.len(),
            maximum: MAX_TRANSIENT_REPLICAS,
        });
    }
    put_u16(out, nodes.len() as u16);
    for node in nodes {
        put_uuid(out, *node);
    }
    Ok(())
}

fn decode_replica_nodes(reader: &mut Reader<'_>) -> Result<Vec<Uuid>, CodecError> {
    let count = reader.u16("replica node count")? as usize;
    // The stored set may transiently exceed MAX_REPLICAS by one while a
    // rebalance intent is in flight; snapshots taken then must round-trip.
    if count > MAX_TRANSIENT_REPLICAS {
        return Err(CodecError::BoundExceeded {
            what: "replica nodes",
            actual: count,
            maximum: MAX_TRANSIENT_REPLICAS,
        });
    }
    let mut nodes = Vec::with_capacity(count);
    for _ in 0..count {
        nodes.push(reader.uuid("replica node uuid")?);
    }
    Ok(nodes)
}

fn reject(error: MetadataError) -> MetadataResponse {
    MetadataResponse::Rejected(error)
}

fn transition_key(topic_uuid: Uuid, range_uuid: Uuid, fencing_epoch: u64) -> Vec<u8> {
    MetaKey::RangeTransition {
        topic_uuid,
        range_uuid,
        fencing_epoch,
    }
    .encode()
}

/// The newest epoch of a range at `current_epoch` that no longer has a claim
/// to a transition record of its own (#727); `None` while there is none.
fn newest_old_epoch(current_epoch: u64) -> Option<u64> {
    current_epoch
        .checked_sub(RETAINED_TRANSITION_EPOCHS)
        .filter(|epoch| *epoch > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #571: the cursors a metrics scrape reads, with the topic and group
    /// names the data plane's labels use, bounded, and nothing else.
    #[test]
    fn group_cursor_positions_name_their_topic_and_group_and_are_bounded() {
        let mut machine = MetaStateMachine::new();
        let (topic, range, group, orphan) = (
            Uuid::from_u128(1),
            Uuid::from_u128(2),
            Uuid::from_u128(3),
            Uuid::from_u128(4),
        );
        machine.records.insert(
            MetaKey::Topic { topic_uuid: topic }.encode(),
            MetaValue::Topic(TopicRecord {
                name: "events".into(),
                topic_epoch: 1,
                generation: 0,
            }),
        );
        machine.records.insert(
            MetaKey::Group { group_uuid: group }.encode(),
            MetaValue::Group(ConsumerGroupRecord {
                name: "billing".into(),
                generation: 0,
            }),
        );
        let cursor = |offset: u64| {
            MetaValue::GroupCursor(CursorCheckpointRecord {
                topic_epoch: 1,
                range_generation: 0,
                segment_uuid: Uuid::from_u128(9),
                segment_generation: 0,
                segment_root: [0; 32],
                record_offset: offset,
                record_index: 0,
                lineage_transition_id: None,
                checkpoint_generation: 0,
                committed_by_member: Uuid::from_u128(5),
            })
        };
        for (group_uuid, offset) in [(group, 40), (orphan, 7)] {
            machine.records.insert(
                MetaKey::GroupCursor {
                    group_uuid,
                    topic_uuid: topic,
                    range_uuid: range,
                }
                .encode(),
                cursor(offset),
            );
        }

        let (all, truncated) = machine.group_cursor_positions(100);
        assert_eq!(all.len(), 2);
        assert!(!truncated);
        let named = all.iter().find(|p| p.group_uuid == group).unwrap();
        assert_eq!(named.topic_name.as_deref(), Some("events"));
        assert_eq!(named.group_name.as_deref(), Some("billing"));
        assert_eq!((named.range_uuid, named.record_offset), (range, 40));
        let unnamed = all.iter().find(|p| p.group_uuid == orphan).unwrap();
        assert_eq!(unnamed.group_name, None, "a group record that is gone");

        let (bounded, truncated) = machine.group_cursor_positions(1);
        assert_eq!(bounded.len(), 1);
        assert!(truncated, "there was a cursor past the bound");
    }

    use crate::command::CommandEnvelope;

    fn envelope(request: u128) -> CommandEnvelope {
        CommandEnvelope {
            request_id: Uuid::from_u128(request),
            issued_at_ms: 0,
        }
    }

    /// #554: the feature level starts at the baseline, only rises, never past
    /// what this build supports, and survives a snapshot. A cluster that
    /// never raises it carries no record at all - nothing a v0.6 node could
    /// not read.
    #[test]
    fn the_feature_level_rises_monotonically_and_is_snapshotted() {
        use crate::command::{BASELINE_FEATURE_LEVEL, SUPPORTED_FEATURE_LEVEL};
        let mut machine = MetaStateMachine::new();
        assert_eq!(machine.feature_level(), BASELINE_FEATURE_LEVEL);
        assert!(machine.record(&MetaKey::ClusterConfig).is_none());
        let set = |request: u128, level: u32| MetadataCommand::SetFeatureLevel {
            env: envelope(request),
            feature_level: level,
        };

        let too_new = machine.apply(1, &set(1, SUPPORTED_FEATURE_LEVEL + 1));
        assert!(
            matches!(too_new, MetadataResponse::Rejected { .. }),
            "{too_new:?}"
        );
        assert_eq!(machine.feature_level(), BASELINE_FEATURE_LEVEL);

        assert_eq!(
            machine.apply(2, &set(2, SUPPORTED_FEATURE_LEVEL)),
            MetadataResponse::Ack {
                generation: u64::from(SUPPORTED_FEATURE_LEVEL)
            }
        );
        // No downgrade, and asking again is not an error.
        assert_eq!(
            machine.apply(3, &set(3, 1)),
            MetadataResponse::Ack {
                generation: u64::from(SUPPORTED_FEATURE_LEVEL)
            }
        );
        assert_eq!(machine.feature_level(), SUPPORTED_FEATURE_LEVEL);

        let restored =
            MetaStateMachine::decode_snapshot(&machine.encode_snapshot().unwrap()).unwrap();
        assert_eq!(restored.feature_level(), SUPPORTED_FEATURE_LEVEL);
    }

    fn report_version(
        machine: &mut MetaStateMachine,
        index: u64,
        node: u128,
        supported_feature_level: u32,
    ) -> MetadataResponse {
        machine.apply(
            index,
            &MetadataCommand::ReportNodeVersion {
                env: envelope(u128::from(index) + 2_000),
                node_uuid: Uuid::from_u128(node),
                release: format!("0.{supported_feature_level}.0"),
                max_replica_protocol: 2,
                supported_feature_level,
            },
        )
    }

    /// #634: a registered node's report is recorded, replaces the one
    /// before it, answers with the level in force, and survives a snapshot;
    /// one from a node metadata does not know, or one no node could send, is
    /// refused.
    #[test]
    fn a_data_node_reports_what_it_runs_and_the_report_is_snapshotted() {
        let (mut machine, node, _, _) = leaseable_range(1);
        assert_eq!(
            report_version(&mut machine, 3, 9, 7),
            reject(MetadataError::NotFound),
            "an unregistered node could never be marked dead, so its report is not kept"
        );
        assert!(is_rejected(&report_version(&mut machine, 4, 1, 6)));
        let empty_release = machine.apply(
            5,
            &MetadataCommand::ReportNodeVersion {
                env: envelope(5),
                node_uuid: node,
                release: String::new(),
                max_replica_protocol: 2,
                supported_feature_level: 7,
            },
        );
        assert!(is_rejected(&empty_release), "{empty_release:?}");

        assert_eq!(
            report_version(&mut machine, 6, 1, 7),
            MetadataResponse::Ack {
                generation: u64::from(machine.feature_level())
            }
        );
        assert_eq!(
            report_version(&mut machine, 7, 1, 8),
            MetadataResponse::Ack {
                generation: u64::from(machine.feature_level())
            },
            "a later report replaces the earlier one"
        );
        let versions = machine.cluster_versions();
        assert_eq!(versions.nodes.len(), 1);
        assert_eq!(
            versions.nodes[0]
                .report
                .as_ref()
                .map(|report| report.supported_feature_level),
            Some(8)
        );
        let restored =
            MetaStateMachine::decode_snapshot(&machine.encode_snapshot().unwrap()).unwrap();
        assert_eq!(restored.cluster_versions(), versions);
    }

    /// #634, the gate: a level above the report level is refused while any
    /// counted node has not reported it, the refusal names it, and the same
    /// raise succeeds once it has upgraded. Driven as a build that supports
    /// one level more than this release, because that is the only build
    /// that can ask for a level the gate holds back.
    #[test]
    fn a_raise_waits_for_every_live_range_member_to_report_it() {
        let (mut machine, leader, topic, range) = leaseable_range(1);
        for (index, node) in [(3, 2u128), (4, 3), (5, 4)] {
            machine.apply(
                index,
                &MetadataCommand::RegisterNode {
                    env: envelope(u128::from(index)),
                    node_uuid: Uuid::from_u128(node),
                    addr: format!("n{node}:9200"),
                    expected_generation: None,
                },
            );
        }
        let generation = range_of(&machine, topic, range).generation;
        assert!(matches!(
            machine.apply(
                6,
                &MetadataCommand::GrantRangeLease {
                    env: envelope(6),
                    topic_uuid: topic,
                    range_uuid: range,
                    holder_node_uuid: leader,
                    expected_range_generation: generation,
                },
            ),
            MetadataResponse::LeaseGranted { .. }
        ));
        // The report level itself is judged on the metadata tier alone: no
        // data node can have reported before it is in force.
        assert_eq!(
            machine.apply(
                7,
                &MetadataCommand::SetFeatureLevel {
                    env: envelope(7),
                    feature_level: NODE_VERSION_REPORTS_FEATURE_LEVEL,
                },
            ),
            MetadataResponse::Ack {
                generation: u64::from(NODE_VERSION_REPORTS_FEATURE_LEVEL)
            }
        );
        let next = NODE_VERSION_REPORTS_FEATURE_LEVEL + 1;

        // The leader has not reported, node 2 (a follower, known only by its
        // report) runs the older release, node 3 is a placeholder that serves
        // no range, and node 4 reported old but is marked dead.
        report_version(&mut machine, 8, 2, NODE_VERSION_REPORTS_FEATURE_LEVEL);
        report_version(&mut machine, 9, 4, NODE_VERSION_REPORTS_FEATURE_LEVEL);
        machine.apply(
            10,
            &MetadataCommand::SetNodeState {
                env: envelope(10),
                node_uuid: Uuid::from_u128(4),
                state: NodeState::Dead,
                expected_generation: 0,
            },
        );
        let refused = machine.raise_feature_level(next, next);
        let MetadataResponse::Rejected(MetadataError::InvalidTransition(why)) = &refused else {
            panic!("a raise with an unreported member and an old one must be refused: {refused:?}");
        };
        assert!(why.contains(&format!("{leader} (never reported)")), "{why}");
        assert!(
            why.contains(&format!(
                "{} (release 0.{NODE_VERSION_REPORTS_FEATURE_LEVEL}.0",
                Uuid::from_u128(2)
            )),
            "{why}"
        );
        assert!(!why.contains(&Uuid::from_u128(3).to_string()), "{why}");
        assert!(!why.contains(&Uuid::from_u128(4).to_string()), "{why}");
        assert_eq!(machine.feature_level(), NODE_VERSION_REPORTS_FEATURE_LEVEL);

        // The leader reports; node 2 still holds the raise back.
        report_version(&mut machine, 11, 1, next);
        let still = machine.raise_feature_level(next, next);
        assert!(is_rejected(&still), "{still:?}");
        assert_eq!(machine.feature_level(), NODE_VERSION_REPORTS_FEATURE_LEVEL);

        // Node 2 is upgraded and reports again: the same raise now succeeds.
        report_version(&mut machine, 12, 2, next);
        assert_eq!(
            machine.raise_feature_level(next, next),
            MetadataResponse::Ack {
                generation: u64::from(next)
            }
        );
        assert_eq!(machine.feature_level(), next);
    }

    fn set_replica_set(
        machine: &mut MetaStateMachine,
        index: u64,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        members: &[u128],
        expected_generation: u64,
    ) -> MetadataResponse {
        machine.apply(
            index,
            &MetadataCommand::SetRangeReplicaSet {
                env: envelope(u128::from(index) + 1_000),
                topic_uuid,
                range_uuid,
                members: members.iter().copied().map(Uuid::from_u128).collect(),
                expected_generation,
            },
        )
    }

    fn is_rejected(response: &MetadataResponse) -> bool {
        matches!(response, MetadataResponse::Rejected { .. })
    }

    /// #553: a range's replica set is recorded, CAS'd on its generation,
    /// over registered and distinct nodes; it changes one member at a time
    /// and only once a promotion has been established under the set it
    /// replaces - with a majority of that set in the promotion's quorum, read
    /// from the evidence rather than trusted - and every change clears the
    /// lease so the range is re-won under the new set. The record survives a
    /// snapshot.
    #[test]
    fn a_range_replica_set_changes_one_member_at_a_time_after_an_established_promotion() {
        let (mut machine, first, topic, range) = leaseable_range(1);
        for (index, node) in (3..).zip(2..=6u128) {
            machine.apply(
                index,
                &MetadataCommand::RegisterNode {
                    env: envelope(u128::from(index)),
                    node_uuid: Uuid::from_u128(node),
                    addr: format!("n{node}:9200"),
                    expected_generation: None,
                },
            );
        }
        let mut index = 10;
        let mut next = || {
            index += 1;
            index
        };

        // Shapes that are never a replica set.
        assert!(is_rejected(&set_replica_set(
            &mut machine,
            next(),
            topic,
            Uuid::from_u128(99),
            &[1],
            0
        )));
        assert!(is_rejected(&set_replica_set(
            &mut machine,
            next(),
            topic,
            range,
            &[],
            0
        )));
        assert!(is_rejected(&set_replica_set(
            &mut machine,
            next(),
            topic,
            range,
            &[1, 2, 2],
            0
        )));
        assert!(is_rejected(&set_replica_set(
            &mut machine,
            next(),
            topic,
            range,
            &[1, 2, 77],
            0
        )));
        assert!(machine.range_replica_set(topic, range).is_none());

        // The first record, at whatever the range's epoch is; it clears a
        // standing lease so the holder re-verifies against it.
        let generation = range_of(&machine, topic, range).generation;
        acquire(
            &mut machine,
            next(),
            500,
            1_000,
            first,
            topic,
            range,
            generation,
            10_000,
        );
        let leased = range_of(&machine, topic, range);
        assert!(leased.lease.is_some());
        assert_eq!(
            set_replica_set(&mut machine, next(), topic, range, &[3, 1, 2], 0),
            MetadataResponse::Ack { generation: 1 }
        );
        let recorded = machine.range_replica_set(topic, range).unwrap().clone();
        assert_eq!(
            recorded.members,
            vec![Uuid::from_u128(1), Uuid::from_u128(2), Uuid::from_u128(3)]
        );
        assert_eq!(recorded.recorded_at_epoch, leased.fencing_epoch);
        let cleared = range_of(&machine, topic, range);
        assert!(cleared.lease.is_none());
        assert_eq!(cleared.generation, leased.generation + 1);

        // CAS: a writer that read no record loses to the one that wrote it;
        // the same set again is a no-op, not a new generation.
        assert!(matches!(
            set_replica_set(&mut machine, next(), topic, range, &[1, 2, 3, 4], 0),
            MetadataResponse::Rejected(MetadataError::GenerationMismatch {
                expected: 0,
                actual: 1
            })
        ));
        assert_eq!(
            set_replica_set(&mut machine, next(), topic, range, &[1, 2, 3], 1),
            MetadataResponse::Ack { generation: 1 }
        );

        // No promotion under {1,2,3} yet: no change.
        assert!(is_rejected(&set_replica_set(
            &mut machine,
            next(),
            topic,
            range,
            &[1, 2, 3, 4],
            1
        )));

        // A promotion whose quorum held only ONE of {1,2,3} - what a data
        // node configured with {1,4,5} would report - does not count.
        let generation = range_of(&machine, topic, range).generation;
        acquire(
            &mut machine,
            next(),
            501,
            2_000,
            first,
            topic,
            range,
            generation,
            10_000,
        );
        let epoch = range_of(&machine, topic, range).fencing_epoch;
        assert!(epoch > recorded.recorded_at_epoch);
        assert!(!is_rejected(&report(
            &mut machine,
            next(),
            502,
            2_100,
            first,
            topic,
            range,
            epoch,
            established(50, &[(1, 50), (4, 50), (5, 50)], 3, 3)
        )));
        assert!(is_rejected(&set_replica_set(
            &mut machine,
            next(),
            topic,
            range,
            &[1, 2, 3, 4],
            1
        )));

        // Nor does one whose leader was AHEAD of the replicas: its tail
        // above 60 may hold records acknowledged under the set before
        // {1,2,3}, on that set's majority alone, until its marker is proven.
        release_and_reacquire(&mut machine, &mut next, first, topic, range);
        let epoch = range_of(&machine, topic, range).fencing_epoch;
        assert!(!is_rejected(&report(
            &mut machine,
            next(),
            504,
            2_600,
            first,
            topic,
            range,
            epoch,
            established(60, &[(1, 70), (2, 60), (3, 60)], 3, 2)
        )));
        assert!(is_rejected(&set_replica_set(
            &mut machine,
            next(),
            topic,
            range,
            &[1, 2, 3, 4],
            1
        )));

        // One under {1,2,3} with the leader's whole log on a majority of it
        // does.
        release_and_reacquire(&mut machine, &mut next, first, topic, range);
        let epoch = range_of(&machine, topic, range).fencing_epoch;
        assert!(!is_rejected(&report(
            &mut machine,
            next(),
            503,
            3_100,
            first,
            topic,
            range,
            epoch,
            established(60, &[(1, 60), (2, 60)], 2, 2)
        )));
        // Two members at once: refused, whatever the evidence.
        assert!(is_rejected(&set_replica_set(
            &mut machine,
            next(),
            topic,
            range,
            &[1, 2, 3, 4, 5],
            1
        )));
        assert!(is_rejected(&set_replica_set(
            &mut machine,
            next(),
            topic,
            range,
            &[1, 4, 5],
            1
        )));
        // One member: accepted, and the lease is cleared again.
        assert_eq!(
            set_replica_set(&mut machine, next(), topic, range, &[1, 2, 3, 4], 1),
            MetadataResponse::Ack { generation: 2 }
        );
        assert!(range_of(&machine, topic, range).lease.is_none());
        let grown = machine.range_replica_set(topic, range).unwrap().clone();
        assert_eq!(grown.recorded_at_epoch, epoch);
        // ...and the next change waits for a promotion under {1,2,3,4}: the
        // one under {1,2,3} is at the epoch the record was taken at.
        assert!(is_rejected(&set_replica_set(
            &mut machine,
            next(),
            topic,
            range,
            &[1, 2, 3, 4, 5],
            2
        )));

        let restored =
            MetaStateMachine::decode_snapshot(&machine.encode_snapshot().unwrap()).unwrap();
        assert_eq!(restored.range_replica_set(topic, range), Some(&grown));
    }

    /// Whether a replica-set change from {1,2,3} to {1,2,3,4} is allowed
    /// after ONE promotion under {1,2,3} reported `outcome` (#577).
    fn set_change_allowed_after(outcome: PromotionOutcome) -> bool {
        let (mut machine, first, topic, range) = leaseable_range(1);
        for (index, node) in (3..).zip(2..=4u128) {
            machine.apply(
                index,
                &MetadataCommand::RegisterNode {
                    env: envelope(u128::from(index)),
                    node_uuid: Uuid::from_u128(node),
                    addr: format!("n{node}:9200"),
                    expected_generation: None,
                },
            );
        }
        let mut index = 10;
        let mut next = || {
            index += 1;
            index
        };
        assert_eq!(
            set_replica_set(&mut machine, next(), topic, range, &[1, 2, 3], 0),
            MetadataResponse::Ack { generation: 1 }
        );
        let generation = range_of(&machine, topic, range).generation;
        let acquired = acquire(
            &mut machine,
            next(),
            501,
            2_000,
            first,
            topic,
            range,
            generation,
            10_000,
        );
        assert!(!is_rejected(&acquired), "{acquired:?}");
        let epoch = range_of(&machine, topic, range).fencing_epoch;
        let reported = report(
            &mut machine,
            next(),
            502,
            2_100,
            first,
            topic,
            range,
            epoch,
            outcome,
        );
        assert!(!is_rejected(&reported), "{reported:?}");
        !is_rejected(&set_replica_set(
            &mut machine,
            next(),
            topic,
            range,
            &[1, 2, 3, 4],
            1,
        ))
    }

    fn established_with(
        boundary: u64,
        quorum: &[(u128, u64, Option<crate::command::AnswerLineage>)],
        votes: u32,
        required: u32,
    ) -> PromotionOutcome {
        PromotionOutcome::Established {
            boundary_offset: Some(boundary),
            sealed_prefix_end: None,
            quorum: quorum
                .iter()
                .map(|(node, offset, lineage)| crate::command::QuorumAnswer {
                    node_uuid: Uuid::from_u128(*node),
                    offset: *offset,
                    lineage: *lineage,
                })
                .collect(),
            votes,
            required,
            attestation: None,
        }
    }

    /// #577: the replica-set gate counts a replica as holding the leader's
    /// log only when the promotion PROVED that replica's lineage. Here the
    /// leader (1) is at 60, replica 2 answered 60 but its history could not
    /// be compared with the leader's, and replica 3 is behind at 10: by
    /// offset, 2 of 3 hold the leader's log; by lineage, only the leader
    /// does - so the set must not change on this evidence.
    #[test]
    fn the_replica_set_gate_does_not_count_an_answer_whose_lineage_is_unknown() {
        use crate::command::AnswerLineage::{Agreed, Unknown};
        assert!(
            !set_change_allowed_after(established_with(
                10,
                &[
                    (1, 60, Some(Agreed)),
                    (2, 60, Some(Unknown)),
                    (3, 10, Some(Agreed))
                ],
                3,
                2,
            )),
            "an unknown-lineage answer at the leader's offset completed the majority"
        );
        // The leader's own answer counts only if proven too: a holder whose
        // history is unknown cannot vouch that anyone holds ITS log.
        assert!(
            !set_change_allowed_after(established_with(
                60,
                &[
                    (1, 60, Some(Unknown)),
                    (2, 60, Some(Agreed)),
                    (3, 60, Some(Agreed))
                ],
                3,
                2,
            )),
            "the holder's own unknown-lineage answer was counted"
        );
    }

    /// #577: a replica that discarded a diverged suffix and then agreed
    /// holds the leader's log as surely as one that never diverged, so a
    /// Reconciled answer counts exactly like an Agreed one.
    #[test]
    fn the_replica_set_gate_counts_a_reconciled_answer() {
        use crate::command::AnswerLineage::{Agreed, Reconciled};
        assert!(set_change_allowed_after(established_with(
            10,
            &[
                (1, 60, Some(Agreed)),
                (
                    2,
                    60,
                    Some(Reconciled {
                        truncated_records: 3
                    })
                ),
                (3, 10, Some(Agreed)),
            ],
            3,
            2,
        )));
    }

    /// #577: a record written before verdicts existed - or at a feature
    /// level below them - carries none, and is judged EXACTLY as before:
    /// every answer by its offset. The same numbers as the unknown case
    /// above open the gate here, which is the old behaviour preserved, not
    /// endorsed: a new data node never writes an unknown answer into this
    /// form (`PromotionOutcome::without_lineage`).
    #[test]
    fn a_report_without_verdicts_is_judged_as_before() {
        assert!(set_change_allowed_after(established_with(
            10,
            &[(1, 60, None), (2, 60, None), (3, 10, None)],
            3,
            2,
        )));
        // And the legacy form of the unknown case does NOT open it: the
        // unknown answer is dropped, not laundered into an offset vote.
        use crate::command::AnswerLineage::{Agreed, Unknown};
        let legacy = established_with(
            10,
            &[
                (1, 60, Some(Agreed)),
                (2, 60, Some(Unknown)),
                (3, 10, Some(Agreed)),
            ],
            3,
            2,
        )
        .without_lineage();
        assert!(!legacy.records_lineage());
        assert!(!set_change_allowed_after(legacy));
    }

    fn attest(
        machine: &mut MetaStateMachine,
        index: u64,
        request: u128,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        replica: Uuid,
        operator: &str,
    ) -> MetadataResponse {
        machine.apply(
            index,
            &MetadataCommand::AttestUnprovenPromotion {
                env: envelope_at(request, 1_700_000_000_000 + i64::from(index as u32)),
                topic_uuid,
                range_uuid,
                replica_node_uuid: replica,
                operator: operator.to_owned(),
            },
        )
    }

    /// A promotion over a range whose replicas have no epoch history (#636):
    /// every answer Unknown, counted only under `attestation`.
    fn unproven_established(
        boundary: u64,
        quorum: &[(u128, u64)],
        attestation: Option<PromotionAttestation>,
    ) -> PromotionOutcome {
        PromotionOutcome::Established {
            boundary_offset: Some(boundary),
            sealed_prefix_end: None,
            quorum: quorum
                .iter()
                .map(|(node, offset)| crate::command::QuorumAnswer {
                    node_uuid: Uuid::from_u128(*node),
                    offset: *offset,
                    lineage: Some(crate::command::AnswerLineage::Unknown),
                })
                .collect(),
            votes: quorum.len() as u32,
            required: quorum.len() as u32,
            attestation,
        }
    }

    /// A range of three registered nodes, its lease held by node 1.
    fn attestable_range() -> (MetaStateMachine, Uuid, Uuid, Uuid, impl FnMut() -> u64) {
        let (mut machine, first, topic, range) = leaseable_range(1);
        for (index, node) in [(3_u64, 2_u128), (4, 3)] {
            machine.apply(
                index,
                &MetadataCommand::RegisterNode {
                    env: envelope(u128::from(index)),
                    node_uuid: Uuid::from_u128(node),
                    addr: format!("n{node}:9200"),
                    expected_generation: None,
                },
            );
        }
        let generation = range_of(&machine, topic, range).generation;
        assert!(!is_rejected(&acquire(
            &mut machine,
            5,
            5,
            1_000,
            first,
            topic,
            range,
            generation,
            10_000
        )));
        let mut index = 5;
        let next = move || {
            index += 1;
            index
        };
        (machine, first, topic, range, next)
    }

    /// #636: an attestation names a registered replica of an existing range,
    /// in the range's recorded set when it has one, and an operator; the
    /// newest one replaces a live one; and it survives a snapshot.
    #[test]
    fn an_attestation_names_a_registered_replica_and_the_newest_one_stands() {
        let (mut machine, first, topic, range, mut next) = attestable_range();
        let second = Uuid::from_u128(2);
        assert!(machine.promotion_attestation(topic, range).is_none());
        // No such range, no such node, no operator: refused, nothing kept.
        assert!(is_rejected(&attest(
            &mut machine,
            next(),
            100,
            topic,
            Uuid::from_u128(0xdead),
            first,
            "oncall"
        )));
        assert!(is_rejected(&attest(
            &mut machine,
            next(),
            101,
            topic,
            range,
            Uuid::from_u128(0xdead),
            "oncall"
        )));
        assert!(is_rejected(&attest(
            &mut machine,
            next(),
            102,
            topic,
            range,
            first,
            "  "
        )));
        assert!(machine.promotion_attestation(topic, range).is_none());

        let index = next();
        assert!(!is_rejected(&attest(
            &mut machine,
            index,
            103,
            topic,
            range,
            second,
            "oncall"
        )));
        assert_eq!(
            machine.promotion_attestation(topic, range),
            Some(&PromotionAttestation {
                attestation_id: Uuid::from_u128(103),
                replica_node_uuid: second,
                operator: "oncall".to_owned(),
                attested_at_ms: 1_700_000_000_000 + index as i64,
                accepted_mark: None,
            })
        );
        // The operator named the wrong replica: the newer one stands.
        assert!(!is_rejected(&attest(
            &mut machine,
            next(),
            104,
            topic,
            range,
            first,
            "oncall"
        )));
        let live = machine
            .promotion_attestation(topic, range)
            .cloned()
            .unwrap();
        assert_eq!(
            (live.attestation_id, live.replica_node_uuid),
            (Uuid::from_u128(104), first)
        );
        let restored =
            MetaStateMachine::decode_snapshot(&machine.encode_snapshot().unwrap()).unwrap();
        assert_eq!(restored.promotion_attestation(topic, range), Some(&live));

        // With a recorded replica set, only a member may be named.
        assert!(!is_rejected(&set_replica_set(
            &mut machine,
            next(),
            topic,
            range,
            &[1, 2],
            0
        )));
        assert!(is_rejected(&attest(
            &mut machine,
            next(),
            105,
            topic,
            range,
            Uuid::from_u128(3),
            "oncall"
        )));
    }

    /// #636, the safety rule: a promotion that counted Unknown answers is
    /// recorded only under the range's LIVE attestation, only when it names
    /// the holder, and only once. Without one - #607's rule - it is refused,
    /// and an unrecorded promotion is never exposed (persist before expose).
    #[test]
    fn a_promotion_counts_unproven_answers_only_once_under_the_attestation_naming_its_holder() {
        let (mut machine, first, topic, range, mut next) = attestable_range();
        let second = Uuid::from_u128(2);
        let epoch = range_of(&machine, topic, range).fencing_epoch;
        let quorum = [(1, 500), (2, 500)];
        let pending = |machine: &MetaStateMachine, epoch: u64| {
            transitions_of(machine, topic, range)
                .into_iter()
                .find(|record| record.epoch_to == epoch)
                .map(|record| record.outcome)
                == Some(TransitionOutcome::Pending)
        };
        let forged = PromotionAttestation {
            attestation_id: Uuid::from_u128(999),
            replica_node_uuid: first,
            operator: "nobody".to_owned(),
            attested_at_ms: 0,
            accepted_mark: None,
        };

        // No attestation at all: refused.
        assert!(is_rejected(&report(
            &mut machine,
            next(),
            200,
            2_000,
            first,
            topic,
            range,
            epoch,
            unproven_established(500, &quorum, Some(forged.clone()))
        )));
        assert!(pending(&machine, epoch));

        // An attestation naming a DIFFERENT replica does not help: neither
        // presented as it is, nor rewritten to name the holder.
        assert!(!is_rejected(&attest(
            &mut machine,
            next(),
            201,
            topic,
            range,
            second,
            "oncall"
        )));
        let for_second = machine
            .promotion_attestation(topic, range)
            .cloned()
            .unwrap();
        assert!(is_rejected(&report(
            &mut machine,
            next(),
            202,
            2_000,
            first,
            topic,
            range,
            epoch,
            unproven_established(500, &quorum, Some(for_second.clone()))
        )));
        let rewritten = PromotionAttestation {
            replica_node_uuid: first,
            ..for_second.clone()
        };
        assert!(is_rejected(&report(
            &mut machine,
            next(),
            203,
            2_000,
            first,
            topic,
            range,
            epoch,
            unproven_established(500, &quorum, Some(rewritten))
        )));
        assert!(pending(&machine, epoch));
        assert_eq!(
            machine.promotion_attestation(topic, range),
            Some(&for_second),
            "a refused report must not use the attestation up"
        );

        // One naming the holder: recorded, carried into the transition,
        // and used up in the same apply.
        assert!(!is_rejected(&attest(
            &mut machine,
            next(),
            204,
            topic,
            range,
            first,
            "oncall"
        )));
        let for_first = machine
            .promotion_attestation(topic, range)
            .cloned()
            .unwrap();
        let used = unproven_established(500, &quorum, Some(for_first.clone()));
        assert_eq!(
            report(
                &mut machine,
                next(),
                205,
                2_000,
                first,
                topic,
                range,
                epoch,
                used.clone()
            ),
            MetadataResponse::TransitionRecorded {
                fencing_epoch: epoch
            }
        );
        assert!(machine.promotion_attestation(topic, range).is_none());
        let recorded = transitions_of(&machine, topic, range)
            .into_iter()
            .find(|record| record.epoch_to == epoch)
            .unwrap();
        let TransitionOutcome::Reported { outcome, .. } = &recorded.outcome else {
            panic!("{recorded:?}")
        };
        assert_eq!(outcome.attestation(), Some(&for_first));
        // The record, attestation and all, survives a snapshot.
        let restored =
            MetaStateMachine::decode_snapshot(&machine.encode_snapshot().unwrap()).unwrap();
        assert_eq!(
            transitions_of(&restored, topic, range),
            transitions_of(&machine, topic, range)
        );

        // The next promotion needs a NEW attestation: the used one is gone.
        release_and_reacquire(&mut machine, &mut next, first, topic, range);
        let later = range_of(&machine, topic, range).fencing_epoch;
        assert!(later > epoch);
        assert!(is_rejected(&report(
            &mut machine,
            next(),
            206,
            3_000,
            first,
            topic,
            range,
            later,
            used
        )));
        assert!(pending(&machine, later));
        assert!(!is_rejected(&attest(
            &mut machine,
            next(),
            207,
            topic,
            range,
            first,
            "oncall"
        )));
        let fresh = machine
            .promotion_attestation(topic, range)
            .cloned()
            .unwrap();
        assert!(!is_rejected(&report(
            &mut machine,
            next(),
            208,
            3_000,
            first,
            topic,
            range,
            later,
            unproven_established(500, &quorum, Some(fresh))
        )));
    }

    /// #657 / #636: the largest report an attested promotion can make - every
    /// quorum answer with the largest verdict, and the attestation with the
    /// operator name at its bound - passes the apply-time size refusal, is
    /// recorded, uses the attestation up, and survives a snapshot.
    #[test]
    fn the_largest_attested_report_is_recorded_and_survives_a_snapshot() {
        let (mut machine, first, topic, range, mut next) = attestable_range();
        let epoch = range_of(&machine, topic, range).fencing_epoch;
        assert!(!is_rejected(&attest(
            &mut machine,
            next(),
            500,
            topic,
            range,
            first,
            &"o".repeat(MAX_ATTESTATION_OPERATOR_BYTES)
        )));
        let live = machine
            .promotion_attestation(topic, range)
            .cloned()
            .unwrap();
        let mut outcome = largest_outcome(true);
        if let PromotionOutcome::Established { attestation, .. } = &mut outcome {
            *attestation = Some(live);
        }
        assert_eq!(
            report(
                &mut machine,
                next(),
                501,
                2_000,
                first,
                topic,
                range,
                epoch,
                outcome
            ),
            MetadataResponse::TransitionRecorded {
                fencing_epoch: epoch
            }
        );
        assert!(machine.promotion_attestation(topic, range).is_none());
        let restored =
            MetaStateMachine::decode_snapshot(&machine.encode_snapshot().unwrap()).unwrap();
        assert_eq!(
            transitions_of(&restored, topic, range),
            transitions_of(&machine, topic, range)
        );
    }

    /// #656 review: a report for an epoch the range has moved past is
    /// history, not recovery. Recorded as evidence, it must neither retire an
    /// attestation recorded for the current recovery nor use one up - an
    /// attested promotion at a superseded epoch can never serve.
    #[test]
    fn a_report_for_a_past_epoch_neither_retires_nor_uses_an_attestation() {
        let (mut machine, first, topic, range, mut next) = attestable_range();
        let past = range_of(&machine, topic, range).fencing_epoch;
        release_and_reacquire(&mut machine, &mut next, first, topic, range);
        let current = range_of(&machine, topic, range).fencing_epoch;
        assert!(current > past);
        assert!(!is_rejected(&attest(
            &mut machine,
            next(),
            400,
            topic,
            range,
            first,
            "oncall"
        )));
        let live = machine
            .promotion_attestation(topic, range)
            .cloned()
            .unwrap();

        // The past epoch's attested report is refused, and uses nothing up.
        assert!(is_rejected(&report(
            &mut machine,
            next(),
            401,
            2_000,
            first,
            topic,
            range,
            past,
            unproven_established(500, &[(1, 500), (2, 500)], Some(live.clone()))
        )));
        assert_eq!(machine.promotion_attestation(topic, range), Some(&live));

        // Its late, ordinary report is recorded, and retires nothing.
        assert!(!is_rejected(&report(
            &mut machine,
            next(),
            402,
            2_000,
            first,
            topic,
            range,
            past,
            established(500, &[(1, 500), (2, 500)], 2, 2)
        )));
        assert_eq!(
            machine.promotion_attestation(topic, range),
            Some(&live),
            "a delayed report for a past epoch erased the current recovery's attestation"
        );

        // The current epoch still uses it.
        assert!(!is_rejected(&report(
            &mut machine,
            next(),
            403,
            3_000,
            first,
            topic,
            range,
            current,
            unproven_established(500, &[(1, 500), (2, 500)], Some(live))
        )));
        assert!(machine.promotion_attestation(topic, range).is_none());
    }

    /// #636: a promotion that PROVED its lineage ends a live attestation's
    /// life too, so an override recorded for a range that then recovered on
    /// its own cannot be picked up by some later failure unasked. A refusal
    /// leaves it standing.
    #[test]
    fn a_proven_promotion_retires_a_live_attestation_and_a_refusal_does_not() {
        let (mut machine, first, topic, range, mut next) = attestable_range();
        let epoch = range_of(&machine, topic, range).fencing_epoch;
        assert!(!is_rejected(&attest(
            &mut machine,
            next(),
            300,
            topic,
            range,
            first,
            "oncall"
        )));
        assert!(!is_rejected(&report(
            &mut machine,
            next(),
            301,
            2_000,
            first,
            topic,
            range,
            epoch,
            PromotionOutcome::Refused {
                reason: crate::command::PromotionRefusal::LineageUnproven,
            }
        )));
        assert!(machine.promotion_attestation(topic, range).is_some());
        assert!(!is_rejected(&report(
            &mut machine,
            next(),
            302,
            2_000,
            first,
            topic,
            range,
            epoch,
            established(500, &[(1, 500), (2, 500)], 2, 2)
        )));
        assert!(machine.promotion_attestation(topic, range).is_none());
    }

    /// Release the range's lease and take it again, for a fresh epoch.
    fn release_and_reacquire(
        machine: &mut MetaStateMachine,
        next: &mut impl FnMut() -> u64,
        holder: Uuid,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) {
        let range = range_of(machine, topic_uuid, range_uuid);
        let index = next();
        let released = machine.apply(
            index,
            &MetadataCommand::ReleaseRangeLease {
                env: envelope(u128::from(index) + 2_000),
                topic_uuid,
                range_uuid,
                expected_fencing_epoch: range.fencing_epoch,
            },
        );
        assert!(!is_rejected(&released), "{released:?}");
        let generation = range_of(machine, topic_uuid, range_uuid).generation;
        let index = next();
        let acquired = acquire(
            machine,
            index,
            u128::from(index) + 3_000,
            3_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            10_000,
        );
        assert!(!is_rejected(&acquired), "{acquired:?}");
    }

    /// Review of #576: a split's children are served by the parent's
    /// replicas, so they inherit its recorded set - otherwise each would be
    /// unrecorded and its candidates would count their own configurations.
    /// A parent with no record leaves the children unrecorded too.
    #[test]
    fn a_split_hands_the_recorded_replica_set_to_both_children() {
        let (mut machine, node, topic, parent) = leaseable_range(1);
        machine.apply(
            3,
            &MetadataCommand::RegisterNode {
                env: envelope(3),
                node_uuid: Uuid::from_u128(2),
                addr: "n2:9200".to_owned(),
                expected_generation: None,
            },
        );
        assert_eq!(
            set_replica_set(&mut machine, 4, topic, parent, &[1, 2], 0),
            MetadataResponse::Ack { generation: 1 }
        );
        let generation = range_of(&machine, topic, parent).generation;
        acquire(
            &mut machine,
            5,
            5,
            1_000,
            node,
            topic,
            parent,
            generation,
            10_000,
        );
        let before = range_of(&machine, topic, parent);
        let response = split(
            &mut machine,
            6,
            6,
            topic,
            parent,
            0x41,
            0x42,
            0x77,
            640,
            before.generation,
            node,
            before.fencing_epoch,
        );
        assert!(
            matches!(response, MetadataResponse::Ack { .. }),
            "{response:?}"
        );
        for child in [0x41u128, 0x42] {
            let set = machine
                .range_replica_set(topic, Uuid::from_u128(child))
                .expect("the child inherits the parent's set");
            assert_eq!(set.members, vec![Uuid::from_u128(1), Uuid::from_u128(2)]);
            assert_eq!((set.generation, set.recorded_at_epoch), (1, 0));
        }

        let (mut plain, node, topic, parent) = leaseable_range(1);
        acquire(&mut plain, 3, 3, 1_000, node, topic, parent, 0, 10_000);
        let before = range_of(&plain, topic, parent);
        let response = split(
            &mut plain,
            4,
            4,
            topic,
            parent,
            0x41,
            0x42,
            0x77,
            640,
            before.generation,
            node,
            before.fencing_epoch,
        );
        // The split must LAND for "no record" to mean anything (review).
        assert!(
            matches!(response, MetadataResponse::Ack { .. }),
            "{response:?}"
        );
        assert!(plain
            .range_replica_set(topic, Uuid::from_u128(0x41))
            .is_none());
    }

    /// Review of #576: a promotion whose holder is outside the set does not
    /// vouch for it, even with every member in its quorum at or above the
    /// holder's offset.
    #[test]
    fn a_promotion_led_from_outside_the_set_does_not_count() {
        let (mut machine, first, topic, range) = leaseable_range(1);
        for (index, node) in (3..).zip(2..=5u128) {
            machine.apply(
                index,
                &MetadataCommand::RegisterNode {
                    env: envelope(u128::from(index)),
                    node_uuid: Uuid::from_u128(node),
                    addr: format!("n{node}:9200"),
                    expected_generation: None,
                },
            );
        }
        let mut index = 10;
        let mut next = || {
            index += 1;
            index
        };
        assert_eq!(
            set_replica_set(&mut machine, next(), topic, range, &[2, 3, 4], 0),
            MetadataResponse::Ack { generation: 1 }
        );
        // Node 1 - not a member - takes the lease and reports a quorum of
        // every member at its offset.
        let generation = range_of(&machine, topic, range).generation;
        acquire(
            &mut machine,
            next(),
            700,
            1_000,
            first,
            topic,
            range,
            generation,
            10_000,
        );
        let epoch = range_of(&machine, topic, range).fencing_epoch;
        assert!(!is_rejected(&report(
            &mut machine,
            next(),
            701,
            1_100,
            first,
            topic,
            range,
            epoch,
            established(50, &[(1, 50), (2, 50), (3, 50), (4, 50)], 4, 3)
        )));
        assert!(is_rejected(&set_replica_set(
            &mut machine,
            next(),
            topic,
            range,
            &[2, 3, 4, 5],
            1
        )));
    }

    /// Review of #576: a stored set is non-empty, sorted and distinct - the
    /// apply path writes no other - so a decoded one that is not is refused
    /// rather than counted (a duplicate would count as two voters).
    #[test]
    fn a_decoded_replica_set_must_be_sorted_and_distinct() {
        for members in [
            vec![Uuid::from_u128(2), Uuid::from_u128(1)],
            vec![Uuid::from_u128(1), Uuid::from_u128(1)],
            Vec::new(),
        ] {
            let value = MetaValue::RangeReplicaSet(RangeReplicaSetRecord {
                generation: 1,
                members: members.clone(),
                recorded_at_epoch: 0,
            });
            let bytes = value.encode().unwrap();
            assert!(MetaValue::decode(&bytes).is_err(), "{members:?}");
        }
        let fine = MetaValue::RangeReplicaSet(RangeReplicaSetRecord {
            generation: 1,
            members: vec![Uuid::from_u128(1), Uuid::from_u128(2)],
            recorded_at_epoch: 0,
        });
        assert_eq!(MetaValue::decode(&fine.encode().unwrap()).unwrap(), fine);
    }

    /// A standalone promotion vouches only for a set of its holder alone.
    #[test]
    fn a_standalone_promotion_counts_only_for_a_set_of_its_holder() {
        let (mut machine, first, topic, range) = leaseable_range(1);
        machine.apply(
            3,
            &MetadataCommand::RegisterNode {
                env: envelope(3),
                node_uuid: Uuid::from_u128(2),
                addr: "n2:9200".to_owned(),
                expected_generation: None,
            },
        );
        let mut index = 10;
        let mut next = || {
            index += 1;
            index
        };
        assert_eq!(
            set_replica_set(&mut machine, next(), topic, range, &[1], 0),
            MetadataResponse::Ack { generation: 1 }
        );
        let generation = range_of(&machine, topic, range).generation;
        acquire(
            &mut machine,
            next(),
            600,
            1_000,
            first,
            topic,
            range,
            generation,
            10_000,
        );
        let epoch = range_of(&machine, topic, range).fencing_epoch;
        let standalone = PromotionOutcome::Established {
            boundary_offset: None,
            sealed_prefix_end: None,
            quorum: Vec::new(),
            votes: 0,
            required: 0,
            attestation: None,
        };
        assert!(!is_rejected(&report(
            &mut machine,
            next(),
            601,
            1_100,
            first,
            topic,
            range,
            epoch,
            standalone
        )));
        assert_eq!(
            set_replica_set(&mut machine, next(), topic, range, &[1, 2], 1),
            MetadataResponse::Ack { generation: 2 }
        );
    }

    fn envelope_at(request: u128, issued_at_ms: i64) -> CommandEnvelope {
        CommandEnvelope {
            request_id: Uuid::from_u128(request),
            issued_at_ms,
        }
    }

    /// One active node plus one root range, the minimum a lease needs.
    fn leaseable_range(node: u128) -> (MetaStateMachine, Uuid, Uuid, Uuid) {
        let mut machine = MetaStateMachine::new();
        let node_uuid = Uuid::from_u128(node);
        let topic_uuid = Uuid::from_u128(20);
        let range_uuid = Uuid::from_u128(21);
        machine.apply(
            1,
            &MetadataCommand::RegisterNode {
                env: envelope(1),
                node_uuid,
                addr: "n1:9200".to_owned(),
                expected_generation: None,
            },
        );
        machine.apply(
            2,
            &MetadataCommand::CreateTopic {
                env: envelope(2),
                name: "events.v1".to_owned(),
                topic_uuid,
                root_range_uuid: range_uuid,
            },
        );
        (machine, node_uuid, topic_uuid, range_uuid)
    }

    #[allow(clippy::too_many_arguments)]
    fn split(
        machine: &mut MetaStateMachine,
        index: u64,
        request: u128,
        topic_uuid: Uuid,
        parent: Uuid,
        left: u128,
        right: u128,
        transition: u128,
        barrier_offset: u64,
        expected_range_generation: u64,
        holder: Uuid,
        fencing_epoch: u64,
    ) -> MetadataResponse {
        machine.apply(
            index,
            &MetadataCommand::SplitRange {
                env: envelope(request),
                topic_uuid,
                parent_range_uuid: parent,
                left_range_uuid: Uuid::from_u128(left),
                right_range_uuid: Uuid::from_u128(right),
                transition_id: Uuid::from_u128(transition),
                barrier_offset,
                expected_range_generation,
                holder_node_uuid: holder,
                fencing_epoch,
            },
        )
    }

    /// The split, whole (#473 slice 1): the parent is sealed at the barrier
    /// under the transition id, its CAS generation moves, and two children
    /// halve its interval at the next lineage generation with the parent on
    /// record — while the parent keeps its own lineage generation, because
    /// its interval did not change, it was retired.
    #[test]
    fn a_split_seals_the_parent_and_mints_two_children_halving_its_interval() {
        let (mut machine, node, topic, parent) = leaseable_range(30);
        acquire(&mut machine, 3, 3, 1_000, node, topic, parent, 0, 10_000);
        let before = range_of(&machine, topic, parent);
        let response = split(
            &mut machine,
            4,
            4,
            topic,
            parent,
            0x41,
            0x42,
            0x77,
            640,
            before.generation,
            node,
            before.fencing_epoch,
        );
        let MetadataResponse::Ack { generation } = response else {
            panic!("a well-formed split from the holder must land: {response:?}");
        };
        let sealed = range_of(&machine, topic, parent);
        assert_eq!(generation, sealed.generation);
        assert_eq!(
            sealed.sealed_at,
            Some(SealedParent {
                barrier_offset: 640,
                transition_id: Uuid::from_u128(0x77),
            }),
            "the seal is the durable fact every later refusal hangs off"
        );
        assert_eq!(
            sealed.lineage_generation, 0,
            "the parent keeps its lineage generation: its interval was retired, not changed"
        );
        let left = range_of(&machine, topic, Uuid::from_u128(0x41));
        let right = range_of(&machine, topic, Uuid::from_u128(0x42));
        assert_eq!(
            (left.key_prefix, left.key_prefix_bits),
            (0, 1),
            "the left child carries the parent prefix with the new bit clear"
        );
        assert_eq!(
            (right.key_prefix, right.key_prefix_bits),
            (1_u64 << 63, 1),
            "the right child carries the new bit set — vtop_log::KeyRange::children order"
        );
        for (name, child) in [("left", &left), ("right", &right)] {
            assert_eq!(child.lineage_generation, 1, "{name}");
            assert_eq!(child.parents, vec![parent], "{name}");
            assert_eq!(
                child.generation, 0,
                "{name}: a child starts its own CAS history"
            );
            assert!(
                child.lease.is_none(),
                "{name}: children elect through acquisition"
            );
            assert!(child.sealed_at.is_none(), "{name}");
        }
        let transition_key = MetaKey::LineageTransition {
            topic_uuid: topic,
            transition_id: Uuid::from_u128(0x77),
        };
        let Some(MetaValue::LineageTransition(record)) = machine.record(&transition_key) else {
            panic!("the transition record is what the cursor carry checks; it must exist");
        };
        assert_eq!(record.parent_range_uuid, parent);
        assert_eq!(record.barrier_offset, 640);
        assert_eq!(record.left_range_uuid, Uuid::from_u128(0x41));
        assert_eq!(record.right_range_uuid, Uuid::from_u128(0x42));
        assert_eq!(record.sealed_by_epoch, sealed.fencing_epoch);
    }

    /// A retry that lost its answer re-asks with the SAME transition id and
    /// must Ack without touching anything — before the CAS check, because
    /// the original apply bumped the generation the retry still names.
    #[test]
    fn a_replayed_split_acks_idempotently_without_touching_anything() {
        let (mut machine, node, topic, parent) = leaseable_range(30);
        acquire(&mut machine, 3, 3, 1_000, node, topic, parent, 0, 10_000);
        let generation = range_of(&machine, topic, parent).generation;
        let epoch = range_of(&machine, topic, parent).fencing_epoch;
        split(
            &mut machine,
            4,
            4,
            topic,
            parent,
            0x41,
            0x42,
            0x77,
            640,
            generation,
            node,
            epoch,
        );
        let sealed = range_of(&machine, topic, parent);
        let replay = split(
            &mut machine,
            5,
            5,
            topic,
            parent,
            0x41,
            0x42,
            0x77,
            640,
            generation,
            node,
            epoch,
        );
        assert_eq!(
            replay,
            MetadataResponse::Ack { generation: sealed.generation },
            "the stale CAS token the retry carries must not matter: the seal it wrote is the answer"
        );
        assert_eq!(
            range_of(&machine, topic, parent),
            sealed,
            "replay mutates nothing"
        );
    }

    /// The seal is final: a second split under a NEW transition id is refused
    /// by the standing one, and reusing a spent transition id elsewhere is a
    /// collision, not a replay.
    #[test]
    fn a_sealed_parent_refuses_a_second_split_and_a_spent_transition_id_cannot_be_reused() {
        let (mut machine, node, topic, parent) = leaseable_range(30);
        acquire(&mut machine, 3, 3, 1_000, node, topic, parent, 0, 10_000);
        let generation = range_of(&machine, topic, parent).generation;
        let epoch = range_of(&machine, topic, parent).fencing_epoch;
        split(
            &mut machine,
            4,
            4,
            topic,
            parent,
            0x41,
            0x42,
            0x77,
            640,
            generation,
            node,
            epoch,
        );
        let sealed_generation = range_of(&machine, topic, parent).generation;
        let again = split(
            &mut machine,
            5,
            5,
            topic,
            parent,
            0x51,
            0x52,
            0x88,
            700,
            sealed_generation,
            node,
            epoch,
        );
        assert!(
            matches!(
                again,
                MetadataResponse::Rejected(MetadataError::InvalidTransition { .. })
            ),
            "a second split would fork the keyspace: {again:?}"
        );
        // The left child can split further — but not under the parent id
        // it already spent.
        let left = Uuid::from_u128(0x41);
        acquire(&mut machine, 6, 6, 1_000, node, topic, left, 0, 10_000);
        let child_generation = range_of(&machine, topic, left).generation;
        let child_epoch = range_of(&machine, topic, left).fencing_epoch;
        let reuse = split(
            &mut machine,
            7,
            7,
            topic,
            left,
            0x61,
            0x62,
            0x77,
            40,
            child_generation,
            node,
            child_epoch,
        );
        assert!(
            matches!(
                reuse,
                MetadataResponse::Rejected(MetadataError::AlreadyExists)
            ),
            "a transition id names ONE transition forever: {reuse:?}"
        );
        let deeper = split(
            &mut machine,
            8,
            8,
            topic,
            left,
            0x61,
            0x62,
            0x99,
            40,
            child_generation,
            node,
            child_epoch,
        );
        assert!(matches!(deeper, MetadataResponse::Ack { .. }), "{deeper:?}");
        let grandchild = range_of(&machine, topic, Uuid::from_u128(0x62));
        assert_eq!(
            (
                grandchild.key_prefix,
                grandchild.key_prefix_bits,
                grandchild.lineage_generation
            ),
            (1_u64 << 62, 2, 2),
            "a child splits again at the next lineage generation, one bit deeper"
        );
    }

    /// A sealed parent publishes nothing past its barrier (review — the
    /// design said so and the first cut forgot it): the barrier is where
    /// the transition declared the parent's history ends, and a segment
    /// reaching past it would hold durable records the cursor carry will
    /// never walk. Ending exactly AT the barrier is the legitimate final
    /// segment, and still lands.
    #[test]
    fn a_sealed_parent_refuses_a_segment_reaching_past_its_barrier() {
        let (mut machine, node, topic, parent) = leaseable_range(30);
        acquire(&mut machine, 3, 3, 1_000, node, topic, parent, 0, 10_000);
        let generation = range_of(&machine, topic, parent).generation;
        let epoch = range_of(&machine, topic, parent).fencing_epoch;
        split(
            &mut machine,
            4,
            4,
            topic,
            parent,
            0x41,
            0x42,
            0x77,
            640,
            generation,
            node,
            epoch,
        );
        let sealed_generation = range_of(&machine, topic, parent).generation;
        let register = |machine: &mut MetaStateMachine, index, segment: u128, next_offset, gen| {
            machine.apply(
                index,
                &MetadataCommand::RegisterSealedSegment {
                    env: envelope(index as u128 + 100),
                    topic_uuid: topic,
                    range_uuid: parent,
                    segment_uuid: Uuid::from_u128(segment),
                    segment_generation: 0,
                    base_offset: 0,
                    next_offset,
                    content_root: [7; 32],
                    sealed_by_epoch: epoch,
                    expected_range_generation: gen,
                },
            )
        };
        let past = register(&mut machine, 5, 0x91, 641, sealed_generation);
        assert!(
            matches!(
                past,
                MetadataResponse::Rejected(MetadataError::InvalidTransition { .. })
            ),
            "a segment ending past the barrier publishes past the transition: {past:?}"
        );
        let at = register(&mut machine, 6, 0x92, 640, sealed_generation);
        assert!(
            matches!(at, MetadataResponse::Ack { .. }),
            "the final segment legitimately ends exactly at the barrier: {at:?}"
        );
    }

    /// The seal guards both directions (review): registration past the
    /// barrier is refused after the split, and a split whose barrier sits
    /// below coverage already registered is refused before it — the same
    /// stranded records, approached from either side.
    #[test]
    fn a_barrier_below_registered_coverage_is_refused() {
        let (mut machine, node, topic, parent) = leaseable_range(30);
        acquire(&mut machine, 3, 3, 1_000, node, topic, parent, 0, 10_000);
        let generation = range_of(&machine, topic, parent).generation;
        let epoch = range_of(&machine, topic, parent).fencing_epoch;
        let registered = machine.apply(
            4,
            &MetadataCommand::RegisterSealedSegment {
                env: envelope(104),
                topic_uuid: topic,
                range_uuid: parent,
                segment_uuid: Uuid::from_u128(0x91),
                segment_generation: 0,
                base_offset: 0,
                next_offset: 10,
                content_root: [7; 32],
                sealed_by_epoch: epoch,
                expected_range_generation: generation,
            },
        );
        assert!(
            matches!(registered, MetadataResponse::Ack { .. }),
            "{registered:?}"
        );
        let generation = range_of(&machine, topic, parent).generation;
        let below = split(
            &mut machine,
            5,
            5,
            topic,
            parent,
            0x41,
            0x42,
            0x77,
            5,
            generation,
            node,
            epoch,
        );
        assert!(
            matches!(
                below,
                MetadataResponse::Rejected(MetadataError::InvalidTransition { .. })
            ),
            "a barrier below registered coverage strands durable records: {below:?}"
        );
        let at = split(
            &mut machine,
            6,
            6,
            topic,
            parent,
            0x41,
            0x42,
            0x77,
            10,
            generation,
            node,
            epoch,
        );
        assert!(
            matches!(at, MetadataResponse::Ack { .. }),
            "a barrier at the registered end seals cleanly: {at:?}"
        );
    }

    /// The seal also respects durable cursors (review): an unpinned head
    /// commit accepts arbitrary offsets, so a group can stand committed
    /// past every registered segment — and a barrier under that checkpoint
    /// would retire history the position still names.
    #[test]
    fn a_barrier_below_a_durable_group_cursor_is_refused() {
        let (mut machine, node, topic, parent) = leaseable_range(30);
        acquire(&mut machine, 3, 3, 1_000, node, topic, parent, 0, 10_000);
        let (group_uuid, member_uuid) = (Uuid::from_u128(0x50), Uuid::from_u128(0x51));
        machine.apply(
            20,
            &MetadataCommand::CreateConsumerGroup {
                env: envelope(20),
                name: "g".to_owned(),
                group_uuid,
            },
        );
        machine.apply(
            21,
            &MetadataCommand::JoinConsumerGroup {
                env: envelope(21),
                group_uuid,
                member_uuid,
                expected_group_generation: 0,
            },
        );
        machine.apply(
            22,
            &MetadataCommand::AssignMemberRanges {
                env: envelope(22),
                group_uuid,
                member_uuid,
                ranges: vec![RangeAssignment {
                    topic_uuid: topic,
                    range_uuid: parent,
                }],
                expected_member_generation: 0,
            },
        );
        let Some(MetaValue::Topic(record)) = machine.record(&MetaKey::Topic { topic_uuid: topic })
        else {
            panic!("the topic is there");
        };
        let topic_epoch = record.topic_epoch;
        let committed = machine.apply(
            23,
            &MetadataCommand::CommitGroupCursor {
                env: envelope(23),
                group_uuid,
                member_uuid,
                topic_uuid: topic,
                range_uuid: parent,
                topic_epoch,
                range_generation: 0,
                segment_uuid: Uuid::nil(),
                segment_generation: 0,
                segment_root: [0; 32],
                record_offset: 20,
                record_index: 0,
                lineage_transition_id: None,
                expected_checkpoint_generation: None,
            },
        );
        assert!(
            matches!(committed, MetadataResponse::CursorCommitted { .. }),
            "{committed:?}"
        );
        let generation = range_of(&machine, topic, parent).generation;
        let epoch = range_of(&machine, topic, parent).fencing_epoch;
        let below = split(
            &mut machine,
            24,
            24,
            topic,
            parent,
            0x41,
            0x42,
            0x77,
            19,
            generation,
            node,
            epoch,
        );
        assert!(
            matches!(
                below,
                MetadataResponse::Rejected(MetadataError::InvalidTransition { .. })
            ),
            "a barrier under a committed position retires history it still names: {below:?}"
        );
        let at = split(
            &mut machine,
            25,
            25,
            topic,
            parent,
            0x41,
            0x42,
            0x77,
            20,
            generation,
            node,
            epoch,
        );
        assert!(
            matches!(at, MetadataResponse::Ack { .. }),
            "a barrier at the committed position seals cleanly: {at:?}"
        );
    }

    /// The fence and the CAS, refused in the same shapes RegisterSealedSegment
    /// refuses them: a non-holder, a stale epoch, and a stale generation each
    /// leave the keyspace untouched.
    #[test]
    fn a_split_is_fenced_by_the_lease_and_cas_like_a_sealed_segment_register() {
        let (mut machine, node, topic, parent) = leaseable_range(30);
        acquire(&mut machine, 3, 3, 1_000, node, topic, parent, 0, 10_000);
        let generation = range_of(&machine, topic, parent).generation;
        let epoch = range_of(&machine, topic, parent).fencing_epoch;
        let rival = Uuid::from_u128(31);
        let wrong_holder = split(
            &mut machine,
            4,
            4,
            topic,
            parent,
            0x41,
            0x42,
            0x77,
            640,
            generation,
            rival,
            epoch,
        );
        assert!(
            matches!(
                wrong_holder,
                MetadataResponse::Rejected(MetadataError::InvalidTransition { .. })
            ),
            "{wrong_holder:?}"
        );
        let wrong_epoch = split(
            &mut machine,
            5,
            5,
            topic,
            parent,
            0x41,
            0x42,
            0x77,
            640,
            generation,
            node,
            epoch + 1,
        );
        assert!(
            matches!(
                wrong_epoch,
                MetadataResponse::Rejected(MetadataError::InvalidTransition { .. })
            ),
            "{wrong_epoch:?}"
        );
        let stale_cas = split(
            &mut machine,
            6,
            6,
            topic,
            parent,
            0x41,
            0x42,
            0x77,
            640,
            generation + 7,
            node,
            epoch,
        );
        assert!(
            matches!(
                stale_cas,
                MetadataResponse::Rejected(MetadataError::GenerationMismatch { .. })
            ),
            "{stale_cas:?}"
        );
        assert!(
            range_of(&machine, topic, parent).sealed_at.is_none(),
            "every refusal above must leave the keyspace untouched"
        );
        let nil = machine.apply(
            7,
            &MetadataCommand::SplitRange {
                env: envelope(7),
                topic_uuid: topic,
                parent_range_uuid: parent,
                left_range_uuid: Uuid::nil(),
                right_range_uuid: Uuid::from_u128(0x42),
                transition_id: Uuid::from_u128(0x77),
                barrier_offset: 640,
                expected_range_generation: generation,
                holder_node_uuid: node,
                fencing_epoch: epoch,
            },
        );
        assert!(
            matches!(
                nil,
                MetadataResponse::Rejected(MetadataError::InvalidTransition { .. })
            ),
            "nil ids are reserved everywhere on this plane: {nil:?}"
        );
    }

    /// The lineage-bearing shapes round-trip: a child (parents, no seal), a
    /// sealed parent (seal, lineage generation zero — canonical only under
    /// v3), and the transition record itself. Recovery rebuilds the keyspace
    /// from these bytes alone.
    #[test]
    fn lineage_bearing_records_round_trip() {
        let child = MetaValue::Range(RangeRecord {
            generation: 3,
            key_prefix: 1 << 63,
            key_prefix_bits: 1,
            fencing_epoch: 9,
            lineage_generation: 1,
            parents: vec![Uuid::from_u128(21)],
            sealed_at: None,
            lease: None,
        });
        let sealed = MetaValue::Range(RangeRecord {
            generation: 5,
            key_prefix: 0,
            key_prefix_bits: 0,
            fencing_epoch: 4,
            lineage_generation: 0,
            parents: Vec::new(),
            sealed_at: Some(SealedParent {
                barrier_offset: 640,
                transition_id: Uuid::from_u128(0x77),
            }),
            lease: None,
        });
        let transition = MetaValue::LineageTransition(LineageTransitionRecord {
            parent_range_uuid: Uuid::from_u128(21),
            barrier_offset: 640,
            left_range_uuid: Uuid::from_u128(0x41),
            right_range_uuid: Uuid::from_u128(0x42),
            sealed_by_epoch: 4,
            issued_at_ms: 1_000,
        });
        for value in [child, sealed, transition] {
            let decoded = MetaValue::decode(&value.encode().unwrap()).unwrap();
            assert_eq!(decoded, value);
        }
    }

    fn range_of(machine: &MetaStateMachine, topic_uuid: Uuid, range_uuid: Uuid) -> RangeRecord {
        let key = MetaKey::Range {
            topic_uuid,
            range_uuid,
        };
        match machine.record(&key) {
            Some(MetaValue::Range(range)) => range.clone(),
            other => panic!("expected a range record, got {other:?}"),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn acquire(
        machine: &mut MetaStateMachine,
        index: u64,
        request: u128,
        now_ms: i64,
        holder: Uuid,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        generation: u64,
        duration_ms: u64,
    ) -> MetadataResponse {
        machine.apply(
            index,
            &MetadataCommand::AcquireRangeLease {
                env: envelope_at(request, now_ms),
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder,
                expected_range_generation: generation,
                lease_duration_ms: duration_ms,
            },
        )
    }

    fn transitions_of(
        machine: &MetaStateMachine,
        topic_uuid: Uuid,
        range_uuid: Uuid,
    ) -> Vec<RangeTransitionRecord> {
        machine.range_transitions(topic_uuid, range_uuid, 0, 64)
    }

    fn established(
        boundary: u64,
        quorum: &[(u128, u64)],
        votes: u32,
        required: u32,
    ) -> PromotionOutcome {
        PromotionOutcome::Established {
            boundary_offset: Some(boundary),
            sealed_prefix_end: None,
            quorum: quorum
                .iter()
                .map(|(node, offset)| crate::command::QuorumAnswer {
                    node_uuid: Uuid::from_u128(*node),
                    offset: *offset,
                    lineage: None,
                })
                .collect(),
            votes,
            required,
            attestation: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn report(
        machine: &mut MetaStateMachine,
        index: u64,
        request: u128,
        now_ms: i64,
        holder: Uuid,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        fencing_epoch: u64,
        outcome: PromotionOutcome,
    ) -> MetadataResponse {
        machine.apply(
            index,
            &MetadataCommand::ReportPromotionOutcome {
                env: envelope_at(request, now_ms),
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder,
                fencing_epoch,
                outcome,
            },
        )
    }

    /// Every mint records its transition, in the same apply (#240 item 5):
    /// an election from nobody, an election that displaces a lapsed holder,
    /// and an administrative grant each leave a record, the chain links
    /// epoch to epoch with no gap, and a fresh record is visibly PENDING —
    /// the honest shape of an epoch nobody has served under yet.
    #[test]
    fn every_grant_mints_a_transition_and_the_chain_is_gapless() {
        let (mut machine, first, topic_uuid, range_uuid) = leaseable_range(10);
        let second = Uuid::from_u128(11);
        machine.apply(
            3,
            &MetadataCommand::RegisterNode {
                env: envelope(3),
                node_uuid: second,
                addr: "n2:9200".to_owned(),
                expected_generation: None,
            },
        );
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        assert!(matches!(
            acquire(
                &mut machine,
                4,
                4,
                1_000,
                first,
                topic_uuid,
                range_uuid,
                generation,
                5_000
            ),
            MetadataResponse::LeaseGranted { fencing_epoch: 1 }
        ));
        // Lapsed, then taken by the other node.
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        assert!(matches!(
            acquire(
                &mut machine,
                5,
                5,
                7_000,
                second,
                topic_uuid,
                range_uuid,
                generation,
                5_000
            ),
            MetadataResponse::LeaseGranted { fencing_epoch: 2 }
        ));
        // An operator hands it back to the first node, permanently.
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        assert!(matches!(
            machine.apply(
                6,
                &MetadataCommand::GrantRangeLease {
                    env: envelope_at(6, 9_000),
                    topic_uuid,
                    range_uuid,
                    holder_node_uuid: first,
                    expected_range_generation: generation,
                },
            ),
            MetadataResponse::LeaseGranted { fencing_epoch: 3 }
        ));

        let chain = transitions_of(&machine, topic_uuid, range_uuid);
        assert_eq!(chain.len(), 3, "one record per mint, no more and no fewer");
        assert_eq!(
            chain[0],
            RangeTransitionRecord {
                epoch_from: 0,
                epoch_to: 1,
                holder_from: None,
                holder_to: first,
                grant: GrantKind::Election,
                granted_at_ms: 1_000,
                granted_apply_index: 4,
                outcome: TransitionOutcome::Pending,
            }
        );
        assert_eq!(chain[1].epoch_from, 1);
        assert_eq!(chain[1].epoch_to, 2);
        assert_eq!(chain[1].holder_from, Some(first));
        assert_eq!(chain[1].holder_to, second);
        assert_eq!(chain[1].grant, GrantKind::Election);
        assert_eq!(chain[2].epoch_from, 2);
        assert_eq!(chain[2].epoch_to, 3);
        assert_eq!(chain[2].holder_from, Some(second));
        assert_eq!(chain[2].holder_to, first);
        assert_eq!(chain[2].grant, GrantKind::Administrative);
        assert_eq!(chain[2].granted_at_ms, 9_000);
        for pair in chain.windows(2) {
            assert_eq!(
                pair[0].epoch_to, pair[1].epoch_from,
                "each record begins where the previous one ended: no gap, ever"
            );
        }
        // The read is a key range in epoch order, and `from_epoch` cuts it.
        assert_eq!(
            machine
                .range_transitions(topic_uuid, range_uuid, 2, 64)
                .len(),
            2
        );
        assert_eq!(
            machine
                .range_transitions(topic_uuid, range_uuid, 0, 1)
                .len(),
            1
        );
        assert!(machine
            .range_transitions(Uuid::from_u128(99), range_uuid, 0, 64)
            .is_empty());
    }

    /// A gateway commits what its consumers tell it before the segment holding
    /// that offset seals (#457 slice 2b): an unpinned cursor — nil segment —
    /// is bound to the topic epoch and the lineage generation, moves either
    /// way within its lineage (a rewind is a position too) under the
    /// checkpoint CAS, refuses a lineage it was not
    /// committed under and any segment field it cannot carry; a pinned commit
    /// still needs its segment registered; a reader finds the record.
    #[test]
    fn an_unpinned_cursor_is_bound_to_the_lineage_and_fenced_by_its_cas() {
        let (mut machine, _node, topic_uuid, range_uuid) = leaseable_range(10);
        let (group_uuid, member_uuid) = (Uuid::from_u128(0x50), Uuid::from_u128(0x51));
        assert!(matches!(
            machine.apply(
                20,
                &MetadataCommand::CreateConsumerGroup {
                    env: envelope(20),
                    name: "g".to_owned(),
                    group_uuid,
                }
            ),
            MetadataResponse::GroupCreated { .. }
        ));
        assert!(matches!(
            machine.apply(
                21,
                &MetadataCommand::JoinConsumerGroup {
                    env: envelope(21),
                    group_uuid,
                    member_uuid,
                    expected_group_generation: 0,
                }
            ),
            MetadataResponse::MemberJoined { .. }
        ));
        assert!(matches!(
            machine.apply(
                22,
                &MetadataCommand::AssignMemberRanges {
                    env: envelope(22),
                    group_uuid,
                    member_uuid,
                    ranges: vec![RangeAssignment {
                        topic_uuid,
                        range_uuid,
                    }],
                    expected_member_generation: 0,
                }
            ),
            MetadataResponse::Ack { .. }
        ));
        let lineage = range_of(&machine, topic_uuid, range_uuid).lineage_generation;
        let Some(MetaValue::Topic(topic)) = machine.record(&MetaKey::Topic { topic_uuid }) else {
            panic!("the topic is there");
        };
        let topic_epoch = topic.topic_epoch;
        let commit =
            |env: u128,
             offset: u64,
             expected: Option<u64>,
             range_generation: u64,
             segment_generation: u64| MetadataCommand::CommitGroupCursor {
                env: envelope(env),
                group_uuid,
                member_uuid,
                topic_uuid,
                range_uuid,
                topic_epoch,
                range_generation,
                segment_uuid: Uuid::nil(),
                segment_generation,
                segment_root: [0; 32],
                record_offset: offset,
                record_index: 0,
                lineage_transition_id: None,
                expected_checkpoint_generation: expected,
            };
        assert!(matches!(
            machine.apply(23, &commit(23, 10, None, lineage, 0)),
            MetadataResponse::CursorCommitted {
                checkpoint_generation: 0
            }
        ));
        assert!(matches!(
            machine.apply(24, &commit(24, 20, Some(0), lineage, 0)),
            MetadataResponse::CursorCommitted {
                checkpoint_generation: 1
            }
        ));
        assert!(
            matches!(
                machine.apply(25, &commit(25, 20, Some(1), lineage, 0)),
                MetadataResponse::CursorCommitted {
                    checkpoint_generation: 2
                }
            ),
            "equal is forward-or-equal"
        );
        // A rewind (#457 slice 2b): a head cursor moves either way within
        // its lineage — the group's own decision, as Kafka's consumer may
        // seek and commit where it seeks; what fences a stale writer is the
        // CAS, not the offset.
        assert!(
            matches!(
                machine.apply(26, &commit(26, 5, Some(2), lineage, 0)),
                MetadataResponse::CursorCommitted {
                    checkpoint_generation: 3
                }
            ),
            "a rewind is a position too"
        );
        assert!(matches!(
            machine.apply(27, &commit(27, 30, Some(3), lineage + 1, 0)),
            MetadataResponse::Rejected(MetadataError::LineageMismatch { .. })
        ));
        assert!(
            matches!(
                machine.apply(28, &commit(28, 30, Some(3), lineage, 3)),
                MetadataResponse::Rejected(_)
            ),
            "no segment fields on an unpinned cursor"
        );
        let pinned = MetadataCommand::CommitGroupCursor {
            env: envelope(29),
            group_uuid,
            member_uuid,
            topic_uuid,
            range_uuid,
            topic_epoch,
            range_generation: lineage,
            segment_uuid: Uuid::from_u128(0x99),
            segment_generation: 0,
            segment_root: [7; 32],
            record_offset: 30,
            record_index: 0,
            lineage_transition_id: None,
            expected_checkpoint_generation: Some(3),
        };
        assert!(
            matches!(
                machine.apply(29, &pinned),
                MetadataResponse::Rejected(MetadataError::NotFound)
            ),
            "a pinned commit still needs its segment registered"
        );
        let Some(MetaValue::GroupCursor(record)) = machine.record(&MetaKey::GroupCursor {
            group_uuid,
            topic_uuid,
            range_uuid,
        }) else {
            panic!("the cursor is there");
        };
        assert_eq!(
            (
                record.record_offset,
                record.checkpoint_generation,
                record.segment_uuid
            ),
            (5, 3, Uuid::nil())
        );
        // Nil is reserved: no segment registers under it.
        let range_generation = range_of(&machine, topic_uuid, range_uuid).generation;
        assert!(matches!(
            machine.apply(
                30,
                &MetadataCommand::RegisterSealedSegment {
                    env: envelope(30),
                    topic_uuid,
                    range_uuid,
                    segment_uuid: Uuid::nil(),
                    segment_generation: 0,
                    base_offset: 0,
                    next_offset: 100,
                    content_root: [1; 32],
                    sealed_by_epoch: 1,
                    expected_range_generation: range_generation,
                }
            ),
            MetadataResponse::Rejected(_)
        ));
        // The segment holding the offset seals (a leaseholder's act): the
        // cursor is pinned to it WHERE IT STANDS, and unpinned again there — a
        // pin change at the same offset is the same position (review); only
        // backward across the change is refused.
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let MetadataResponse::LeaseGranted { fencing_epoch } = acquire(
            &mut machine,
            31,
            31,
            1_000,
            _node,
            topic_uuid,
            range_uuid,
            generation,
            60_000,
        ) else {
            panic!("a lease to seal under");
        };
        let range_generation = range_of(&machine, topic_uuid, range_uuid).generation;
        assert!(matches!(
            machine.apply(
                32,
                &MetadataCommand::RegisterSealedSegment {
                    env: envelope(32),
                    topic_uuid,
                    range_uuid,
                    segment_uuid: Uuid::from_u128(0x88),
                    segment_generation: 0,
                    base_offset: 0,
                    next_offset: 100,
                    content_root: [8; 32],
                    sealed_by_epoch: fencing_epoch,
                    expected_range_generation: range_generation,
                }
            ),
            MetadataResponse::Ack { .. }
        ));
        let pin_at = |env: u128, offset: u64, expected: u64| MetadataCommand::CommitGroupCursor {
            env: envelope(env),
            group_uuid,
            member_uuid,
            topic_uuid,
            range_uuid,
            topic_epoch,
            range_generation: lineage,
            segment_uuid: Uuid::from_u128(0x88),
            segment_generation: 0,
            segment_root: [8; 32],
            record_offset: offset,
            record_index: 0,
            lineage_transition_id: None,
            expected_checkpoint_generation: Some(expected),
        };
        assert!(
            matches!(
                machine.apply(33, &pin_at(33, 5, 3)),
                MetadataResponse::CursorCommitted {
                    checkpoint_generation: 4
                }
            ),
            "pinned where it stands"
        );
        assert!(
            matches!(
                machine.apply(34, &commit(34, 5, Some(4), lineage, 0)),
                MetadataResponse::CursorCommitted {
                    checkpoint_generation: 5
                }
            ),
            "unpinned again where it stands"
        );
        assert!(
            matches!(
                machine.apply(35, &pin_at(35, 4, 5)),
                MetadataResponse::Rejected(MetadataError::InvalidTransition(reason))
                    if reason.contains("backward across a pin change")
            ),
            "backward across the change"
        );
        // The range's lineage moves on (as a split or merge would move it):
        // the unpinned cursor does not follow on its own.
        let range_key = MetaKey::Range {
            topic_uuid,
            range_uuid,
        }
        .encode();
        if let Some(MetaValue::Range(range)) = machine.records.get_mut(&range_key) {
            range.lineage_generation += 1;
        }
        assert!(matches!(
            machine.apply(36, &commit(36, 40, Some(5), lineage + 1, 0)),
            MetadataResponse::Rejected(_)
        ));
        // A pre-lineage snapshot's cursor carries the range's old CAS token as
        // its range generation; the one-time normalization accepts an unpinned
        // head commit too, and stores lineage zero.
        let (legacy_group, legacy_member) = (Uuid::from_u128(0x60), Uuid::from_u128(0x61));
        assert!(matches!(
            machine.apply(
                40,
                &MetadataCommand::CreateConsumerGroup {
                    env: envelope(40),
                    name: "legacy".to_owned(),
                    group_uuid: legacy_group,
                }
            ),
            MetadataResponse::GroupCreated { .. }
        ));
        assert!(matches!(
            machine.apply(
                41,
                &MetadataCommand::JoinConsumerGroup {
                    env: envelope(41),
                    group_uuid: legacy_group,
                    member_uuid: legacy_member,
                    expected_group_generation: 0,
                }
            ),
            MetadataResponse::MemberJoined { .. }
        ));
        assert!(matches!(
            machine.apply(
                42,
                &MetadataCommand::AssignMemberRanges {
                    env: envelope(42),
                    group_uuid: legacy_group,
                    member_uuid: legacy_member,
                    ranges: vec![RangeAssignment {
                        topic_uuid,
                        range_uuid,
                    }],
                    expected_member_generation: 0,
                }
            ),
            MetadataResponse::Ack { .. }
        ));
        // The range back at lineage zero, as a pre-lineage snapshot has it.
        if let Some(MetaValue::Range(range)) = machine.records.get_mut(&range_key) {
            range.lineage_generation = 0;
        }
        let stale_cas_token = 5;
        machine.records.insert(
            MetaKey::GroupCursor {
                group_uuid: legacy_group,
                topic_uuid,
                range_uuid,
            }
            .encode(),
            MetaValue::GroupCursor(CursorCheckpointRecord {
                topic_epoch,
                range_generation: stale_cas_token,
                segment_uuid: Uuid::from_u128(0x99),
                segment_generation: 0,
                segment_root: [7; 32],
                record_offset: 10,
                record_index: 0,
                lineage_transition_id: None,
                checkpoint_generation: 0,
                committed_by_member: legacy_member,
            }),
        );
        assert!(
            matches!(
                machine.apply(
                    43,
                    &MetadataCommand::CommitGroupCursor {
                        env: envelope(43),
                        group_uuid: legacy_group,
                        member_uuid: legacy_member,
                        topic_uuid,
                        range_uuid,
                        topic_epoch,
                        range_generation: stale_cas_token,
                        segment_uuid: Uuid::nil(),
                        segment_generation: 0,
                        segment_root: [0; 32],
                        record_offset: 10,
                        record_index: 0,
                        lineage_transition_id: None,
                        expected_checkpoint_generation: Some(0),
                    }
                ),
                MetadataResponse::CursorCommitted {
                    checkpoint_generation: 1
                }
            ),
            "unpinned where it stood: the same offset is accepted"
        );
        assert!(matches!(
            machine.apply(
                44,
                &MetadataCommand::CommitGroupCursor {
                    env: envelope(44),
                    group_uuid: legacy_group,
                    member_uuid: legacy_member,
                    topic_uuid,
                    range_uuid,
                    topic_epoch,
                    range_generation: 0,
                    segment_uuid: Uuid::nil(),
                    segment_generation: 0,
                    segment_root: [0; 32],
                    record_offset: 20,
                    record_index: 0,
                    lineage_transition_id: None,
                    expected_checkpoint_generation: Some(1),
                }
            ),
            MetadataResponse::CursorCommitted {
                checkpoint_generation: 2
            }
        ));
        let Some(MetaValue::GroupCursor(normalized)) = machine.record(&MetaKey::GroupCursor {
            group_uuid: legacy_group,
            topic_uuid,
            range_uuid,
        }) else {
            panic!("the legacy cursor is there")
        };
        assert_eq!(
            (
                normalized.range_generation,
                normalized.record_offset,
                normalized.segment_uuid
            ),
            (0, 20, Uuid::nil()),
            "normalized to lineage zero, unpinned, advanced"
        );
        assert_eq!(normalized.checkpoint_generation, 2);
        // The stored cursor is unpinned and the range's lineage moves on: a
        // PINNED commit in the new lineage does not cross either (review).
        if let Some(MetaValue::Range(range)) = machine.records.get_mut(&range_key) {
            range.lineage_generation += 1;
        }
        let moved_lineage = range_of(&machine, topic_uuid, range_uuid).lineage_generation;
        // Sealing is a leaseholder's act: the lease taken above still stands.
        let range_generation = range_of(&machine, topic_uuid, range_uuid).generation;
        assert!(matches!(
            machine.apply(
                50,
                &MetadataCommand::RegisterSealedSegment {
                    env: envelope(50),
                    topic_uuid,
                    range_uuid,
                    segment_uuid: Uuid::from_u128(0x77),
                    segment_generation: 0,
                    base_offset: 0,
                    next_offset: 100,
                    content_root: [9; 32],
                    sealed_by_epoch: fencing_epoch,
                    expected_range_generation: range_generation,
                }
            ),
            MetadataResponse::Ack { .. }
        ));
        assert!(matches!(
            machine.apply(
                51,
                &MetadataCommand::CommitGroupCursor {
                    env: envelope(51),
                    group_uuid: legacy_group,
                    member_uuid: legacy_member,
                    topic_uuid,
                    range_uuid,
                    topic_epoch,
                    range_generation: moved_lineage,
                    segment_uuid: Uuid::from_u128(0x77),
                    segment_generation: 0,
                    segment_root: [9; 32],
                    record_offset: 50,
                    record_index: 0,
                    lineage_transition_id: None,
                    // The cursor stands at checkpoint generation 2 (review):
                    // the CAS token is current, so what refuses the commit is
                    // the guard's own refusal, not a stale CAS token.
                    expected_checkpoint_generation: Some(2),
                }
            ),
            MetadataResponse::Rejected(MetadataError::InvalidTransition(reason))
                if reason.contains("lineage change")
        ));
    }

    /// #732: a holder's own release applies only while the named node holds
    /// the lease at the named epoch. Another node naming itself, or naming
    /// the holder at a stale epoch, changes nothing; the holder's release
    /// clears the lease and keeps the epoch, as the holder-less release does.
    #[test]
    fn a_holder_release_clears_only_the_named_holders_lease() {
        let (mut machine, node_a, topic_uuid, range_uuid) = leaseable_range(10);
        let node_b = Uuid::from_u128(11);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let MetadataResponse::LeaseGranted { fencing_epoch } = acquire(
            &mut machine,
            3,
            3,
            1_000,
            node_a,
            topic_uuid,
            range_uuid,
            generation,
            60_000,
        ) else {
            panic!("a lease for node a");
        };
        let release =
            |index: u128, holder: Uuid, epoch: u64| MetadataCommand::ReleaseRangeLeaseAsHolder {
                env: envelope(index),
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder,
                expected_fencing_epoch: epoch,
            };
        assert!(
            matches!(
                machine.apply(4, &release(4, node_b, fencing_epoch)),
                MetadataResponse::Rejected(MetadataError::InvalidTransition(reason))
                    if reason == format!("range lease is held by {node_a}, not {node_b}")
            ),
            "another node's release"
        );
        assert!(
            matches!(
                machine.apply(5, &release(5, node_a, fencing_epoch + 1)),
                MetadataResponse::Rejected(MetadataError::EpochMismatch { .. })
            ),
            "a stale or future epoch"
        );
        let held = range_of(&machine, topic_uuid, range_uuid);
        assert_eq!(
            held.lease.as_ref().map(|lease| lease.holder_node_uuid),
            Some(node_a),
            "nothing a refused release did may move the lease"
        );
        assert!(matches!(
            machine.apply(6, &release(6, node_a, fencing_epoch)),
            MetadataResponse::Ack { .. }
        ));
        let released = range_of(&machine, topic_uuid, range_uuid);
        assert!(released.lease.is_none());
        assert_eq!(
            released.fencing_epoch, fencing_epoch,
            "the epoch never rewinds"
        );
        assert_eq!(released.generation, held.generation + 1);
        assert!(
            matches!(
                machine.apply(7, &release(7, node_a, fencing_epoch)),
                MetadataResponse::Rejected(MetadataError::InvalidTransition(_))
            ),
            "nothing left to release"
        );
    }

    /// A group's members are read by their key prefix, and are the ones that a
    /// look at every record finds, with neighbours on both sides.
    #[test]
    fn a_groups_members_are_read_without_the_other_records() {
        let mut machine = leaseable_range(10).0;
        let ids = [0, 1, 2, 0xff, 1 << 64, u128::MAX - 1, u128::MAX].map(Uuid::from_u128);
        for (nth, group_uuid) in ids.into_iter().enumerate() {
            // The second and the last have none.
            for member_uuid in ids.into_iter().take(if nth % 5 == 1 { 0 } else { nth + 2 }) {
                let member = GroupMemberRecord {
                    generation: 0,
                    last_heartbeat_apply_index: 0,
                    assigned: Vec::new(),
                };
                machine.records.insert(
                    MetaKey::GroupMember {
                        group_uuid,
                        member_uuid,
                    }
                    .encode(),
                    MetaValue::GroupMember(member),
                );
            }
        }
        for wanted in ids.into_iter().chain([Uuid::from_u128(3)]) {
            let of_all: Vec<Uuid> = machine
                .records
                .keys()
                .filter_map(|key| match MetaKey::decode(key) {
                    Ok(MetaKey::GroupMember {
                        group_uuid,
                        member_uuid,
                    }) if group_uuid == wanted => Some(member_uuid),
                    _ => None,
                })
                .collect();
            let read: Vec<Uuid> = machine.group_members(wanted).map(|(id, _)| id).collect();
            assert_eq!(read, of_all, "{wanted}");
        }
        let last = machine.group_members(ids[5]).last().map(|(id, _)| id);
        assert_eq!(last, Some(ids[6]), "the highest id there is");
    }

    /// What one group adds at most, which the marks of `raft::group_room` stand
    /// on: a new group a voter may still take below them must leave room for
    /// the entries of a whole snapshot interval, and more, under the 256 MiB
    /// that older releases can write.
    #[test]
    fn the_most_one_group_adds_leaves_room_below_the_older_ceiling() {
        let size = |groups| {
            let state = MetaStateMachine::with_groups_for_test(groups);
            state.encode_snapshot().unwrap().len() as u64
        };
        let one_more = size(11) - size(10);
        assert_eq!(one_more, 823);
        let still_coming = 7_000 * one_more;
        assert!(
            crate::raft::group_room::NEW_POSITION_SNAPSHOT_BYTES + still_coming < 250 * 1024 * 1024
        );
    }

    /// The membership a gateway needs is made in one fenced step (#457 slice
    /// 2b): the group appears under its name, the member joins holding the
    /// range, a repeat changes nothing (and does not churn the generation), a
    /// name already naming another group is refused, a range another member
    /// holds is refused, and a node that does not hold the lease may not ask
    /// at all.
    #[test]
    fn membership_for_a_range_is_made_in_one_fenced_step() {
        let (mut machine, node_a, topic_uuid, range_uuid) = leaseable_range(10);
        let node_b = Uuid::from_u128(11);
        assert!(matches!(
            machine.apply(
                3,
                &MetadataCommand::RegisterNode {
                    env: envelope(3),
                    node_uuid: node_b,
                    addr: "n2:9200".to_owned(),
                    expected_generation: None,
                }
            ),
            MetadataResponse::Ack { .. }
        ));
        let group_uuid = Uuid::from_u128(0x80);
        let member_uuid = Uuid::from_u128(0x81);
        let ensure =
            |env: u128, name: &str, group: Uuid, member: Uuid, holder: Uuid, epoch: u64| {
                MetadataCommand::EnsureGroupMemberForRange {
                    env: envelope(env),
                    name: name.to_owned(),
                    group_uuid: group,
                    member_uuid: member,
                    topic_uuid,
                    range_uuid,
                    holder_node_uuid: holder,
                    fencing_epoch: epoch,
                }
            };
        assert!(
            matches!(
                machine.apply(10, &ensure(10, "g", group_uuid, member_uuid, node_a, 1)),
                MetadataResponse::Rejected(MetadataError::InvalidTransition(reason))
                    if reason == crate::command::NOT_LEASEHOLDER
            ),
            "no lease held yet"
        );
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let MetadataResponse::LeaseGranted { fencing_epoch } = acquire(
            &mut machine,
            11,
            11,
            1_000,
            node_a,
            topic_uuid,
            range_uuid,
            generation,
            60_000,
        ) else {
            panic!("a lease for node a");
        };
        let MetadataResponse::Ack { generation: first } = machine.apply(
            12,
            &ensure(12, "g", group_uuid, member_uuid, node_a, fencing_epoch),
        ) else {
            panic!("the membership is made");
        };
        let Some(MetaValue::GroupMember(member)) = machine.record(&MetaKey::GroupMember {
            group_uuid,
            member_uuid,
        }) else {
            panic!("the member is there");
        };
        assert_eq!(
            member.assigned,
            vec![RangeAssignment {
                topic_uuid,
                range_uuid
            }]
        );
        let Some(MetaValue::Group(group)) = machine.record(&MetaKey::Group { group_uuid }) else {
            panic!("the group is there");
        };
        assert_eq!(group.name, "g");
        // Again: nothing changes, and the generation does not churn.
        let MetadataResponse::Ack { generation: again } = machine.apply(
            13,
            &ensure(13, "g", group_uuid, member_uuid, node_a, fencing_epoch),
        ) else {
            panic!("a repeat is taken")
        };
        assert_eq!(
            again, first,
            "an unchanged membership does not move the generation"
        );
        // The name belongs to that group now.
        assert!(matches!(
            machine.apply(
                14,
                &ensure(
                    14,
                    "g",
                    Uuid::from_u128(0x82),
                    member_uuid,
                    node_a,
                    fencing_epoch
                )
            ),
            MetadataResponse::Rejected(MetadataError::AlreadyExists)
        ));
        // Another member of the same group cannot hold the same range.
        assert!(matches!(
            machine.apply(
                15,
                &ensure(
                    15,
                    "g",
                    group_uuid,
                    Uuid::from_u128(0x83),
                    node_a,
                    fencing_epoch
                )
            ),
            MetadataResponse::Rejected(MetadataError::InvalidTransition(_))
        ));
        // The lease moves: the old holder may not ask any more, the new one may.
        assert!(matches!(
            machine.apply(
                16,
                &MetadataCommand::ReleaseRangeLease {
                    env: envelope(16),
                    topic_uuid,
                    range_uuid,
                    expected_fencing_epoch: fencing_epoch,
                }
            ),
            MetadataResponse::Ack { .. }
        ));
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let MetadataResponse::LeaseGranted {
            fencing_epoch: next_epoch,
        } = acquire(
            &mut machine,
            17,
            17,
            2_000,
            node_b,
            topic_uuid,
            range_uuid,
            generation,
            60_000,
        )
        else {
            panic!("a lease for node b");
        };
        assert!(
            matches!(
                machine.apply(18, &ensure(18, "g", group_uuid, member_uuid, node_a, fencing_epoch)),
                MetadataResponse::Rejected(MetadataError::InvalidTransition(reason))
                    if reason == crate::command::NOT_LEASEHOLDER
            ),
            "the old holder"
        );
        assert!(matches!(
            machine.apply(
                19,
                &ensure(19, "g", group_uuid, member_uuid, node_b, next_epoch)
            ),
            MetadataResponse::Ack { .. }
        ));
        // A range the plane does not know.
        assert!(matches!(
            machine.apply(
                20,
                &MetadataCommand::EnsureGroupMemberForRange {
                    env: envelope(20),
                    name: "g".to_owned(),
                    group_uuid,
                    member_uuid,
                    topic_uuid,
                    range_uuid: Uuid::from_u128(0x99),
                    holder_node_uuid: node_b,
                    fencing_epoch: next_epoch,
                }
            ),
            MetadataResponse::Rejected(MetadataError::NotFound)
        ));
    }

    /// A Kafka group spans every partition and one broker coordinates it, so
    /// the coordinator commits offsets for partitions it does not lead (#457
    /// slice 4). A Kafka partition is a range under a topic of its own here,
    /// so "does not lead" means a different topic entirely — and the fence
    /// moves to the range the coordinator DOES lead. What that buys: the
    /// moment the coordinator loses its own lease it stops being able to move
    /// any group's position, on any partition, which is exactly when it stops
    /// being the coordinator.
    #[test]
    fn a_coordinator_commits_on_a_range_it_does_not_lead() {
        let (mut machine, node_a, mine_topic, mine_range) = leaseable_range(10);
        let node_b = Uuid::from_u128(11);
        let (their_topic, their_range) = (Uuid::from_u128(22), Uuid::from_u128(23));
        assert!(matches!(
            machine.apply(
                3,
                &MetadataCommand::RegisterNode {
                    env: envelope(3),
                    node_uuid: node_b,
                    addr: "n2:9200".to_owned(),
                    expected_generation: None,
                }
            ),
            MetadataResponse::Ack { .. }
        ));
        assert!(matches!(
            machine.apply(
                4,
                &MetadataCommand::CreateTopic {
                    env: envelope(4),
                    name: "events.v1.p1".to_owned(),
                    topic_uuid: their_topic,
                    root_range_uuid: their_range,
                }
            ),
            MetadataResponse::TopicCreated { .. }
        ));
        let (group_uuid, member_uuid) = (Uuid::from_u128(0x80), Uuid::from_u128(0x81));
        let generation = range_of(&machine, mine_topic, mine_range).generation;
        let MetadataResponse::LeaseGranted { fencing_epoch } = acquire(
            &mut machine,
            5,
            5,
            1_000,
            node_a,
            mine_topic,
            mine_range,
            generation,
            60_000,
        ) else {
            panic!("a lease on the range this node leads");
        };
        let ensure =
            |env: u128, holder: Uuid, epoch: u64| MetadataCommand::EnsureGroupMemberCoordinated {
                env: envelope(env),
                name: "coordinated".to_owned(),
                group_uuid,
                member_uuid,
                topic_uuid: their_topic,
                range_uuid: their_range,
                coordinator_topic_uuid: mine_topic,
                coordinator_range_uuid: mine_range,
                holder_node_uuid: holder,
                fencing_epoch: epoch,
            };
        let not_holder = |answer: MetadataResponse| {
            matches!(
                answer,
                MetadataResponse::Rejected(MetadataError::InvalidTransition(reason))
                    if reason == crate::command::NOT_LEASEHOLDER
            )
        };
        assert!(
            not_holder(machine.apply(6, &ensure(6, node_b, fencing_epoch))),
            "a node that holds no lease coordinates nothing"
        );
        assert!(matches!(
            machine.apply(7, &ensure(7, node_a, fencing_epoch)),
            MetadataResponse::Ack { .. }
        ));
        let their_epoch = match machine.record(&MetaKey::Topic {
            topic_uuid: their_topic,
        }) {
            Some(MetaValue::Topic(topic)) => topic.topic_epoch,
            other => panic!("expected the other partition's topic, got {other:?}"),
        };
        let lineage = range_of(&machine, their_topic, their_range).lineage_generation;
        let commit =
            |env: u128,
             offset: u64,
             expected: Option<u64>,
             range_generation: u64,
             holder: Uuid,
             epoch: u64| MetadataCommand::CommitGroupCursorCoordinated {
                env: envelope(env),
                group_uuid,
                member_uuid,
                topic_uuid: their_topic,
                range_uuid: their_range,
                coordinator_topic_uuid: mine_topic,
                coordinator_range_uuid: mine_range,
                topic_epoch: their_epoch,
                range_generation,
                segment_uuid: Uuid::nil(),
                segment_generation: 0,
                segment_root: [0; 32],
                record_offset: offset,
                record_index: 0,
                lineage_transition_id: None,
                expected_checkpoint_generation: expected,
                holder_node_uuid: holder,
                fencing_epoch: epoch,
            };
        assert!(matches!(
            machine.apply(8, &commit(8, 10, None, lineage, node_a, fencing_epoch)),
            MetadataResponse::CursorCommitted {
                checkpoint_generation: 0
            }
        ));
        assert!(
            not_holder(machine.apply(
                9,
                &commit(9, 11, Some(0), lineage, node_a, fencing_epoch + 1)
            )),
            "an epoch this node was never granted"
        );
        assert!(
            not_holder(machine.apply(10, &commit(10, 11, Some(0), lineage, node_b, fencing_epoch))),
            "another node at this node's epoch"
        );
        // The target range's lineage still binds the cursor. A coordinator
        // reading a stale view of a partition it does not lead is refused by
        // the same rule its leader would have been.
        assert!(matches!(
            machine.apply(
                11,
                &commit(11, 11, Some(0), lineage + 1, node_a, fencing_epoch)
            ),
            MetadataResponse::Rejected(MetadataError::LineageMismatch { .. })
        ));
        // Deposed: the lease that made it the coordinator is gone, so every
        // commit it sends is refused — on a partition whose own leader never
        // changed.
        assert!(matches!(
            machine.apply(
                12,
                &MetadataCommand::ReleaseRangeLease {
                    env: envelope(12),
                    topic_uuid: mine_topic,
                    range_uuid: mine_range,
                    expected_fencing_epoch: fencing_epoch,
                }
            ),
            MetadataResponse::Ack { .. }
        ));
        assert!(
            not_holder(machine.apply(13, &commit(13, 11, Some(0), lineage, node_a, fencing_epoch))),
            "a coordinator that lost its own lease moves nobody's position"
        );
        assert!(
            not_holder(machine.apply(14, &ensure(14, node_a, fencing_epoch))),
            "and registers no more members either"
        );
        let cursor = match machine.record(&MetaKey::GroupCursor {
            group_uuid,
            topic_uuid: their_topic,
            range_uuid: their_range,
        }) {
            Some(MetaValue::GroupCursor(cursor)) => cursor.clone(),
            other => panic!("expected the committed cursor, got {other:?}"),
        };
        assert_eq!(
            (cursor.record_offset, cursor.checkpoint_generation),
            (10, 0),
            "the position that stands is the one commit that was fenced by a lease actually held"
        );
    }

    /// A fenced cursor commit needs the range's current leaseholder at its
    /// current epoch (#457 slice 2b): the holder's own goes through; a stale
    /// epoch, another node, or a released lease is refused by name; the next
    /// holder's goes through at its epoch, and the old holder's not.
    #[test]
    fn a_fenced_cursor_commit_needs_the_current_leaseholder() {
        let (mut machine, node_a, topic_uuid, range_uuid) = leaseable_range(10);
        let node_b = Uuid::from_u128(11);
        assert!(matches!(
            machine.apply(
                3,
                &MetadataCommand::RegisterNode {
                    env: envelope(3),
                    node_uuid: node_b,
                    addr: "n2:9200".to_owned(),
                    expected_generation: None,
                }
            ),
            MetadataResponse::Ack { .. }
        ));
        let (group_uuid, member_uuid) = (Uuid::from_u128(0x70), Uuid::from_u128(0x71));
        assert!(matches!(
            machine.apply(
                20,
                &MetadataCommand::CreateConsumerGroup {
                    env: envelope(20),
                    name: "fenced".to_owned(),
                    group_uuid,
                }
            ),
            MetadataResponse::GroupCreated { .. }
        ));
        assert!(matches!(
            machine.apply(
                21,
                &MetadataCommand::JoinConsumerGroup {
                    env: envelope(21),
                    group_uuid,
                    member_uuid,
                    expected_group_generation: 0,
                }
            ),
            MetadataResponse::MemberJoined { .. }
        ));
        assert!(matches!(
            machine.apply(
                22,
                &MetadataCommand::AssignMemberRanges {
                    env: envelope(22),
                    group_uuid,
                    member_uuid,
                    ranges: vec![RangeAssignment {
                        topic_uuid,
                        range_uuid,
                    }],
                    expected_member_generation: 0,
                }
            ),
            MetadataResponse::Ack { .. }
        ));
        let Some(MetaValue::Topic(topic)) = machine.record(&MetaKey::Topic { topic_uuid }) else {
            panic!("the topic is there");
        };
        let topic_epoch = topic.topic_epoch;
        let lineage = range_of(&machine, topic_uuid, range_uuid).lineage_generation;
        let fenced =
            |env: u128, offset: u64, expected: Option<u64>, holder: Uuid, fencing_epoch: u64| {
                MetadataCommand::CommitGroupCursorFenced {
                    env: envelope(env),
                    group_uuid,
                    member_uuid,
                    topic_uuid,
                    range_uuid,
                    topic_epoch,
                    range_generation: lineage,
                    segment_uuid: Uuid::nil(),
                    segment_generation: 0,
                    segment_root: [0; 32],
                    record_offset: offset,
                    record_index: 0,
                    lineage_transition_id: None,
                    expected_checkpoint_generation: expected,
                    holder_node_uuid: holder,
                    fencing_epoch,
                }
            };
        let not_holder = |answer: MetadataResponse| {
            matches!(
                answer,
                MetadataResponse::Rejected(MetadataError::InvalidTransition(reason))
                    if reason == crate::command::NOT_LEASEHOLDER
            )
        };
        assert!(
            not_holder(machine.apply(30, &fenced(30, 10, None, node_a, 1))),
            "no lease held yet"
        );
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let MetadataResponse::LeaseGranted { fencing_epoch } = acquire(
            &mut machine,
            31,
            31,
            1_000,
            node_a,
            topic_uuid,
            range_uuid,
            generation,
            60_000,
        ) else {
            panic!("a lease for node a");
        };
        assert!(matches!(
            machine.apply(32, &fenced(32, 10, None, node_a, fencing_epoch)),
            MetadataResponse::CursorCommitted {
                checkpoint_generation: 0
            }
        ));
        assert!(
            not_holder(machine.apply(33, &fenced(33, 11, Some(0), node_a, fencing_epoch + 1))),
            "a stale or future epoch"
        );
        assert!(
            not_holder(machine.apply(34, &fenced(34, 11, Some(0), node_b, fencing_epoch))),
            "another node at the right epoch"
        );
        assert!(matches!(
            machine.apply(
                35,
                &MetadataCommand::ReleaseRangeLease {
                    env: envelope(35),
                    topic_uuid,
                    range_uuid,
                    expected_fencing_epoch: fencing_epoch,
                }
            ),
            MetadataResponse::Ack { .. }
        ));
        assert!(
            not_holder(machine.apply(36, &fenced(36, 11, Some(0), node_a, fencing_epoch))),
            "released: nobody holds it"
        );
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let MetadataResponse::LeaseGranted {
            fencing_epoch: next_epoch,
        } = acquire(
            &mut machine,
            37,
            37,
            2_000,
            node_b,
            topic_uuid,
            range_uuid,
            generation,
            60_000,
        )
        else {
            panic!("a lease for node b");
        };
        assert!(next_epoch > fencing_epoch);
        assert!(matches!(
            machine.apply(38, &fenced(38, 11, Some(0), node_b, next_epoch)),
            MetadataResponse::CursorCommitted {
                checkpoint_generation: 1
            }
        ));
        assert!(
            not_holder(machine.apply(39, &fenced(39, 12, Some(1), node_a, fencing_epoch))),
            "the old holder at its old epoch, whatever CAS token it learned"
        );
    }

    /// The holder's report fills in the outcome (#240 item 5): the fenced
    /// quorum, the adopted boundary and the vote are kept as data a checker
    /// can recompute from rather than trust. Only the holder may report; a
    /// refusal may be superseded by the retry that succeeds; an established
    /// transition is final; and an epoch never minted has no record to
    /// fill.
    #[test]
    fn a_promotion_report_fills_the_holders_record_and_an_established_one_is_final() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        acquire(
            &mut machine,
            3,
            3,
            1_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        );
        let rival = Uuid::from_u128(11);

        // Somebody else's report on this epoch is refused by name.
        assert!(matches!(
            report(
                &mut machine,
                4,
                4,
                1_100,
                rival,
                topic_uuid,
                range_uuid,
                1,
                established(0, &[], 0, 0)
            ),
            MetadataResponse::Rejected(MetadataError::InvalidTransition(_))
        ));
        // An epoch never minted has nothing to fill.
        assert!(matches!(
            report(
                &mut machine,
                5,
                5,
                1_100,
                holder,
                topic_uuid,
                range_uuid,
                7,
                established(0, &[], 0, 0)
            ),
            MetadataResponse::Rejected(MetadataError::NotFound)
        ));
        // A quorum miss, reported honestly...
        assert!(matches!(
            report(
                &mut machine,
                6,
                6,
                1_200,
                holder,
                topic_uuid,
                range_uuid,
                1,
                PromotionOutcome::Refused {
                    reason: crate::command::PromotionRefusal::QuorumUnavailable
                },
            ),
            MetadataResponse::TransitionRecorded { fencing_epoch: 1 }
        ));
        // ...may be superseded by the retry that succeeds at the same epoch.
        let evidence = established(401, &[(10, 401), (11, 400), (12, 350)], 3, 2);
        assert!(matches!(
            report(
                &mut machine,
                7,
                7,
                1_500,
                holder,
                topic_uuid,
                range_uuid,
                1,
                evidence.clone()
            ),
            MetadataResponse::TransitionRecorded { fencing_epoch: 1 }
        ));
        let chain = transitions_of(&machine, topic_uuid, range_uuid);
        assert_eq!(
            chain[0].outcome,
            TransitionOutcome::Reported {
                outcome: evidence.clone(),
                reported_at_ms: 1_500,
                reported_apply_index: 7,
            }
        );
        // Established is final: a later report cannot rewrite what was proven, and
        // the next process of the same node cannot lead under this grant either,
        // whether it saw the same or not.
        for (index, again) in [(8, evidence), (9, established(0, &[], 0, 0))] {
            let answer = report(
                &mut machine,
                index,
                u128::from(index),
                1_600,
                holder,
                topic_uuid,
                range_uuid,
                1,
                again,
            );
            assert!(
                matches!(
                    answer,
                    MetadataResponse::Rejected(MetadataError::InvalidTransition(_))
                ),
                "a second promotion under one grant: {answer:?}"
            );
        }
        // The quorum list is bounded in apply as well as on the wire.
        let oversized = established(
            0,
            &(0..MAX_TRANSITION_QUORUM as u128 + 1)
                .map(|node| (node, 0))
                .collect::<Vec<_>>(),
            0,
            0,
        );
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        acquire(
            &mut machine,
            10,
            10,
            9_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        );
        assert!(matches!(
            report(
                &mut machine,
                11,
                11,
                9_100,
                holder,
                topic_uuid,
                range_uuid,
                2,
                oversized
            ),
            MetadataResponse::Rejected(MetadataError::Limit(_))
        ));
    }

    /// A snapshot whose transition record disagrees with its key, or whose
    /// epochs do not advance, is refused (review): the invariants are part
    /// of the canonical form, not a courtesy of the writer.
    #[test]
    fn a_snapshot_transition_that_breaks_its_invariants_is_refused() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        acquire(
            &mut machine,
            3,
            3,
            1_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        );
        let encoded = machine.encode_snapshot().unwrap();
        let key = MetaKey::RangeTransition {
            topic_uuid,
            range_uuid,
            fencing_epoch: 1,
        }
        .encode();
        let key_at = encoded
            .windows(key.len())
            .position(|window| window == key.as_slice())
            .expect("the transition key is in the snapshot");
        // key, then u32 value length, then the value: tag, epoch_from,
        // epoch_to.
        let value_at = key_at + key.len() + 4;
        assert_eq!(encoded[value_at], VALUE_TAG_RANGE_TRANSITION);
        let mut not_advancing = encoded.clone();
        not_advancing[value_at + 1..value_at + 9].copy_from_slice(&1_u64.to_be_bytes());
        assert!(
            MetaStateMachine::decode_snapshot(&not_advancing).is_err(),
            "epoch_from == epoch_to is not a transition"
        );
        let mut disagreeing = encoded.clone();
        disagreeing[value_at + 9..value_at + 17].copy_from_slice(&2_u64.to_be_bytes());
        assert!(
            MetaStateMachine::decode_snapshot(&disagreeing).is_err(),
            "a value whose epoch_to is not the key's epoch was not written by this machine"
        );
        assert!(MetaStateMachine::decode_snapshot(&encoded).is_ok());
    }

    /// The record survives a snapshot byte-exactly in both outcomes, and its
    /// value tag agrees with its key category (#240 item 5).
    #[test]
    fn transition_records_round_trip_through_snapshots() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        acquire(
            &mut machine,
            3,
            3,
            1_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        );
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        acquire(
            &mut machine,
            4,
            4,
            7_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        );
        report(
            &mut machine,
            5,
            5,
            7_100,
            holder,
            topic_uuid,
            range_uuid,
            2,
            established(401, &[(10, 401), (11, 400)], 2, 2),
        );
        let encoded = machine.encode_snapshot().unwrap();
        let decoded = MetaStateMachine::decode_snapshot(&encoded).unwrap();
        assert_eq!(decoded.encode_snapshot().unwrap(), encoded);
        assert_eq!(
            transitions_of(&decoded, topic_uuid, range_uuid),
            transitions_of(&machine, topic_uuid, range_uuid)
        );
        let value =
            MetaValue::RangeTransition(transitions_of(&machine, topic_uuid, range_uuid)[1].clone());
        assert_eq!(MetaValue::decode(&value.encode().unwrap()).unwrap(), value);
    }

    /// The core liveness property: a leader that stops renewing loses the
    /// range. Without expiry a dead leader holds it forever and no follower
    /// can take over — which is the whole gap #223 exists to close.
    #[test]
    fn a_lease_can_be_taken_only_after_it_expires() {
        let (mut machine, first, topic_uuid, range_uuid) = leaseable_range(10);
        let second = Uuid::from_u128(11);
        machine.apply(
            3,
            &MetadataCommand::RegisterNode {
                env: envelope(3),
                node_uuid: second,
                addr: "n2:9200".to_owned(),
                expected_generation: None,
            },
        );
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let granted = acquire(
            &mut machine,
            4,
            4,
            1_000,
            first,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        );
        let MetadataResponse::LeaseGranted { fencing_epoch } = granted else {
            panic!("expected a grant, got {granted:?}")
        };

        // Still live: a rival is refused, so a healthy leader cannot be
        // displaced at will and the cluster does not flap.
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let refused = acquire(
            &mut machine,
            5,
            5,
            3_000,
            second,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        );
        assert!(
            matches!(refused, MetadataResponse::Rejected { .. }),
            "a live lease must not be stealable: {refused:?}"
        );

        // Past the deadline the rival wins, and the epoch advances — which is
        // what fences the old holder, independently of any clock agreement.
        let taken = acquire(
            &mut machine,
            6,
            6,
            6_001,
            second,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        );
        let MetadataResponse::LeaseGranted {
            fencing_epoch: next,
        } = taken
        else {
            panic!("expected a grant after expiry, got {taken:?}")
        };
        assert!(
            next > fencing_epoch,
            "acquisition must mint a higher epoch ({next} <= {fencing_epoch})"
        );
        let lease = range_of(&machine, topic_uuid, range_uuid).lease.unwrap();
        assert_eq!(lease.holder_node_uuid, second);
    }

    /// Renewal keeps a leader serving without disturbing its epoch — a new
    /// epoch on every heartbeat would fence the leader against its own
    /// in-flight produce requests.
    #[test]
    fn renewal_extends_the_deadline_without_minting_an_epoch() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let granted = acquire(
            &mut machine,
            3,
            3,
            1_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        );
        let MetadataResponse::LeaseGranted { fencing_epoch } = granted else {
            panic!("expected a grant")
        };

        let renewed = machine.apply(
            4,
            &MetadataCommand::RenewRangeLease {
                env: envelope_at(4, 4_000),
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder,
                expected_fencing_epoch: fencing_epoch,
                lease_duration_ms: 5_000,
            },
        );
        assert!(matches!(
            renewed,
            MetadataResponse::LeaseGranted { fencing_epoch: e } if e == fencing_epoch
        ));
        let lease = range_of(&machine, topic_uuid, range_uuid).lease.unwrap();
        assert_eq!(lease.fencing_epoch, fencing_epoch, "epoch must not move");
        assert_eq!(lease.expires_at_ms, Some(9_000));
    }

    /// A renewal must not consume the range's CAS token either. It changes
    /// neither holder nor epoch and returns no generation, so bumping would
    /// make steady heartbeats silently invalidate the leader's own in-flight
    /// range operations — a `RegisterSealedSegment` prepared moments before a
    /// renewal landed would be refused with a GenerationMismatch it could
    /// never anticipate.
    #[test]
    fn renewal_does_not_consume_the_range_cas() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let granted = acquire(
            &mut machine,
            3,
            3,
            1_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        );
        let MetadataResponse::LeaseGranted { fencing_epoch } = granted else {
            panic!("expected a grant")
        };
        let generation_after_grant = range_of(&machine, topic_uuid, range_uuid).generation;

        machine.apply(
            4,
            &MetadataCommand::RenewRangeLease {
                env: envelope_at(4, 4_000),
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder,
                expected_fencing_epoch: fencing_epoch,
                lease_duration_ms: 5_000,
            },
        );
        assert_eq!(
            range_of(&machine, topic_uuid, range_uuid).generation,
            generation_after_grant,
            "a heartbeat must not invalidate CAS tokens handed out under this lease"
        );
    }

    /// A fenced leader must not be able to keep its lease alive. Checking only
    /// the holder id would let a partitioned old leader renew forever.
    #[test]
    fn renewal_from_a_fenced_epoch_is_refused() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let MetadataResponse::LeaseGranted { fencing_epoch } = acquire(
            &mut machine,
            3,
            3,
            1_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        ) else {
            panic!("expected a grant")
        };
        let refused = machine.apply(
            4,
            &MetadataCommand::RenewRangeLease {
                env: envelope_at(4, 2_000),
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder,
                expected_fencing_epoch: fencing_epoch - 1,
                lease_duration_ms: 5_000,
            },
        );
        assert!(
            matches!(refused, MetadataResponse::Rejected { .. }),
            "a renewal naming a stale epoch must be refused: {refused:?}"
        );
    }

    /// An out-of-order renewal must never pull the deadline back in and
    /// trigger an election against a leader that is renewing correctly.
    #[test]
    fn a_late_short_renewal_never_shortens_the_lease() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let MetadataResponse::LeaseGranted { fencing_epoch } = acquire(
            &mut machine,
            3,
            3,
            1_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            30_000,
        ) else {
            panic!("expected a grant")
        };
        machine.apply(
            4,
            &MetadataCommand::RenewRangeLease {
                env: envelope_at(4, 1_500),
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder,
                expected_fencing_epoch: fencing_epoch,
                lease_duration_ms: 1_000,
            },
        );
        let lease = range_of(&machine, topic_uuid, range_uuid).lease.unwrap();
        assert_eq!(
            lease.expires_at_ms,
            Some(31_000),
            "the longer deadline must win"
        );
    }

    /// The renewal that would defeat the whole mechanism: a stale holder
    /// pushing its deadline forward forever, never advancing the epoch, so no
    /// rival can ever win. Once a lease lapses the only way back is
    /// acquisition.
    #[test]
    fn an_expired_lease_cannot_be_renewed_back_to_life() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let MetadataResponse::LeaseGranted { fencing_epoch } = acquire(
            &mut machine,
            3,
            3,
            1_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        ) else {
            panic!("expected a grant")
        };
        let refused = machine.apply(
            4,
            &MetadataCommand::RenewRangeLease {
                env: envelope_at(4, 6_001),
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder,
                expected_fencing_epoch: fencing_epoch,
                lease_duration_ms: 5_000,
            },
        );
        assert!(
            matches!(refused, MetadataResponse::Rejected { .. }),
            "an expired lease must be acquired, not renewed: {refused:?}"
        );
        assert_eq!(
            range_of(&machine, topic_uuid, range_uuid)
                .lease
                .unwrap()
                .expires_at_ms,
            Some(6_000),
            "the refused renewal must not have moved the deadline"
        );
    }

    /// Grant and acquire both refuse a non-active holder; renewal skipping the
    /// check would let a node marked Dead keep its range through heartbeats.
    #[test]
    fn a_dead_holder_cannot_renew() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let MetadataResponse::LeaseGranted { fencing_epoch } = acquire(
            &mut machine,
            3,
            3,
            1_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        ) else {
            panic!("expected a grant")
        };
        machine.apply(
            4,
            &MetadataCommand::SetNodeState {
                env: envelope(4),
                node_uuid: holder,
                state: NodeState::Dead,
                // A freshly registered node sits at generation 0.
                expected_generation: 0,
            },
        );
        assert!(
            matches!(
                machine.record(&MetaKey::Node { node_uuid: holder }),
                Some(MetaValue::Node(node)) if node.state == NodeState::Dead
            ),
            "the holder must actually be Dead for this test to mean anything"
        );
        let refused = machine.apply(
            5,
            &MetadataCommand::RenewRangeLease {
                env: envelope_at(5, 2_000),
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder,
                expected_fencing_epoch: fencing_epoch,
                lease_duration_ms: 5_000,
            },
        );
        assert!(
            matches!(refused, MetadataResponse::Rejected { .. }),
            "a dead holder must not be able to renew: {refused:?}"
        );
    }

    /// Renewing an administrative lease would give it a deadline, letting an
    /// election take later what an operator chose permanently.
    #[test]
    fn an_administrative_lease_cannot_be_renewed_into_an_expiring_one() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        machine.apply(
            3,
            &MetadataCommand::GrantRangeLease {
                env: envelope(3),
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder,
                expected_range_generation: generation,
            },
        );
        let epoch = range_of(&machine, topic_uuid, range_uuid)
            .lease
            .unwrap()
            .fencing_epoch;
        let refused = machine.apply(
            4,
            &MetadataCommand::RenewRangeLease {
                env: envelope_at(4, 1_000),
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder,
                expected_fencing_epoch: epoch,
                lease_duration_ms: 5_000,
            },
        );
        assert!(
            matches!(refused, MetadataResponse::Rejected { .. }),
            "an administrative lease must not be renewable: {refused:?}"
        );
        assert_eq!(
            range_of(&machine, topic_uuid, range_uuid)
                .lease
                .unwrap()
                .expires_at_ms,
            None,
            "it must remain never-expiring"
        );
    }

    /// The acquire path must refuse an administrative lease for the same
    /// reason the renew path does: even the holder itself "re-acquiring"
    /// would swap the operator's permanent lease for an expiring one that a
    /// rival could take once it lapses.
    #[test]
    fn an_administrative_lease_cannot_be_acquired_into_an_expiring_one() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        machine.apply(
            3,
            &MetadataCommand::GrantRangeLease {
                env: envelope(3),
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder,
                expected_range_generation: generation,
            },
        );
        let before = range_of(&machine, topic_uuid, range_uuid).lease.unwrap();
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let refused = machine.apply(
            4,
            &MetadataCommand::AcquireRangeLease {
                env: envelope_at(4, 1_000),
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder,
                expected_range_generation: generation,
                lease_duration_ms: 5_000,
            },
        );
        assert!(
            matches!(refused, MetadataResponse::Rejected { .. }),
            "the holder must not be able to acquire over its own administrative \
             lease: {refused:?}"
        );
        let after = range_of(&machine, topic_uuid, range_uuid).lease.unwrap();
        assert_eq!(after, before, "the administrative lease must be untouched");
        assert_eq!(after.expires_at_ms, None, "it must remain never-expiring");
    }

    /// An administrative grant is an operator decision and must not be undone
    /// by an election later.
    #[test]
    fn an_administrative_grant_never_expires() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        machine.apply(
            3,
            &MetadataCommand::GrantRangeLease {
                env: envelope(3),
                topic_uuid,
                range_uuid,
                holder_node_uuid: holder,
                expected_range_generation: generation,
            },
        );
        let lease = range_of(&machine, topic_uuid, range_uuid).lease.unwrap();
        assert_eq!(lease.expires_at_ms, None);
        assert!(
            lease.is_live_at(i64::MAX),
            "a lease with no deadline is live at any time"
        );
    }

    /// A zero-length lease would expire before its holder could renew it, so
    /// it is refused rather than granted and instantly lost.
    #[test]
    fn a_zero_length_lease_is_refused() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        let refused = acquire(
            &mut machine,
            3,
            3,
            1_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            0,
        );
        assert!(matches!(refused, MetadataResponse::Rejected { .. }));
    }

    /// The durable format is a compatibility contract: a lease with no
    /// deadline must still encode with the pre-#223 presence byte, so pinned
    /// snapshot vectors and mixed-version replicas stay byte-exact.
    #[test]
    fn a_deadlineless_lease_still_encodes_with_the_legacy_presence_byte() {
        let without = MetaValue::Range(RangeRecord {
            generation: 3,
            key_prefix: 0,
            key_prefix_bits: 0,
            fencing_epoch: 2,
            lineage_generation: 0,
            parents: Vec::new(),
            sealed_at: None,
            lease: Some(LeaseRecord {
                holder_node_uuid: Uuid::from_u128(10),
                fencing_epoch: 2,
                granted_apply_index: 7,
                expires_at_ms: None,
            }),
        });
        let encoded = without.encode().unwrap();
        assert_eq!(
            encoded[encoded.len() - 33],
            1,
            "a lease without a deadline must keep presence byte 1"
        );
        assert_eq!(MetaValue::decode(&encoded).unwrap(), without);

        let with = MetaValue::Range(RangeRecord {
            parents: Vec::new(),
            sealed_at: None,
            lease: Some(LeaseRecord {
                holder_node_uuid: Uuid::from_u128(10),
                fencing_epoch: 2,
                granted_apply_index: 7,
                expires_at_ms: Some(1_234),
            }),
            ..match without {
                MetaValue::Range(range) => range,
                _ => unreachable!(),
            }
        });
        let encoded = with.encode().unwrap();
        assert_eq!(MetaValue::decode(&encoded).unwrap(), with);
    }

    #[test]
    fn replica_node_codec_round_trips_the_transient_nine_node_set() {
        // A snapshot taken mid-rebalance carries declared RF + 1 replicas;
        // encoder and decoder must agree on the transient bound or Raft
        // snapshot creation stalls for the duration of the move.
        let nine: Vec<Uuid> = (0..MAX_TRANSIENT_REPLICAS as u128)
            .map(Uuid::from_u128)
            .collect();
        let mut out = Vec::new();
        encode_replica_nodes(&mut out, &nine).expect("transient set must encode");
        let mut reader = Reader::new(&out);
        assert_eq!(
            decode_replica_nodes(&mut reader).expect("transient set must decode"),
            nine
        );

        let ten: Vec<Uuid> = (0..(MAX_TRANSIENT_REPLICAS + 1) as u128)
            .map(Uuid::from_u128)
            .collect();
        assert!(encode_replica_nodes(&mut Vec::new(), &ten).is_err());
    }

    #[test]
    fn snapshot_round_trip_preserves_records_and_dedup_fifo_byte_exactly() {
        let mut machine = MetaStateMachine::new();
        machine.apply(
            1,
            &MetadataCommand::RegisterNode {
                env: envelope(1),
                node_uuid: Uuid::from_u128(10),
                addr: "n1:9200".to_owned(),
                expected_generation: None,
            },
        );
        machine.apply(
            2,
            &MetadataCommand::CreateTopic {
                env: envelope(2),
                name: "events.v1".to_owned(),
                topic_uuid: Uuid::from_u128(20),
                root_range_uuid: Uuid::from_u128(21),
            },
        );
        let encoded = machine.encode_snapshot().unwrap();
        let decoded = MetaStateMachine::decode_snapshot(&encoded).unwrap();
        assert_eq!(decoded.encode_snapshot().unwrap(), encoded);
        assert_eq!(decoded.record_count(), machine.record_count());
        assert_eq!(decoded.dedup_len(), machine.dedup_len());
    }

    #[test]
    fn snapshot_decode_rejects_unsorted_keys_trailing_bytes_and_unknown_versions() {
        let mut machine = MetaStateMachine::new();
        machine.apply(
            1,
            &MetadataCommand::PutKeyRecord {
                env: envelope(1),
                key_uuid: Uuid::from_u128(40),
                scheme: 1,
                public_material_digest: [1; 32],
            },
        );
        let encoded = machine.encode_snapshot().unwrap();

        let mut trailing = encoded.clone();
        trailing.push(0);
        assert_eq!(
            MetaStateMachine::decode_snapshot(&trailing),
            Err(CodecError::Trailing(1))
        );

        let mut future = encoded.clone();
        future[..2].copy_from_slice(&2_u16.to_be_bytes());
        assert_eq!(
            MetaStateMachine::decode_snapshot(&future),
            Err(CodecError::UnknownTag {
                what: "snapshot payload version",
                tag: 2,
            })
        );

        // Duplicate the single record: the second key is not strictly above
        // the first, so canonical form is violated.
        let mut machine_two = MetaStateMachine::new();
        machine_two.apply(
            1,
            &MetadataCommand::PutKeyRecord {
                env: envelope(1),
                key_uuid: Uuid::from_u128(40),
                scheme: 1,
                public_material_digest: [1; 32],
            },
        );
        let single = machine_two.encode_snapshot().unwrap();
        let record_bytes = &single[6..single.len() - 4 - 16 - 4 - single_dedup_len(&machine_two)];
        let mut duplicated = single[..6].to_vec();
        duplicated[2..6].copy_from_slice(&2_u32.to_be_bytes());
        duplicated.extend_from_slice(record_bytes);
        duplicated.extend_from_slice(record_bytes);
        duplicated.extend_from_slice(&single[6 + record_bytes.len()..]);
        assert!(matches!(
            MetaStateMachine::decode_snapshot(&duplicated),
            Err(CodecError::InvalidValue {
                what: "snapshot key order",
                ..
            })
        ));
    }

    fn single_dedup_len(machine: &MetaStateMachine) -> usize {
        machine
            .dedup_responses
            .values()
            .next()
            .unwrap()
            .encode()
            .unwrap()
            .len()
    }

    #[test]
    fn legacy_group_member_value_tag_decodes_with_zero_heartbeat() {
        let mut bytes = Vec::new();
        put_u8(&mut bytes, VALUE_TAG_GROUP_MEMBER);
        put_u64(&mut bytes, 3);
        put_u16(&mut bytes, 0); // no assigned ranges
        let value = MetaValue::decode(&bytes).unwrap();
        assert_eq!(
            value,
            MetaValue::GroupMember(GroupMemberRecord {
                generation: 3,
                last_heartbeat_apply_index: 0,
                assigned: Vec::new(),
            })
        );
    }

    #[test]
    fn range_value_codec_keeps_legacy_bytes_until_a_lineage_transition() {
        // Untransitioned ranges encode as the legacy tag byte-for-byte, so
        // pinned snapshot vectors stay stable; decode defaults lineage to 0.
        let untransitioned = MetaValue::Range(RangeRecord {
            generation: 5,
            key_prefix: 0,
            key_prefix_bits: 0,
            fencing_epoch: 3,
            lineage_generation: 0,
            parents: Vec::new(),
            sealed_at: None,
            lease: None,
        });
        let encoded = untransitioned.encode().unwrap();
        assert_eq!(encoded[0], VALUE_TAG_RANGE);
        assert_eq!(MetaValue::decode(&encoded).unwrap(), untransitioned);

        // A transitioned range round-trips through the v2 tag.
        let transitioned = MetaValue::Range(RangeRecord {
            generation: 5,
            key_prefix: 0,
            key_prefix_bits: 0,
            fencing_epoch: 3,
            lineage_generation: 4,
            parents: Vec::new(),
            sealed_at: None,
            lease: None,
        });
        let encoded = transitioned.encode().unwrap();
        assert_eq!(encoded[0], VALUE_TAG_RANGE_V2);
        assert_eq!(MetaValue::decode(&encoded).unwrap(), transitioned);

        // A v2 tag carrying lineage 0 would re-encode as the legacy tag, so
        // it is rejected as non-canonical instead of silently accepted.
        let mut noncanonical = encoded.clone();
        noncanonical[26..34].fill(0);
        assert!(matches!(
            MetaValue::decode(&noncanonical),
            Err(CodecError::InvalidValue {
                what: "range lineage generation",
                ..
            })
        ));
    }

    fn max_tier_copy_record() -> TierCopyRecord {
        TierCopyRecord {
            generation: u64::MAX,
            segment_generation: u64::MAX,
            content_root: [0xff; 32],
            byte_length: u64::MAX,
            backend_id: "b".repeat(MAX_TIER_BACKEND_ID_BYTES),
            object_uri: "u".repeat(MAX_TIER_OBJECT_URI_BYTES),
            object_version_id: Some("o".repeat(MAX_TIER_VERSION_ID_BYTES)),
            manifest_version_id: Some("v".repeat(MAX_TIER_VERSION_ID_BYTES)),
            manifest_core_digest: [0xff; 32],
            verification_method: VerificationMethod::AuthenticatedContentRoot,
            verifier_node_uuid: Uuid::from_u128(u128::MAX),
            verified_at_apply_index: u64::MAX,
            verified_term: u64::MAX,
            fencing_epoch: u64::MAX,
        }
    }

    #[test]
    fn max_size_tier_copy_record_stays_inside_the_snapshot_value_bound() {
        // Pin the arithmetic: tag 1 + generation 8 + segment generation 8 +
        // root 32 + length 8 + backend (2 + 64) + uri (2 + 512) + version
        // (1 + 2 + 128) + digest 32 + method 1 + verifier 16 + apply index 8
        // + term 8 + epoch 8 + object version extension (1 + 2 + 128) =
        // 972 bytes. This is why the URI bound is 512 (not S3's 1024) and the
        // manifest has no separate URI field.
        let encoded = MetaValue::TierCopy(max_tier_copy_record())
            .encode()
            .unwrap();
        assert_eq!(encoded.len(), 972);
        // A tier copy is a record every released binary reads, so it must
        // fit the bound THEY enforce, not only this build's (#657).
        assert!(encoded.len() <= LEGACY_SNAPSHOT_VALUE_BYTES);
        assert!(encoded.len() <= MAX_SNAPSHOT_VALUE_BYTES);
        assert_eq!(
            MetaValue::decode(&encoded).unwrap(),
            MetaValue::TierCopy(max_tier_copy_record())
        );
    }

    /// The snapshot value bound every release through v0.7.0 enforces on
    /// read (#657). A record any of them can decode must fit it, or a
    /// snapshot this build writes would stop one of them restoring.
    const LEGACY_SNAPSHOT_VALUE_BYTES: usize = 1024;

    /// The largest quorum answer the codec carries: a reconciled verdict,
    /// with its truncation count, on a node id and offset (#577).
    fn largest_answer(node: u128) -> crate::command::QuorumAnswer {
        crate::command::QuorumAnswer {
            node_uuid: Uuid::from_u128(node),
            offset: u64::MAX,
            lineage: Some(crate::command::AnswerLineage::Reconciled {
                truncated_records: u64::MAX,
            }),
        }
    }

    /// The largest outcome a promotion report may carry: every optional
    /// field present and [`MAX_TRANSITION_QUORUM`] answers - the bound both
    /// the command codec and `report_promotion_outcome` enforce - each with
    /// the largest verdict, or with none (`with_lineage: false`, the form
    /// every release since v0.5.0 records).
    fn largest_outcome(with_lineage: bool) -> PromotionOutcome {
        PromotionOutcome::Established {
            boundary_offset: Some(u64::MAX),
            sealed_prefix_end: Some(u64::MAX),
            quorum: (0..MAX_TRANSITION_QUORUM as u128)
                .map(|node| crate::command::QuorumAnswer {
                    lineage: largest_answer(0).lineage.filter(|_| with_lineage),
                    ..largest_answer(1_000 + node)
                })
                .collect(),
            votes: u32::MAX,
            required: u32::MAX,
            attestation: None,
        }
    }

    /// The largest entry of the attributed tail (#706): the certificate name
    /// at its bound, an IPv6 peer and a rejection.
    fn largest_audit_entry() -> AuditEntryRecord {
        AuditEntryRecord {
            request_id: Uuid::from_u128(u128::MAX),
            issued_at_ms: i64::MAX,
            attribution: Attribution {
                actor: crate::command::CommandActor::Named(
                    "c".repeat(crate::command::MAX_ACTOR_NAME_BYTES),
                ),
                peer: Some(std::net::IpAddr::from([0xff; 16])),
                vouched_by: u64::MAX,
                recorded_at_ms: i64::MAX,
            },
            subject: AuditSubject::Command { kind: u16::MAX },
            subject_digest: [0xff; 32],
            outcome: AttributedOutcome::Rejected {
                error_kind: u16::MAX,
            },
        }
    }

    /// The largest attestation (#636): the operator name at its bound.
    fn largest_attestation() -> PromotionAttestation {
        PromotionAttestation {
            attestation_id: Uuid::from_u128(u128::MAX),
            replica_node_uuid: Uuid::from_u128(u128::MAX - 1),
            operator: "o".repeat(MAX_ATTESTATION_OPERATOR_BYTES),
            attested_at_ms: i64::MAX,
            accepted_mark: None,
        }
    }

    fn largest_replica_positions() -> RangeReplicaPositionsRecord {
        let mark = crate::positions::RecordedOffset {
            offset: u64::MAX,
            epoch: u64::MAX,
            confirmed_under: u64::MAX,
        };
        RangeReplicaPositionsRecord {
            reported_under: u64::MAX,
            reported_at_ms: i64::MAX,
            mark,
            positions: (0..crate::positions::MAX_RECORDED_POSITIONS as u128)
                .map(|node| crate::positions::RecordedPosition {
                    node_uuid: Uuid::from_u128(node),
                    confirmed: mark,
                })
                .collect(),
        }
    }

    /// The largest transition an attested promotion records (#636): the
    /// largest verdict-carrying outcome plus the attestation it used.
    fn largest_attested_transition(
        accepted_mark: Option<ConfirmedOffset>,
    ) -> RangeTransitionRecord {
        let mut record = largest_transition(true);
        if let TransitionOutcome::Reported {
            outcome: PromotionOutcome::Established { attestation, .. },
            ..
        } = &mut record.outcome
        {
            *attestation = Some(PromotionAttestation {
                accepted_mark,
                ..largest_attestation()
            });
        }
        record
    }

    fn largest_transition(with_lineage: bool) -> RangeTransitionRecord {
        RangeTransitionRecord {
            epoch_from: u64::MAX - 1,
            epoch_to: u64::MAX,
            holder_from: Some(Uuid::from_u128(u128::MAX)),
            holder_to: Uuid::from_u128(u128::MAX - 1),
            grant: GrantKind::Election,
            granted_at_ms: i64::MAX,
            granted_apply_index: u64::MAX,
            outcome: TransitionOutcome::Reported {
                outcome: largest_outcome(with_lineage),
                reported_at_ms: i64::MAX,
                reported_apply_index: u64::MAX,
            },
        }
    }

    /// Every [`MetaValue`] kind, numbered by an exhaustive match: a new
    /// kind does not compile until it is numbered here, and is then missing
    /// from the largest-record test below until a record is added for it.
    const META_VALUE_KINDS: usize = 23;
    fn meta_value_kind(value: &MetaValue) -> usize {
        match value {
            MetaValue::Node(_) => 0,
            MetaValue::Topic(_) => 1,
            MetaValue::TopicName(_) => 2,
            MetaValue::Range(_) => 3,
            MetaValue::Segment(_) => 4,
            MetaValue::Key(_) => 5,
            MetaValue::Group(_) => 6,
            MetaValue::GroupName(_) => 7,
            MetaValue::GroupMember(_) => 8,
            MetaValue::GroupCursor(_) => 9,
            MetaValue::SegmentPlacement(_) => 10,
            MetaValue::ReplacementProof(_) => 11,
            MetaValue::RebalanceIntent(_) => 12,
            MetaValue::TierCopy(_) => 13,
            MetaValue::TopicRetentionPolicy(_) => 14,
            MetaValue::RangeTransition(_) => 15,
            MetaValue::LineageTransition(_) => 16,
            MetaValue::ClusterConfig(_) => 17,
            MetaValue::RangeReplicaSet(_) => 18,
            MetaValue::NodeVersion(_) => 19,
            MetaValue::PromotionAttestation(_) => 20,
            MetaValue::AuditEntry(_) => 21,
            MetaValue::RangeReplicaPositions(_) => 22,
        }
    }

    /// The largest record of every kind, each with its pinned encoded
    /// length and whether a release before feature level 6 can decode it.
    /// Every variable-length field is at its codec bound and every optional
    /// field is present.
    fn largest_records() -> Vec<(MetaValue, usize, bool)> {
        let uuid = Uuid::from_u128(u128::MAX);
        vec![
            // tag 1 + addr (2 + 256) + state 1 + generation 8 + domain
            // (2 + 64) + weight 4.
            (
                MetaValue::Node(NodeRecord {
                    addr: "a".repeat(MAX_NODE_ADDR_BYTES),
                    state: NodeState::Draining,
                    generation: u64::MAX,
                    failure_domain: "d".repeat(MAX_FAILURE_DOMAIN_BYTES),
                    placement_weight: u32::MAX,
                }),
                338,
                true,
            ),
            // tag 1 + name (2 + 249) + epoch 8 + generation 8.
            (
                MetaValue::Topic(TopicRecord {
                    name: "t".repeat(crate::keys::MAX_TOPIC_NAME_BYTES),
                    topic_epoch: u64::MAX,
                    generation: u64::MAX,
                }),
                268,
                true,
            ),
            (
                MetaValue::TopicName(TopicNameRecord {
                    topic_uuid: uuid,
                    latest_epoch: u64::MAX,
                }),
                25,
                true,
            ),
            // v3: tag 1 + generation 8 + prefix 8 + bits 1 + epoch 8 +
            // lineage 8 + parents (1 + 2 * 16) + seal (1 + 8 + 16) + lease
            // with a deadline (1 + 16 + 8 + 8 + 8).
            (
                MetaValue::Range(RangeRecord {
                    generation: u64::MAX,
                    key_prefix: u64::MAX,
                    key_prefix_bits: u8::MAX,
                    fencing_epoch: u64::MAX,
                    lineage_generation: u64::MAX,
                    parents: vec![uuid, Uuid::from_u128(1)],
                    sealed_at: Some(SealedParent {
                        barrier_offset: u64::MAX,
                        transition_id: uuid,
                    }),
                    lease: Some(LeaseRecord {
                        holder_node_uuid: uuid,
                        fencing_epoch: u64::MAX,
                        granted_apply_index: u64::MAX,
                        expires_at_ms: Some(i64::MAX),
                    }),
                }),
                133,
                true,
            ),
            (
                MetaValue::Segment(SegmentRecord {
                    segment_generation: u64::MAX,
                    base_offset: u64::MAX,
                    next_offset: u64::MAX,
                    content_root: [0xff; 32],
                    state: SegmentState::RetentionExpired,
                    sealed_by_epoch: u64::MAX,
                }),
                66,
                true,
            ),
            (
                MetaValue::Key(KeyRecord {
                    scheme: u16::MAX,
                    public_material_digest: [0xff; 32],
                    state: KeyState::Active,
                }),
                36,
                true,
            ),
            // tag 1 + name (2 + 249) + generation 8.
            (
                MetaValue::Group(ConsumerGroupRecord {
                    name: "g".repeat(crate::keys::MAX_GROUP_NAME_BYTES),
                    generation: u64::MAX,
                }),
                260,
                true,
            ),
            (
                MetaValue::GroupName(GroupNameRecord { group_uuid: uuid }),
                17,
                true,
            ),
            // tag 1 + generation 8 + heartbeat 8 + ranges (2 + 16 * 32).
            (
                MetaValue::GroupMember(GroupMemberRecord {
                    generation: u64::MAX,
                    last_heartbeat_apply_index: u64::MAX,
                    assigned: (0..MAX_ASSIGNED_RANGES as u128)
                        .map(|range| RangeAssignment {
                            topic_uuid: uuid,
                            range_uuid: Uuid::from_u128(range),
                        })
                        .collect(),
                }),
                531,
                true,
            ),
            (
                MetaValue::GroupCursor(CursorCheckpointRecord {
                    topic_epoch: u64::MAX,
                    range_generation: u64::MAX,
                    segment_uuid: uuid,
                    segment_generation: u64::MAX,
                    segment_root: [0xff; 32],
                    record_offset: u64::MAX,
                    record_index: u64::MAX,
                    lineage_transition_id: Some(uuid),
                    checkpoint_generation: u64::MAX,
                    committed_by_member: uuid,
                }),
                130,
                true,
            ),
            // tag 1 + generation 8 + rf 1 + apply index 8 + nodes (2 + 9 *
            // 16): the transient RF + 1 set a rebalance holds.
            (
                MetaValue::SegmentPlacement(SegmentPlacementRecord {
                    generation: u64::MAX,
                    declared_replication_factor: MAX_REPLICAS as u8,
                    replica_nodes: (0..MAX_TRANSIENT_REPLICAS as u128)
                        .map(Uuid::from_u128)
                        .collect(),
                    committed_apply_index: u64::MAX,
                }),
                164,
                true,
            ),
            (
                MetaValue::ReplacementProof(ReplacementProofRecord {
                    generation: u64::MAX,
                    segment_generation: u64::MAX,
                    content_root: [0xff; 32],
                    expected_length_bytes: u64::MAX,
                    source_node_uuid: uuid,
                    destination_node_uuid: uuid,
                    fencing_epoch: u64::MAX,
                    verification_method: VerificationMethod::AuthenticatedContentRoot,
                    verifier_node_uuid: uuid,
                    verified_at_apply_index: u64::MAX,
                    verified_term: u64::MAX,
                }),
                130,
                true,
            ),
            (
                MetaValue::RebalanceIntent(RebalanceIntentRecord {
                    from_node_uuid: uuid,
                    to_node_uuid: uuid,
                    proposed_at_apply_index: u64::MAX,
                    placement_generation_at_proposal: u64::MAX,
                }),
                49,
                true,
            ),
            (MetaValue::TierCopy(max_tier_copy_record()), 972, true),
            (
                MetaValue::TopicRetentionPolicy(TopicRetentionPolicyRecord {
                    generation: u64::MAX,
                    unarchived_deletion_allowed: true,
                }),
                10,
                true,
            ),
            // Without verdicts, the form every release since v0.5.0
            // records: header (tag 1 + epochs 16 + holder_from 17 +
            // holder_to 16 + grant 1 + granted 16) 67 + reported 1 +
            // outcome (tag 1 + boundary 9 + sealed prefix 9 + count 2 + 32 *
            // 24 + votes 8) 797 + reported at/index 16.
            (
                MetaValue::RangeTransition(largest_transition(false)),
                881,
                true,
            ),
            // With a reconciled verdict on each answer (#577, feature level
            // 6): 32 * 33 instead of 32 * 24. Over the released bound, which
            // is why the bound was raised; no release before level 6 decodes
            // this outcome tag at any length.
            (
                MetaValue::RangeTransition(largest_transition(true)),
                1169,
                false,
            ),
            (
                MetaValue::LineageTransition(LineageTransitionRecord {
                    parent_range_uuid: uuid,
                    barrier_offset: u64::MAX,
                    left_range_uuid: uuid,
                    right_range_uuid: uuid,
                    sealed_by_epoch: u64::MAX,
                    issued_at_ms: i64::MAX,
                }),
                73,
                true,
            ),
            (
                MetaValue::ClusterConfig(ClusterConfigRecord {
                    feature_level: u32::MAX,
                }),
                5,
                true,
            ),
            // tag 1 + generation 8 + epoch 8 + members (2 + 8 * 16): a
            // recorded set is at most MAX_REPLICAS; the transient extra
            // member is a placement's alone.
            (
                MetaValue::RangeReplicaSet(RangeReplicaSetRecord {
                    generation: u64::MAX,
                    members: (0..MAX_REPLICAS as u128).map(Uuid::from_u128).collect(),
                    recorded_at_epoch: u64::MAX,
                }),
                147,
                true,
            ),
            // tag 1 + release (2 + MAX_RELEASE_BYTES 64) + max replica
            // protocol 2 + supported level 4 (#634). Written only by a
            // command gated at feature level 7, so no older reader meets it.
            (
                MetaValue::NodeVersion(NodeVersionRecord {
                    release: "r".repeat(MAX_RELEASE_BYTES),
                    max_replica_protocol: u16::MAX,
                    supported_feature_level: u32::MAX,
                }),
                73,
                false,
            ),
            // The attested form (#636, feature level 8): the verdict-carrying
            // record above with outcome tag 4 instead of 3, plus the
            // attestation - id 16 + replica 16 + operator (2 + 128) + at 8.
            (
                MetaValue::RangeTransition(largest_attested_transition(None)),
                1339,
                false,
            ),
            // The same with outcome tag 5: the accepted mark 16 on top (feature
            // level 12).
            (
                MetaValue::RangeTransition(largest_attested_transition(Some(ConfirmedOffset {
                    offset: u64::MAX,
                    epoch: u64::MAX,
                }))),
                1355,
                false,
            ),
            // tag 1 + the attestation 170 (#636, feature level 8).
            (
                MetaValue::PromotionAttestation(largest_attestation()),
                171,
                false,
            ),
            // tag 1 + request id 16 + issued-at 8 + attribution (actor 1 + 2
            // + MAX_ACTOR_NAME_BYTES 128, peer 1 + 16, vouching node 8,
            // recorded-at 8) + subject tag 1 + subject kind 2 + digest 32 +
            // a rejected outcome (1 + 2): 227 bytes (#706, feature level 9).
            (MetaValue::AuditEntry(largest_audit_entry()), 227, false),
            // tag 1 + reported under 8 + at 8 + the mark 24 + count 2 + 32
            // positions of node 16 and 24 (feature level 12).
            (
                MetaValue::RangeReplicaPositions(largest_replica_positions()),
                1323,
                false,
            ),
            // The attestation of 171 bytes and the accepted mark 16 (feature
            // level 12).
            (
                MetaValue::PromotionAttestation(PromotionAttestation {
                    accepted_mark: Some(ConfirmedOffset {
                        offset: u64::MAX,
                        epoch: u64::MAX,
                    }),
                    ..largest_attestation()
                }),
                187,
                false,
            ),
        ]
    }

    /// #634 with #657: a version report apply would refuse - an empty
    /// release, no replica protocol, a level below the one that lets a node
    /// report - is a record apply never writes, so the value decoder refuses
    /// it too, and `encode_snapshot` with it: a snapshot holding one is
    /// refused where it is written, not on a voter's restart.
    #[test]
    fn a_version_report_apply_never_writes_is_refused_by_the_snapshot() {
        let node_uuid = Uuid::from_u128(7);
        for (release, protocol, level) in [
            ("", 2, NODE_VERSION_REPORTS_FEATURE_LEVEL),
            ("0.8.0", 0, NODE_VERSION_REPORTS_FEATURE_LEVEL),
            ("0.8.0", 2, NODE_VERSION_REPORTS_FEATURE_LEVEL - 1),
        ] {
            let mut machine = MetaStateMachine::new();
            machine.records.insert(
                MetaKey::NodeVersion { node_uuid }.encode(),
                MetaValue::NodeVersion(NodeVersionRecord {
                    release: release.to_owned(),
                    max_replica_protocol: protocol,
                    supported_feature_level: level,
                }),
            );
            let refused = machine.encode_snapshot();
            assert!(
                matches!(
                    refused,
                    Err(CodecError::InvalidValue {
                        what: "node version report",
                        ..
                    })
                ),
                "release {release:?} protocol {protocol} level {level}: {refused:?}"
            );
        }
    }

    /// #636 review, as #634 with #657 above: apply never records an
    /// attestation with a blank operator, so the value decoder refuses one,
    /// and `encode_snapshot` with it. Safe because value tag 25 is new at
    /// feature level 8: no older snapshot holds one.
    #[test]
    fn an_attestation_apply_never_writes_is_refused_by_the_snapshot() {
        for operator in ["", "   "] {
            let mut machine = MetaStateMachine::new();
            machine.records.insert(
                MetaKey::PromotionAttestation {
                    topic_uuid: Uuid::from_u128(1),
                    range_uuid: Uuid::from_u128(2),
                }
                .encode(),
                MetaValue::PromotionAttestation(PromotionAttestation {
                    attestation_id: Uuid::from_u128(3),
                    replica_node_uuid: Uuid::from_u128(4),
                    operator: operator.to_owned(),
                    attested_at_ms: 1,
                    accepted_mark: None,
                }),
            );
            let refused = machine.encode_snapshot();
            assert!(
                matches!(
                    refused,
                    Err(CodecError::InvalidValue {
                        what: "promotion attestation",
                        ..
                    })
                ),
                "operator {operator:?}: {refused:?}"
            );
        }
    }

    /// #657: no record any command can produce is too large for a snapshot
    /// to carry. The largest record of every kind encodes within the bound
    /// `decode_snapshot` enforces, and decodes back to itself; a record a
    /// release before feature level 6 can read also fits the 1024 bytes
    /// that release enforces, so raising the bound changed nothing an older
    /// reader can meet.
    #[test]
    fn the_largest_record_of_every_kind_fits_the_snapshot_value_bound() {
        let mut covered = std::collections::BTreeSet::new();
        for (value, pinned, readable_before_level_6) in largest_records() {
            covered.insert(meta_value_kind(&value));
            let encoded = value.encode().unwrap();
            assert_eq!(
                encoded.len(),
                pinned,
                "largest {value:?} encodes to {} bytes, pinned at {pinned}",
                encoded.len()
            );
            assert!(
                encoded.len() <= MAX_SNAPSHOT_VALUE_BYTES,
                "largest record of kind {} is {} bytes, above the {MAX_SNAPSHOT_VALUE_BYTES}-byte \
                 snapshot value bound",
                meta_value_kind(&value),
                encoded.len()
            );
            if readable_before_level_6 {
                assert!(
                    encoded.len() <= LEGACY_SNAPSHOT_VALUE_BYTES,
                    "largest record of kind {} is {} bytes: a release that enforces \
                     {LEGACY_SNAPSHOT_VALUE_BYTES} could decode it but not restore it",
                    meta_value_kind(&value),
                    encoded.len()
                );
            }
            assert_eq!(MetaValue::decode(&encoded).unwrap(), value);
        }
        assert_eq!(
            covered,
            (0..META_VALUE_KINDS).collect(),
            "every MetaValue kind needs its largest record in largest_records()"
        );
    }

    /// #657: the largest transition record a promotion report can produce -
    /// [`MAX_TRANSITION_QUORUM`] answers, each with a reconciled verdict -
    /// is accepted when applied, and the snapshot holding it restores. It
    /// used to encode without complaint and then be refused on restore, so
    /// a voter restarting from it, or a follower sent it, could not start.
    #[test]
    fn the_largest_transition_record_the_code_allows_survives_a_snapshot() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        acquire(
            &mut machine,
            3,
            3,
            1_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        );
        let outcome = largest_outcome(true);
        assert_eq!(
            report(
                &mut machine,
                4,
                4,
                2_000,
                holder,
                topic_uuid,
                range_uuid,
                1,
                outcome.clone()
            ),
            MetadataResponse::TransitionRecorded { fencing_epoch: 1 }
        );
        let recorded = transitions_of(&machine, topic_uuid, range_uuid);
        assert!(matches!(
            &recorded[..],
            [RangeTransitionRecord {
                outcome: TransitionOutcome::Reported { outcome: kept, .. },
                ..
            }] if *kept == outcome
        ));
        let value_len = recorded[0].canonical_bytes().unwrap().len();
        assert!(
            value_len > LEGACY_SNAPSHOT_VALUE_BYTES,
            "the record is {value_len} bytes; this test needs one above the old bound"
        );

        let snapshot = machine.encode_snapshot().unwrap();
        let restored = MetaStateMachine::decode_snapshot(&snapshot).unwrap_or_else(|error| {
            panic!(
                "a snapshot with a {value_len}-byte transition record was written \
                 but cannot be restored: {error}"
            )
        });
        assert_eq!(restored, machine);
    }

    /// #657: `encode_snapshot` refuses a record `decode_snapshot` would
    /// refuse, so the failure surfaces where the record is written - not on
    /// a voter's restart, where it costs the metadata tier a member. A
    /// record over the value bound is one; a record the value decoder
    /// rejects (here a range with three parents, where a range has at most
    /// two) is the other, and neither may be written.
    #[test]
    fn encode_snapshot_refuses_a_record_its_reader_would_refuse() {
        let topic_uuid = Uuid::from_u128(20);
        let range_with_parents = |count: u128| {
            let mut machine = MetaStateMachine::new();
            machine.records.insert(
                MetaKey::Range {
                    topic_uuid,
                    range_uuid: Uuid::from_u128(21),
                }
                .encode(),
                MetaValue::Range(RangeRecord {
                    generation: 1,
                    key_prefix: 0,
                    key_prefix_bits: 0,
                    fencing_epoch: 0,
                    lineage_generation: 0,
                    parents: (0..count)
                        .map(|parent| Uuid::from_u128(100 + parent))
                        .collect(),
                    sealed_at: None,
                    lease: None,
                }),
            );
            machine
        };

        // Over the bound: 200 parents is a 3.2 KB value.
        let oversized = range_with_parents(200);
        let error = match oversized.encode_snapshot() {
            Ok(written) => panic!(
                "a {}-byte snapshot holding a 3.2 KB value was written; decode_snapshot \
                 refuses it",
                written.len()
            ),
            Err(error) => error,
        };
        assert!(
            matches!(
                error,
                CodecError::BoundExceeded {
                    what: "snapshot value",
                    maximum: MAX_SNAPSHOT_VALUE_BYTES,
                    ..
                }
            ),
            "refused for the wrong reason: {error:?}"
        );

        // Inside the bound, but a value the decoder refuses.
        let three_parents = range_with_parents(3);
        let error = match three_parents.encode_snapshot() {
            Ok(written) => panic!(
                "a {}-byte snapshot holding a three-parent range was written; \
                 decode_snapshot refuses it",
                written.len()
            ),
            Err(error) => error,
        };
        assert!(
            matches!(
                error,
                CodecError::InvalidValue {
                    what: "range parents",
                    ..
                }
            ),
            "refused for the wrong reason: {error:?}"
        );

        // And the legal shape still writes and restores.
        let two_parents = range_with_parents(2);
        let snapshot = two_parents.encode_snapshot().unwrap();
        assert_eq!(
            MetaStateMachine::decode_snapshot(&snapshot).unwrap(),
            two_parents
        );
    }

    /// #657: a report whose transition record could not be written into a
    /// snapshot is refused when applied, so the state never holds it. The
    /// refusal depends only on the command and the record, so every voter
    /// refuses it alike. A record that cannot be encoded at all is the case
    /// reachable today: an in-process command (one that never crossed the
    /// codec) with a verdict on some answers and not others. Accepted, it
    /// made every later snapshot fail to encode.
    #[test]
    fn a_report_whose_record_could_not_be_snapshotted_is_refused_when_applied() {
        let (mut machine, holder, topic_uuid, range_uuid) = leaseable_range(10);
        let generation = range_of(&machine, topic_uuid, range_uuid).generation;
        acquire(
            &mut machine,
            3,
            3,
            1_000,
            holder,
            topic_uuid,
            range_uuid,
            generation,
            5_000,
        );
        let PromotionOutcome::Established {
            boundary_offset,
            sealed_prefix_end,
            mut quorum,
            votes,
            required,
            attestation,
        } = largest_outcome(true)
        else {
            unreachable!()
        };
        quorum[0].lineage = None;
        let half_verdicts = PromotionOutcome::Established {
            boundary_offset,
            sealed_prefix_end,
            quorum,
            votes,
            required,
            attestation,
        };
        let response = report(
            &mut machine,
            4,
            4,
            2_000,
            holder,
            topic_uuid,
            range_uuid,
            1,
            half_verdicts,
        );
        assert!(
            matches!(
                &response,
                MetadataResponse::Rejected(MetadataError::InvalidTransition(detail))
                    if detail.contains("snapshot")
            ),
            "expected a refusal naming the snapshot, got {response:?}"
        );
        assert!(matches!(
            &transitions_of(&machine, topic_uuid, range_uuid)[..],
            [RangeTransitionRecord {
                outcome: TransitionOutcome::Pending,
                ..
            }]
        ));
        let restored =
            MetaStateMachine::decode_snapshot(&machine.encode_snapshot().unwrap()).unwrap();
        assert_eq!(restored, machine);
    }

    /// #657: a recorded replica set is at most [`MAX_REPLICAS`] - the bound
    /// the snapshot reader holds it to - so the state machine refuses a
    /// larger one when applied, and the value codec refuses to write one,
    /// rather than a snapshot carrying a record no voter can restore. The
    /// transient extra member belongs to a placement during a rebalance,
    /// never to a recorded set.
    #[test]
    fn a_replica_set_above_max_replicas_is_refused_when_applied_and_written() {
        let (mut machine, _holder, topic_uuid, range_uuid) = leaseable_range(10);
        let members: Vec<Uuid> = (0..=MAX_REPLICAS as u128)
            .map(|node| Uuid::from_u128(500 + node))
            .collect();
        // Registered, so the size is the only thing wrong with the set.
        for (index, node_uuid) in (100..).zip(&members) {
            assert!(matches!(
                machine.apply(
                    index,
                    &MetadataCommand::RegisterNode {
                        env: envelope(u128::from(index)),
                        node_uuid: *node_uuid,
                        addr: format!("n{index}:9200"),
                        expected_generation: None,
                    },
                ),
                MetadataResponse::Ack { .. }
            ));
        }
        let response = machine.apply(
            3,
            &MetadataCommand::SetRangeReplicaSet {
                env: envelope(3),
                topic_uuid,
                range_uuid,
                members: members.clone(),
                expected_generation: 0,
            },
        );
        assert!(
            matches!(
                response,
                MetadataResponse::Rejected(MetadataError::Limit(_))
            ),
            "a {}-member replica set was not refused: {response:?}",
            members.len()
        );
        assert!(machine.range_replica_set(topic_uuid, range_uuid).is_none());

        let oversized = MetaValue::RangeReplicaSet(RangeReplicaSetRecord {
            generation: 1,
            members,
            recorded_at_epoch: 0,
        });
        assert!(matches!(
            oversized.encode(),
            Err(CodecError::BoundExceeded {
                what: "replica set members",
                maximum: MAX_REPLICAS,
                ..
            })
        ));
    }

    #[test]
    fn tier_copy_value_codec_rejects_bounds_and_non_verified_facts() {
        // One byte over the URI bound rejects at encode time...
        let mut over = max_tier_copy_record();
        over.object_uri = "u".repeat(MAX_TIER_OBJECT_URI_BYTES + 1);
        assert!(matches!(
            MetaValue::TierCopy(over).encode(),
            Err(CodecError::BoundExceeded { .. })
        ));
        // ...and a crafted byte string carrying 513 URI bytes rejects at
        // decode time, so an over-bound record can never enter the map.
        let encoded = MetaValue::TierCopy(max_tier_copy_record())
            .encode()
            .unwrap();
        let uri_len_at = 1 + 8 + 8 + 32 + 8 + 2 + MAX_TIER_BACKEND_ID_BYTES;
        let mut crafted = encoded[..uri_len_at].to_vec();
        crafted.extend_from_slice(&((MAX_TIER_OBJECT_URI_BYTES + 1) as u16).to_be_bytes());
        crafted.extend_from_slice("u".repeat(MAX_TIER_OBJECT_URI_BYTES + 1).as_bytes());
        crafted.extend_from_slice(&encoded[uri_len_at + 2 + MAX_TIER_OBJECT_URI_BYTES..]);
        assert!(matches!(
            MetaValue::decode(&crafted),
            Err(CodecError::BoundExceeded { .. })
        ));

        // Zero byte length is rejected: the record only ever stores verified
        // facts, and nothing verifiable has zero length.
        let mut zero_length = encoded.clone();
        zero_length[1 + 8 + 8 + 32..1 + 8 + 8 + 32 + 8].fill(0);
        assert!(matches!(
            MetaValue::decode(&zero_length),
            Err(CodecError::InvalidValue { .. })
        ));

        // An unknown verification-method tag is rejected, never defaulted.
        let method_at = 1
            + 8
            + 8
            + 32
            + 8
            + 2
            + MAX_TIER_BACKEND_ID_BYTES
            + 2
            + MAX_TIER_OBJECT_URI_BYTES
            + 1
            + 2
            + MAX_TIER_VERSION_ID_BYTES
            + 32;
        assert_eq!(encoded[method_at], 1);
        let mut unknown_method = encoded.clone();
        unknown_method[method_at] = 9;
        assert!(matches!(
            MetaValue::decode(&unknown_method),
            Err(CodecError::UnknownTag {
                what: "verification method",
                ..
            })
        ));
    }

    #[test]
    fn retention_policy_value_codec_round_trips_and_rejects_noncanonical_flags() {
        for allowed in [false, true] {
            let value = MetaValue::TopicRetentionPolicy(TopicRetentionPolicyRecord {
                generation: 3,
                unarchived_deletion_allowed: allowed,
            });
            let encoded = value.encode().unwrap();
            assert_eq!(encoded[0], VALUE_TAG_TOPIC_RETENTION_POLICY);
            assert_eq!(MetaValue::decode(&encoded).unwrap(), value);
        }
        let mut noncanonical = MetaValue::TopicRetentionPolicy(TopicRetentionPolicyRecord {
            generation: 3,
            unarchived_deletion_allowed: false,
        })
        .encode()
        .unwrap();
        *noncanonical.last_mut().unwrap() = 2;
        assert!(matches!(
            MetaValue::decode(&noncanonical),
            Err(CodecError::InvalidValue { .. })
        ));
    }

    #[test]
    fn retention_segment_states_round_trip_and_unknown_tag_nine_rejects() {
        for (state, tag) in [
            (SegmentState::RetentionPlanned, 7_u8),
            (SegmentState::RetentionExpired, 8),
        ] {
            let value = MetaValue::Segment(SegmentRecord {
                segment_generation: 4,
                base_offset: 0,
                next_offset: 64,
                content_root: [7; 32],
                state,
                sealed_by_epoch: 1,
            });
            let encoded = value.encode().unwrap();
            assert_eq!(encoded[1 + 8 + 8 + 8 + 32], tag);
            assert_eq!(MetaValue::decode(&encoded).unwrap(), value);
        }
        // The next unassigned state tag is rejected, never defaulted: a
        // snapshot from a future version must refuse to decode here.
        let mut future = MetaValue::Segment(SegmentRecord {
            segment_generation: 4,
            base_offset: 0,
            next_offset: 64,
            content_root: [7; 32],
            state: SegmentState::Verified,
            sealed_by_epoch: 1,
        })
        .encode()
        .unwrap();
        future[1 + 8 + 8 + 8 + 32] = 9;
        assert_eq!(
            MetaValue::decode(&future),
            Err(CodecError::UnknownTag {
                what: "segment state",
                tag: 9,
            })
        );
    }

    #[test]
    fn legacy_node_value_tag_decodes_with_default_placement_attrs() {
        let mut bytes = Vec::new();
        put_u8(&mut bytes, VALUE_TAG_NODE);
        put_bounded_str(&mut bytes, "10.0.0.1:9200", MAX_NODE_ADDR_BYTES, "addr").unwrap();
        put_u8(&mut bytes, 1); // Active
        put_u64(&mut bytes, 2);
        let value = MetaValue::decode(&bytes).unwrap();
        assert_eq!(
            value,
            MetaValue::Node(NodeRecord {
                addr: "10.0.0.1:9200".to_owned(),
                state: NodeState::Active,
                generation: 2,
                failure_domain: String::new(),
                placement_weight: DEFAULT_PLACEMENT_WEIGHT,
            })
        );
    }
}

/// #743 (closed-enum review): every enum inside a checksummed snapshot or
/// dedup record that can gain a variant must, on a reader that predates the
/// variant, read as a NEWER format, not as corruption. Each test encodes a
/// real record, puts a tag no release has written yet where the enum's byte
/// is, decodes it with the production decoder, and asks the store's own
/// classifier how it would report that error.
#[cfg(test)]
mod closed_enum_newer_tests {
    use super::*;
    use crate::command::{MetadataError, MetadataResponse, NodeState, VerificationMethod};
    use crate::storage::{codec_corrupt, MetaStoreError};
    use std::path::Path;

    const NEWER_TAG: u8 = 0x7f;

    /// What the store reports when it meets `error` in a snapshot file.
    fn reported(error: &CodecError) -> MetaStoreError {
        codec_corrupt(Path::new("snapshot"), error)
    }

    /// `bytes` with the byte at `at` (which must hold `expected`, so a layout
    /// change fails here and not as a confusing pass) set to a newer tag.
    fn with_newer_tag(mut bytes: Vec<u8>, at: usize, expected: u8) -> Vec<u8> {
        assert_eq!(bytes[at], expected, "the enum's tag byte moved");
        bytes[at] = NEWER_TAG;
        bytes
    }

    fn assert_newer(error: CodecError, what: &'static str) {
        assert_eq!(
            error,
            CodecError::UnknownTag {
                what,
                tag: u32::from(NEWER_TAG)
            }
        );
        match reported(&error) {
            MetaStoreError::NewerFormat { reason, .. } => {
                assert!(reason.contains(what), "{reason}")
            }
            other => panic!("an unknown {what} must read as a newer format, got {other:?}"),
        }
    }

    #[test]
    fn an_unknown_node_state_in_a_node_record_is_newer() {
        let addr = "10.0.0.1:7000";
        let bytes = MetaValue::Node(NodeRecord {
            addr: addr.into(),
            state: NodeState::Active,
            generation: 1,
            failure_domain: "a".into(),
            placement_weight: 1,
        })
        .encode()
        .unwrap();
        // value tag, u16 address length, the address, then the state.
        let bytes = with_newer_tag(bytes, 1 + 2 + addr.len(), 1);
        assert_newer(MetaValue::decode(&bytes).unwrap_err(), "node state");
    }

    #[test]
    fn an_unknown_verification_method_in_a_replacement_proof_is_newer() {
        let bytes = MetaValue::ReplacementProof(ReplacementProofRecord {
            generation: 1,
            segment_generation: 2,
            content_root: [3; 32],
            expected_length_bytes: 4,
            source_node_uuid: Uuid::from_u128(5),
            destination_node_uuid: Uuid::from_u128(6),
            fencing_epoch: 7,
            verification_method: VerificationMethod::AuthenticatedContentRoot,
            verifier_node_uuid: Uuid::from_u128(8),
            verified_at_apply_index: 9,
            verified_term: 10,
        })
        .encode()
        .unwrap();
        // value tag, three u64s and the root (with the length between them),
        // two node uuids, the fencing epoch, then the method.
        let at = 1 + 8 + 8 + 32 + 8 + 16 + 16 + 8;
        let bytes = with_newer_tag(bytes, at, 1);
        assert_newer(
            MetaValue::decode(&bytes).unwrap_err(),
            "verification method",
        );
    }

    #[test]
    fn an_unknown_segment_state_in_a_segment_record_is_newer() {
        let bytes = MetaValue::Segment(SegmentRecord {
            segment_generation: 1,
            base_offset: 2,
            next_offset: 3,
            content_root: [4; 32],
            state: SegmentState::SealedUnverified,
            sealed_by_epoch: 5,
        })
        .encode()
        .unwrap();
        let bytes = with_newer_tag(bytes, 1 + 8 + 8 + 8 + 32, 1);
        assert_newer(MetaValue::decode(&bytes).unwrap_err(), "segment state");
    }

    #[test]
    fn an_unknown_key_state_in_a_key_record_is_newer() {
        let bytes = MetaValue::Key(KeyRecord {
            scheme: 1,
            public_material_digest: [2; 32],
            state: KeyState::Active,
        })
        .encode()
        .unwrap();
        let bytes = with_newer_tag(bytes, 1 + 2 + 32, 1);
        assert_newer(MetaValue::decode(&bytes).unwrap_err(), "key state");
    }

    #[test]
    fn an_unknown_transition_grant_kind_in_a_range_transition_is_newer() {
        let bytes = MetaValue::RangeTransition(RangeTransitionRecord {
            epoch_from: 1,
            epoch_to: 2,
            holder_from: None,
            holder_to: Uuid::from_u128(3),
            grant: GrantKind::Election,
            granted_at_ms: 4,
            granted_apply_index: 5,
            outcome: TransitionOutcome::Pending,
        })
        .encode()
        .unwrap();
        // value tag, two epochs, the absent holder-from flag, the holder.
        let bytes = with_newer_tag(bytes, 1 + 8 + 8 + 1 + 16, 1);
        assert_newer(
            MetaValue::decode(&bytes).unwrap_err(),
            "transition grant kind",
        );
    }

    /// The request dedup table carries each request's response, and it
    /// travels in snapshots.
    #[test]
    fn an_unknown_response_kind_in_a_dedup_response_is_newer() {
        let mut bytes = MetadataResponse::Ack { generation: 1 }.encode().unwrap();
        assert_eq!(&bytes[..2], &[0, 1], "the response kind moved");
        bytes[..2].copy_from_slice(&u16::from(NEWER_TAG).to_be_bytes());
        assert_newer(
            MetadataResponse::decode(&bytes).unwrap_err(),
            "response kind",
        );
    }

    #[test]
    fn an_unknown_error_kind_in_a_rejected_dedup_response_is_newer() {
        let mut bytes = MetadataResponse::Rejected(MetadataError::NotFound)
            .encode()
            .unwrap();
        assert_eq!(bytes.len(), 4, "response kind then error kind");
        bytes[2..4].copy_from_slice(&u16::from(NEWER_TAG).to_be_bytes());
        assert_newer(MetadataResponse::decode(&bytes).unwrap_err(), "error kind");
    }

    /// Lease presence has grown once already (#223 added 2, a lease with a
    /// deadline); a third shape from a later release is newer, not damage.
    #[test]
    fn an_unknown_lease_presence_in_a_range_record_is_newer() {
        let range = |expires_at_ms| {
            MetaValue::Range(RangeRecord {
                generation: 1,
                key_prefix: 0,
                key_prefix_bits: 0,
                fencing_epoch: 2,
                lineage_generation: 0,
                parents: Vec::new(),
                sealed_at: None,
                lease: Some(LeaseRecord {
                    holder_node_uuid: Uuid::from_u128(3),
                    fencing_epoch: 2,
                    granted_apply_index: 4,
                    expires_at_ms,
                }),
            })
            .encode()
            .unwrap()
        };
        // The two encodings differ first at the presence byte (1, then 2).
        let (plain, deadline) = (range(None), range(Some(5)));
        let at = plain
            .iter()
            .zip(&deadline)
            .position(|(a, b)| a != b)
            .unwrap();
        let bytes = with_newer_tag(deadline, at, 2);
        assert_newer(MetaValue::decode(&bytes).unwrap_err(), "lease presence");
    }

    /// The control: damage, not an unknown tag, still reads as corruption.
    #[test]
    fn a_truncated_record_is_still_corrupt() {
        let bytes = MetaValue::Key(KeyRecord {
            scheme: 1,
            public_material_digest: [2; 32],
            state: KeyState::Active,
        })
        .encode()
        .unwrap();
        let error = MetaValue::decode(&bytes[..bytes.len() - 1]).unwrap_err();
        assert!(matches!(reported(&error), MetaStoreError::Corrupt { .. }));
    }
}

/// #706: the attributed command and the bounded tail it leaves.
#[cfg(test)]
mod attributed_tail_tests {
    use super::*;
    use crate::command::{CommandActor, CommandEnvelope};
    use crate::storage::{codec_corrupt, MetaStoreError};
    use std::path::Path;

    fn env(request: u128) -> CommandEnvelope {
        CommandEnvelope {
            request_id: Uuid::from_u128(request),
            issued_at_ms: 1_750_000_000_000,
        }
    }

    fn register(request: u128, node: u128) -> MetadataCommand {
        MetadataCommand::RegisterNode {
            env: env(request),
            node_uuid: Uuid::from_u128(node),
            addr: "10.0.0.1:9200".to_owned(),
            expected_generation: None,
        }
    }

    fn attribution(name: &str) -> Attribution {
        Attribution {
            actor: CommandActor::Named(name.to_owned()),
            peer: Some("192.0.2.1".parse().unwrap()),
            vouched_by: 1,
            recorded_at_ms: 1_750_000_000_900,
        }
    }

    fn by(name: &str, subject: MetadataCommand) -> MetadataCommand {
        MetadataCommand::Attributed {
            attribution: attribution(name),
            subject: Box::new(subject),
        }
    }

    /// The state with the tail taken out: what applying the subject did.
    fn without_tail(machine: &MetaStateMachine) -> MetaStateMachine {
        let mut stripped = machine.clone();
        let tail: Vec<_> = machine
            .audit_tail()
            .map(|(apply_index, _)| MetaKey::AuditEntry { apply_index }.encode())
            .collect();
        for key in tail {
            stripped.records.remove(&key);
        }
        stripped
    }

    /// Applying a command with its actor does what applying it bare does,
    /// with the same response, and then records who asked.
    #[test]
    fn an_attributed_command_applies_as_the_bare_command_and_records_its_actor() {
        let mut bare = MetaStateMachine::new();
        let mut wrapped = MetaStateMachine::new();
        let subjects = [register(1, 10), register(2, 11), register(3, 10)];
        for (index, subject) in subjects.iter().enumerate() {
            let index = index as u64 + 1;
            let expected = bare.apply(index, subject);
            let response = wrapped.apply(index, &by("ops-alice", subject.clone()));
            assert_eq!(response, expected, "index {index}");
        }
        assert_eq!(
            without_tail(&wrapped),
            bare,
            "the actor must change nothing the command did"
        );
        let tail: Vec<_> = wrapped.audit_tail().collect();
        assert_eq!(tail.len(), 3);
        let (index, entry) = tail[0];
        assert_eq!(index, 1);
        assert_eq!(entry.request_id, Uuid::from_u128(1));
        assert_eq!(entry.issued_at_ms, 1_750_000_000_000);
        assert_eq!(entry.attribution, attribution("ops-alice"));
        assert_eq!(
            entry.subject,
            AuditSubject::Command { kind: 1 },
            "RegisterNode is kind 1"
        );
        assert_eq!(entry.outcome, AttributedOutcome::Applied);
        let (_, digest_of_same) = attributed_subject(&subjects[0]).unwrap();
        assert_eq!(entry.subject_digest, digest_of_same);
        let (_, other_digest) = attributed_subject(&subjects[1]).unwrap();
        assert_ne!(entry.subject_digest, other_digest);
        // The third register of node 10 is a rejection, and its actor is
        // recorded all the same, with the error's kind.
        let (_, rejected) = tail[2];
        assert_eq!(
            rejected.outcome,
            AttributedOutcome::Rejected {
                error_kind: MetadataError::AlreadyExists.wire_kind()
            }
        );
    }

    /// A retry returns the original answer and appends no entry: whoever
    /// asked the second time, the log still says who acted.
    #[test]
    fn a_retry_records_nothing_and_never_rewrites_who_acted() {
        let mut machine = MetaStateMachine::new();
        let first = machine.apply(1, &by("ops-alice", register(1, 10)));
        let retried = machine.apply(2, &by("ops-mallory", register(1, 10)));
        let bare_retry = machine.apply(3, &register(1, 10));
        assert_eq!(first, retried);
        assert_eq!(first, bare_retry);
        let tail: Vec<_> = machine.audit_tail().collect();
        assert_eq!(tail.len(), 1);
        assert_eq!(
            tail[0].1.attribution.actor,
            CommandActor::Named("ops-alice".to_owned())
        );
        // And the other way: a bare command first, then a retry that names an
        // actor, leaves the tail empty: nobody is credited with it.
        let mut bare_first = MetaStateMachine::new();
        bare_first.apply(1, &register(1, 10));
        bare_first.apply(2, &by("ops-mallory", register(1, 10)));
        assert_eq!(bare_first.audit_tail().count(), 0);
    }

    /// The tail is the last 1024, evicting the oldest, and the eviction is a
    /// function of the log: two replicas hold the same bytes.
    #[test]
    fn the_tail_keeps_the_last_entries_and_evicts_the_oldest() {
        let mut machine = MetaStateMachine::new();
        let mut twin = MetaStateMachine::new();
        let total = AUDIT_TAIL_ENTRIES as u128 + 10;
        for request in 1..=total {
            let command = by("ops", register(request, request));
            machine.apply(request as u64, &command);
            twin.apply(request as u64, &command);
        }
        let indices: Vec<u64> = machine.audit_tail().map(|(index, _)| index).collect();
        assert_eq!(indices.len(), AUDIT_TAIL_ENTRIES);
        assert_eq!(indices.first(), Some(&11), "the ten oldest went");
        assert_eq!(indices.last(), Some(&(total as u64)));
        assert!(indices.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(
            machine.encode_snapshot().unwrap(),
            twin.encode_snapshot().unwrap()
        );
    }

    /// The audit-tail read pages by log index (#706): what lies above the
    /// index asked for, oldest first, whatever other entries the log holds in
    /// between, and nothing above the top of the index space.
    #[test]
    fn the_tail_is_read_above_an_index_oldest_first() {
        let mut machine = MetaStateMachine::new();
        machine.apply(3, &by("ops-alice", register(1, 10)));
        machine.apply(4, &register(2, 10));
        machine.apply(7, &by("ops-bob", register(3, 10)));
        machine.apply(9, &by("ops-carol", register(4, 10)));
        let above = |after: u64| {
            machine
                .audit_tail_after(after)
                .map(|(index, _)| index)
                .collect::<Vec<_>>()
        };
        assert_eq!(above(0), vec![3, 7, 9]);
        assert_eq!(above(3), vec![7, 9], "the index asked for is not repeated");
        assert_eq!(above(5), vec![7, 9]);
        assert_eq!(above(9), Vec::<u64>::new());
        assert_eq!(above(u64::MAX), Vec::<u64>::new());
        assert_eq!(
            machine.audit_tail_after(0).collect::<Vec<_>>(),
            machine.audit_tail().collect::<Vec<_>>()
        );
    }

    /// The tail travels in a snapshot and comes back byte for byte, so a
    /// replica that restarts or installs one still knows who asked.
    #[test]
    fn the_tail_survives_a_snapshot_round_trip() {
        let mut machine = MetaStateMachine::new();
        machine.apply(1, &by("ops-alice", register(1, 10)));
        machine.apply(2, &by("ops-bob", register(2, 10)));
        let encoded = machine.encode_snapshot().unwrap();
        let restored = MetaStateMachine::decode_snapshot(&encoded).unwrap();
        assert_eq!(restored, machine);
        assert_eq!(restored.encode_snapshot().unwrap(), encoded);
        assert_eq!(
            restored.audit_tail().map(|(i, _)| i).collect::<Vec<_>>(),
            vec![1, 2]
        );
    }

    /// An attribution inside an attribution is never applied as one.
    #[test]
    fn a_nested_attribution_is_rejected_and_records_nothing() {
        let mut machine = MetaStateMachine::new();
        let nested = by("ops", by("ops", register(1, 10)));
        assert!(matches!(
            machine.apply(1, &nested),
            MetadataResponse::Rejected(MetadataError::InvalidTransition(_))
        ));
        assert_eq!(machine.record_count(), 0);
    }

    fn intent(request: u128, change: crate::command::MembershipChange) -> MetadataCommand {
        MetadataCommand::MembershipIntent {
            env: env(request),
            change,
        }
    }

    /// #706, level 10: an attributed membership intent changes nothing but
    /// the tail, answers with the index it was recorded at, and is recorded
    /// as an intent of its operation with a digest of its own bytes; a retry
    /// of the same request records nothing; a bare intent (which no log can
    /// hold) is rejected and records nothing.
    #[test]
    fn a_membership_intent_records_who_asked_and_changes_nothing_else() {
        use crate::command::MembershipChange;
        let mut machine = MetaStateMachine::new();
        machine.apply(1, &register(1, 10));
        let before = machine.clone();
        let add = intent(2, MembershipChange::AddLearner { node_id: 4 });
        let response = machine.apply(2, &by("ops-alice", add.clone()));
        assert_eq!(response, MetadataResponse::Ack { generation: 2 });
        assert_eq!(
            without_tail(&machine).records,
            before.records,
            "an intent changes no record but the tail"
        );
        let change = intent(
            3,
            MembershipChange::ChangeMembership {
                voters: vec![1, 2, 4],
                retain_removed_as_learners: false,
            },
        );
        machine.apply(3, &by("ops-bob", change.clone()));
        let tail: Vec<_> = machine.audit_tail().collect();
        assert_eq!(tail.len(), 2);
        let (index, entry) = tail[0];
        assert_eq!(index, 2);
        assert_eq!(entry.request_id, Uuid::from_u128(2));
        assert_eq!(entry.attribution, attribution("ops-alice"));
        assert_eq!(
            entry.subject,
            AuditSubject::MembershipIntent { operation: 1 }
        );
        assert_eq!(entry.outcome, AttributedOutcome::Recorded);
        assert_eq!(
            Some((entry.subject, entry.subject_digest)),
            attributed_subject(&add)
        );
        let (_, second) = tail[1];
        assert_eq!(
            second.subject,
            AuditSubject::MembershipIntent { operation: 2 }
        );
        assert_ne!(second.subject_digest, entry.subject_digest);

        // A retry of the same request by the same actor is answered from the
        // dedup table and records nothing.
        let retried = machine.apply(4, &by("ops-bob", change));
        assert_eq!(retried, MetadataResponse::Ack { generation: 3 });
        assert_eq!(machine.audit_tail().count(), 2);

        // The tail travels in a snapshot, intents included.
        let encoded = machine.encode_snapshot().unwrap();
        assert_eq!(
            MetaStateMachine::decode_snapshot(&encoded).unwrap(),
            machine
        );

        // Bare, it is not applied as anything.
        let mut bare = MetaStateMachine::new();
        assert!(matches!(
            bare.apply(1, &intent(5, MembershipChange::AddLearner { node_id: 4 })),
            MetadataResponse::Rejected(MetadataError::InvalidTransition(_))
        ));
        assert_eq!(bare.audit_tail().count(), 0);
    }

    /// Review of #1014: a used request id answers a membership intent as
    /// recorded only when the same actor repeats the same change and no
    /// later intent replaced it. Anything else is rejected, records nothing
    /// and leaves the id's answer as it was, and the judgement a leader makes
    /// before it proposes is the one apply makes.
    #[test]
    fn a_reused_request_id_is_a_retry_only_for_its_own_actor_and_change() {
        use crate::command::MembershipChange;
        let voters = |voters: Vec<u64>| MembershipChange::ChangeMembership {
            voters,
            retain_removed_as_learners: false,
        };
        let refused = |machine: &mut MetaStateMachine,
                       index: u64,
                       actor: &str,
                       request: u128,
                       change: MembershipChange,
                       because: &str| {
            let before = machine.clone();
            let judged = machine
                .membership_intent_retry(
                    Uuid::from_u128(request),
                    &CommandActor::Named(actor.to_owned()),
                    &change,
                )
                .expect("the id is used")
                .expect_err("not a retry");
            assert!(judged.contains(because), "{judged}");
            assert!(judged.ends_with("Send a new request id"), "{judged}");
            match machine.apply(index, &by(actor, intent(request, change))) {
                MetadataResponse::Rejected(MetadataError::InvalidTransition(why)) => {
                    assert_eq!(why, judged, "cut short, or judged differently");
                }
                other => panic!("{actor} reused request {request}: {other:?}"),
            }
            assert_eq!(*machine, before, "a refusal changed the state");
        };

        let mut machine = MetaStateMachine::new();
        let first = voters(vec![1, 2, 3]);
        let alice = CommandActor::Named("ops-alice".to_owned());
        let id = Uuid::from_u128(2);
        assert_eq!(machine.membership_intent_retry(id, &alice, &first), None);
        machine.apply(1, &by("ops-alice", intent(2, first.clone())));
        assert_eq!(
            machine.membership_intent_retry(id, &alice, &first),
            Some(Ok(1))
        );
        // The retry stamps its own time: still the same request.
        let mut later = intent(2, first.clone());
        if let MetadataCommand::MembershipIntent { env, .. } = &mut later {
            env.issued_at_ms += 5_000;
        }
        assert_eq!(
            machine.apply(2, &by("ops-alice", later)),
            MetadataResponse::Ack { generation: 1 }
        );

        let another = "another caller's membership change";
        refused(&mut machine, 3, "ops-bob", 2, first.clone(), another);
        let different = "a different membership change";
        refused(
            &mut machine,
            4,
            "ops-alice",
            2,
            voters(vec![1, 2]),
            different,
        );

        // Another command's id is no intent's.
        machine.apply(5, &by("ops-alice", register(7, 10)));
        let none = "holds no membership change under it";
        refused(&mut machine, 6, "ops-alice", 7, first.clone(), none);

        // A command in between replaces nothing; an intent does.
        assert_eq!(
            machine.membership_intent_retry(id, &alice, &first),
            Some(Ok(1))
        );
        machine.apply(7, &by("ops-bob", intent(3, voters(vec![1, 2, 4]))));
        let after = "asked for after it";
        refused(&mut machine, 8, "ops-alice", 2, first.clone(), after);

        // Evicted from the tail, the recorded intent can no longer be
        // compared, while the dedup table still knows the id.
        let mut machine = MetaStateMachine::new();
        machine.apply(1, &by("ops-alice", intent(2, first.clone())));
        for n in 0..AUDIT_TAIL_ENTRIES as u64 {
            let at = n + 2;
            machine.apply(at, &by("ops-alice", register(1_000 + u128::from(n), 10)));
        }
        let end = AUDIT_TAIL_ENTRIES as u64 + 2;
        refused(&mut machine, end, "ops-alice", 2, first, none);
    }

    /// #706: a tail record of an intent round trips, and an operation this
    /// build does not know is a later level's: a newer format.
    #[test]
    fn a_tail_record_of_an_intent_round_trips_and_an_unknown_operation_is_newer() {
        let intent_entry = AuditEntryRecord {
            subject: AuditSubject::MembershipIntent { operation: 2 },
            outcome: AttributedOutcome::Recorded,
            ..entry()
        };
        let bytes = MetaValue::AuditEntry(intent_entry.clone())
            .encode()
            .unwrap();
        assert_eq!(
            MetaValue::decode(&bytes).unwrap(),
            MetaValue::AuditEntry(intent_entry)
        );
        // tag 1, request id 16, issued-at 8, the actor ("ops": 1 + 2 + 3),
        // the peer (1 + 4), vouched 8, at 8: the subject tag, then the code.
        let subject_at = 1 + 16 + 8 + 6 + 5 + 8 + 8;
        assert_eq!(bytes[subject_at], 2, "the layout moved");
        assert_eq!(&bytes[subject_at + 1..subject_at + 3], &[0, 2]);
        assert_eq!(*bytes.last().unwrap(), 3, "outcome 3: recorded");
        for code in [[0u8, 0], [0, 3], [1, 2]] {
            let mut newer = bytes.clone();
            newer[subject_at + 1..subject_at + 3].copy_from_slice(&code);
            let error = MetaValue::decode(&newer).unwrap_err();
            assert_eq!(
                error,
                CodecError::UnknownTag {
                    what: "membership operation",
                    tag: u32::from(u16::from_be_bytes(code)),
                }
            );
            assert!(matches!(
                reported(&error),
                MetaStoreError::NewerFormat { .. }
            ));
        }
    }

    fn entry() -> AuditEntryRecord {
        AuditEntryRecord {
            request_id: Uuid::from_u128(1),
            issued_at_ms: 2,
            attribution: attribution("ops"),
            subject: AuditSubject::Command { kind: 3 },
            subject_digest: [4; 32],
            outcome: AttributedOutcome::Applied,
        }
    }

    #[test]
    fn a_record_of_the_tail_must_sit_under_its_own_key_category() {
        let mut machine = MetaStateMachine::new();
        // A tail entry under a node's key, and a node under a tail key.
        machine.records.insert(
            MetaKey::Node {
                node_uuid: Uuid::from_u128(1),
            }
            .encode(),
            MetaValue::AuditEntry(entry()),
        );
        assert!(machine.encode_snapshot().is_err());
        let mut machine = MetaStateMachine::new();
        machine.records.insert(
            MetaKey::AuditEntry { apply_index: 1 }.encode(),
            MetaValue::ClusterConfig(ClusterConfigRecord { feature_level: 9 }),
        );
        assert!(machine.encode_snapshot().is_err());
    }

    /// A reader accepts up to 16384 entries so a later level can write a
    /// longer tail; a snapshot above that is refused where it is read.
    #[test]
    fn a_snapshot_with_more_tail_entries_than_any_reader_accepts_is_refused() {
        let build = |entries: usize| {
            let mut machine = MetaStateMachine::new();
            for apply_index in 0..entries as u64 {
                machine.records.insert(
                    MetaKey::AuditEntry { apply_index }.encode(),
                    MetaValue::AuditEntry(entry()),
                );
            }
            machine
        };
        // More than the apply bound, up to the read bound: accepted.
        let longer = build(AUDIT_TAIL_ENTRIES * 2);
        let encoded = longer.encode_snapshot().unwrap();
        assert_eq!(MetaStateMachine::decode_snapshot(&encoded).unwrap(), longer);
        let over = build(MAX_SNAPSHOT_AUDIT_ENTRIES + 1);
        assert!(matches!(
            over.encode_snapshot(),
            Err(CodecError::BoundExceeded {
                what: "audit entry count",
                ..
            })
        ));
        // And on the reading side alone: write the longest accepted and
        // append one record's worth by hand.
        let exact = build(MAX_SNAPSHOT_AUDIT_ENTRIES);
        assert!(MetaStateMachine::decode_snapshot(&exact.encode_snapshot().unwrap()).is_ok());
    }

    fn reported(error: &CodecError) -> MetaStoreError {
        codec_corrupt(Path::new("snapshot"), error)
    }

    /// A record of the tail with an actor, a subject or an outcome this build
    /// does not know was written by a later level: a newer format.
    #[test]
    fn an_unknown_tag_in_a_tail_record_reads_as_a_newer_format() {
        let bytes = MetaValue::AuditEntry(AuditEntryRecord {
            attribution: Attribution {
                actor: CommandActor::Anonymous,
                peer: None,
                vouched_by: 1,
                recorded_at_ms: 2,
            },
            ..entry()
        })
        .encode()
        .unwrap();
        // tag 1, request id 16, issued-at 8: the actor tag; then the peer
        // tag, the vouching node and the clock (1 + 1 + 8 + 8); the subject
        // tag, the kind (2) and the digest (32): the outcome.
        let actor_at = 1 + 16 + 8;
        let subject_at = actor_at + 1 + 1 + 8 + 8;
        let outcome_at = subject_at + 1 + 2 + 32;
        for (at, expected, what) in [
            (actor_at, 4u8, "attribution actor"),
            (actor_at + 1, 0, "attribution peer"),
            (subject_at, 1, "attribution subject"),
            (outcome_at, 1, "audit outcome"),
        ] {
            assert_eq!(bytes[at], expected, "{what}: the layout moved");
            let mut newer = bytes.clone();
            newer[at] = 0x7f;
            let error = MetaValue::decode(&newer).unwrap_err();
            assert_eq!(error, CodecError::UnknownTag { what, tag: 0x7f });
            assert!(
                matches!(reported(&error), MetaStoreError::NewerFormat { .. }),
                "{what}"
            );
        }
        assert_eq!(
            bytes.len(),
            outcome_at + 1,
            "an applied outcome is one byte"
        );
    }

    #[test]
    fn a_tail_record_apply_never_writes_is_refused() {
        let encode = |entry: AuditEntryRecord| MetaValue::AuditEntry(entry).encode().unwrap();
        for bad in [
            AuditEntryRecord {
                subject: AuditSubject::Command { kind: 0 },
                ..entry()
            },
            AuditEntryRecord {
                subject: AuditSubject::Command {
                    kind: COMMAND_KIND_ATTRIBUTED,
                },
                ..entry()
            },
            AuditEntryRecord {
                outcome: AttributedOutcome::Rejected { error_kind: 0 },
                ..entry()
            },
            // An intent is only ever recorded, and only an intent is (#706).
            AuditEntryRecord {
                outcome: AttributedOutcome::Recorded,
                ..entry()
            },
            AuditEntryRecord {
                subject: AuditSubject::MembershipIntent { operation: 1 },
                ..entry()
            },
            AuditEntryRecord {
                subject: AuditSubject::MembershipIntent { operation: 2 },
                outcome: AttributedOutcome::Rejected { error_kind: 1 },
                ..entry()
            },
        ] {
            assert!(
                matches!(
                    MetaValue::decode(&encode(bad.clone())),
                    Err(CodecError::InvalidValue { .. })
                ),
                "{bad:?}"
            );
        }
        let ok = encode(entry());
        assert!(MetaValue::decode(&ok).is_ok());
        let mut trailing = ok;
        trailing.push(0);
        assert_eq!(MetaValue::decode(&trailing), Err(CodecError::Trailing(1)));
    }
}
