//! The node's audit records (#694): the metadata plane's edge and applied
//! records, and the serving side of a sealed-segment transfer, written as
//! `vtop_observe::audit` records to the log stream and, when
//! `VTOP_AUDIT_LOG` names one, the node's audit file.

use std::sync::Arc;
use uuid::Uuid;
use vtop_meta::audit::{AuditAction, AuditActor, AuditOutcome, AuditRecord, AuditStage, Auditor};
use vtop_meta::transport::authz::AdminIdentity;
use vtop_observe::audit::{Action, Actor, ActorKind, AuditEvent, Outcome, Stage, Target};

/// Writes the metadata plane's records for this node.
pub struct NodeAuditor {
    /// This process, named in each record (`meta-<id>`).
    engine: String,
}

impl NodeAuditor {
    pub fn new(engine: impl Into<String>) -> Self {
        Self {
            engine: engine.into(),
        }
    }
}

impl Auditor for NodeAuditor {
    fn record(&self, record: &AuditRecord) -> Result<(), String> {
        // A sink that does not take the record counts that: the command
        // already ran (or was refused) and the node goes on serving. The error
        // goes back so an applied record is delivered again (#706).
        vtop_observe::audit::record(&to_event(record, &self.engine))
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn count_unbuilt(&self) {
        // It reached no sink, and the log stream is the one that every node
        // has.
        vtop_observe::audit::count_failure(vtop_observe::audit::Sink::Log);
    }
}

/// Install this node's auditor for the metadata plane.
pub fn install_meta(node_id: u64) {
    vtop_meta::audit::install(Arc::new(NodeAuditor::new(format!("meta-{node_id}"))));
}

fn action(action: AuditAction) -> Action {
    match action {
        AuditAction::ClusterInit => Action::ClusterInit,
        AuditAction::ClusterMembership => Action::ClusterMembership,
        AuditAction::ClusterEnableFeatures => Action::ClusterEnableFeatures,
        AuditAction::ClusterCreateTopic => Action::ClusterCreateTopic,
        AuditAction::ClusterPropose => Action::ClusterPropose,
        AuditAction::PromotionAttest => Action::PromotionAttest,
        AuditAction::ClusterBackup => Action::ClusterBackup,
        AuditAction::AuditGap => Action::AuditGap,
    }
}

fn actor(actor: &AuditActor) -> Actor {
    match actor {
        AuditActor::Caller(AdminIdentity::Named(cn)) => {
            Actor::certificate(ActorKind::Certificate, cn)
        }
        AuditActor::Caller(AdminIdentity::Node(uuid)) => {
            Actor::certificate(ActorKind::Node, &uuid.to_string())
        }
        AuditActor::Caller(AdminIdentity::MetaNode(id)) => {
            Actor::certificate(ActorKind::Node, &format!("meta-{id}"))
        }
        AuditActor::Caller(AdminIdentity::Anonymous) => Actor::anonymous(),
        AuditActor::Replica(Some(id)) => Actor::replica(&format!("meta-{id}")),
        AuditActor::Replica(None) => Actor::replica("meta-unknown"),
    }
}

/// The `vtop_observe` record for a metadata-plane record. Parameters off the
/// action's allowlist are dropped (the list in `vtop_observe::audit` is the
/// contract; the test below checks none is dropped today).
pub fn to_event(record: &AuditRecord, engine: &str) -> AuditEvent {
    let action = action(record.action);
    let mut event = AuditEvent::new(
        action,
        match record.stage {
            AuditStage::Edge => Stage::Edge,
            AuditStage::Applied => Stage::Applied,
        },
        actor(&record.actor),
        Target::new(record.target_kind, record.target_id.clone()),
        match record.outcome {
            AuditOutcome::Success => Outcome::Success,
            AuditOutcome::Failure => Outcome::Failure,
            AuditOutcome::Refused => Outcome::Refused,
        },
    )
    .engine(engine);
    for (name, value) in &record.params {
        if action.params().contains(name) {
            event = event.param(name, value);
        }
    }
    if let Some(reason) = &record.reason {
        event = event.reason(reason);
    }
    if let Some(id) = record.request_id {
        event = event.request_id(id);
    }
    if let Some(index) = record.log_index {
        event = event.log_index(index);
    }
    if let Some(term) = record.log_term {
        event = event.log_term(term);
    }
    // An applied record is timed by its entry, never by this replica's
    // clock (#706), so every replica writes the same time for one entry -
    // when the entry carries one. `vtopctl` sends 0 unless told
    // `--issued-at-ms`, and 1970 is no time: such a record keeps the time it
    // was written (review of #767).
    if let Some(issued_at_ms) = record.issued_at_ms.filter(|ms| *ms > 0) {
        event = event.time_ms(issued_at_ms);
    }
    event.replayed(record.replayed)
}

/// Write the record that `build` makes. If that fails, the record of `short`
/// takes its place, which is made of fixed text and ids.
///
/// For a record made while a client waits: whatever becomes of the record, the
/// client gets its answer.
fn write(build: impl FnOnce() -> AuditEvent, short: impl FnOnce() -> AuditEvent) {
    if attempt(build) {
        return;
    }
    // It reached no sink, and the log stream is the one every node has.
    vtop_observe::audit::count_failure(vtop_observe::audit::Sink::Log);
    vtop_meta::stderr_line!(
        "error: an audit record could not be written in full; a short one takes its place, and \
         the request is answered as it would have been. Please report this"
    );
    if !attempt(short) {
        vtop_meta::stderr_line!("error: the short audit record could not be written either");
    }
}

/// Whether the record got as far as the sinks. One that a sink then refused is
/// reported and counted there. Nothing is used after a panic but the sinks,
/// which are shared between threads and bear one in any of them.
fn attempt(build: impl FnOnce() -> AuditEvent) -> bool {
    vtop_meta::audit::without_panic(|| {
        let _ = vtop_observe::audit::record(&build());
    })
    .is_some()
}

/// The serving leader's record of a sealed-segment transfer request
/// (`vtopctl node repair` on the other end): who asked, from where, and
/// whether this leader let them. `verified` is whether the peer's identity
/// came from a certificate the replica plane checked, or was only declared
/// on a plaintext plane.
pub fn transfer(
    leader: Uuid,
    peer: Uuid,
    verified: bool,
    request: &str,
    range: Option<String>,
    outcome: Outcome,
    reason: Option<&str>,
) {
    write(
        || transfer_event(leader, peer, verified, request, range, outcome, reason),
        || {
            let left_out = "the full record of this request could not be written: the range and \
                            the reason are left out";
            transfer_event(
                leader,
                peer,
                verified,
                request,
                None,
                outcome,
                Some(left_out),
            )
        },
    );
}

fn transfer_event(
    leader: Uuid,
    peer: Uuid,
    verified: bool,
    request: &str,
    range: Option<String>,
    outcome: Outcome,
    reason: Option<&str>,
) -> AuditEvent {
    let actor = if verified {
        Actor::certificate(ActorKind::Node, &peer.to_string())
    } else {
        Actor::claimed_node(&peer.to_string())
    };
    let mut event = AuditEvent::new(
        Action::NodeRepair,
        Stage::Edge,
        actor,
        Target::new("range", range),
        outcome,
    )
    .engine(leader)
    .param("side", "serving")
    .param("request", request)
    .param("from", leader);
    if let Some(reason) = reason {
        event = event.reason(reason);
    }
    event
}

/// The record of a native produce/fetch session this node refused at its
/// hello: who the certificate says the client is (`presented`, the
/// certificate's Common Name, `None` when there was no readable one), the
/// principal and role it asked for, and why it was refused.
pub fn native_session_refusal(
    node: Uuid,
    presented: Option<&str>,
    declared_principal: Uuid,
    served_principal: Uuid,
    role: &str,
    reason: &str,
) -> AuditEvent {
    let actor = match presented {
        Some(cn) => Actor::certificate(ActorKind::Certificate, cn),
        None => Actor::anonymous(),
    };
    AuditEvent::new(
        Action::NativeSession,
        Stage::Edge,
        actor,
        Target::new("principal", Some(declared_principal.to_string())),
        Outcome::Refused,
    )
    .param("role", role)
    .param("served_principal", served_principal)
    .reason(reason)
    .engine(node)
}

/// Write [`native_session_refusal`]. Never sampled or rate-limited: a
/// refused session is the evidence of an attempt, and the log line is the
/// operator's message.
pub fn native_session_refused(
    node: Uuid,
    presented: Option<&str>,
    declared_principal: Uuid,
    served_principal: Uuid,
    role: &str,
    reason: &str,
) {
    let refusal = |presented, reason: &str| {
        native_session_refusal(
            node,
            presented,
            declared_principal,
            served_principal,
            role,
            reason,
        )
    };
    write(
        || refusal(presented, reason),
        || {
            refusal(
                presented.map(|_| "(left out)"),
                "the full record of this refusal could not be written: the name in the \
                 certificate and the reason are left out",
            )
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use vtop_meta::{CommandEnvelope, MetadataCommand};

    fn env() -> CommandEnvelope {
        CommandEnvelope {
            request_id: Uuid::from_u128(0x694),
            issued_at_ms: 0,
        }
    }

    /// The caller goes on whatever becomes of its record: a client waits for
    /// the answer.
    #[test]
    fn a_record_that_cannot_be_written_leaves_a_short_one_and_the_caller_goes_on() {
        let short_ones = std::cell::Cell::new(0);
        let event = || {
            native_session_refusal(
                Uuid::from_u128(1),
                None,
                Uuid::from_u128(2),
                Uuid::from_u128(3),
                "producer",
                "a reason",
            )
        };
        let short = || {
            short_ones.set(short_ones.get() + 1);
            event()
        };
        write(event, short);
        assert_eq!(short_ones.get(), 0, "the full record was written");
        write(|| panic!("the full record"), short);
        assert_eq!(short_ones.get(), 1);
        write(
            || panic!("the full record"),
            || panic!("and the short one too"),
        );
    }

    /// Every parameter the metadata plane hands over is on the record's
    /// allowlist, so the conversion drops nothing.
    #[test]
    fn no_metadata_parameter_is_dropped() {
        let commands = [
            MetadataCommand::SetFeatureLevel {
                env: env(),
                feature_level: 8,
            },
            MetadataCommand::CreateTopic {
                env: env(),
                name: "events".into(),
                topic_uuid: Uuid::from_u128(1),
                root_range_uuid: Uuid::from_u128(2),
            },
            MetadataCommand::AttestUnprovenPromotion {
                env: env(),
                topic_uuid: Uuid::from_u128(1),
                range_uuid: Uuid::from_u128(2),
                replica_node_uuid: Uuid::from_u128(3),
                operator: "ops".into(),
            },
            MetadataCommand::AcceptLostRecords {
                env: env(),
                topic_uuid: Uuid::from_u128(1),
                range_uuid: Uuid::from_u128(2),
                replica_node_uuid: Uuid::from_u128(3),
                operator: "ops".into(),
                accepted_mark: vtop_meta::ConfirmedOffset {
                    offset: 4_096,
                    epoch: 7,
                },
            },
            MetadataCommand::SetNodeState {
                env: env(),
                node_uuid: Uuid::from_u128(3),
                state: vtop_meta::NodeState::Draining,
                expected_generation: 1,
            },
            MetadataCommand::ProposeRebalance {
                env: env(),
                topic_uuid: Uuid::from_u128(1),
                range_uuid: Uuid::from_u128(2),
                segment_uuid: Uuid::from_u128(4),
                from_node_uuid: Uuid::from_u128(5),
                to_node_uuid: Uuid::from_u128(6),
                expected_placement_generation: 1,
            },
            MetadataCommand::SetRangeReplicaSet {
                env: env(),
                topic_uuid: Uuid::from_u128(1),
                range_uuid: Uuid::from_u128(2),
                members: vec![Uuid::from_u128(5), Uuid::from_u128(6)],
                expected_generation: 1,
            },
            MetadataCommand::SetTopicRetentionPolicy {
                env: env(),
                topic_uuid: Uuid::from_u128(1),
                unarchived_deletion_allowed: true,
                expected_generation: None,
            },
            MetadataCommand::SetNodePlacementAttrs {
                env: env(),
                node_uuid: Uuid::from_u128(3),
                failure_domain: "rack-1".into(),
                placement_weight: 1,
                expected_generation: 1,
            },
            MetadataCommand::ReleaseRangeLease {
                env: env(),
                topic_uuid: Uuid::from_u128(1),
                range_uuid: Uuid::from_u128(2),
                expected_fencing_epoch: 4,
            },
            // #706, level 10: who asked for a membership change.
            MetadataCommand::MembershipIntent {
                env: env(),
                change: vtop_meta::MembershipChange::AddLearner { node_id: 4 },
            },
            MetadataCommand::MembershipIntent {
                env: env(),
                change: vtop_meta::MembershipChange::ChangeMembership {
                    voters: vec![1, 2, 3],
                    retain_removed_as_learners: true,
                },
            },
        ];
        for command in &commands {
            let audit = vtop_meta::audit::command_audit(command).expect("audited");
            let record = AuditRecord::for_command(
                AuditStage::Edge,
                AuditActor::Caller(AdminIdentity::Named("ops".into())),
                command,
                audit,
                AuditOutcome::Success,
            );
            let event = to_event(&record, "meta-1");
            for (name, _) in &record.params {
                assert!(
                    event.params.contains_key(*name),
                    "{} param {name} is not on {}'s allowlist",
                    vtop_meta::audit::command_name(command),
                    event.action
                );
            }
            assert_eq!(
                event.correlation.request_id.as_deref(),
                Some(&*Uuid::from_u128(0x694).to_string())
            );
        }
        for (action, params) in [
            (
                AuditAction::ClusterInit,
                vec![("members", "1,2,3".to_owned())],
            ),
            (
                AuditAction::ClusterMembership,
                vec![
                    ("operation", "change_membership".to_owned()),
                    ("voters", "1,2".to_owned()),
                    ("retain_removed_as_learners", "false".to_owned()),
                    ("node_id", "4".to_owned()),
                    ("intent_log_index", "56".to_owned()),
                ],
            ),
            (
                AuditAction::ClusterBackup,
                vec![
                    ("node_id", "2".to_owned()),
                    ("file", "/b/x.vmsnap".to_owned()),
                    ("state_index", "56".to_owned()),
                    ("state_term", "3".to_owned()),
                    ("bytes", "900".to_owned()),
                ],
            ),
        ] {
            let record = AuditRecord {
                stage: AuditStage::Edge,
                action,
                actor: AuditActor::Caller(AdminIdentity::Anonymous),
                target_kind: "cluster",
                target_id: None,
                params: params.clone(),
                outcome: AuditOutcome::Refused,
                reason: Some("no".into()),
                request_id: None,
                log_index: None,
                log_term: None,
                issued_at_ms: None,
                replayed: false,
            };
            let event = to_event(&record, "meta-1");
            assert_eq!(event.params.len(), params.len());
            assert_eq!(event.actor.kind, ActorKind::Anonymous);
        }
    }

    /// #706: an applied record of an attributed entry keeps the actor, the
    /// address and the voucher through `to_event`, on the actions whose
    /// commands the leader wraps. A name off the allowlist would be dropped
    /// without a sound, so this fails if one is.
    #[test]
    fn an_applied_record_keeps_the_actor_the_log_named() {
        let commands = [
            MetadataCommand::SetFeatureLevel {
                env: env(),
                feature_level: 9,
            },
            MetadataCommand::RegisterNode {
                env: env(),
                node_uuid: Uuid::from_u128(1),
                addr: "10.0.0.1:9200".into(),
                expected_generation: None,
            },
            // #706, level 10: the intent's applied record names who asked
            // for the membership change.
            MetadataCommand::MembershipIntent {
                env: env(),
                change: vtop_meta::MembershipChange::AddLearner { node_id: 4 },
            },
        ];
        for command in &commands {
            let audit = vtop_meta::audit::command_audit(command).expect("audited");
            let mut record = AuditRecord::for_command(
                AuditStage::Applied,
                AuditActor::Replica(Some(2)),
                command,
                audit,
                AuditOutcome::Success,
            );
            record.params.extend(vtop_meta::audit::attribution_params(
                &vtop_meta::Attribution {
                    actor: vtop_meta::CommandActor::Named("ops-alice".into()),
                    peer: Some("192.0.2.44".parse().unwrap()),
                    vouched_by: 1,
                    recorded_at_ms: 0,
                },
            ));
            let event = to_event(&record, "meta-2");
            let name = vtop_meta::audit::command_name(command);
            assert_eq!(
                event.params.get("requested_by").map(String::as_str),
                Some("certificate:ops-alice"),
                "{name}: {:?}",
                event.params
            );
            assert_eq!(
                event.params.get("requested_from").map(String::as_str),
                Some("192.0.2.44"),
                "{name}"
            );
            assert_eq!(
                event.params.get("vouched_by").map(String::as_str),
                Some("meta-1"),
                "{name}"
            );
        }
    }

    /// #706 with the review of #767: an applied record is timed by its
    /// entry's `issued_at_ms`, the same on every replica; an entry stamped 0
    /// (vtopctl's default) carries no time, and the record keeps the time it
    /// was written rather than 1970.
    #[test]
    fn an_applied_record_is_timed_by_its_entry_when_the_entry_has_a_time() {
        let command = MetadataCommand::RegisterNode {
            env: CommandEnvelope {
                request_id: Uuid::from_u128(0x767),
                issued_at_ms: 0,
            },
            node_uuid: Uuid::from_u128(1),
            addr: "10.0.0.1:9200".to_owned(),
            expected_generation: None,
        };
        let audit = vtop_meta::audit::command_audit(&command).unwrap();
        let mut record = AuditRecord::for_command(
            AuditStage::Applied,
            AuditActor::Replica(Some(2)),
            &command,
            audit,
            AuditOutcome::Success,
        );
        record.issued_at_ms = Some(1_750_000_000_000);
        assert_eq!(to_event(&record, "meta-2").time, "2025-06-15T15:06:40.000Z");
        record.issued_at_ms = Some(0);
        assert!(
            !to_event(&record, "meta-2").time.starts_with("1970"),
            "an unstamped entry keeps the write time"
        );
    }

    #[test]
    fn identities_become_actors_with_their_source() {
        let named = actor(&AuditActor::Caller(AdminIdentity::Named("ops-bob".into())));
        assert_eq!(named.kind, ActorKind::Certificate);
        assert_eq!(named.source, "certificate");
        assert_eq!(named.name.as_deref(), Some("ops-bob"));
        let replica = actor(&AuditActor::Replica(Some(2)));
        assert_eq!(replica.source, "raft");
        assert_eq!(replica.name.as_deref(), Some("meta-2"));
        assert_eq!(
            actor(&AuditActor::Caller(AdminIdentity::Anonymous)).source,
            "none"
        );
    }

    /// The serving side of `vtopctl node repair` records the peer that asked,
    /// as its certificate names it (or as it only declared itself on a
    /// plaintext plane), and a refusal with its reason.
    #[test]
    fn the_serving_leader_records_the_peer_identity() {
        #[derive(Clone, Default)]
        struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Captured {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
            type Writer = Captured;
            fn make_writer(&'a self) -> Self::Writer {
                self.clone()
            }
        }
        use tracing_subscriber::layer::SubscriberExt;
        let captured = Captured::default();
        let layer = vtop_observe::logging::log_layer_with_writer(
            "error",
            None,
            true,
            false,
            captured.clone(),
        );
        crate::test_logs::keep_every_line_capturable();
        let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));
        let leader = Uuid::from_u128(0x1ead);
        let peer = Uuid::from_u128(0xbee);
        transfer(
            leader,
            peer,
            true,
            "list_sealed_segments",
            Some("events/r1".into()),
            Outcome::Refused,
            Some("not authorized to pull sealed segments"),
        );
        transfer(
            leader,
            peer,
            false,
            "seal_tail",
            None,
            Outcome::Success,
            None,
        );
        let text = String::from_utf8_lossy(&captured.0.lock().unwrap()).into_owned();
        let lines: Vec<_> = text.lines().collect();
        assert_eq!(lines.len(), 2, "{text}");
        assert!(
            lines[0].contains("\"outcome\":\"refused\"")
                && lines[0].contains(&format!("node {peer}"))
                && lines[0].contains("not authorized to pull"),
            "{}",
            lines[0]
        );
        assert!(
            lines[1].contains("(declared, not verified)"),
            "a plaintext peer's identity is a claim: {}",
            lines[1]
        );
    }
}
