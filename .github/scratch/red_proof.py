#!/usr/bin/env python3
"""Show that each new test fails without the handling it is for.

Each entry takes one piece of handling out of the source, builds, runs the tests
that guard it, and wants every one of them to FAIL. The source must still
compile: a build error proves nothing. `--check` only looks whether every piece
is found exactly once. `--shard I/N` runs a part.
"""

import argparse
import re
import subprocess
import sys
from pathlib import Path

POSITIONS = "crates/vtop-meta/src/positions.rs"
STATE = "crates/vtop-meta/src/state.rs"
COMMAND = "crates/vtop-meta/src/command.rs"
WIRE = "crates/vtop-meta/src/transport/wire.rs"
ADMIN = "crates/vtop-meta/src/transport/admin.rs"
AUTHZ = "crates/vtop-meta/src/transport/authz.rs"
CONSENSUS = "crates/vtop-meta/src/raft/consensus.rs"
OBSERVE = "crates/vtop-observe/src/audit.rs"
CLI = "crates/vtop-cli/src/meta_tools.rs"
AGENT = "crates/vtop-node/src/lease_agent.rs"

FOLLOWER = "crates/vtop-broker/src/replication/follower_position.rs"
REPORT = "crates/vtop-broker/src/confirmed_positions.rs"
NETWORK = "crates/vtop-broker/src/replication/network.rs"
RENEWAL = "crates/vtop-node/src/lease_agent/positions.rs"

BROKER = ["-p", "vtop-broker", "--lib"]
PLANE = ["-p", "vtop-broker", "--test", "networked_replication"]
LIB = ["-p", "vtop-meta", "--lib"]
RULES = ["-p", "vtop-meta", "--test", "replica_positions"]
GOLDEN = ["-p", "vtop-meta", "--test", "codec_golden"]
NODE = ["-p", "vtop-node", "--bin", "vtop-node"]
CTL_UNITS = ["-p", "vtop-cli", "--no-default-features", "--lib"]
CTL = ["-p", "vtop-cli", "--no-default-features", "--test", "meta_replica_positions"]

GRANT = "a_confirmation_counts_for_its_own_grant_only"
NAMES = "a_report_names_every_follower_and_none_above_the_mark"
LOG_ENDS = "a_report_waits_for_no_append_and_does_not_make_up_where_the_log_ends"
FILLED = "a_follower_whose_disk_went_back_is_filled_once_metadata_has_its_position"
TAKES_NONE = "nothing_waits_while_metadata_takes_no_positions"
ONCE = "a_leader_reports_once_its_promotion_is_recorded"
NOT_TAKEN = "a_report_that_is_not_taken_never_costs_the_lease"
NO_ANSWER = "after_a_report_without_an_answer_the_lease_comes_first"
LACKS = "a_leader_that_lacks_confirmed_records_hands_the_range_back"
THREE = "after_three_reports_that_fail_no_follower_waits_any_more"
SOON = "a_new_grant_reports_soon_whatever_became_of_the_last_report"
EARLY = "a_renewal_that_is_asked_for_comes_early"
SHOWN = "positions_are_shown_from_level_12_on_as_a_leader_reported_them"
BELOW = "a_holder_that_ends_below_the_mark_is_not_renewed"
LONE = "a_lone_replica_leads_again_after_its_loss_was_accepted"
UNNAMED = "an_accepted_loss_counts_for_a_holder_that_does_not_name_it"
PLAIN = "a_promotion_of_a_replica_without_a_history_forgets_the_epochs"
WITH_HISTORY = "an_attested_promotion_of_a_replica_with_a_history_forgets_nothing"
ATTESTED = "an_attested_leader_states_the_epoch_of_what_it_wrote"
ACCEPTED = "a_loss_is_accepted_for_the_mark_that_was_shown"
FOR_ITSELF = "a_node_renews_with_positions_for_itself_and_accepts_no_loss"

CONFIRMED = "crates/vtop-node/src/confirmed.rs"
RECORDED = "crates/vtop-node/src/lease_agent/recorded.rs"
MEASURED = "a_log_is_measured_by_its_end_and_by_its_epochs"
ENDS_BELOW = "a_log_that_ends_below_the_mark_leads_only_when_the_loss_is_accepted"
POSITION = "a_replica_below_its_recorded_position_is_not_counted"
ANOTHER_RECORD = "another_record_at_a_mark_of_its_writer_is_a_loss"
ANOTHER_NAME = "another_name_at_an_inherited_mark_waits_for_every_replica"
SAME_EPOCH = "the_same_epoch_or_none_is_compared_by_offset"
UNREAD = "a_round_without_the_positions_fences_nobody_and_the_next_one_goes_on"
NEW_START = "an_accepted_loss_is_a_new_start_of_what_was_published"
ALONE = "the_only_replica_compares_its_log_before_it_serves"
ALONE_UNREAD = "the_only_replica_does_not_serve_before_the_mark_is_read"
FORGOTTEN = "what_was_recorded_before_a_long_leadership_is_forgotten"
WRONG_ONE = "the_wrong_replica_is_refused_at_the_mark_also_if_an_operator_names_it"
SINCE = "records_acknowledged_since_the_last_promotion_are_not_lost"
ATTESTED_LOG = "an_attested_log_with_another_record_at_the_mark_does_not_lead"
OLD_COPY = "a_copy_from_before_its_records_were_replaced_does_not_lead"
QUIET = "a_quiet_range_goes_on_changing_its_leader"
LEFT_ALONE = [
    "nobody_discards_a_record_for_a_node_that_lacks_one",
    "a_restored_candidate_does_not_cut_the_last_copy_of_a_record",
    "a_restored_candidate_that_is_refused_has_cut_nothing",
]
RENAMED = "a_range_whose_replicas_all_have_another_name_than_the_mark_goes_on"
BOUNDARY = "a_loss_is_accepted_up_to_a_published_boundary_above_the_mark"
LOSS = "crates/vtop-cli/src/accept_lost.rs"
PARTED = "what_tells_that_a_log_parted_from_the_acknowledged_one"
LACKS_MORE = "a_log_that_parted_from_the_acknowledged_one_lacks_more_than_its_end_says"
STILL_HELD = "no_loss_is_offered_while_a_replica_holds_the_mark"
ASKED = "a_loss_is_not_accepted_while_a_replica_that_is_asked_holds_the_mark"
AUDITED = "a_loss_is_accepted_for_the_mark_that_was_shown_and_audited"
NOT_NAMED = "no_loss_is_offered_for_a_replica_that_is_not_named_or_a_range_without_records"
WHO_MAY = "who_may_hold_the_records_is_said_before_the_loss_is_accepted"
NEEDS_NONE = "a_replica_that_may_have_the_records_needs_no_accepted_loss"
RENEWED = "a_lease_that_is_renewed_has_not_run_out_whatever_the_clock_says"
EARLIER = "an_earlier_acceptance_is_shown_and_its_id_is_not_used_for_another"

# name, [(file, old, new)], [(cargo target, [tests])]
ENTRIES = [
    (
        "a holder that ends below the recorded mark is refused",
        [(POSITIONS, "        if report.holder_log_end < confirmed {\n", "        if false && report.holder_log_end < confirmed {\n")],
        [(RULES, [BELOW]), (LIB, ["a_leader_that_went_back_with_its_memory_is_refused_at_its_next_renewal"]), (CTL, [SHOWN])],
    ),
    (
        "the mark of the report itself counts",
        [(POSITIONS, "        let confirmed = confirmed.max(report.mark.offset);\n", "")],
        [(RULES, [BELOW])],
    ),
    (
        "a range without confirmed records has no record",
        [(POSITIONS, "        if confirmed == 0 {\n", "        if false && confirmed == 0 {\n")],
        [(RULES, ["a_range_without_confirmed_records_is_never_refused_and_has_no_record"])],
    ),
    (
        "the larger of two positions is kept",
        [(POSITIONS, "        if says_more {\n", "        if says_more || true {\n")],
        [(RULES, ["a_new_leader_never_lowers_what_is_recorded", "an_unknown_epoch_is_filled_in_and_a_known_one_stays"])],
    ),
    (
        "an unknown epoch is filled in",
        [(POSITIONS, '        let inherited = self.epoch < self.confirmed_under;\n', '        let inherited = self.epoch != 0 && self.epoch < self.confirmed_under;\n')],
        [(RULES, ["an_unknown_epoch_is_filled_in_and_a_known_one_stays"])],
    ),
    (
        "the last leader names an inherited record",
        [(POSITIONS, '        let inherited = self.epoch < self.confirmed_under;\n', '        let inherited = self.epoch == 0;\n')],
        [(RULES, ["an_unknown_epoch_is_filled_in_and_a_known_one_stays"])],
    ),
    (
        "the writer of a record names it",
        [(POSITIONS, '        let inherited = self.epoch < self.confirmed_under;\n', '        let inherited = true;\n')],
        [(RULES, ["an_unknown_epoch_is_filled_in_and_a_known_one_stays"])],
    ),
    (
        "a leader that cannot say the epoch replaces nothing",
        [(POSITIONS, 'inherited && other.epoch != 0 && other.epoch', 'inherited && other.epoch')],
        [(RULES, ["an_unknown_epoch_is_filled_in_and_a_known_one_stays"])],
    ),
    (
        "only members of the recorded set have positions",
        [(POSITIONS, "            positions.retain(|position| members.contains(&position.node_uuid));\n", "            positions.retain(|_| !members.is_empty());\n")],
        [(RULES, ["a_node_outside_the_recorded_set_gets_no_position"])],
    ),
    (
        "the list stays bounded without a recorded set",
        [(POSITIONS, "        if positions.len() > MAX_RECORDED_POSITIONS {\n", "        if false && positions.len() > MAX_RECORDED_POSITIONS {\n")],
        [(RULES, ["a_range_without_a_recorded_set_keeps_a_bounded_list"])],
    ),
    (
        "a follower above the mark is refused",
        [(POSITIONS, "        if follower.confirmed.offset > report.mark.offset {\n", "        if false && follower.confirmed.offset > report.mark.offset {\n")],
        [(RULES, ["a_report_that_contradicts_itself_is_refused"])],
    ),
    (
        "a record that no renewal left does not decode",
        [(POSITIONS, "        if !record.is_valid() {\n", "        if false && !record.is_valid() {\n")],
        [(LIB, ["a_record_that_no_renewal_left_does_not_decode", "range_replica_positions_read_round_trips_and_refuses_what_was_never_recorded"])],
    ),
    (
        "a holder reports only once its promotion is recorded",
        [(STATE, "        let Some(MetaValue::RangeTransition(RangeTransitionRecord {\n            outcome:\n                TransitionOutcome::Reported {\n", "        let key = MetaKey::RangeTransition {\n            topic_uuid,\n            range_uuid,\n            fencing_epoch: report.fencing_epoch,\n        };\n        if matches!(self.record(&key), Some(MetaValue::RangeTransition(r)) if !matches!(r.outcome, TransitionOutcome::Reported { .. })) {\n            return RangeReplicaPositionsRecord::after_renewal(None, None, 0, report);\n        }\n        let Some(MetaValue::RangeTransition(RangeTransitionRecord {\n            outcome:\n                TransitionOutcome::Reported {\n")],
        [(RULES, ["a_holder_reports_only_once_its_promotion_is_recorded"])],
    ),
    (
        "a member that leaves takes its position with it",
        [(STATE, "                .retain(|position| sorted.contains(&position.node_uuid));\n", "                .retain(|_| true);\n")],
        [(RULES, ["a_member_that_leaves_takes_its_position_with_it"])],
    ),
    (
        "a promotion below the mark is refused",
        [(STATE, "                Some(held) if held < confirmed => {\n", "                Some(held) if false && held < confirmed => {\n")],
        [(RULES, ["a_promotion_below_the_mark_is_refused"])],
    ),
    (
        "an accepted loss removes the positions",
        [(STATE, "            if accepted_loss.is_some() {\n", "            if false && accepted_loss.is_some() {\n")],
        [(RULES, ["an_accepted_loss_lets_the_replica_lead_and_clears_the_positions", LONE])],
    ),
    (
        "only the recorded mark can be accepted",
        [(STATE, "            if accepted != known {\n", "            if false && accepted != known {\n")],
        [(RULES, [ACCEPTED, "a_loss_can_be_accepted_where_no_record_is_known"])],
    ),
    (
        "an accepted loss covers nothing that was confirmed after it",
        [(STATE, "            .filter(|(_, mark)| mark.offset >= confirmed)\n", "            .filter(|(_, mark)| mark.offset >= confirmed || true)\n")],
        [(RULES, [ACCEPTED, "an_accepted_loss_that_is_too_old_is_none"])],
    ),
    (
        "both commands need the level",
        [(COMMAND, "            | MetadataCommand::AcceptLostRecords { .. } => REPLICA_POSITIONS_FEATURE_LEVEL,\n", "            | MetadataCommand::AcceptLostRecords { .. } => TRANSITION_FOLDING_FEATURE_LEVEL,\n")],
        [(LIB, ["an_older_voter_reads_the_positions_kinds_as_a_newer_format"]), (GOLDEN, ["the_positions_commands_match_their_golden_vectors"]), (CTL, [SHOWN])],
    ),
    (
        "the clock of a renewal with positions is checked",
        [(COMMAND, "            | MetadataCommand::RenewRangeLeaseWithPositions {\n                env,\n                lease_duration_ms,\n                ..\n            } => (env,", "            => (env,")],
        [(LIB, ["only_a_command_that_is_judged_by_its_time_has_a_clock_skew_to_check"])],
    ),
    (
        "the length of its lease is checked",
        [(COMMAND, "            | MetadataCommand::RenewRangeLeaseWithPositions {\n                lease_duration_ms, ..\n            } => *lease", "            => *lease")],
        [(LIB, ["a_lease_longer_than_the_ceiling_is_refused"])],
    ),
    (
        "a node renews with positions for itself",
        [(AUTHZ, "        | MetadataCommand::RenewRangeLeaseWithPositions {\n            holder_node_uuid, ..\n        }\n", "")],
        [(LIB, [FOR_ITSELF])],
    ),
    (
        "an older client refuses an attestation that accepts a loss",
        [(WIRE, "1 + u8::from(attestation.accepted_mark.is_some())", "1")],
        [(LIB, ["promotion_attestation_read_round_trips"])],
    ),
    (
        "the read walks past a node that predates it",
        [(ADMIN, "        self.round_trip_past_older(request, decode, predates_replica_positions_read)\n", "        self.round_trip_past_older(request, decode, predates_audit_tail_read)\n")],
        [(LIB, ["a_replica_positions_read_walks_past_a_node_that_predates_it"])],
    ),
    (
        "older metadata nodes are named as the reason",
        [(CLI, "    if vtop_meta::transport::predates_replica_positions_read(error) {\n", "    if false && vtop_meta::transport::predates_replica_positions_read(error) {\n")],
        [(CTL, ["an_older_metadata_node_is_named_as_the_reason"])],
    ),
    (
        "the accepted mark is in the audit record",
        [(OBSERVE, "                \"accepted_mark\",\n", "")],
        [(NODE, ["no_metadata_parameter_is_dropped"])],
    ),
    (
        "the epoch of the accepted mark is in the audit record",
        [(OBSERVE, "                \"accepted_mark_epoch\",\n", "")],
        [(NODE, ["no_metadata_parameter_is_dropped"])],
    ),
    (
        "the accepted mark is of the recorded epoch",
        [(STATE, "            if accepted != known {\n", "            if accepted.offset != known.offset {\n")],
        [(RULES, [ACCEPTED])],
    ),
    (
        "an accepted loss counts although the report does not name it",
        [(STATE, "            .filter(|live| current && live.replica_node_uuid == holder_node_uuid)\n", "            .filter(|live| {\n                current && live.replica_node_uuid == holder_node_uuid && outcome.attestation().is_some()\n            })\n")],
        [(RULES, [LONE, UNNAMED])],
    ),
    (
        "the transition says that a loss was accepted",
        [(STATE, "                Some(accepted) => outcome.with_accepted_loss(accepted),\n", "                Some(_) => outcome.clone(),\n")],
        [(RULES, [LONE, UNNAMED])],
    ),
    (
        "an answer that was not counted is left out of it",
        [(COMMAND, "                    .filter(|answer| answer.counts())\n                    .copied()\n                    .collect(),\n                votes: *votes,\n                required: *required,\n                attestation: Some(accepted.clone()),\n", "                    .copied()\n                    .collect(),\n                votes: *votes,\n                required: *required,\n                attestation: Some(accepted.clone()),\n")],
        [(RULES, [UNNAMED]), (LIB, ["a_promotion_with_an_accepted_loss_reads_back_in_every_shape"])],
    ),
    (
        "a report with an accepted loss needs the level",
        [(COMMAND, "                        accepted_mark: Some(_),\n                        ..\n                    }),\n                ..\n            } => REPLICA_POSITIONS_FEATURE_LEVEL,\n", "                        accepted_mark: Some(_),\n                        ..\n                    }),\n                ..\n            } => PROMOTE_UNPROVEN_FEATURE_LEVEL,\n")],
        [(GOLDEN, ["a_promotion_report_with_an_accepted_loss_matches_golden_vector"]), (LIB, ["a_promotion_with_an_accepted_loss_reads_back_in_every_shape"])],
    ),
    (
        "verdicts on half of its answers are refused",
        [(COMMAND, "            if accepts_a_loss && verdicts != 0 && verdicts != quorum.len() {\n", "            if false && accepts_a_loss && verdicts != 0 && verdicts != quorum.len() {\n")],
        [(LIB, ["a_promotion_with_an_accepted_loss_reads_back_in_every_shape"])],
    ),
    (
        "a quorum names its holder",
        [(STATE, "                None if confirmed > 0 && !quorum.is_empty() => {\n", "                None if false && confirmed > 0 && !quorum.is_empty() => {\n")],
        [(RULES, ["a_quorum_without_the_answer_of_its_holder_is_refused_above_a_mark"])],
    ),
    (
        "a promoted replica without a history makes the epochs unknown",
        [(STATE, "                    record.forget_epochs();\n", "                    let _ = record;\n")],
        [(RULES, [PLAIN, ATTESTED])],
    ),
    (
        "its leader does not bring them back",
        [(STATE, "filed_as_a_whole(outcome, report.holder_node_uuid).unwrap_or(0);", "filed_as_a_whole(outcome, report.holder_node_uuid).unwrap_or(0).min(0);")],
        [(RULES, [PLAIN, ATTESTED])],
    ),
    (
        "one with a history leaves the epochs as they are",
        [(STATE, "        .filter(|answer| !answer.lineage.is_some_and(AnswerLineage::is_provable))\n", "")],
        [(RULES, [WITH_HISTORY])],
    ),
    (
        "an accepted loss begins the published boundaries anew",
        [(CLI, "                highest_published = None;\n", "")],
        [(CTL_UNITS, ["an_accepted_loss_is_shown_and_begins_the_published_boundaries_anew"])],
    ),
    (
        'a new grant begins without confirmations',
        [(FOLLOWER, '            *self = Self {\n                epoch,\n                ..Self::default()\n            };\n', '            self.epoch = epoch;\n')],
        [(BROKER, [GRANT])],
    ),
    (
        'a confirmation of an older grant comes too late',
        [(FOLLOWER, '(epoch == self.epoch).then_some(self)', 'Some(self)')],
        [(BROKER, [GRANT])],
    ),
    (
        'no follower is reported above the mark',
        [(REPORT, 'self.written_by(offset.min(mark))', 'self.written_by(offset)')],
        [(BROKER, [NAMES])],
    ),
    (
        'no mark is reported above the end of the log',
        [(REPORT, '        let mark = mark.min(log_end);\n', '')],
        [(BROKER, [NAMES])],
    ),
    (
        'the end of the log is not made up',
        [(REPORT, 'self.synced_end.known(epoch, now)?', 'self.synced_end.known(epoch, now).unwrap_or(0)')],
        [(BROKER, [LOG_ENDS])],
    ),
    (
        'the end seen under another grant is not used',
        [(REPORT, 'seen.filter(|(under, _)| *under == epoch)', 'seen.filter(|_| epoch > 0)')],
        [(BROKER, [LOG_ENDS])],
    ),
    (
        'a follower that went back waits for its position',
        [(NETWORK, 'if self.waits_for_its_position(session_fence, status.next_offset) {', 'if self.waits_for_its_position(session_fence, status.next_offset) && false {')],
        [(PLANE, [FILLED])],
    ),
    (
        'the renewal it waits for is asked for',
        [(NETWORK, '                leader.ask_for_a_renewal();\n', '                let _ = leader;\n')],
        [(PLANE, [FILLED])],
    ),
    (
        'nothing waits for reports that metadata does not take',
        [(FOLLOWER, 'state.recorded = offset.map(|offset| offset.max(state.recorded.unwrap_or(0)));', 'state.recorded = state.recorded.max(offset);')],
        [(BROKER, [TAKES_NONE]), (PLANE, [FILLED])],
    ),
    (
        'a follower is behind until it has all of it again',
        [(FOLLOWER, 'if before != epoch || offset >= state.offset {', 'if before != epoch || offset > 0 {')],
        [(BROKER, ["a_follower_that_holds_less_than_it_confirmed_went_back"])],
    ),
    (
        'the lease is renewed in the same round without the report',
        [(RENEWAL, '        self.reports.not_taken = Some(not_taken);\n        Ok(None)\n', '        self.reports.not_taken = Some(not_taken);\n        Ok(Some(Renewal::Refused))\n')],
        [(NODE, [NOT_TAKEN])],
    ),
    (
        'no report follows at once on one that is not taken',
        [(RENEWAL, '        self.reports.pause(NOT_TAKEN_PAUSE);\n', '')],
        [(NODE, [NOT_TAKEN])],
    ),
    (
        'the followers hear that no report is taken',
        [(RENEWAL, '            probe.positions_reported(fencing_epoch, None);\n', '            let _ = probe;\n')],
        [(NODE, [NOT_TAKEN, THREE])],
    ),
    (
        'the lease comes first after a report without an answer',
        [(RENEWAL, '        self.pause(renew_interval);\n    }\n', '        let _ = renew_interval;\n    }\n')],
        [(NODE, [NO_ANSWER])],
    ),
    (
        'the followers hear that their positions are recorded',
        [(RENEWAL, '                    probe.positions_reported(fencing_epoch, Some(&report));\n', '')],
        [(NODE, [ONCE])],
    ),
    (
        'a holder that waits for a quorum reports nothing',
        [(AGENT, '            let _ = self.renew(fencing_epoch).await?;\n', '            let _ = self.renew_and_report(fencing_epoch).await?;\n')],
        [(NODE, [ONCE])],
    ),
    (
        'a leader that lacks confirmed records does not renew',
        [(RENEWAL, '                    return Ok(Some(Renewal::RecordsMissing { held, confirmed }));\n', '                    let _ = (held, confirmed);\n                    return Ok(None);\n')],
        [(NODE, [LACKS])],
    ),
    (
        'the others go first after that',
        [(RENEWAL, '        self.campaign_hold_off_rounds = self.stand_aside_rounds();\n', '')],
        [(NODE, [LACKS])],
    ),
    (
        'an early renewal is not earlier than a round that failed',
        [(AGENT, '                    tokio::time::sleep_until(soonest).await;\n', '                    let _ = soonest;\n')],
        [(NODE, [EARLY])],
    ),
    (
        'a renewal that is asked for comes early',
        [(AGENT, 'self.asks_for_renewals.as_ref().filter(|_| holds)', 'self.asks_for_renewals.as_ref().filter(|_| false && holds)')],
        [(NODE, [EARLY])],
    ),
    (
        'a level that is not raised is known by its words',
        [(ADMIN, 'pub fn refuses_replica_positions(error: &TransportError) -> bool {\n', 'pub fn refuses_replica_positions(error: &TransportError) -> bool {\n    if true {\n        return false;\n    }\n')],
        [(LIB, ["a_refusal_of_positions_is_recognized_and_nothing_else_is"])],
    ),
    (
        'after three that failed no follower waits',
        [(RENEWAL, 'if self.reports.failed_in_a_row < MOST_FAILED_REPORTS {', 'if self.reports.failed_in_a_row < u32::MAX {')],
        [(NODE, [THREE])],
    ),
    (
        'not after the first that failed',
        [(RENEWAL, 'if self.reports.failed_in_a_row < MOST_FAILED_REPORTS {', 'if self.reports.failed_in_a_row < 1 {')],
        [(NODE, [NOT_TAKEN, THREE])],
    ),
    (
        'a report that is taken begins the count anew',
        [(RENEWAL, '                        fencing_epoch,\n                        ..Reports::default()\n', '                        fencing_epoch,\n                        failed_in_a_row: self.reports.failed_in_a_row,\n                        ..Reports::default()\n')],
        [(NODE, [THREE])],
    ),
    (
        'a refusal about the lease is no word on reports',
        [(RENEWAL, '            return Ok(Renewal::Refused);\n', '            self.renewed_without_a_report(fencing_epoch);\n            return Ok(Renewal::Refused);\n')],
        [(NODE, [SOON])],
    ),
    (
        'a new grant begins without a pause',
        [(RENEWAL, 'if self.reports.fencing_epoch != fencing_epoch {', 'if false && self.reports.fencing_epoch != fencing_epoch {')],
        [(NODE, [SOON])],
    ),
    (
        'the first report of a grant comes soon',
        [(RENEWAL, '            true => self.config.poll_interval.min(self.config.renew_interval),\n', '            true => self.config.renew_interval,\n')],
        [(NODE, [SOON])],
    ),
    (
        'no follower waits for a report that is not made',
        [(REPORT, '        // The mark before the end of the log: a mark', '        let _ = replicas.confirmed_under(epoch);\n        // The mark before the end of the log: a mark')],
        [(BROKER, [LOG_ENDS])],
    ),
    (
        "the mark is a lower bound of a candidate's log",
        [(AGENT, '            self.published_floor = floor.max(self.recorded.mark());\n', '            self.published_floor = floor;\n')],
        [(NODE, [ENDS_BELOW])],
    ),
    (
        'who holds less than its recorded position is not counted',
        [(AGENT, '        if let Some(recorded) = &self.recorded.positions {\n', '        if let Some(recorded) = self.recorded.positions.as_ref().filter(|_| false) {\n')],
        [(NODE, [POSITION])],
    ),
    (
        'a candidate reads the positions',
        [(RECORDED, 'Ok(Recorded::read_for(epoch, positions, boundary))', 'Ok(Recorded::read_for(epoch, positions.filter(|_| false), boundary))')],
        [(NODE, [SINCE, ATTESTED_LOG, OLD_COPY])],
    ),
    (
        'the epoch at a mark of its writer is compared',
        [(POSITIONS, '        if let Some(another) = at_the_mark.filter(|_| self.mark.is_of_its_writer()) {\n', '        if let Some(another) = at_the_mark.filter(|_| false) {\n')],
        [(LIB, [MEASURED]), (NODE, [ANOTHER_RECORD, ALONE])],
    ),
    (
        # The writer also reports its own position at the mark. With a full
        # history, either comparison alone catches a different record there.
        'an attested log must agree with the writer at the mark',
        [(POSITIONS, '            let own = epoch_of(place.offset.checked_sub(1)?);\n', '            if place.offset == self.mark.offset { return None; }\n            let own = epoch_of(place.offset.checked_sub(1)?);\n')],
        [(NODE, [ATTESTED_LOG])],
    ),
    (
        'a plain attestation does not make up for a lost record',
        [(AGENT, '                        !lacks_records || live.accepted_mark.is_some()\n                    };\n', '                        let _ = live;\n                        true\n                    };\n')],
        [(NODE, [ANOTHER_RECORD, ATTESTED_LOG])],
    ),
    (
        'another name at an inherited mark is a reason to wait',
        [(RECORDED, '            Standing::AnotherName(found) if !self.everybody_agrees => {\n', '            Standing::AnotherName(found) if false && !self.everybody_agrees => {\n')],
        [(NODE, [ANOTHER_NAME, OLD_COPY])],
    ),
    (
        'the wait for another name ends when everybody agrees',
        [(RECORDED, '            Standing::AnotherName(found) if !self.everybody_agrees => {\n', '            Standing::AnotherName(found) => {\n')],
        [(NODE, [ANOTHER_NAME])],
    ),
    (
        'a replica with more records does not agree',
        [(CONFIRMED, '            .all(|answer| answer.is_provable && answer.offset <= own)\n', '            .all(|answer| answer.is_provable && (answer.offset <= own || own > 0))\n')],
        [(NODE, [ANOTHER_NAME])],
    ),
    (
        'a replica that cannot be compared does not agree',
        [(CONFIRMED, '            .all(|answer| answer.is_provable && answer.offset <= own)\n', '            .all(|answer| answer.offset <= own)\n')],
        [(NODE, [ANOTHER_NAME])],
    ),
    (
        'a history that does not reach the mark is another one',
        [(POSITIONS, '            (place.epoch != 0 && own != Some(place.epoch)).then_some(Disagreement {\n', '            (place.epoch != 0 && own.is_some() && own != Some(place.epoch)).then_some(Disagreement {\n')],
        [(LIB, [MEASURED]), (NODE, [ANOTHER_RECORD, ANOTHER_NAME])],
    ),
    (
        'an epoch that is not known makes no other record',
        [(POSITIONS, '            (place.epoch != 0 && own != Some(place.epoch)).then_some(Disagreement {\n', '            (own != Some(place.epoch)).then_some(Disagreement {\n')],
        [(LIB, [MEASURED]), (NODE, [SAME_EPOCH])],
    ),
    (
        'an inherited record has the epoch of its writer',
        [(POSITIONS, '            (place.epoch != 0 && own != Some(place.epoch)).then_some(Disagreement {\n', '            (place.epoch != 0 && own != Some(place.confirmed_under)).then_some(Disagreement {\n')],
        [(LIB, [MEASURED]), (NODE, [SAME_EPOCH, 'a_quiet_range_first_reported_by_the_next_leader_keeps_making_progress'])],
    ),
    (
        'a later report at the same offset preserves the writer as the source',
        [(POSITIONS, '        let says_more = other.offset > self.offset || (other.offset == self.offset && renamed);\n', '        let says_more = other.offset >= self.offset || renamed;\n')],
        [(NODE, [QUIET])],
    ),
    (
        'an acceptance requires explicit consent as well as a mark',
        [('crates/vtop-cli/src/accept_lost.rs', '        (Some(mark), true) => Ok(Some(mark)),\n', '        (Some(mark), _) => Ok(Some(mark)),\n')],
        [(CTL_UNITS, ['a_loss_is_accepted_by_both_flags_or_not_at_all'])],
    ),
    (
        'the loss preview compares epochs even when offsets agree',
        [('crates/vtop-cli/src/accept_lost.rs', '            Some(record) => record.standing_of(end, epoch_of),\n', '            Some(record) => record.standing_of(end, epoch_of.filter(|_| false)),\n')],
        [(CTL_UNITS, ['what_is_lost_is_shown_before_it_can_be_accepted'])],
    ),
    (
        'the loss preview includes the published boundary',
        [('crates/vtop-cli/src/accept_lost.rs', 'vtop_meta::acknowledged_through(self.recorded.positions.as_ref(), &self.published)', 'vtop_meta::acknowledged_through(self.recorded.positions.as_ref(), &[])')],
        [(CTL_UNITS, ['a_published_boundary_counts_without_a_mark_and_the_level_is_named'])],
    ),
    (
        'the positions of the replicas are compared as well',
        [(POSITIONS, '            .filter(|place| place.is_of_its_writer())\n            .filter_map(differs)\n', '            .filter(|place| false && place.is_of_its_writer())\n            .filter_map(differs)\n')],
        [(LIB, [MEASURED])],
    ),
    (
        'positions that were not read are not none',
        [(RECORDED, '                self.suspended(fencing_epoch);\n                false\n            }\n', '                self.suspended(fencing_epoch);\n                self.recorded = Recorded::read_for(fencing_epoch, None, LastBoundary::None);\n                true\n            }\n')],
        [(NODE, [UNREAD, ALONE_UNREAD])],
    ),
    (
        'an accepted loss covers the mark that was shown only',
        [(RECORDED, '            .is_none_or(|accepted| accepted.offset >= recorded)\n', '            .is_none_or(|accepted| accepted.offset >= recorded || recorded > 0)\n')],
        [(NODE, [ENDS_BELOW])],
    ),
    (
        'an accepted loss is a new start in the chain',
        [(AGENT, '                        true => *boundary_offset,\n', '                        true => scan.floor.max(*boundary_offset),\n')],
        [(NODE, [NEW_START])],
    ),
    (
        'a plain attestation is no new start',
        [(AGENT, '                        .is_some_and(|used| used.accepted_mark.is_some());\n                    scan.floor', '                        .is_some();\n                    scan.floor')],
        [(NODE, [NEW_START])],
    ),
    (
        'under an accepted loss the mark does not bind',
        [(AGENT, '                            Some(_) => None,\n                            None => self.published_floor,\n', '                            Some(_) | None => self.published_floor,\n')],
        [(NODE, [ENDS_BELOW])],
    ),
    (
        'a log that is too short is foreseen',
        [(AGENT, '                        // lets this node lead until another one has led.\n                        self.refused_epoch = Some(fencing_epoch);\n', '                        // lets this node lead until another one has led.\n')],
        [(NODE, [ENDS_BELOW])],
    ),
    (
        'a look at the replicas knows that this node cannot lead',
        [(AGENT, '        if !own_log_may_lead {\n', '        if false && !own_log_may_lead {\n')],
        [(NODE, [ENDS_BELOW, ANOTHER_RECORD, ANOTHER_NAME])],
    ),
    (
        'a refusal for what was recorded is foreseen',
        [(AGENT, '        if let Some(objection) = self.objection_to(&verdict) {\n            let lacks_records', '        if let Some(objection) = self.objection_to(&verdict).filter(|_| false) {\n            let lacks_records')],
        [(NODE, [ANOTHER_RECORD, ANOTHER_NAME])],
    ),
    (
        'the only replica compares its log',
        [(AGENT, '            if !self.alone_holds_what_is_recorded(fencing_epoch).await {\n', '            if false && !self.alone_holds_what_is_recorded(fencing_epoch).await {\n')],
        [(NODE, [ALONE, ALONE_UNREAD])],
    ),
    (
        'what the only replica lacks is foreseen',
        [(RECORDED, '        if !self.lacks_alone() {\n            return Prospect::Unknown;\n', '        if true {\n            return Prospect::Unknown;\n')],
        [(NODE, [ALONE])],
    ),
    (
        'what refused a node is forgotten once another has led for long',
        [(AGENT, '                    self.promoter.recorded = Default::default();\n                    // It may have begun the range again below, under a loss that an\n                    // operator accepted.\n                    self.promoter.published_floor = None;\n', '')],
        [(NODE, [FORGOTTEN])],
    ),
    (
        'the mark binds a replica that an operator names, too',
        [(AGENT, '            self.published_floor = floor.max(self.recorded.mark());\n', '            self.published_floor = floor;\n')],
        [(NODE, [WRONG_ONE])],
    ),
    (
        'nobody discards a record for a node that the record speaks against',
        [(RECORDED, '                .is_none_or(|recorded| recorded.agrees_with(log_end, &epoch_of))\n', '                .is_none_or(|recorded| recorded.agrees_with(log_end, &epoch_of) || log_end > 0)\n')],
        [(NODE, LEFT_ALONE)],
    ),
    (
        # It ends below the boundary and below the mark, and either is enough.
        'nobody discards a record for a node below the boundary and the mark',
        [(RECORDED, '        if self.floor.is_none() || history.is_empty() {\n', '        if self.floor.is_none() || history.is_empty() || log_end > 0 {\n')],
        [(NODE, ["a_candidate_below_the_mark_leaves_the_replicas_that_reach_it"])],
    ),
    (
        'a replica that holds more is no vote to hope for',
        [(AGENT, '(answer.provable || is_named) && !holds_more(&answer)', '(answer.provable || is_named) && (!holds_more(&answer) || true)')],
        [(NODE, ["an_accepted_loss_takes_nothing_from_a_replica_that_holds_more"])],
    ),
    (
        "an operator's word counts in the look at the replicas",
        [(AGENT, '(answer.provable || is_named) && !holds_more(&answer)', '(answer.provable || is_named && answer.provable) && !holds_more(&answer)')],
        [(NODE, ["an_accepted_loss_takes_nothing_from_a_replica_that_holds_more"])],
    ),
    (
        'a node that cannot lead by its own log still looks at the others',
        [(AGENT, '                if is_own_alone\n', '                if is_own_alone && size == 0\n')],
        [(NODE, ["an_accepted_loss_takes_nothing_from_a_replica_that_holds_more"])],
    ),
    (
        'the loss preview shows records of a newer leader in another log',
        [(LOSS, '.chain(of_another)', '.chain(of_another.filter(|_| false))')],
        [(CTL_UNITS, [LACKS_MORE, PARTED])],
    ),
    (
        'the real fence carries no history then',
        [(AGENT, '            .filter(|_| may_cut)\n', '            .filter(|_| may_cut || true)\n')],
        [(NODE, ["the_real_probe_cuts_nobody_until_the_candidate_may"])],
    ),
    (
        'the loss preview shows a promotion that a log did not follow',
        [(LOSS, 'let first = not_followed.', 'let first = not_followed.filter(|_| false).')],
        [(CTL_UNITS, [PARTED])],
    ),
    (
        'a node that leads after all sends its history',
        [(AGENT, '                if leads && cuts_nobody {\n                    cuts_nobody = false;\n', '                if false && leads && cuts_nobody {\n                    cuts_nobody = false;\n')],
        [(NODE, [ANOTHER_NAME])],
    ),
    (
        'the loss preview shows another record at the mark',
        [(LOSS, '.chain(at_the_mark)', '.chain(at_the_mark.filter(|_| false))')],
        [(CTL_UNITS, [PARTED])],
    ),
    (
        'a node that an operator chose sends its history',
        [(AGENT, '                        if leads && cuts_nobody {\n                            probes', '                        if false && leads && cuts_nobody {\n                            probes')],
        [(NODE, ["nobody_discards_a_record_for_a_node_that_lacks_one"])],
    ),
    (
        'no loss is offered while a replica holds the mark',
        [(LOSS, '        if !holders.is_empty() {\n', '        if false && !holders.is_empty() {\n')],
        [(CTL_UNITS, [STILL_HELD]), (CTL, [ASKED])],
    ),
    (
        'a position speaks where the epoch at the mark is not known',
        [(POSITIONS, '!places.any(differs))', '!places.any(differs) || true)')],
        [(LIB, [MEASURED])],
    ),
    (
        'no loss is offered while somebody leads',
        [(LOSS, '= leads {\n', '= leads.filter(|_| false) {\n')],
        [(CTL_UNITS, ["no_loss_is_offered_while_somebody_leads"]), (CTL, [AUDITED])],
    ),
    (
        'an acceptance that does not cover the mark names nobody',
        [(AGENT, '            live.replica_node_uuid == self.node_uuid && self.covers_the_mark(&live)\n        };\n', '            live.replica_node_uuid == self.node_uuid\n        };\n')],
        [(NODE, ["an_acceptance_that_does_not_cover_the_mark_does_not_name_the_node"])],
    ),
    (
        'the replicas are asked again before a loss is accepted',
        [(LOSS, '    if let Some(why) = shown.withheld().filter(|_| shown.can_be_accepted()) {\n', '    if let Some(why) = shown.withheld().filter(|_| false) {\n')],
        [(CTL, [ASKED, AUDITED])],
    ),
    (
        'a published boundary above the mark is what is given up',
        [(POSITIONS, '        Some((epoch, offset)) if offset > mark.offset => ', '        Some((epoch, offset)) if false && offset > mark.offset => ')],
        [(RULES, [BOUNDARY])],
    ),
    (
        'an id is not used for another loss',
        [(LOSS, '    if stated.replica_node_uuid == replica && stated.accepted_mark == Some(mark) {\n', '    if (stated.replica_node_uuid == replica && stated.accepted_mark == Some(mark)) || true {\n')],
        [(CTL_UNITS, [EARLIER]), (CTL, [ASKED])],
    ),
    (
        'what was published before an accepted loss counts no more',
        [(POSITIONS, '            published.clear();\n', '')],
        [(RULES, [BOUNDARY])],
    ),
    (
        'an acceptance that is not used yet is shown',
        [(LOSS, '        lines.extend(self.live_line());\n', '        let _ = self.live_line();\n')],
        [(CTL_UNITS, [EARLIER]), (CTL, [ASKED])],
    ),
    (
        'a mark that a later leader reported is no proof of another record',
        [(POSITIONS, '        if let Some(another) = at_the_mark.filter(|_| self.mark.is_of_its_writer()) {\n', '        if let Some(another) = at_the_mark {\n')],
        [(LIB, [MEASURED]), (NODE, [RENAMED])],
    ),
    (
        'records that a replica keeps in dispute are seen',
        [(LOSS, '    end_on_disk(end, history.last().map(|last| last.start_offset))\n', '    end_on_disk(end, history.last().map(|last| last.start_offset).filter(|_| false))\n')],
        [(CTL_UNITS, ['records_that_a_replica_keeps_in_dispute_are_seen'])],
    ),
    (
        'a replica that is not in the file was not asked',
        [(LOSS, '        match asked.iter().find(|(node, _)| *node == named) {\n            None =>', '        match asked.iter().find(|(node, _)| *node == named) {\n            None if !asked.is_empty() => None,\n            None =>')],
        [(CTL_UNITS, [NOT_NAMED])],
    ),
    (
        'there is no loss where no record is known',
        [(LOSS, '        if needed == 0 {\n', '        if false && needed == 0 {\n')],
        [(CTL_UNITS, [NOT_NAMED])],
    ),
    (
        'a path in the command is quoted',
        [(LOSS, '    match !text.is_empty() && text.chars().all(is_plain) {\n', '    match true || text.chars().all(is_plain) {\n')],
        [(CTL_UNITS, ["a_path_is_quoted_for_a_shell"])],
    ),
    (
        'an id that another request used records no loss',
        [(LOSS, '        if !is_retry {\n', '        if !is_retry || true {\n')],
        [(CTL, [ASKED])],
    ),
    (
        'a node that an operator names has to be elected before anybody discards a record',
        [(AGENT, '                        if leads && cuts_nobody {\n                            probes', '                        if (leads || true) && cuts_nobody {\n                            probes')],
        [(NODE, [WRONG_ONE, "an_operator_who_names_the_wrong_replica_costs_no_record", "an_accepted_loss_takes_nothing_from_a_replica_that_holds_more"])],
    ),
    (
        'the last published boundary is looked at before the fence',
        [(RECORDED, '            LastBoundary::At(boundary) => Some(boundary),\n', '            LastBoundary::At(_) => None,\n'), (RECORDED, '                if let LastBoundary::At(boundary) = recorded.boundary {\n', '                if let Some(boundary) = None::<u64> {\n')],
        [(NODE, ['nobody_discards_a_record_for_a_node_below_a_published_boundary'])],
    ),
    (
        'the last boundary is read from the newest page',
        [(AGENT, '            let from = before.saturating_sub(Self::PAGE.into()).max(1);\n', '            let from = 1 + before.saturating_sub(Self::PAGE.into()) / u64::MAX;\n')],
        [(NODE, ['a_floor_scan_longer_than_a_round_resumes_where_it_stopped'])],
    ),
    (
        'the second fence goes to those that answered the first',
        [(AGENT, '&|_, _| true, Some(&answered))', '&|_, _| true, Some(&answered[..]).filter(|_| false))'), (AGENT, '        answers.extend(absent);\n        self.weigh', '        let _ = (absent, &mut answers);\n        self.weigh')],
        [(NODE, ['nobody_discards_a_record_for_a_node_that_lacks_one'])],
    ),
    (
        'the real probe asks those it is told to',
        [(AGENT, '.filter(|follower| only.is_none_or(|only| only.contains(&follower.node_uuid)))', '.filter(|follower| only.is_none_or(|only| only.contains(&follower.node_uuid) || only.is_empty()))')],
        [(NODE, ["the_real_probe_cuts_nobody_until_the_candidate_may"])],
    ),
    (
        'a node that serves forgets what it was compared with',
        [(AGENT, '        // reports from here on is not in it.\n        self.recorded = Default::default();\n', '')],
        [(NODE, ["nobody_discards_a_record_for_a_node_below_a_published_boundary"])],
    ),
    (
        'no loss is accepted while the range is led',
        [(STATE, '        let live = live.filter(|lease| lease.is_live_at(issued_at_ms));\n', '        let live = live.filter(|lease| lease.is_live_at(issued_at_ms) && false);\n')],
        [(RULES, ["no_loss_is_accepted_while_the_range_is_led"])],
    ),
    (
        'a holder that was not promoted does not stand in the way',
        [(STATE, '                .filter(|lease| self.is_established(topic_uuid, range_uuid, lease.fencing_epoch))\n', '                .filter(|lease| self.is_established(topic_uuid, range_uuid, lease.fencing_epoch) || true)\n')],
        [(RULES, ["no_loss_is_accepted_while_the_range_is_led"])],
    ),
    (
        'a leader that predates a request speaks for the tier',
        [(ADMIN, '        if unanswered.is_some() {\n            // Any range', '        if false && unanswered.is_some() {\n            // Any range')],
        [(LIB, ["a_leader_that_predates_a_read_speaks_for_the_tier"])],
    ),
    (
        'a follower that names it is not enough',
        [(ADMIN, '                if self.leadership_proven(index, none, none).await.is_ok() {\n', '                if self.leadership_proven(index, none, none).await.is_ok() || true {\n')],
        [(LIB, ["a_leader_that_predates_a_read_speaks_for_the_tier"])],
    ),
    (
        'no loss is offered before the replicas were asked',
        [(LOSS, '        let Some(asked) = &self.holds else {\n', '        let Some(asked) = self.holds.as_ref().or(Some(&*Box::leak(Box::new(vec![(named, Err(String::new()))])))) else {\n')],
        [(CTL_UNITS, [WHO_MAY]), (CTL, [AUDITED])],
    ),
    (
        'a replica that did not say what it holds is named',
        [(LOSS, '        let mut others = self.unheard_lines();\n', '        let mut others: Vec<String> = Vec::new();\n')],
        [(CTL_UNITS, [WHO_MAY]), (CTL, [AUDITED])],
    ),
    (
        'a replica that keeps the named one waiting is named',
        [(LOSS, '        others.extend(longer);\n', '        others.extend(longer.filter(|_| false));\n')],
        [(CTL_UNITS, [WHO_MAY])],
    ),
    (
        'a replica that needs no accepted loss is shown as one',
        [(LOSS, 'judged.is_some_and(|it| needed > 0 && it.may_hold(needed))', 'judged.is_some_and(|it| needed > 0 && it.may_hold(needed) && false)')],
        [(CTL_UNITS, [NEEDS_NONE])],
    ),
    (
        'one that is known to lack records is none of them',
        [(LOSS, '        self.end >= needed && !is_known_to_lack && !self.holds(needed)\n', '        self.end >= needed && (!is_known_to_lack || true) && !self.holds(needed)\n')],
        [(CTL_UNITS, [NEEDS_NONE])],
    ),
    (
        'a lease that is renewed has not run out',
        [(LOSS, '        if let Some(why) = now.and_then(|now| what_became_of(&holder.lease, &now)) {\n', '        if let Some(why) = now.and_then(|now| what_became_of(&holder.lease, &now)).filter(|_| false) {\n')],
        [(CTL, [RENEWED, 'a_short_lease_is_seen_to_be_renewed_by_a_clock_that_is_a_little_ahead', 'an_election_meanwhile_is_not_taken_for_a_wrong_clock'])],
    ),
    (
        'a script gets an object for an acceptance that was used up',
        [(LOSS, '                            if json {\n                                let found', '                            if json && false {\n                                let found')],
        [(CTL, [RENEWED])],
    ),
    (
        'the audit record says what the check found',
        [(CLI, '                    Err(wrong) => event\n                        .with_outcome(vtop_observe::audit::Outcome::Failure)\n', '                    Err(wrong) => event\n')],
        [(CTL, [ASKED])],
    ),
    (
        'until when the lease runs is said',
        [(LOSS, '                holder.until(holder.read_at_ms)\n', '                holder.until(holder.read_at_ms).chars().take(0).collect::<String>()\n')],
        [(CTL_UNITS, ["no_loss_is_offered_while_somebody_leads"])],
    ),
    (
        'every node that had a part may hold the records',
        [(LOSS, '        let known = recorded.chain(asked).chain(set);\n', '        let known = recorded.chain(asked.filter(|_| false)).chain(set.filter(|_| false));\n')],
        [(CTL_UNITS, ['a_replica_without_a_recorded_position_may_hold_the_records_too', 'everyone_who_ever_had_a_part_may_hold_the_records'])],
    ),
    (
        'also one that only the chain of promotions names',
        [(LOSS, '        for node in known.chain(self.took_part.iter().copied()) {\n', '        for node in known.chain(self.took_part.iter().copied().filter(|_| false)) {\n')],
        [(CTL_UNITS, ['everyone_who_ever_had_a_part_may_hold_the_records']), (CTL, ['who_may_hold_the_records_is_said_where_no_leader_reported_any'])],
    ),
    (
        'a mark of an unknown epoch was compared by its offset only',
        [(LOSS, '            Some(mark) if mark.epoch == 0 => {\n', '            Some(mark) if false && mark.epoch == 0 => {\n')],
        [(CTL_UNITS, ['that_nothing_is_lost_is_said_only_of_a_log_that_was_compared'])],
    ),
    (
        'a boundary above the mark was not compared',
        [(LOSS, '        mark.filter(|mark| mark.offset >= self.mark().offset)\n', '        mark.filter(|mark| mark.offset >= self.mark().offset || true)\n')],
        [(CTL_UNITS, ['that_nothing_is_lost_is_said_only_of_a_log_that_was_compared'])],
    ),
    (
        'who did not answer is said beside a holder',
        [(LOSS, '        [vec![why], self.unheard_lines()].concat().join(". ")\n', '        why\n')],
        [(CTL_UNITS, ['who_did_not_answer_is_said_beside_a_replica_that_holds_the_mark', 'no_loss_is_offered_while_the_named_replica_does_not_answer'])],
    ),
    (
        'no loss is offered while the named replica does not answer',
        [(LOSS, '            Some((_, Ok(_))) => None,\n', '            Some((_, _)) => None,\n'), (LOSS, '            Some((_, Err(error))) => Some(self', '            Some((_, Err(error))) if error.is_empty() => Some(self')],
        [(CTL_UNITS, ['no_loss_is_offered_while_the_named_replica_does_not_answer']), (CTL, ['no_loss_is_accepted_for_a_replica_that_does_not_answer'])],
    ),
    (
        'an election is not taken for a clock that is wrong',
        [(LOSS, '    if epoch != was.fencing_epoch {\n', '    if false && epoch != was.fencing_epoch {\n')],
        [(CTL_UNITS, ['a_renewal_and_an_election_are_told_apart']), (CTL, ['an_election_meanwhile_is_not_taken_for_a_wrong_clock'])],
    ),
    (
        'a statement is replaced only by its name',
        [(LOSS, '        Ok(Some(live)) if replaces != Some(live.attestation_id) => Some(', '        Ok(Some(live)) if false && replaces != Some(live.attestation_id) => Some(')],
        [(CTL_UNITS, ['a_statement_is_replaced_only_if_it_is_named']), (CTL, ['a_statement_of_somebody_else_is_replaced_only_by_its_name'])],
    ),
    (
        'a statement that could not be read is not replaced',
        [(LOSS, '        Err(error) => Some(format!(\n            "whether somebody', '        Err(error) if error.is_empty() => Some(format!(\n            "whether somebody'), (LOSS, '        )),\n        Ok(_) => None,\n', '        )),\n        _ => None,\n')],
        [(CTL_UNITS, ['a_statement_is_replaced_only_if_it_is_named'])],
    ),
    (
        'the printed command names what it replaces and its deadline',
        [(LOSS, '        if let Some(replaces) = self.replaces() {\n', '        if let Some(replaces) = self.replaces().filter(|_| false) {\n'), (LOSS, '        if timeout_seconds != ASKED_FOR_SECONDS {\n', '        if false && timeout_seconds != ASKED_FOR_SECONDS {\n')],
        [(CTL_UNITS, ['the_printed_command_is_the_one_that_was_made'])],
    ),
    (
        'the audit record says what was replaced',
        [(CLI, '            event = event.param(name, value);\n        }\n        for (name, value) in noted.before {\n', '            let _ = (name, value);\n        }\n        for (name, value) in noted.before {\n')],
        [(CTL, ['a_statement_of_somebody_else_is_replaced_only_by_its_name'])],
    ),
    (
        'the clock of an acceptance is checked',
        [(COMMAND, '            MetadataCommand::AcceptLostRecords { env, .. } => (env, MAX_LEASE_DURATION_MS),\n', '')],
        [(LIB, ['only_a_command_that_is_judged_by_its_time_has_a_clock_skew_to_check']), (CTL, ['a_loss_is_not_accepted_by_a_clock_that_is_wrong'])],
    ),
    (
        "the refusal names the clock of the operator's machine",
        [(CONSENSUS, '                    true => ConsensusError::AcceptanceClockSkew { skew_ms, bound_ms },\n                    false => ConsensusError::ClockSkew { skew_ms, bound_ms },\n', '                    true | false => ConsensusError::ClockSkew { skew_ms, bound_ms },\n')],
        [(CTL, ['a_loss_is_not_accepted_by_a_clock_that_is_wrong'])],
    ),
    (
        'a script sees that a statement could not be read',
        [(LOSS, 'serde_json::json!(self.live.as_ref().err())', 'serde_json::json!(self.live.as_ref().err().filter(|_| false))'), (LOSS, '            "expires_at_ms": holder.lease.expires_at_ms,\n', '')],
        [(CTL_UNITS, ['a_script_sees_what_is_not_known'])],
    ),
    (
        'a refusal under a given id may be an old one',
        [(LOSS, '    match given.filter(|_| error == crate::meta_tools::REJECTED) {\n', '    match given.filter(|_| false && error == crate::meta_tools::REJECTED) {\n')],
        [(CTL_UNITS, ['a_refusal_under_a_given_id_may_be_an_old_one'])],
    ),
    (
        'records up to a boundary alone may not have been acknowledged',
        [(LOSS, '            Some(_) => ("acknowledged record(s)", ""),\n            None =>', '            _ if true => ("acknowledged record(s)", ""),\n            _ =>')],
        [(CTL_UNITS, ['records_up_to_a_boundary_alone_may_not_have_been_acknowledged'])],
    ),
    (
        'a replica that keeps an acceptance from being used is named',
        [(LOSS, '        others.extend(keeping);\n', '        drop(keeping);\n')],
        [(CTL_UNITS, [NEEDS_NONE, 'a_replica_that_keeps_an_acceptance_from_being_used_is_named'])],
    ),
    (
        'an accepted loss is not used beside a replica that may have the records',
        [(AGENT, '                            if !holders.is_empty() {\n', '                            if false && !holders.is_empty() {\n')],
        [(NODE, ['an_accepted_loss_is_not_used_while_a_replica_has_the_records', 'an_accepted_loss_leaves_the_last_copy_beside_a_candidate_of_the_same_epoch', 'an_accepted_loss_leaves_the_last_copy_beside_a_candidate_of_a_newer_epoch', ANOTHER_RECORD, ATTESTED_LOG])],
    ),
    (
        'one that refused the fence is asked for what it holds',
        [(RECORDED, '        if is_one_missing {\n', '        if false && is_one_missing {\n')],
        [(NODE, ['an_accepted_loss_is_not_used_while_a_replica_has_the_records'])],
    ),
    (
        'a replica without a readable history may have the records',
        [(RECORDED, '        end >= needed && !shows_another\n', '        end >= needed && !shows_another && !history.is_empty()\n')],
        [(NODE, [ANOTHER_RECORD, ATTESTED_LOG])],
    ),
    (
        'one whose history does not reach the mark may have them too',
        [(RECORDED, 'Some(Standing::AnotherRecord(Disagreement { own: Some(_), .. }))\n', 'Some(Standing::AnotherRecord(Disagreement { .. }))\n')],
        [(NODE, [ANOTHER_RECORD])],
    ),
    (
        'a look at the replicas sees who has the records',
        [(AGENT, '!(accepts_a_loss && !self.peeked_holders(&replicas).is_empty())', '!(accepts_a_loss && !self.peeked_holders(&replicas).is_empty() && false)')],
        [(NODE, ['an_accepted_loss_is_not_used_while_a_replica_has_the_records'])],
    ),
    (
        'and it is foreseen that the acceptance is not used',
        [(RECORDED, '            true => Word::IsHeldBack,\n', '            true => Word::Helps,\n')],
        [(NODE, ['an_accepted_loss_is_not_used_while_a_replica_has_the_records'])],
    ),
    (
        'the model lets an acceptance yield as well',
        [("crates/vtop-meta/src/positions/model.rs", '        if rules.acceptance_yields_to_a_holder && !has_them && beside_a_holder {\n', '        if false && rules.acceptance_yields_to_a_holder && !has_them && beside_a_holder {\n')],
        [(LIB, ['an_accepted_loss_takes_nothing_from_a_replica_with_the_acknowledged_records'])],
    ),
    (
        'a look goes by what is on the disk',
        [(AGENT, '                    let next_offset = end_on_disk(status.next_offset, newest_start);\n', '                    let next_offset = end_on_disk(status.next_offset, newest_start.filter(|_| false));\n')],
        [(NODE, ['the_real_probe_sees_records_that_a_replica_keeps_in_dispute'])],
    ),
    (
        'a campaign goes by what is on the disk',
        [(AGENT, '                            last.map(|last| last.start_offset),\n', '                            last.map(|last| last.start_offset).filter(|_| false),\n')],
        [(NODE, ['the_real_probe_sees_records_that_a_replica_keeps_in_dispute'])],
    ),
    (
        'a plain attestation helps where nothing is known to be missing',
        [(RECORDED, '(live.accepted_mark.is_some() || lacks_nothing)\n', '(live.accepted_mark.is_some() || lacks_nothing && false)\n')],
        [(NODE, ['a_plain_attestation_helps_as_soon_as_a_longer_replica_is_gone', 'an_attested_copy_leads_as_soon_as_a_longer_replica_is_gone'])],
    ),
    (
        'a plain attestation ends the look at this node alone, too',
        [(AGENT, '                    && makes_up(own_end)\n', '                    && live.as_ref().is_some_and(|live| live.accepted_mark.is_some())\n')],
        [(NODE, ['an_attested_copy_leads_as_soon_as_a_longer_replica_is_gone'])],
    ),
    (
        'a longer replica does not end a look',
        [(AGENT, '                && !is_longer\n', '                && (!is_longer || true)\n')],
        [(NODE, ['a_longer_replica_is_no_reason_to_campaign'])],
    ),
    (
        'a longer replica is marked as no vote',
        [(AGENT, '            answer.provable &= !holds_more(answer);\n', '            answer.provable &= !holds_more(answer) || true;\n')],
        [(NODE, ['a_longer_replica_is_no_reason_to_campaign'])],
    ),
    (
        'an older floor does not outlive an accepted loss',
        [(RECORDED, '                    self.published_floor = Some(boundary).max(recorded.mark());\n', '                    self.published_floor = self.published_floor.max(Some(boundary));\n')],
        [(NODE, ['an_older_floor_does_not_outlive_an_accepted_loss'])],
    ),
    (
        'the chain is read back to a promotion that published',
        [(AGENT, '            if from == 1 || outcomes', '            if from >= 1 || outcomes')],
        [(NODE, ['a_floor_scan_longer_than_a_round_resumes_where_it_stopped'])],
    ),
    (
        'a boundary further back holds the history back',
        [(RECORDED, '            LastBoundary::FurtherBack => return false,\n', '            LastBoundary::FurtherBack => None,\n')],
        [(NODE, ['a_boundary_that_was_not_found_holds_the_history_back'])],
    ),
    (
        'a renewal says that the clock is ahead',
        [(LOSS, '    if is_later.is_some_and(|(now, was)| now > was) {\n', '    if false && is_later.is_some_and(|(now, was)| now > was) {\n')],
        [(CTL_UNITS, ['a_renewal_and_an_election_are_told_apart']), (CTL, ['a_short_lease_is_seen_to_be_renewed_by_a_clock_that_is_a_little_ahead'])],
    ),
]


def apply(edits):
    """Apply `edits` and return the sources as they were."""
    before = {}
    for path, old, new in edits:
        text = Path(path).read_text()
        before.setdefault(path, text)
        found = text.count(old)
        if found != 1:
            restore(before)
            raise SystemExit(f"{path}: found {found} times, wanted once:\n{old}")
        Path(path).write_text(text.replace(old, new))
    return before


def restore(before):
    for path, text in before.items():
        Path(path).write_text(text)


def cargo(target, *args):
    command = ["cargo", "test", "--locked", *target, *args]
    return subprocess.run(
        command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=1500
    )


def prove(name, edits, runs):
    """What is wrong with the proof, or nothing."""
    wrong = []
    before = apply(edits)
    try:
        for target, tests in runs:
            built = cargo(target, "--no-run")
            if built.returncode != 0:
                print(built.stdout[-6000:])
                wrong.append(f"{name}: does not build")
                continue
            for test in tests:
                ran = cargo(target, "--", test)
                failed = re.search(rf"^test \S*{test} \.\.\. FAILED$", ran.stdout, re.M)
                # The test's own, or else the last one: a test may make a thread or a
                # sync panic on purpose, and its threads may panic after it.
                own = rf"thread '\S*{test}'.* panicked at .*(?:\n.*){{0,4}}"
                reasons = re.findall(own, ran.stdout) or re.findall(
                    r"panicked at .*(?:\n.*){0,4}", ran.stdout
                )
                print(f"  {test}: {'red' if failed else 'NOT RED'}")
                if failed:
                    print("    " + (reasons[-1] if reasons else "").replace("\n", "\n    "))
                else:
                    print(ran.stdout[-3000:])
                    wrong.append(f"{name}: {test} did not fail")
    finally:
        restore(before)
    return wrong


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--shard", default="0/1")
    parser.add_argument("--only", default="", help="the entries that tests of these names guard, with commas")
    args = parser.parse_args()
    if args.check:
        for name, edits, _ in ENTRIES:
            restore(apply(edits))
        print(f"{len(ENTRIES)} entries apply")
        return
    index, count = (int(part) for part in args.shard.split("/"))
    wrong = []
    chosen = [e for e in ENTRIES if any(name in str(e[2]) for name in args.only.split(","))]
    if not chosen:
        sys.exit(f"no entry has a test like {args.only}")
    # A test that fails on the unchanged tree proves nothing when it fails again.
    wanted = {(tuple(t), test) for _, _, runs in chosen[index::count] for t, tests in runs for test in tests}
    for target, test in sorted(wanted):
        ran = cargo(list(target), "--", test)
        if ran.returncode != 0 or not re.search(r" [1-9]\d* passed", ran.stdout):
            print(ran.stdout[-3000:])
            wrong.append(f"{test} does not pass with the handling")
    print(f"{len(wanted)} tests were run with the handling", flush=True)
    for name, edits, runs in chosen[index::count]:
        print(f"== without: {name}", flush=True)
        wrong += prove(name, edits, runs)
        sys.stdout.flush()
    for problem in wrong:
        print(f"::error::{problem}")
    sys.exit(1 if wrong else 0)


if __name__ == "__main__":
    main()
