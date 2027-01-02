//! The renewal that also tells metadata how far each replica of the range got
//! (from v0.14.0, feature level 12). [`vtop_meta::positions`] says what for, and
//! [`vtop_broker::confirmed_positions`] what is in it.
//!
//! The lease comes first. Whatever metadata has against a report, the same round
//! renews without one, with a single exception: metadata says that this node's log
//! ends below records that a majority confirmed. The records are still on another
//! replica then, and every record written here would take the place of one.
//!
//! # When a renewal carries a report
//!
//! Only for a leader that serves, which is one whose promotion metadata has. A
//! holder that only keeps its epoch while it waits for a quorum has shown nobody
//! that its log is the range's. Only for a range with followers. The single replica
//! of a range does look at a mark before it serves (`super::recorded`), and would be
//! held to one of its own: a node that is put back from a backup on purpose could then
//! not serve. Nobody else has what it lost, so it says nothing.

use super::{
    duration_ms, moment, warn_due, LeaseAgent, LeaseRequest, LeaseState, Moment,
    LEASE_REQUESTS_MADE_AGAIN,
};
use std::time::Duration;
use uuid::Uuid;
use vtop_broker::lease_term::LeaseExpiry;
use vtop_meta::command::CommandEnvelope;
use vtop_meta::transport::{refuses_replica_positions, TransportError};
use vtop_meta::{AdminProposeResponse, MetadataCommand, MetadataError, MetadataResponse};

/// For how long no report is sent after metadata refused to take one, and renewed
/// the lease without it. As below the
/// feature level: every report costs a request there that only says so again. It is
/// also how long a leader takes to notice that the level was raised.
pub(super) const NOT_TAKEN_PAUSE: Duration = Duration::from_secs(5 * 60);

/// What became of a renewal that metadata answered.
#[derive(Clone, Copy, Debug)]
pub(super) enum Renewal {
    Until(LeaseExpiry),
    /// The lease is not this node's any more.
    Refused,
    /// This node's log ends at `held`, and a majority confirmed records up to
    /// `confirmed`.
    RecordsMissing {
        held: u64,
        confirmed: u64,
    },
}

/// How many reports in a row may fail, without a word on whether metadata takes
/// any, before no follower waits for one any more.
const MOST_FAILED_REPORTS: u32 = 3;

/// When the next report under a grant may go, and what became of the last ones.
#[derive(Debug, Default)]
pub(super) struct Reports {
    fencing_epoch: u64,
    paused_until: Option<tokio::time::Instant>,
    /// Since the last one that metadata took.
    failed_in_a_row: u32,
    not_taken: Option<NotTaken>,
}

/// Why metadata did not take a report. What follows is decided when the lease was
/// renewed without it. Until then the lease may be what metadata refused.
#[derive(Debug)]
enum NotTaken {
    BelowTheLevel,
    Refused(String),
    Failed(String),
}

impl Reports {
    fn are_due(&self) -> bool {
        self.paused_until
            .is_none_or(|until| tokio::time::Instant::now() >= until)
    }

    fn pause(&mut self, length: Duration) {
        self.paused_until = Some(tokio::time::Instant::now() + length);
    }

    fn failed(&mut self, why: String, renew_interval: Duration) {
        self.failed_in_a_row = self.failed_in_a_row.saturating_add(1);
        self.not_taken = Some(NotTaken::Failed(why));
        self.pause(renew_interval);
    }
}

impl LeaseAgent {
    /// Renew the lease of a leader that serves, and report its replicas' positions
    /// with it where metadata takes them.
    pub(super) async fn renew_and_report(&mut self, fencing_epoch: u64) -> Result<Renewal, String> {
        if self.reports.fencing_epoch != fencing_epoch {
            self.reports = Reports {
                fencing_epoch,
                ..Reports::default()
            };
        }
        if let Some(answer) = self.report_positions(fencing_epoch).await? {
            return Ok(answer);
        }
        let Some(renewed_until) = self.renew(fencing_epoch).await? else {
            return Ok(Renewal::Refused);
        };
        self.renewed_without_a_report(fencing_epoch);
        Ok(Renewal::Until(renewed_until))
    }

    /// How long after a promotion the lease is renewed first. What the replicas
    /// confirm before that is known to them alone, so a range with followers does
    /// not wait for an ordinary renewal.
    pub(super) fn first_renewal_after(&self) -> Duration {
        let has_followers =
            (self.promoter.probe.as_ref()).is_some_and(|probe| probe.replication_factor() > 1);
        match has_followers {
            true => self.config.poll_interval.min(self.config.renew_interval),
            false => self.config.renew_interval,
        }
    }

    /// The lease is this node's, so what metadata had against the last report is
    /// about the report.
    fn renewed_without_a_report(&mut self, fencing_epoch: u64) {
        let (is_new, reason) = match self.reports.not_taken.take() {
            None => return,
            // As it should be until the operator raises it.
            Some(NotTaken::BelowTheLevel) => (false, String::new()),
            Some(NotTaken::Refused(reason)) => (true, reason),
            Some(NotTaken::Failed(reason)) => {
                if self.reports.failed_in_a_row < MOST_FAILED_REPORTS {
                    tracing::debug!(
                        range = %self.range_uuid,
                        fencing_epoch,
                        %reason,
                        "a report of the replicas' positions failed; renewed without it"
                    );
                    return;
                }
                (true, reason)
            }
        };
        self.reports.pause(NOT_TAKEN_PAUSE);
        // A follower that lost records would wait for a report that may never be
        // taken, and with another one down the range has no majority meanwhile.
        if let Some(probe) = &self.promoter.probe {
            probe.positions_reported(fencing_epoch, None);
        }
        if is_new && warn_due(&format!("positions-not-taken-{}", self.range_uuid)) {
            tracing::warn!(
                range = %self.range_uuid,
                fencing_epoch,
                %reason,
                next_report_in = ?NOT_TAKEN_PAUSE,
                "metadata does not take the replicas' positions, and renews the lease without \
                 them. Until it takes them, a follower that lost records is filled again without \
                 metadata knowing what it had confirmed"
            );
        }
    }

    /// `None` when the lease has still to be renewed without a report.
    async fn report_positions(&mut self, fencing_epoch: u64) -> Result<Option<Renewal>, String> {
        let probe = match &self.promoter.probe {
            Some(probe) if self.reports.are_due() => std::sync::Arc::clone(probe),
            _ => return Ok(None),
        };
        let Some(report) = probe.positions_to_report(fencing_epoch) else {
            return Ok(None);
        };
        let lease_duration_ms = duration_ms(self.config.lease_duration)?;
        let answer = self
            .ask_for_the_lease("propose renew with positions", Some(fencing_epoch), |env| {
                MetadataCommand::RenewRangeLeaseWithPositions {
                    env,
                    topic_uuid: self.topic_uuid,
                    range_uuid: self.range_uuid,
                    holder_node_uuid: self.node_uuid,
                    expected_fencing_epoch: fencing_epoch,
                    lease_duration_ms,
                    holder_log_end: report.log_end,
                    mark: report.mark,
                    followers: report.followers.clone(),
                }
            })
            .await;
        let answer = match answer {
            Ok(answer) => answer,
            Err(no_answer) => {
                // It has used this round up. The next one is for the lease alone.
                let pause = self.config.renew_interval;
                self.reports.failed(no_answer.clone(), pause);
                return Err(no_answer);
            }
        };
        // Only the answer to the newest request is read, so records that are missing
        // here are not those of a request that came late.
        let not_taken = match answer {
            Ok((response, made)) => match response.response {
                MetadataResponse::LeaseGranted { .. } => {
                    self.reports = Reports {
                        fencing_epoch,
                        ..Reports::default()
                    };
                    probe.positions_reported(fencing_epoch, Some(&report));
                    return Ok(Some(Renewal::Until(self.granted(fencing_epoch, made))));
                }
                MetadataResponse::Rejected(MetadataError::RecordsMissing { held, confirmed }) => {
                    return Ok(Some(Renewal::RecordsMissing { held, confirmed }));
                }
                MetadataResponse::Rejected(error) => NotTaken::Refused(error.to_string()),
                other => NotTaken::Refused(format!("unexpected answer {other:?}")),
            },
            Err(error) if refuses_replica_positions(&error) => NotTaken::BelowTheLevel,
            Err(error) => {
                let pause = self.config.renew_interval;
                self.reports.failed(error.to_string(), pause);
                return Ok(None);
            }
        };
        self.reports.not_taken = Some(not_taken);
        Ok(None)
    }

    /// Metadata refused to renew the lease, because this node's log ends below
    /// records that were acknowledged. Serve nothing more, hand the range back, and
    /// let a replica that has them go first.
    pub(super) async fn stand_down_for_missing_records(
        &mut self,
        fencing_epoch: u64,
        held: u64,
        confirmed: u64,
    ) {
        self.promoter.lost(fencing_epoch);
        self.release().await;
        // As after any other epoch that this node cannot serve: see `run`.
        self.stood_down_latched = true;
        self.state = LeaseState::NotHeld;
        self.held_until = None;
        self.campaign_hold_off_rounds = self.stand_aside_rounds();
        tracing::error!(
            range = %self.range_uuid,
            fencing_epoch,
            held,
            confirmed,
            "this leader's log ends at offset {held}, and a majority confirmed records up to \
             offset {confirmed}: its disk is an older copy, or lost what it had synced. It has \
             stopped serving the range and handed the lease back, so that a replica that holds \
             those records leads. Keep every replica's directory, and see \
             docs/operate/lost-replica-disk.md"
        );
    }

    /// Ask for the lease with `request`, which gets its own time and id.
    ///
    /// The leader refuses a request that is too old, and waiting for a voter
    /// that hangs makes it so; then a new one is made at once, within the same
    /// budget (#727). The first may still be applied later, and changes
    /// nothing then: a renewal never moves a deadline back or an epoch
    /// forward, and of two grants for one range generation metadata takes one.
    /// If that is the first, this returns the refusal of the second, and the
    /// next round reads this node as the holder, which answers the first
    /// ([`super::UnansweredRequests`]).
    ///
    /// The answer comes with the moment its request was made. A lease counts
    /// from there, however late the answer is read. The outer error is for no
    /// answer at all.
    pub(super) async fn ask_for_the_lease(
        &self,
        what: &str,
        renews: Option<u64>,
        request: impl Fn(CommandEnvelope) -> MetadataCommand,
    ) -> Result<Result<(AdminProposeResponse, Moment), TransportError>, String> {
        let lease_ms = super::lease_ms(self.config.lease_duration);
        let make = || {
            let made = moment();
            self.unanswered()
                .sends(LeaseRequest { renews, made }, lease_ms);
            let env = CommandEnvelope {
                request_id: Uuid::new_v4(),
                issued_at_ms: made.wall_ms,
            };
            (request(env), made)
        };
        self.bounded(what, async {
            for _ in 0..LEASE_REQUESTS_MADE_AGAIN {
                let (command, made) = make();
                match self.admin.propose(command).await {
                    Err(TransportError::TooLate(_)) => {}
                    answer => return Ok(answer.map(|answer| (answer, made))),
                }
            }
            let (command, made) = make();
            let answer = self.admin.propose(command).await;
            Ok::<_, std::convert::Infallible>(answer.map(|answer| (answer, made)))
        })
        .await
    }
}
