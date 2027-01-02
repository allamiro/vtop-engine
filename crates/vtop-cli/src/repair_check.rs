//! What metadata records about a range, held against the source of a
//! `vtopctl node repair` (#727).
//!
//! The leader checks the epoch of a repair against its own view, and a leader
//! that was just deposed can still serve a copy at its old epoch. Only
//! metadata knows better, so with `--meta-config` the repair asks it twice:
//! before anything is copied, whether the source is the leader at that epoch,
//! and before the epoch history is installed, whether it still is, and whether
//! the history fits the epochs and boundaries metadata recorded.
//!
//! "Metadata says no" and "metadata could not be asked" are told apart, because
//! the remedies are opposite: a copy that metadata contradicts is removed, and
//! one that nobody could judge is kept and finished later.

use crate::meta_tools::{
    connect, cross_check_epoch_vectors, load_admin_config, read_chain_consistently, EpochFinding,
};
use std::future::Future;
use std::path::Path;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;
use vtop_meta::transport::{wire, AdminTransitionView, TransportError};
use vtop_meta::{AdminClient, AdminReadRangeLeaseResponse, PromotionOutcome, TransitionOutcome};
use vtop_protocol::ReplicaEpochStart;

/// How many transitions one page of the chain read asks for.
const PAGE: u16 = 256;

/// How long to wait before metadata is asked again. An election of its leader
/// takes a few seconds.
const RETRY_PAUSE: Duration = Duration::from_secs(1);

/// What [`MetadataCheck::ask`] ends with when no metadata node it asked knows
/// the read of the range's epochs. Waiting does not change that.
pub(crate) const TOO_OLD: &str =
    "the metadata node that answered is older than this vtopctl and does not \
                       serve a range's epochs";

/// Why a check did not pass.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// Metadata was not reached, or gave no answer that could be judged. It
    /// says nothing about the copy.
    NotAsked(String),
    /// Metadata answers, and predates what is asked of it.
    TooOld,
    /// Metadata records something else.
    Contradicted(String),
}

/// What became of the check, for the audit record.
#[derive(Clone, Copy)]
pub(crate) enum Checked {
    NotAsked,
    /// Only the first check was made, and passed.
    Source,
    Passed,
    Refused,
}

impl Checked {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::NotAsked => "not_answered",
            Self::Source => "source_only",
            Self::Passed => "passed",
            Self::Refused => "refused",
        }
    }
}

pub(crate) struct MetadataCheck {
    client: AdminClient,
    topic_uuid: Uuid,
    range_uuid: Uuid,
    /// Bounds each of the two checks, with its retries.
    timeout: Duration,
    checked: Mutex<Checked>,
}

impl MetadataCheck {
    pub(crate) fn new(
        meta_config: &Path,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        timeout: Duration,
    ) -> Result<Self, String> {
        Ok(Self {
            client: connect(&load_admin_config(meta_config)?)?,
            topic_uuid,
            range_uuid,
            timeout,
            checked: Mutex::new(Checked::NotAsked),
        })
    }

    pub(crate) fn checked(&self) -> Checked {
        *self.checked.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether `from` is the range's leader at `fencing_epoch`.
    pub(crate) async fn grant(&self, from: Uuid, fencing_epoch: u64) -> Result<(), Refusal> {
        let lease = self.ask(move || self.lease()).await;
        self.conclude(Checked::Source, lease, |lease| {
            judge_grant(&lease, self.range_uuid, from, fencing_epoch)
        })
    }

    /// Whether the copied prefix and the history fetched with it are the
    /// range's. The lease is read after the chain, and judged first: epochs
    /// only rise, so the same grant before and after covers everything read in
    /// between, and a leader deposed meanwhile is told that and no more.
    pub(crate) async fn source(
        &self,
        from: Uuid,
        fencing_epoch: u64,
        history: &[ReplicaEpochStart],
        sealed_tail_end: Option<u64>,
    ) -> Result<(), Refusal> {
        let read = self
            .ask(move || async move { Ok((self.chain().await?, self.lease().await?)) })
            .await;
        self.conclude(Checked::Passed, read, |(chain, lease)| {
            if !ended_at(&lease, fencing_epoch) {
                judge_grant(&lease, self.range_uuid, from, fencing_epoch)?;
            }
            judge_history(&chain, from, history)?;
            judge_reach(&chain, from, sealed_tail_end)
        })
    }

    fn conclude<T>(
        &self,
        passed: Checked,
        answer: Result<T, String>,
        judge: impl FnOnce(T) -> Result<(), String>,
    ) -> Result<(), Refusal> {
        let (checked, result) = match answer.map(judge) {
            Err(error) if error == TOO_OLD => (Checked::NotAsked, Err(Refusal::TooOld)),
            Err(error) => (Checked::NotAsked, Err(Refusal::NotAsked(error))),
            Ok(Err(why)) => (Checked::Refused, Err(Refusal::Contradicted(why))),
            Ok(Ok(())) => (passed, Ok(())),
        };
        *self.checked.lock().unwrap_or_else(PoisonError::into_inner) = checked;
        result
    }

    /// Ask until metadata answers or the time is up. One attempt gets a third
    /// of it, so an endpoint that accepts and never answers leaves time to ask
    /// another.
    async fn ask<T, F, Fut>(&self, read: F) -> Result<T, String>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, String>>,
    {
        let deadline = Instant::now() + self.timeout;
        let attempt = (self.timeout / 3).max(RETRY_PAUSE);
        loop {
            let until = deadline.min(Instant::now() + attempt);
            let error = match tokio::time::timeout_at(until, read()).await {
                Ok(Ok(answer)) => return Ok(answer),
                Ok(Err(error)) => {
                    // During an upgrade another node may know the read.
                    if error == TOO_OLD {
                        self.client.prefer_next_candidate();
                    }
                    error
                }
                Err(_) => {
                    self.client.prefer_next_candidate();
                    format!(
                        "no answer within {attempt:?} (a higher --timeout-seconds waits longer)"
                    )
                }
            };
            if Instant::now() + RETRY_PAUSE >= deadline {
                return Err(error);
            }
            tokio::time::sleep(RETRY_PAUSE).await;
        }
    }

    async fn lease(&self) -> Result<AdminReadRangeLeaseResponse, String> {
        self.client
            .read_range_lease(self.topic_uuid, self.range_uuid)
            .await
            .map_err(|error| format!("read the range's lease: {error}"))
    }

    async fn chain(&self) -> Result<Vec<AdminTransitionView>, String> {
        let (client, topic_uuid, range_uuid) = (&self.client, self.topic_uuid, self.range_uuid);
        let read = read_chain_consistently(
            move |next_from, limit| async move {
                client
                    .read_range_transitions(topic_uuid, range_uuid, next_from, limit)
                    .await
                    .map_err(|error| {
                        if predates_transitions_read(&error) {
                            TOO_OLD.to_owned()
                        } else {
                            error.to_string()
                        }
                    })
            },
            1,
            PAGE,
        )
        .await
        .map_err(|error| {
            if error == TOO_OLD {
                error
            } else {
                format!("read the range's epochs: {error}")
            }
        })?;
        Ok(read.map(|(chain, _)| chain).unwrap_or_default())
    }
}

/// Whether `error` is a metadata node refusing a request kind it does not know.
fn predates_transitions_read(error: &TransportError) -> bool {
    let unknown = TransportError::UnexpectedKind(wire::KIND_ADMIN_READ_RANGE_TRANSITIONS_REQ);
    matches!(error, TransportError::Protocol(message) if *message == unknown.to_string())
}

/// Whether the lease of `fencing_epoch` ended and nobody was granted the range
/// since: an orderly stop releases it, and recording a replica set clears it.
/// The leader of that epoch is then still the last one, so this says nothing
/// against a copy that it served and vouched for at that epoch. Before a copy
/// there is no such leader to copy from.
fn ended_at(lease: &AdminReadRangeLeaseResponse, fencing_epoch: u64) -> bool {
    lease.found && lease.lease.is_none() && lease.fencing_epoch == fencing_epoch
}

fn judge_grant(
    lease: &AdminReadRangeLeaseResponse,
    range_uuid: Uuid,
    from: Uuid,
    fencing_epoch: u64,
) -> Result<(), String> {
    if !lease.found {
        return Err(format!(
            "metadata has no range {range_uuid} under that topic: check --topic, and range_id in \
             the node client config"
        ));
    }
    let current = lease.fencing_epoch;
    let Some(holder) = lease.lease.map(|lease| lease.holder_node_uuid) else {
        return Err(format!(
            "metadata records no leader for the range now (its newest epoch is {current}), and \
             only a leader has every acknowledged record. Wait until a replica leads, then repair \
             from it at its epoch"
        ));
    };
    if holder == from && current == fencing_epoch {
        return Ok(());
    }
    Err(format!(
        "metadata records {holder} as the range's leader at epoch {current}, and this repair names \
         {from} at epoch {fencing_epoch}. A copy from a replica that no longer leads can lack \
         acknowledged records. Repair with --from {holder} --fencing-epoch {current}"
    ))
}

/// The history by the rule `vtopctl meta transitions --replicas` audits it
/// with, so a run of old epochs that metadata folded into one record is
/// accepted for each epoch it covers.
fn judge_history(
    chain: &[AdminTransitionView],
    from: Uuid,
    history: &[ReplicaEpochStart],
) -> Result<(), String> {
    // A range older than the transition records has epochs that none explains.
    let Some(first) = chain.first() else {
        return Ok(());
    };
    let vector = (from, String::new(), Ok(history.to_vec()));
    let check = cross_check_epoch_vectors(chain, first.epoch_from + 1, &[vector]);
    let findings: Vec<String> = check
        .replicas
        .iter()
        .flat_map(|replica| &replica.findings)
        .map(|finding| match finding {
            EpochFinding::StrayEpoch {
                epoch,
                start_offset,
            } => format!("it wrote from offset {start_offset} under epoch {epoch}, which metadata never granted"),
            EpochFinding::BelowBoundary {
                epoch,
                start_offset,
                boundary,
            } => format!(
                "it led epoch {epoch} and says its records begin at offset {start_offset}, but the \
                 records below {boundary} were already acknowledged under earlier epochs"
            ),
        })
        .collect();
    if findings.is_empty() {
        return Ok(());
    }
    Err(format!(
        "the epoch history of {from} does not fit what metadata records for the range: {}. A \
         replica built from it could not be told apart from the others correctly. Do not repair \
         any replica from {from}: docs/operate/lost-replica-disk.md, \"The leader's epoch history \
         is refused\", says how to find the cause and which replica to repair from",
        findings.join("; ")
    ))
}

/// A sealed tail is the source's whole log, which has to reach every boundary
/// a promotion proved. An attested promotion (#636) starts over at its own.
fn judge_reach(
    chain: &[AdminTransitionView],
    from: Uuid,
    sealed_tail_end: Option<u64>,
) -> Result<(), String> {
    let mut proved: Option<(u64, u64)> = None;
    for view in chain {
        let TransitionOutcome::Reported {
            outcome:
                PromotionOutcome::Established {
                    boundary_offset: Some(boundary),
                    attestation,
                    ..
                },
            ..
        } = &view.outcome
        else {
            continue;
        };
        if attestation.is_some() || proved.is_none_or(|(_, highest)| *boundary > highest) {
            proved = Some((view.epoch_to, *boundary));
        }
    }
    match (proved, sealed_tail_end) {
        (Some((epoch, boundary)), Some(end)) if end < boundary => Err(format!(
            "the log of {from} ends at offset {end}, but metadata recorded at epoch {epoch} that \
             the range had acknowledged every record below {boundary}. {from} lacks {} of them, so \
             a replica built from it would too. Do not repair from it, and see \
             docs/operate/lost-replica-disk.md",
            boundary - end
        )),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vtop_meta::transport::AdminLeaseView;
    use vtop_meta::{GrantKind, PromotionAttestation};

    const A: Uuid = Uuid::from_u128(1);
    const B: Uuid = Uuid::from_u128(2);
    const RANGE: Uuid = Uuid::from_u128(3);

    fn lease(holder: Option<Uuid>, epoch: u64) -> AdminReadRangeLeaseResponse {
        AdminReadRangeLeaseResponse {
            found: true,
            range_generation: 7,
            fencing_epoch: epoch,
            lease: holder.map(|holder_node_uuid| AdminLeaseView {
                holder_node_uuid,
                fencing_epoch: epoch,
                expires_at_ms: Some(1),
            }),
            read_at_applied_index: 9,
        }
    }

    #[test]
    fn only_the_recorded_leader_at_its_epoch_is_a_source() {
        assert_eq!(judge_grant(&lease(Some(A), 9), RANGE, A, 9), Ok(()));
        // A deposed leader at its old epoch, the leader at an old epoch, and
        // the wrong node at the right one: each is told what to give.
        for (from, epoch) in [(B, 8), (A, 8), (B, 9)] {
            let refusal = judge_grant(&lease(Some(A), 9), RANGE, from, epoch).unwrap_err();
            assert!(
                refusal.contains(&format!("Repair with --from {A} --fencing-epoch 9")),
                "{refusal}"
            );
        }
        let refusal = judge_grant(&lease(None, 9), RANGE, A, 9).unwrap_err();
        assert!(refusal.contains("no leader"), "{refusal}");
        let missing = AdminReadRangeLeaseResponse {
            found: false,
            ..lease(None, 0)
        };
        let refusal = judge_grant(&missing, RANGE, A, 9).unwrap_err();
        assert!(refusal.contains("check --topic"), "{refusal}");
    }

    /// Only the end of the epoch the copy was made at is no contradiction.
    #[test]
    fn a_lease_that_ended_is_told_from_one_that_somebody_else_got() {
        assert!(ended_at(&lease(None, 9), 9));
        assert!(!ended_at(&lease(None, 10), 9));
        assert!(!ended_at(&lease(Some(A), 9), 9));
        assert!(!ended_at(&lease(Some(B), 10), 9));
        let missing = AdminReadRangeLeaseResponse {
            found: false,
            ..lease(None, 9)
        };
        assert!(!ended_at(&missing, 9));
    }

    fn view(epoch_from: u64, epoch_to: u64, outcome: TransitionOutcome) -> AdminTransitionView {
        AdminTransitionView {
            epoch_from,
            epoch_to,
            holder_from: None,
            holder_to: A,
            grant: GrantKind::Election,
            granted_at_ms: 1,
            granted_apply_index: 1,
            outcome,
            mac: None,
        }
    }

    fn led(epoch: u64, boundary: u64, attested: bool) -> AdminTransitionView {
        view(
            epoch - 1,
            epoch,
            TransitionOutcome::Reported {
                outcome: PromotionOutcome::Established {
                    boundary_offset: Some(boundary),
                    sealed_prefix_end: None,
                    quorum: Vec::new(),
                    votes: 2,
                    required: 2,
                    attestation: attested.then(|| PromotionAttestation {
                        attestation_id: Uuid::from_u128(9),
                        replica_node_uuid: A,
                        operator: "operator".to_owned(),
                        attested_at_ms: 1,
                        accepted_mark: None,
                    }),
                },
                reported_at_ms: 1,
                reported_apply_index: 1,
            },
        )
    }

    fn history(entries: &[(u64, u64)]) -> Vec<ReplicaEpochStart> {
        entries
            .iter()
            .map(|&(epoch, start_offset)| ReplicaEpochStart {
                epoch,
                start_offset,
            })
            .collect()
    }

    #[test]
    fn a_history_is_held_to_the_recorded_epochs_and_a_folded_run_covers_its_own() {
        // Epochs 2 to 5,000 were never led and are one record.
        let chain = [
            led(1, 0, false),
            view(1, 5_000, TransitionOutcome::Pending),
            led(5_001, 40, false),
        ];
        for fits in [
            &[(1, 0), (5_001, 40)][..],
            // A replica may have adopted any epoch of the run.
            &[(1, 0), (2, 12), (3_333, 30), (5_000, 40), (5_001, 44)],
            // No history: nothing is installed, which the repair reports.
            &[],
        ] {
            assert_eq!(judge_history(&chain, A, &history(fits)), Ok(()), "{fits:?}");
        }
        let refusal = judge_history(&chain, A, &history(&[(1, 0), (5_002, 50)])).unwrap_err();
        assert!(
            refusal.contains("epoch 5002, which metadata never granted"),
            "{refusal}"
        );
        let refusal = judge_history(&chain, A, &history(&[(1, 0), (5_001, 30)])).unwrap_err();
        assert!(refusal.contains("below 40"), "{refusal}");

        // A chain that begins later says nothing about the epochs before it.
        let old = history(&[(1, 0), (5_001, 40)]);
        assert_eq!(judge_history(&chain[2..], A, &old), Ok(()));
        assert_eq!(judge_history(&[], A, &old), Ok(()));
    }

    #[test]
    fn a_sealed_log_must_reach_the_highest_boundary_metadata_recorded() {
        let chain = [led(1, 0, false), led(2, 100, false), led(3, 100, false)];
        assert_eq!(judge_reach(&chain, A, Some(100)), Ok(()));
        let refusal = judge_reach(&chain, A, Some(60)).unwrap_err();
        assert!(
            refusal.contains("at epoch 2") && refusal.contains("lacks 40 of them"),
            "{refusal}"
        );
        // Without --seal-tail the copy may end anywhere.
        assert_eq!(judge_reach(&chain, A, None), Ok(()));
        // An operator accepted a shorter log.
        let attested = [led(1, 0, false), led(2, 100, false), led(3, 60, true)];
        assert_eq!(judge_reach(&attested, A, Some(60)), Ok(()));
        assert!(judge_reach(&attested, A, Some(59)).is_err());
    }
}
