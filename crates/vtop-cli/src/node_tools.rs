//! `vtopctl node` — operator client for the native data plane (#224).
//!
//! Admin parity with `vtopctl meta`: that command answers "what does the
//! metadata group think", and this one answers "where has each replica's disk
//! actually got to". Both take a small YAML describing an mTLS endpoint; key
//! material stays on disk as PEM paths and is never embedded in the config.
//!
//! # Why this is not just a metrics query
//!
//! The `/metrics` endpoint (#224) reports each node's own view of itself, which
//! is the right shape for dashboards and alerts. It is the wrong shape for an
//! incident, because it requires every node to be scraped and healthy enough to
//! serve HTTP. This command goes replica-to-replica over the replication plane
//! the leader already uses, so it still answers when the observability endpoint
//! is unreachable or was never configured — and it reports the replicas it
//! *could not* reach as findings rather than failing the whole command.

use crate::repair_check::{Checked, MetadataCheck, Refusal};
use clap::{Args, Subcommand};
use serde::Deserialize;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;
use uuid::Uuid;
use vtop_broker::replication::{ReplicaStatusClient, ReplicaTlsMaterial, SegmentTransferClient};
use vtop_log::env::Env;
use vtop_log::{SegmentReceiver, SegmentSet, StartupCatalog};
use vtop_meta::{directory_lock, resolve_endpoint, TlsMaterial};
use vtop_protocol::RangeIdentity;

#[derive(Subcommand, Debug)]
pub enum NodeCommand {
    /// Ask every configured replica for its committed offset and report lag.
    Status {
        #[command(flatten)]
        common: NodeCommonArgs,
        /// Per-replica deadline covering connect, TLS, and the round trip.
        ///
        /// Rejects 0: a zero deadline expires before the connection can be
        /// made, so a perfectly healthy cluster would be reported entirely
        /// unreachable.
        #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..=3600))]
        timeout_seconds: u64,
    },
    /// Rebuild a replica's data directory from a leader's sealed prefix (#301).
    ///
    /// The road back for a replica that fell below the leader's retransmission
    /// window. The leader can only replay what its bounded buffer still holds,
    /// so a follower behind that window cannot catch up through the append path
    /// at any speed — the records it needs are gone from memory. #270 built the
    /// transfer plane for exactly this and nothing invoked it.
    ///
    /// OPERATES ON A STOPPED NODE'S DIRECTORY, deliberately. The receiver
    /// sweeps debris on the grounds that everything it holds is re-fetchable
    /// from the leader, and that reasoning does not hold for a range being
    /// appended to — a mid-roll orphan there is recovery state, not rubbish. So
    /// this refuses a live range rather than racing it, and the workflow is:
    /// stop the replica (or start with an empty disk), repair, start it.
    Repair {
        #[command(flatten)]
        common: NodeCommonArgs,
        /// The replica to pull from. Must be a node that HOLDS the range —
        /// normally the leader, which is the only one obliged to serve a
        /// transfer.
        #[arg(long)]
        from: Uuid,
        /// The data directory to rebuild. Created if absent.
        #[arg(long)]
        into: PathBuf,
        /// Fencing epoch the transfer is requested under. A transfer served by
        /// a deposed leader would repair this replica onto a history the
        /// cluster has already moved past, so the epoch is checked per chunk on
        /// the serving side and must match what metadata granted.
        #[arg(long)]
        fencing_epoch: u64,
        /// Ask the leader to SEAL its active tail first (#306), so the
        /// transferred prefix reaches the leader's position at the seal
        /// rather than wherever the range last happened to roll. Without
        /// this, up to a whole segment bound of records stays behind in a
        /// tail that only the append path can deliver. Fenced like the
        /// transfer itself; sealing early costs one shorter segment.
        #[arg(long)]
        seal_tail: bool,
        /// A `vtopctl meta` admin client YAML. With it, and --topic, the
        /// repair is held to what metadata records for the range, and refused
        /// if --from is not the leader at --fencing-epoch, or if the epoch
        /// history it would install does not fit the recorded epochs and
        /// boundaries (#727). Give it whenever metadata can be reached: a
        /// leader that was just deposed can still serve a copy at its old
        /// epoch, and only metadata knows.
        #[arg(long, requires = "topic")]
        meta_config: Option<PathBuf>,
        /// The range's topic UUID, for --meta-config.
        #[arg(long, requires = "meta_config")]
        topic: Option<Uuid>,
        #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..=3600))]
        timeout_seconds: u64,
    },
    /// LAST RESORT, AFTER RESTORE FROM BACKUP: let a range whose replicas
    /// cannot prove their lineage promote anyway, on the log of the replica
    /// named here (#636).
    ///
    /// A range that holds records while no replica has epoch history
    /// refuses every promotion (`lineage_unproven`), because counting an
    /// answer whose history cannot be compared could expose another
    /// leadership's records or lose acknowledged ones. This records an
    /// attestation in metadata naming the replica whose log becomes
    /// canonical, who attested, and when. Only that replica, at its next
    /// promotion, counts those answers; the promotion records the
    /// attestation in the range's transition chain (`vtopctl meta
    /// transitions`) and uses it up, so a second one needs a new
    /// attestation. Records the named replica does not hold - on any other
    /// replica - may be lost. Repair the other replicas from it afterwards.
    ///
    /// Never automatic and never a configuration default. Needs metadata
    /// feature level 8 and `--i-accept-data-loss`. See
    /// docs/PRODUCTION_HA.md before running it.
    ///
    /// It does not help a replica that metadata knows to lack acknowledged
    /// records (the refusal `below_published`): for that see
    /// `accept-lost-records`.
    PromoteUnproven {
        /// A `vtopctl meta` admin client YAML (endpoint and PEM paths).
        #[arg(long)]
        meta_config: PathBuf,
        /// The range's topic UUID.
        #[arg(long)]
        topic: Uuid,
        /// The range's UUID.
        #[arg(long)]
        range: Uuid,
        /// The replica (registered node UUID) whose log becomes canonical.
        #[arg(long)]
        replica: Uuid,
        /// Who is attesting, recorded with the attestation [default: $USER].
        #[arg(long)]
        operator: Option<String>,
        /// Required: the statement that records not on --replica may be lost.
        #[arg(long)]
        i_accept_data_loss: bool,
        /// The attestation's id [default: a new one, printed on stderr]. A
        /// run that timed out may or may not have been recorded: retry it
        /// with the SAME --request-id, so metadata answers the first one
        /// instead of recording a second.
        #[arg(long)]
        request_id: Option<Uuid>,
    },
    /// LAST RESORT: let a range lead on without acknowledged records that no
    /// replica has any more (from v0.14.0).
    ///
    /// Without --i-accept-data-loss this changes nothing. It shows up to where
    /// the range's records were acknowledged, what each replica once confirmed,
    /// what those in --replicas hold now and what --replica lacks. It prints the
    /// command that accepts exactly that loss.
    ///
    /// A replica that lacks records a majority confirmed never leads, also not
    /// under `promote-unproven` (the refusal `below_published`). So bring back a
    /// replica that holds them first. If their disks are gone for good, copy every
    /// replica's data directory aside, delete no file, and accept the loss for the
    /// replica that lacks the fewest. At its next promotion it leads with what it
    /// has, and the range begins again from there. For that, a majority of the
    /// replicas has to answer and end no higher than it. The others follow it. They
    /// discard records that it does not have, but none that they know to be
    /// acknowledged: a replica with such records does not follow, and has to be
    /// rebuilt from the new leader (`vtopctl node repair --seal-tail`).
    ///
    /// No command is printed, and no loss is accepted, without --replicas, while
    /// the range is led, or while a replica in --replicas holds the mark.
    ///
    /// The loss is accepted for the mark in --accepted-mark only. Metadata
    /// refuses it if more was confirmed since. Needs metadata feature level 12.
    /// See docs/operate/lost-replica-disk.md before running it.
    AcceptLostRecords(crate::accept_lost::AcceptLostArgs),
    /// Change a range's roll thresholds by rolling once (#314).
    ///
    /// A segment's limits live in its header and are carried forward at every
    /// roll, so editing the node's YAML changes nothing for a range that
    /// already exists. This command is the contract for changing them: it
    /// validates the new thresholds under the range's ACTUAL format, seals
    /// the tail, opens a successor under the new limits, and exits. No
    /// existing header is touched — every sealed segment keeps describing
    /// exactly the records it holds — and because the new limits live in the
    /// new tail's header, reopen, adoption, and cross-segment truncation all
    /// carry them without remembering anything.
    ///
    /// OPERATES ON A STOPPED NODE'S DIRECTORY, like `repair`: a roll races a
    /// live appender, and the node reads its thresholds once at open. The
    /// workflow is: stop the node, reconfigure, start it — and update the
    /// node YAML to match, so a LATER recreation from empty starts at the
    /// same limits.
    ReconfigureRange {
        /// The data directory of the stopped node whose range to reconfigure.
        #[arg(long)]
        data_dir: PathBuf,
        /// New per-record ceiling in bytes. Absent thresholds keep the
        /// tail's current value.
        #[arg(long)]
        max_record_bytes: Option<u32>,
        /// New per-group ceiling in bytes. Must fit one framed record; the
        /// frame overhead differs between the v1 and v2 formats and is
        /// checked against the range's actual one.
        #[arg(long)]
        max_group_bytes: Option<u64>,
        /// New per-segment byte ceiling — the roll threshold.
        #[arg(long)]
        max_segment_bytes: Option<u64>,
        /// New per-segment record ceiling.
        #[arg(long)]
        max_segment_records: Option<u64>,
    },
}

#[derive(Args, Debug)]
pub struct NodeCommonArgs {
    /// Path to a node client YAML (range, replicas, and PEM paths).
    #[arg(long)]
    pub config: PathBuf,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RangeConfig {
    topic: String,
    topic_epoch: u64,
    range_id: Uuid,
    range_generation: u64,
}

impl RangeConfig {
    fn identity(&self) -> RangeIdentity {
        RangeIdentity {
            topic: self.topic.clone(),
            topic_epoch: self.topic_epoch,
            range_id: self.range_id,
            range_generation: self.range_generation,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum ReplicaRole {
    Leader,
    #[default]
    Follower,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplicaConfig {
    /// Must equal the CN of the replica's certificate; the connection is
    /// refused otherwise, so a reused address cannot silently answer for
    /// another node.
    node_uuid: Uuid,
    /// `host:port` of the replica's replication listener.
    addr: String,
    server_name: String,
    #[serde(default)]
    role: ReplicaRole,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NodeClientConfig {
    range: RangeConfig,
    /// How the replica plane is dialed (#294): `tls` (the default) or
    /// `plaintext`, matching the range's `replica_transport`. Under
    /// plaintext the PEM paths are not needed and no identity is presented.
    #[serde(default)]
    transport: StatusTransport,
    #[serde(default)]
    ca_cert: Option<PathBuf>,
    #[serde(default)]
    client_cert: Option<PathBuf>,
    #[serde(default)]
    client_key: Option<PathBuf>,
    replicas: Vec<ReplicaConfig>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
enum StatusTransport {
    #[default]
    Tls,
    Plaintext,
}

/// One replica's answer, or why it did not give one.
struct ReplicaReport {
    node_uuid: Uuid,
    addr: String,
    role: ReplicaRole,
    outcome: Result<vtop_protocol::ReplicaStatusResponse, String>,
}

pub(crate) fn load_config(path: &Path) -> Result<NodeClientConfig, String> {
    let text =
        fs::read_to_string(path).map_err(|error| format!("read {}: {error}", path.display()))?;
    let config: NodeClientConfig = serde_yaml::from_str(&text)
        .map_err(|error| format!("parse {}: {error}", path.display()))?;
    if config.replicas.is_empty() {
        return Err(format!("{} lists no replicas", path.display()));
    }
    // One entry per replica (review): a node listed twice would be asked
    // twice, and a set with a repeat would pass for the whole set.
    let mut seen = std::collections::BTreeSet::new();
    for replica in &config.replicas {
        if !seen.insert(replica.node_uuid) {
            return Err(format!(
                "{} lists replica {} more than once; each replica is one entry",
                path.display(),
                replica.node_uuid
            ));
        }
    }
    if config
        .replicas
        .iter()
        .filter(|replica| replica.role == ReplicaRole::Leader)
        .count()
        > 1
    {
        return Err(format!(
            "{} marks more than one replica as leader; lag would be measured against \
             an ambiguous reference",
            path.display()
        ));
    }
    Ok(config)
}

/// Build the client fresh per replica: `ReplicaTlsMaterial` is consumed when a
/// connector is built, and a status command is not on any hot path.
/// The PEM paths a `tls` config must carry (#294): refused by name when
/// absent, and refused outright under `plaintext` for a verb that needs an
/// identity — sealed-segment transfers are refused by a plaintext replica
/// plane anyway, so there is nothing such a config could do with them.
fn tls_paths<'a>(
    config: &'a NodeClientConfig,
    verb: &str,
) -> Result<(&'a PathBuf, &'a PathBuf, &'a PathBuf), String> {
    if config.transport == StatusTransport::Plaintext {
        return Err(format!(
            "{verb} needs the leader identity, which only a certificate carries: a plaintext \
             replica plane refuses it, so this config (`transport: plaintext`) cannot run it"
        ));
    }
    match (&config.client_cert, &config.client_key, &config.ca_cert) {
        (Some(cert), Some(key), Some(ca)) => Ok((cert, key, ca)),
        _ => Err(
            "the node config is `transport: tls` (the default) but ca_cert, client_cert \
                  and client_key are not all set: give the PEM paths, or set `transport: \
                  plaintext` for a range whose replica_transport is plaintext"
                .to_owned(),
        ),
    }
}

fn client(config: &NodeClientConfig, timeout: Duration) -> Result<ReplicaStatusClient, String> {
    if config.transport == StatusTransport::Plaintext {
        return Ok(ReplicaStatusClient::plaintext().with_timeout(timeout));
    }
    let (cert, key, ca) = tls_paths(config, "status")?;
    let material = TlsMaterial::from_pem_files(cert, key, ca).map_err(|error| error.to_string())?;
    ReplicaStatusClient::new(ReplicaTlsMaterial {
        certificate_chain: material.certificate_chain,
        private_key: material.private_key,
        trust_roots: material.trust_roots,
    })
    .map(|client| client.with_timeout(timeout))
    .map_err(|error| error.to_string())
}

/// Each replica's epoch vector (#240) for the transitions audit's cross-check:
/// which fencing epoch wrote each stretch of its log, or why it could not be
/// asked. Same config as `node status`, one fresh client per replica.
pub(crate) async fn epoch_vectors(
    path: &Path,
    timeout: Duration,
    audited_range: Uuid,
) -> Result<Vec<crate::meta_tools::ReplicaEpochVector>, String> {
    let config = load_config(path)?;
    // The config must name the range being audited (review): a config for
    // another range would lend that range's vectors to this audit, and a
    // matching one would make the requested range look checked.
    refuse_other_range(path, config.range.range_id, audited_range)?;
    let range = config.range.identity();
    let mut vectors = Vec::with_capacity(config.replicas.len());
    for replica in &config.replicas {
        let endpoint = resolve_endpoint(&replica.addr).map_err(|error| error.to_string());
        let outcome = match (client(&config, timeout), endpoint) {
            (Ok(client), Ok(addr)) => client
                .epoch_history(addr, &replica.server_name, replica.node_uuid, &range)
                .await
                .map_err(|error| error.to_string()),
            (Err(error), _) | (_, Err(error)) => Err(error),
        };
        vectors.push((replica.node_uuid, replica.addr.clone(), outcome));
    }
    Ok(vectors)
}

/// Where each replica's durable log ends, or why it did not say. Records that it
/// holds in dispute with the last candidate are not in that number.
pub(crate) async fn durable_ends(
    path: &Path,
    timeout: Duration,
) -> Result<Vec<(Uuid, Result<u64, String>)>, String> {
    let reports = collect(&load_config(path)?, timeout).await?;
    let ends = reports.into_iter().map(|report| {
        let end = report.outcome.map(|status| status.local_committed_offset);
        (report.node_uuid, end)
    });
    Ok(ends.collect())
}

/// The node-status config's range against the one the audit named.
fn refuse_other_range(path: &Path, configured: Uuid, audited: Uuid) -> Result<(), String> {
    if configured == audited {
        return Ok(());
    }
    Err(format!(
        "{} names range {configured}, but the audit is of range {audited}: a replica's \
         epoch vector belongs to one range, and this config's replicas serve another",
        path.display()
    ))
}

async fn collect(
    config: &NodeClientConfig,
    timeout: Duration,
) -> Result<Vec<ReplicaReport>, String> {
    let range = config.range.identity();
    let mut reports = Vec::with_capacity(config.replicas.len());
    for replica in &config.replicas {
        // A fresh client per replica so one unusable endpoint cannot abort the
        // sweep before the healthy replicas have been asked.
        let endpoint = resolve_endpoint(&replica.addr).map_err(|error| error.to_string());
        let outcome = match (client(config, timeout), endpoint) {
            (Ok(client), Ok(addr)) => client
                .status(addr, &replica.server_name, replica.node_uuid, &range)
                .await
                .map_err(|error| error.to_string()),
            (Err(error), _) | (_, Err(error)) => Err(error),
        };
        reports.push(ReplicaReport {
            node_uuid: replica.node_uuid,
            addr: replica.addr.clone(),
            role: replica.role,
            outcome,
        });
    }
    Ok(reports)
}

/// The offset lag is measured against.
///
/// The declared leader when there is one, because that is the replica whose
/// commit boundary defines the range. Otherwise the highest committed offset
/// any replica reported — stated explicitly in the output, because "lag against
/// the furthest-ahead replica" is a weaker claim than "lag against the leader"
/// and an operator must not mistake one for the other.
struct Reference {
    offset: u64,
    source: ReferenceSource,
}

/// Where the reference offset came from — reported, never inferred by the
/// reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReferenceSource {
    /// The declared leader answered. The strong claim.
    Leader,
    /// No leader was configured, so the furthest-ahead replica is the
    /// reference.
    NoLeaderConfigured,
    /// A leader WAS configured and did not answer. Distinct from the case
    /// above because it is an outage or a misconfiguration, not a deliberate
    /// leaderless query — printing them identically would hide the failure
    /// during the exact fallback it describes.
    LeaderUnreachable,
}

fn reference(reports: &[ReplicaReport]) -> Option<Reference> {
    let declared = reports
        .iter()
        .find(|report| report.role == ReplicaRole::Leader);
    if let Some(leader) = declared {
        if let Ok(status) = &leader.outcome {
            return Some(Reference {
                offset: status.local_committed_offset,
                source: ReferenceSource::Leader,
            });
        }
    }
    let fallback = match declared {
        Some(_) => ReferenceSource::LeaderUnreachable,
        None => ReferenceSource::NoLeaderConfigured,
    };
    reports
        .iter()
        .filter_map(|report| report.outcome.as_ref().ok())
        .map(|status| status.local_committed_offset)
        .max()
        .map(|offset| Reference {
            offset,
            source: fallback,
        })
}

fn print_text(config: &NodeClientConfig, reports: &[ReplicaReport], reference: Option<&Reference>) {
    println!(
        "range topic={} epoch={} id={} generation={}",
        config.range.topic,
        config.range.topic_epoch,
        config.range.range_id,
        config.range.range_generation
    );
    match reference.map(|r| (r.source, r.offset)) {
        Some((ReferenceSource::Leader, offset)) => {
            println!("lag measured against the leader at offset {offset}")
        }
        Some((ReferenceSource::NoLeaderConfigured, offset)) => println!(
            "no leader declared; lag measured against the furthest-ahead replica at offset {offset}"
        ),
        Some((ReferenceSource::LeaderUnreachable, offset)) => println!(
            "WARNING: the declared leader did not answer; lag measured against the \
             furthest-ahead replica at offset {offset}"
        ),
        None => println!("no replica answered; lag cannot be measured"),
    }
    for report in reports {
        let role = match report.role {
            ReplicaRole::Leader => "leader",
            ReplicaRole::Follower => "follower",
        };
        match &report.outcome {
            Ok(status) => {
                let lag = reference
                    .map(|reference| {
                        reference
                            .offset
                            .saturating_sub(status.local_committed_offset)
                            .to_string()
                    })
                    .unwrap_or_else(|| "unknown".to_owned());
                println!(
                    "  {role} {} {} committed={} next={} lag={lag}",
                    report.node_uuid,
                    report.addr,
                    status.local_committed_offset,
                    status.next_offset
                );
            }
            Err(error) => println!(
                "  {role} {} {} UNREACHABLE: {error}",
                report.node_uuid, report.addr
            ),
        }
    }
}

fn json_output(
    config: &NodeClientConfig,
    reports: &[ReplicaReport],
    reference: Option<&Reference>,
) -> serde_json::Value {
    serde_json::json!({
        "range": {
            "topic": config.range.topic,
            "topic_epoch": config.range.topic_epoch,
            "range_id": config.range.range_id,
            "range_generation": config.range.range_generation,
        },
        "reference_offset": reference.map(|r| r.offset),
        "reference_is_leader": reference.map(|r| r.source == ReferenceSource::Leader),
        "reference_source": reference.map(|r| match r.source {
            ReferenceSource::Leader => "leader",
            ReferenceSource::NoLeaderConfigured => "no_leader_configured",
            ReferenceSource::LeaderUnreachable => "leader_unreachable",
        }),
        "replicas": reports
            .iter()
            .map(|report| {
                serde_json::json!({
                    "node_uuid": report.node_uuid,
                    "addr": report.addr,
                    "role": match report.role {
                        ReplicaRole::Leader => "leader",
                        ReplicaRole::Follower => "follower",
                    },
                    "reachable": report.outcome.is_ok(),
                    "committed_offset": report.outcome.as_ref().ok().map(|s| s.local_committed_offset),
                    "next_offset": report.outcome.as_ref().ok().map(|s| s.next_offset),
                    "lag_records": report.outcome.as_ref().ok().and_then(|s| {
                        reference.map(|r| r.offset.saturating_sub(s.local_committed_offset))
                    }),
                    "error": report.outcome.as_ref().err(),
                })
            })
            .collect::<Vec<_>>(),
    })
}

/// Dispatch `vtopctl node` and return a process exit code.
pub async fn run(command: NodeCommand, json: bool) -> i32 {
    match run_inner(command, json).await {
        Ok(code) => code,
        Err(message) => {
            eprintln!("error: {message}");
            1
        }
    }
}

async fn run_inner(command: NodeCommand, json: bool) -> Result<i32, String> {
    match command {
        NodeCommand::Status {
            common,
            timeout_seconds,
        } => {
            let config = load_config(&common.config)?;
            let reports = collect(&config, Duration::from_secs(timeout_seconds)).await?;
            let reference = reference(&reports);
            if json {
                println!(
                    "{}",
                    crate::report::pretty(&json_output(&config, &reports, reference.as_ref()))
                        .map_err(|error| error.to_string())?
                );
            } else {
                print_text(&config, &reports, reference.as_ref());
            }
            // Exit non-zero when any replica could not be reached. The report
            // is still printed in full: a partial picture is what an operator
            // needs mid-incident, but a script must not read "two of three
            // replicas answered" as success.
            Ok(i32::from(
                reports.iter().any(|report| report.outcome.is_err()),
            ))
        }
        NodeCommand::Repair {
            common,
            from,
            into,
            fencing_epoch,
            seal_tail,
            meta_config,
            topic,
            timeout_seconds,
        } => {
            let config = load_config(&common.config);
            let range = config
                .as_ref()
                .ok()
                .map(|config| format!("{}/{}", config.range.topic, config.range.range_id));
            let timeout = Duration::from_secs(timeout_seconds);
            let mut checked = meta_config.as_ref().map(|_| Checked::NotAsked);
            let repaired = match &config {
                Ok(config) => {
                    let check = meta_config
                        .as_deref()
                        .zip(topic)
                        .map(|(path, topic)| {
                            MetadataCheck::new(path, topic, config.range.range_id, timeout)
                        })
                        .transpose();
                    match check {
                        Ok(check) => {
                            let repaired = repair(
                                config,
                                check.as_ref(),
                                from,
                                &into,
                                fencing_epoch,
                                seal_tail,
                                timeout,
                                json,
                            )
                            .await;
                            checked = check.as_ref().map(MetadataCheck::checked);
                            repaired
                        }
                        Err(error) => Err(error),
                    }
                }
                Err(error) => Err(error.clone()),
            };
            // The repair writes a range into a local directory from another
            // node: who ran it, from where, into what, and how it ended
            // (#694). The serving leader records its side.
            let event = repair_record(range, &repaired)
                .param("from", from)
                .param("into", into.display())
                .param("fencing_epoch", fencing_epoch)
                .param("seal_tail", seal_tail)
                .param(
                    "checked_against_metadata",
                    checked.map_or("not_requested", Checked::as_str),
                );
            crate::audit::record_best_effort(&event);
            // Printed after it is recorded: the copy is there, also when
            // nobody can read that.
            let copy = repaired?;
            if let Some(warning) = &copy.warning {
                vtop_log::stderr_line!("{warning}");
            }
            if let Some(report) = &copy.report {
                crate::report::print(report).map_err(|error| error.to_string())?;
            }
            Ok(copy.exit_code())
        }
        NodeCommand::PromoteUnproven {
            meta_config,
            topic,
            range,
            replica,
            operator,
            i_accept_data_loss,
            request_id,
        } => {
            let request_id = request_id.unwrap_or_else(Uuid::new_v4);
            let operator = match attesting_operator(
                i_accept_data_loss,
                operator,
                std::env::var("USER")
                    .ok()
                    .or_else(|| std::env::var("LOGNAME").ok()),
            ) {
                Ok(operator) => operator,
                Err(refusal) => {
                    // Refused before anything was sent: a refused
                    // destructive action is itself on the record (#694).
                    refused_attestation(request_id, topic, range, replica, Vec::new(), &refusal);
                    return Err(refusal);
                }
            };
            // On stderr in both modes, so a --json run still learns the id it
            // must retry with.
            eprintln!(
                "recording attestation {request_id}: replica {replica}'s log becomes range \
                 {range}'s history at its next promotion; records it does not hold may be lost \
                 (operator {operator:?}). If this run times out, retry with --request-id \
                 {request_id}"
            );
            let command = vtop_meta::MetadataCommand::AttestUnprovenPromotion {
                env: vtop_meta::CommandEnvelope {
                    request_id,
                    issued_at_ms: chrono::Utc::now().timestamp_millis(),
                },
                topic_uuid: topic,
                range_uuid: range,
                replica_node_uuid: replica,
                operator,
            };
            crate::meta_tools::propose_and_print(&meta_config, command, json)
                .await
                .map_err(|error| crate::meta_tools::explain_attestation_refusal(&error))?;
            if !json {
                println!(
                    "attestation {request_id} recorded (the reply's generation is the range's \
                     fencing epoch now); it is used up by {replica}'s next promotion, which \
                     `vtopctl meta transitions` will show as ATTESTED"
                );
            }
            Ok(0)
        }
        NodeCommand::AcceptLostRecords(args) => crate::accept_lost::run(args, json).await,
        NodeCommand::ReconfigureRange {
            data_dir,
            max_record_bytes,
            max_group_bytes,
            max_segment_bytes,
            max_segment_records,
        } => {
            let reconfigured = reconfigure_locked(
                &data_dir,
                vtop_log::RollThresholds {
                    max_record_bytes,
                    max_group_bytes,
                    max_segment_bytes,
                    max_segment_records,
                },
                json,
            )
            .await;
            // Rewrites the thresholds every later segment of the range is
            // rolled by (#694).
            let mut event = vtop_observe::audit::AuditEvent::new(
                vtop_observe::audit::Action::NodeReconfigureRange,
                vtop_observe::audit::Stage::Local,
                vtop_observe::audit::Actor::local(),
                vtop_observe::audit::Target::new("data_dir", Some(data_dir.display().to_string())),
                match &reconfigured {
                    Ok(_) => vtop_observe::audit::Outcome::Success,
                    Err(_) => vtop_observe::audit::Outcome::Failure,
                },
            )
            .param("data_dir", data_dir.display());
            for (name, value) in [
                ("max_record_bytes", max_record_bytes.map(u64::from)),
                ("max_group_bytes", max_group_bytes),
                ("max_segment_bytes", max_segment_bytes),
                ("max_segment_records", max_segment_records),
            ] {
                if let Some(value) = value {
                    event = event.param(name, value);
                }
            }
            if let Err(error) = &reconfigured {
                event = event.reason(error);
            }
            crate::audit::record_best_effort(&event);
            crate::report::print(&reconfigured?).map_err(|error| error.to_string())?;
            Ok(0)
        }
    }
}

/// The record of an attestation that was refused before anything was sent.
pub(crate) fn refused_attestation(
    request_id: Uuid,
    topic: Uuid,
    range: Uuid,
    replica: Uuid,
    params: Vec<(&'static str, String)>,
    refusal: &str,
) {
    let mut event = vtop_observe::audit::AuditEvent::new(
        vtop_observe::audit::Action::PromotionAttest,
        vtop_observe::audit::Stage::Client,
        vtop_observe::audit::Actor::local(),
        vtop_observe::audit::Target::new("range", Some(format!("{topic}/{range}"))),
        vtop_observe::audit::Outcome::Refused,
    )
    .request_id(request_id)
    .param("topic_uuid", topic)
    .param("range_uuid", range)
    .param("replica_node_uuid", replica);
    for (name, value) in params {
        event = event.param(name, value);
    }
    let event = event.reason(format!("refused before sending: {refusal}"));
    crate::audit::record_best_effort(&event);
}

/// The operator of a run that has accepted what it says.
pub(crate) fn operator_of_this_run(operator: Option<String>) -> Result<String, String> {
    let from_environment = std::env::var("USER")
        .ok()
        .or_else(|| std::env::var("LOGNAME").ok());
    attesting_operator(true, operator, from_environment)
}

/// The operator an attestation names (#636), and the refusal without the
/// explicit acceptance of data loss. Checked before anything is sent.
fn attesting_operator(
    i_accept_data_loss: bool,
    operator: Option<String>,
    from_environment: Option<String>,
) -> Result<String, String> {
    if !i_accept_data_loss {
        return Err(
            "promote-unproven lets a replica's log become the range's history although its \
             lineage cannot be proven: records that replica does not hold, on any other \
             replica, may be lost. Restore the range from backup first if you can. To proceed \
             anyway, pass --i-accept-data-loss (see docs/PRODUCTION_HA.md)"
                .to_owned(),
        );
    }
    let operator = operator
        .or(from_environment)
        .map(|name| name.trim().to_owned())
        .filter(|name| !name.is_empty())
        .ok_or_else(|| {
            "name the operator attesting with --operator (it is recorded with the attestation)"
                .to_owned()
        })?;
    if operator.len() > vtop_meta::MAX_ATTESTATION_OPERATOR_BYTES {
        return Err(format!(
            "--operator is {} bytes; at most {} are recorded",
            operator.len(),
            vtop_meta::MAX_ATTESTATION_OPERATOR_BYTES
        ));
    }
    Ok(operator)
}

/// The four thresholds of one header, format-independent, for reporting.
fn limits_of(set: &SegmentSet) -> (u16, u32, u64, u64, u64) {
    match set.active().config_v2() {
        Some(config) => (
            vtop_log::FORMAT_VERSION_V2,
            config.max_record_bytes,
            config.max_group_bytes,
            config.max_segment_bytes,
            config.max_segment_records,
        ),
        None => {
            let config = set.active().config();
            (
                1,
                config.max_record_bytes,
                config.max_group_bytes,
                config.max_segment_bytes,
                config.max_segment_records,
            )
        }
    }
}

fn no_range_found(data_dir: &Path) -> String {
    format!(
        "no range found in {}; reconfigure changes an EXISTING range's thresholds — a range not \
         yet created takes its limits from the node YAML at first start",
        data_dir.display()
    )
}

/// Refuse a directory whose range has yet to be created, or whose creation a
/// first start did not finish. Changes nothing, so it needs no lock.
///
/// Any other directory passes, a damaged one too: opening the range under the
/// lock says what is wrong with it.
fn refuse_without_a_range(env: &Env, data_dir: &Path) -> Result<(), String> {
    let unreadable = |error: std::io::Error| format!("read {}: {error}", data_dir.display());
    for entry in std::fs::read_dir(data_dir).map_err(unreadable)? {
        let path = entry.map_err(unreadable)?.path();
        // Enough to go on, and it saves reading every record of a large range
        // once more while its node is stopped.
        if path.extension().is_some_and(|name| name == "segment") {
            return Ok(());
        }
    }
    let unopened =
        |error: vtop_log::LogError| format!("open the range in {}: {error}", data_dir.display());
    let found = StartupCatalog::discover_in(env, data_dir).map_err(unopened)?;
    // A marker names a change that opening the range finishes first, so the
    // files as they stand do not say that there is no range.
    if !found.entries.is_empty()
        || found.truncate_intent.is_some()
        || found.retention_intent.is_some()
    {
        return Ok(());
    }
    if found.quarantined.is_empty() {
        return Err(no_range_found(data_dir));
    }
    match SegmentSet::unfinished_first_segment_in(env, data_dir, 0).map_err(unopened)? {
        Some(segment) => Err(format!(
            "{} is the first segment of a range and has no commit boundary, so there is no range \
             to reconfigure yet, and nothing was changed. Start the node on this directory with \
             its configuration as it is: it finishes creating the range, or says why it cannot",
            segment.display()
        )),
        None => Ok(()),
    }
}

/// [`reconfigure_range`], unless another process has the directory. The lock file
/// is made only where there is a range: see there.
async fn reconfigure_locked(
    data_dir: &Path,
    thresholds: vtop_log::RollThresholds,
    json: bool,
) -> Result<String, String> {
    let lock = data_dir.join(directory_lock::RANGE.file_name);
    let is_there = lock.try_exists();
    if !is_there.map_err(|error| format!("look for {}: {error}", lock.display()))? {
        refuse_without_a_range(&Env::real(), data_dir)?;
    }
    let _range_lock = directory_lock::RANGE.take(data_dir).await?;
    reconfigure_range(data_dir, thresholds, json)
}

/// Returns the report, for the caller to print once the change is recorded.
fn reconfigure_range(
    data_dir: &Path,
    thresholds: vtop_log::RollThresholds,
    json: bool,
) -> Result<String, String> {
    if thresholds == vtop_log::RollThresholds::default() {
        return Err(
            "no threshold given; pass at least one of --max-record-bytes, --max-group-bytes, \
             --max-segment-bytes, --max-segment-records"
                .to_owned(),
        );
    }
    // THE SAME LOCK REPAIR TAKES, deliberately: both commands mutate the
    // directory's segment layout, and two of them interleaving would race
    // each other exactly as two repairs would. Sharing the file serializes
    // them, and `flock` means a crashed command releases it.
    //
    // CREATED ONLY WHERE THERE IS A RANGE. The file stays, and a data node
    // without a finished segment takes it for a repair that was cut short, and
    // does not start (#727). Removing it on the way out instead would let two
    // commands run at once: one that had opened the removed file could lock
    // it while another locks a new one. A lock that is there already is only
    // taken, never judged here: it can come from a real repair.
    let env = Env::real();
    let lock = data_dir.join(LOCK_FILE);
    let unopened = |error: std::io::Error| format!("open the lock {}: {error}", lock.display());
    if !lock.try_exists().map_err(unopened)? {
        refuse_without_a_range(&env, data_dir)?;
    }
    let lock_handle = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock)
        .map_err(unopened)?;
    rustix::fs::flock(
        &lock_handle,
        rustix::fs::FlockOperation::NonBlockingLockExclusive,
    )
    .map_err(|error| {
        format!(
            "another repair or reconfigure is already running against {} ({error}); wait for \
             it to finish",
            data_dir.display()
        )
    })?;

    // RERUNNING THIS COMMAND IS THE RECOVERY. An interruption between a
    // roll's two steps — this command's own roll included — leaves the tail
    // sealed with no successor, a layout `open_in` refuses because extending
    // a range is a writer's decision. This command has the standing to be
    // that writer: adopt a fresh tail at the sealed end (it inherits the
    // sealed header's OLD limits, exactly as an uninterrupted roll's
    // successor would have started from them), and the reconfigure below
    // then rewrites the empty tail in place under the new ones. Without
    // this, a routine threshold change interrupted at the wrong instant
    // would strand the range behind a tool the operator has no reason to
    // know about.
    let mut resumed = false;
    let mut set = match SegmentSet::open_in(&env, data_dir) {
        Ok(Some(set)) => set,
        // Beside a lock that was there before, or if the range went away since
        // it was looked for.
        Ok(None) => return Err(no_range_found(data_dir)),
        Err(vtop_log::LogError::TailSealedWithoutSuccessor { .. }) => {
            resumed = true;
            // VALIDATE-THEN-ADOPT, in that order: adoption mints a tail,
            // and a resume that mutated the directory before discovering
            // the thresholds invalid would leave the range changed by a
            // command that reported failure.
            SegmentSet::adopt_for_reconfigure(&env, data_dir, thresholds, Uuid::new_v4()).map_err(
                |error| {
                    format!(
                        "resume the interrupted roll in {}: {error}",
                        data_dir.display()
                    )
                },
            )?
        }
        Err(error) => {
            return Err(format!("open the range in {}: {error}", data_dir.display()));
        }
    };
    if resumed && !json {
        vtop_log::stdout_line!(
            "resumed: an interrupted roll left this range's tail sealed without a successor; \
             a fresh tail was adopted at its end before reconfiguring"
        );
    }

    let before = limits_of(&set);
    let outcome = set
        .reconfigure_minting(thresholds)
        .map_err(|error| error.to_string())?;
    let after = limits_of(&set);

    let describe = |limits: (u16, u32, u64, u64, u64)| {
        serde_json::json!({
            "max_record_bytes": limits.1,
            "max_group_bytes": limits.2,
            "max_segment_bytes": limits.3,
            "max_segment_records": limits.4,
        })
    };
    let (outcome_name, successor_base) = match outcome {
        vtop_log::ReconfigureOutcome::Unchanged => ("unchanged", None),
        vtop_log::ReconfigureOutcome::Rolled { successor_base } => ("rolled", Some(successor_base)),
        vtop_log::ReconfigureOutcome::RewrittenInPlace => ("rewritten_in_place", None),
    };
    if json {
        return crate::report::pretty(&serde_json::json!({
            "outcome": outcome_name,
            "resumed_from_sealed_tail": resumed,
            "format_version": before.0,
            "successor_base": successor_base,
            "previous": describe(before),
            "current": describe(after),
        }))
        .map_err(|error| error.to_string());
    }
    let what = match outcome {
        vtop_log::ReconfigureOutcome::Unchanged => {
            "unchanged: the tail already runs these thresholds; nothing was sealed".to_owned()
        }
        vtop_log::ReconfigureOutcome::Rolled { successor_base } => format!(
            "rolled: tail sealed, successor opened at offset {successor_base} under the new \
             thresholds"
        ),
        vtop_log::ReconfigureOutcome::RewrittenInPlace => {
            "rewritten in place: the tail holds no records, so its header now carries the new \
             thresholds without sealing an empty segment"
                .to_owned()
        }
    };
    Ok(format!(
        "{what}\n\
         thresholds (format v{}): record {} -> {}, group {} -> {}, segment bytes {} -> {}, \
         segment records {} -> {}\n\
         remember to update the node YAML to match: a recreation from an empty directory starts \
         from the YAML, not from this range's headers",
        before.0, before.1, after.1, before.2, after.2, before.3, after.3, before.4, after.4
    ))
}

/// The three files `node repair` writes into a destination, and the only names
/// exempt from the emptiness check.
///
/// EXACT NAMES, not a `.vtop-repair-` prefix. A prefix exempts files this
/// command never wrote — and since log discovery ignores anything it does not
/// recognise, a destination someone else left `.vtop-repair-notes` in would
/// pass as empty and be repaired over. The exemption exists for bookkeeping
/// this command is known to have created, so it should name exactly that.
const OWNER_MARKER: &str = vtop_log::REPAIR_OWNER_MARKER;
/// DEFINED BY THE LOG, not by this command. Every opener enforces it —
/// `SegmentSet::open_in` and `adopt_in` both refuse — so a condemned directory
/// cannot be served by a node that was merely restarted, which is what a
/// supervisor or a rescheduled pod does without asking anyone. Repair writes
/// the verdict; it does not own it.
const DIVERGED_MARKER: &str = vtop_log::CONDEMNED_MARKER;
const LOCK_FILE: &str = vtop_log::REPAIR_LOCK_FILE;

/// Whether a destination holds anything other than repair's own bookkeeping.
///
/// REPAIR'S OWN FILES DO NOT COUNT AS CONTENT. The lock is taken before the
/// marker is written, so a process that dies in between would otherwise leave a
/// directory that is non-empty and unmarked — refused forever for holding
/// nothing but a file this command created. Filtering by prefix keeps the order
/// of those two writes from mattering at all, which is better than getting the
/// order right once.
fn directory_is_occupied(into: &Path, entries: std::fs::ReadDir) -> Result<bool, String> {
    for entry in entries {
        // PROPAGATED, never skipped. A per-entry failure — a stale NFS handle, a
        // transient I/O error — silently dropped would end the scan early and
        // report a directory holding old sealed artifacts as empty. A later,
        // luckier scan would then repair over them, which is precisely the
        // history-clobbering this check exists to prevent. An unreadable
        // directory is a condition to report, not to interpret.
        let entry = entry.map_err(|error| {
            format!(
                "list {}: {error}. Refusing to judge whether the directory is empty from a \
                 partial listing — an entry this scan could not read may be a sealed segment, \
                 and repairing over one would report success onto records the source no longer \
                 has.",
                into.display()
            )
        })?;
        match entry.file_name().to_str() {
            Some(OWNER_MARKER | DIVERGED_MARKER | LOCK_FILE) => continue,
            // Of a data node too: one that was started here and found nothing.
            Some(name) if name == directory_lock::RANGE.file_name => continue,
            // Non-UTF-8 is somebody else's file by definition — this command
            // only ever writes ASCII names — so it counts.
            _ => return Ok(true),
        }
    }
    Ok(false)
}

/// Refuse a destination with content that no earlier repair put there.
fn refuse_an_occupied_directory(into: &Path, entries: std::fs::ReadDir) -> Result<(), String> {
    if directory_is_occupied(into, entries)? && !into.join(OWNER_MARKER).exists() {
        return Err(format!(
            "{} is not empty and was not created by a previous repair. Repair rebuilds a \
             range from scratch and must not run over existing data: a stopped replica's \
             own directory still holds its active segment, and segments left by \
             something else may have been truncated away by the leader since — adopting \
             those would report success onto records the leader no longer has. Repair \
             into a fresh directory and start the replica against that.",
            into.display()
        ));
    }
    Ok(())
}

/// Refuse a destination that already has a tail, and say what it holds.
///
/// With segments beside the tail an earlier repair finished. Without any, no
/// repair ever copied a record into it: adoption needs a sealed segment. A data
/// node of an earlier release, started on a directory whose repair had failed
/// early, created an empty range there, and calling that "repaired" would send
/// the operator back to a replica that holds nothing (#727).
fn refuse_an_adopted_range(into: &Path) -> Result<(), String> {
    let mut tail = None;
    let mut sealed = false;
    let unreadable = |error: std::io::Error| format!("read {}: {error}", into.display());
    for entry in std::fs::read_dir(into).map_err(unreadable)? {
        let path = entry.map_err(unreadable)?.path();
        match path.extension().and_then(|extension| extension.to_str()) {
            Some("active") => tail = Some(path),
            Some("segment") => sealed = true,
            _ => {}
        }
    }
    let Some(tail) = tail else {
        return Ok(());
    };
    let first = format!("{}.active", vtop_log::segment_stem(0));
    if !sealed && tail.file_name().is_some_and(|name| *name == *first) {
        return Err(format!(
            "no repair copied anything into {}: it holds only {}, the first segment of a range \
             that began empty. A data node creates that when it is started on a directory whose \
             repair failed early. Stop the node if it runs on this directory, and do not start it \
             there again: it counts in elections as a replica that never held a record. Run the \
             repair into another new, empty directory, with --seal-tail.",
            into.display(),
            tail.display()
        ));
    }
    Err(format!(
        "{} was repaired already — it holds an adopted range with an active segment at \
         {}, and running repair again would re-seed a range that may be live. If the \
         node refuses to start on this directory because of a quarantined artifact, that \
         repair was cut short while it wrote this segment: nothing is lost on the \
         source, so repair again into another new, empty directory. If a gap was \
         reported, another repair over this directory cannot close it: those \
         records are in the source's active segment, which never transfers. If that \
         repair ran with --seal-tail, start the replica against this directory and let \
         it catch up from the leader's log. If retention has removed what it lacks, the \
         leader's log says so. In that case, and whenever that repair ran without \
         --seal-tail, run a fresh repair into an EMPTY directory with --seal-tail, \
         which seals the leader's tail so the copy reaches its position (#306). A copy \
         made without it may miss records this replica acknowledged.",
        into.display(),
        tail.display()
    ))
}

/// Write the divergence verdict so it survives losing the host.
///
/// FSYNCED, file and parent directory both. `write` returning says the page
/// cache holds the bytes, not the disk — so a crash moments later can leave the
/// adopted tail and the ownership marker (written long before, with time to
/// reach the platter) while this file never existed. The next run then reads a
/// marked directory with an adopted range, takes the completed-repair branch,
/// and tells the operator to start a replica holding the disowned suffix.
///
/// That is the exact outcome this whole mechanism exists to prevent, and a
/// power loss during a storage incident is not an exotic pairing — it is the
/// same class of event that produced the divergence.
fn record_divergence(diverged: &Path, detail: &str) -> std::io::Result<()> {
    write_durably(diverged, detail.as_bytes())
}

fn write_durably(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;

    let mut file = std::fs::File::create(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    // The DIRECTORY ENTRY needs its own sync: the contents can be durable while
    // the name pointing at them is not, which loses the file just as
    // completely.
    let parent = path.parent().filter(|path| !path.as_os_str().is_empty());
    if let Some(parent) = parent {
        std::fs::File::open(parent)?.sync_all()?;
    }
    Ok(())
}

/// Refuse a directory an earlier repair condemned as diverged.
///
/// A free function so a test can reach it without a cluster. The verdict is the
/// only piece of repair state that must survive the process that reached it:
/// by the time divergence is detected the tail is already adopted and the
/// ownership marker already says the directory is reusable, so a later run sees
/// two facts that read as a finished repair and would tell the operator to
/// start the replica — the single action the verdict exists to forbid.
fn check_prior_divergence(into: &Path, diverged: &Path) -> Result<(), String> {
    if !diverged.exists() {
        return Ok(());
    }
    let detail = std::fs::read_to_string(diverged).unwrap_or_default();
    Err(format!(
        "{} was condemned by an earlier repair, and that verdict stands until the directory is \
         cleared. Do not start a replica against it: what it holds does not fit the history of \
         the range, so serving it could hand out records the range has disowned, or miss some it \
         acknowledged. Delete {} and repair again into a new, empty directory.\n\nThe earlier \
         finding was:\n{}",
        into.display(),
        into.display(),
        detail.trim()
    ))
}

/// How far the repaired prefix is behind the source, or why the question has no
/// answer.
///
/// A free function so the arithmetic can be tested without a cluster. It is one
/// subtraction, and it decides whether the operator is told to start the
/// replica or to delete the directory — too much weight for a line that
/// otherwise only ever runs at the end of a live repair.
fn remaining_gap(source_tip: u64, adopted_next_offset: u64) -> Result<u64, String> {
    // NOT `saturating_sub`. A source tip BELOW the adopted prefix means the
    // source was truncated or replaced between the final chunk and the status
    // call, so the directory holds a suffix the source no longer has.
    // Saturating that to zero turns the most serious result this command can
    // produce — a replica carrying records the range has disowned — into the
    // one that reads as perfect success, and the operator is told to start it.
    if source_tip < adopted_next_offset {
        return Err(format!(
            "the source is at offset {source_tip} but the adopted prefix already ends at \
             {adopted_next_offset}, so this directory holds {} record(s) the source does not. \
             That cannot happen while a repair is merely behind: the source was truncated or \
             replaced between the last chunk and this check, and the transferred prefix belongs \
             to a history that no longer exists. Starting a replica from it would serve records \
             the range has disowned.",
            adopted_next_offset - source_tip
        ));
    }
    Ok(source_tip - adopted_next_offset)
}

/// Pull a leader's sealed prefix into `into` and adopt it into a servable
/// range.
///
/// Two steps that must not be split across invocations. A transferred prefix on
/// its own is bytes `SegmentSet::open_in` refuses to open — its tail was sealed
/// without a successor — so a repair that stopped after the transfer would
/// leave a directory a node cannot start against, and the operator with no
/// signal that anything was missing.
///
/// The exit codes are distinct because the remedies are: `0` the replica is
/// current, `1` it is behind by a measured gap, `2` the prefix is adopted but
/// the gap could not be measured. Only `0` means "start it and stop looking",
/// and `2` in particular must not be read as a failed transfer — repeating the
/// repair is the wrong response to it.
#[allow(clippy::too_many_arguments)]
async fn repair(
    config: &NodeClientConfig,
    check: Option<&MetadataCheck>,
    from: Uuid,
    into: &Path,
    fencing_epoch: u64,
    seal_tail: bool,
    timeout: Duration,
    json: bool,
) -> Result<RepairedCopy, String> {
    let source = config
        .replicas
        .iter()
        .find(|replica| replica.node_uuid == from)
        .ok_or_else(|| {
            format!(
                "no replica {from} in {}; --from must name a node the config lists, \
                 because its address and certificate name come from there",
                common_config_hint()
            )
        })?;
    // Before the destination is touched, so a wrong source leaves nothing.
    match check {
        Some(check) => check
            .grant(from, fencing_epoch)
            .await
            .map_err(|refusal| match refusal {
                Refusal::NotAsked(error) => format!(
                    "metadata could not be asked who leads the range: {error}. Nothing was \
                     copied. Run the same command again once metadata answers"
                ),
                Refusal::TooOld => format!(
                    "{}. Nothing was copied. Upgrade metadata first, or leave out --meta-config \
                     and --topic to repair unchecked",
                    crate::repair_check::TOO_OLD
                ),
                Refusal::Contradicted(why) => format!(
                    "{why}. Nothing was copied. If {} holds part of an earlier copy, give the \
                     next repair a new, empty directory",
                    into.display()
                ),
            })?,
        None => vtop_log::stderr_line!(
            "warning: this repair is not checked against metadata. If {from} is no longer the \
             range's leader, or {fencing_epoch} not its current epoch, the copy can lack \
             acknowledged records. Give --meta-config and --topic to have both checked"
        ),
    }

    // EMPTY, or a directory a previous repair owned. Not "empty" alone, and not
    // "anything goes".
    //
    // Two failures make an unconditional overwrite unsafe. A stopped replica's
    // directory still holds its `.active` file, so repairing in place would
    // race or clobber real data — and the receiver cannot tell a stopped
    // process from a running one. And a directory carrying sealed bundles the
    // leader has since truncated away would adopt them, reporting a successful
    // repair onto records the current leader does not have.
    //
    // But refusing every non-empty directory throws away the transfer's own
    // idempotent resume: an interrupted repair leaves staged debris and
    // installed bundles, and `transfer_sealed_prefix` is built to skip what
    // already landed and verified. Making an operator delete a partially
    // transferred prefix and re-download it after any transient network
    // failure is a real cost on a large range, and it grows with the size of
    // the thing being repaired — precisely when a retry matters most.
    //
    // So a marker file records that a repair owns this directory. Its presence
    // means these bytes came from a repair and nothing else, which is exactly
    // the condition under which resuming is safe.
    let marker = into.join(OWNER_MARKER);
    let diverged = into.join(DIVERGED_MARKER);
    match std::fs::read_dir(into) {
        Ok(entries) => {
            // REPAIR'S OWN BOOKKEEPING DOES NOT COUNT AS CONTENT. The lock is
            // taken before the marker is written, so a process that dies in
            // between would otherwise leave a directory that is non-empty and
            // unmarked — refused forever by the branch below, for holding
            // nothing but a file this command created. Exempting the three
            // names it writes keeps the order of those two writes from
            // mattering at all, which beats getting the order right once.
            refuse_an_occupied_directory(into, entries)?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(into)
                .map_err(|error| format!("create {}: {error}", into.display()))?;
        }
        Err(error) => return Err(format!("read {}: {error}", into.display())),
    }
    // And no data node beside it. One that has just ended may have made its range
    // there after the look above.
    let _range_lock = directory_lock::RANGE.take(into).await?;
    let entries = std::fs::read_dir(into);
    let entries = entries.map_err(|error| format!("read {}: {error}", into.display()))?;
    refuse_an_occupied_directory(into, entries)?;
    // ONE REPAIR AT A TIME PER DESTINATION. The ownership marker makes a
    // directory reusable, which is what a resume needs, and by itself that is
    // also what lets a SECOND repair start while the first is still running.
    // Both would then transfer against their own listing of the source; if the
    // source rolls in between, the later one installs a newly sealed segment at
    // a base offset the earlier one has already adopted a tail over, leaving two
    // primaries for the same offsets in a directory the first command may still
    // report as repaired.
    //
    // `flock` rather than a lock file's existence, because an advisory lock is
    // released by the kernel when the process dies. A presence-based lock
    // survives a crash and turns every interrupted repair into a directory that
    // needs a manual unlock — reintroducing, on the recovery path, exactly the
    // "delete it and start over" the marker exists to avoid.
    let lock_handle = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(into.join(LOCK_FILE))
        .map_err(|error| format!("open the repair lock in {}: {error}", into.display()))?;
    rustix::fs::flock(
        &lock_handle,
        rustix::fs::FlockOperation::NonBlockingLockExclusive,
    )
    .map_err(|error| {
        format!(
            "another repair is already running against {} ({error}). Two repairs sharing a \
                 destination transfer against their own listings of the source, and if it rolls \
                 between them the later one installs a segment at an offset the earlier one has \
                 already adopted over — leaving two primaries for the same records. Wait for the \
                 running repair to finish.",
            into.display()
        )
    })?;

    // A DIVERGENCE VERDICT OUTLIVES THE COMMAND THAT REACHED IT. When the final
    // check finds the source behind this prefix, the tail has already been
    // adopted — so without this the next run sees a marked directory with an
    // adopted range and takes the branch below, which says the repair finished
    // and to start the replica. That is precisely the action the divergence
    // check exists to prevent: it would serve a suffix the source disowned.
    //
    // A rejected verdict must therefore be recorded where the next invocation
    // will look, and only clearing the directory clears it.
    check_prior_divergence(into, &diverged)?;

    // A MARKED directory that already holds an adopted tail is a different
    // situation from a marked one that does not, and the two want opposite
    // answers. Without the tail, the last run stopped partway and resuming is
    // exactly right. With it, the last run FINISHED: the range is live, and
    // `SegmentReceiver::open` refuses to sweep it — correctly, because sweeping
    // a live range deletes recovery state. That refusal reads as an internal
    // complaint about a directory the operator was told they could reuse, so it
    // is caught here where the reason can be stated instead.
    //
    // This matters because re-running repair is the natural reflex when a gap
    // is reported, and it is the wrong move: a gap lives in the source's ACTIVE
    // segment, which never transfers, so no second repair can shrink it. Only
    // the replica catching up from the leader can — or a fresh repair into an
    // empty directory with --seal-tail, which moves the sealed prefix to the
    // leader's position first (#306).
    if marker.exists() {
        refuse_an_adopted_range(into)?;
    }
    // Written BEFORE any bytes land, so an interruption at any point after this
    // leaves a directory a retry recognises. Writing it afterwards would make
    // the very failures worth resuming from unresumable. Synced, because a data
    // node refuses to create an empty range beside it (#727).
    write_durably(&marker, b"vtop repair destination\n")
        .map_err(|error| format!("mark {} as repair-owned: {error}", into.display()))?;

    let material = {
        let (cert, key, ca) = tls_paths(config, "a sealed-segment transfer")?;
        TlsMaterial::from_pem_files(cert, key, ca)
    }
    .map_err(|error| error.to_string())?;
    // Loaded twice because building a connector CONSUMES the material, and the
    // gap check below needs its own client.
    let status_material = {
        let (cert, key, ca) = tls_paths(config, "a sealed-segment transfer")?;
        TlsMaterial::from_pem_files(cert, key, ca)
    }
    .map_err(|error| error.to_string())?;
    let client = SegmentTransferClient::new(ReplicaTlsMaterial {
        certificate_chain: material.certificate_chain,
        private_key: material.private_key,
        trust_roots: material.trust_roots,
    })
    .map_err(|error| error.to_string())?
    .with_request_timeout(timeout);

    let env = Env::real();
    // Refuses a directory holding an active segment, which is the guard that
    // keeps this from being run against a live range.
    let receiver = SegmentReceiver::open(&env, into).map_err(|error| {
        format!(
            "{error}: repair rebuilds a directory rather than joining one, so the replica \
             must be stopped, or starting from an empty disk, before it runs"
        )
    })?;
    let addr = resolve_endpoint(&source.addr).map_err(|error| error.to_string())?;
    // BEFORE the transfer, so the listing that drives it already includes
    // the freshly sealed tail (#306). Ordering is the point: sealing after
    // the transfer would close the gap for the NEXT repair, not this one.
    let mut sealed_tail_end: Option<u64> = None;
    if seal_tail {
        let (sealed_end, records_sealed) = client
            .seal_tail(
                addr,
                &source.server_name,
                source.node_uuid,
                &config.range.identity(),
                fencing_epoch,
            )
            .await
            .map_err(|error| format!("seal the tail on {from}: {error}"))?;
        sealed_tail_end = Some(sealed_end);
        if !json {
            if records_sealed > 0 {
                vtop_log::stdout_line!(
                    "the leader sealed {records_sealed} tail record(s); the sealed prefix now \
                     reaches offset {sealed_end}"
                );
            } else {
                vtop_log::stdout_line!(
                    "the leader's tail was already empty; the sealed prefix already reaches \
                     offset {sealed_end}"
                );
            }
        }
    }
    let transferred = client
        .transfer_sealed_prefix(
            addr,
            &source.server_name,
            source.node_uuid,
            &config.range.identity(),
            fencing_epoch,
            &receiver,
        )
        .await
        .map_err(|error| format!("transfer from {from}: {error}"))?;
    let installed = transferred.installed;
    // The install bound for the epoch history is what THIS transfer verified
    // (#407): the source can seal new segments between the transfer's own
    // listing and the fenced proof listing below, and a bound taken from the
    // later listing would install lineage for records that were never
    // copied — exactly the claims-what-it-does-not-hold poisoning the
    // installer's truncation exists to prevent.
    let transferred_end = transferred.prefix_end;

    // THE LINEAGE TRAVELS WITH THE RECORDS (#315). The transfer carries the
    // bytes; this carries the history that lets the replica prove which
    // epochs produced them. Without it the first leader transition asks the
    // replica to reconcile, it can show nothing, and epoch-qualified
    // truncation erases the entire repair — the operator was told "repaired"
    // and the range is back at zero.
    //
    // Fetched from the same source as the segments, which extends exactly
    // the trust the transfer already required: a follower's journal is
    // leader-derived in normal replication too. The next fence still
    // compares this history honestly and truncates at any genuine
    // divergence.
    //
    // Installed BEFORE the adopt so a crash between the two is re-runnable:
    // the receiver refuses a directory with an adopted tail, so anything
    // that must happen on the repair path has to happen before the tail is
    // minted.
    let status_client = ReplicaStatusClient::new(ReplicaTlsMaterial {
        certificate_chain: status_material.certificate_chain,
        private_key: status_material.private_key,
        trust_roots: status_material.trust_roots,
    })
    .map_err(|error| error.to_string())?
    .with_timeout(timeout);
    let history = status_client
        .epoch_history(
            addr,
            &source.server_name,
            source.node_uuid,
            &config.range.identity(),
        )
        .await
        // An error fails the repair rather than installing records without
        // lineage: the transfer is resumable, so a retry is cheap, and a
        // "repaired" replica that cannot prove its history is the very state
        // this command exists to remove.
        .map_err(|error| format!("epoch history from {from}: {error}"))?;
    // THE HISTORY IS BOUNDED AND FENCED by a second, fenced listing. The
    // epoch-history request itself carries no fencing epoch, so on its own
    // the repair could pair segment bytes from one source state with lineage
    // from another — a source deposed between the last chunk and the fetch.
    // Epochs are strictly monotonic, so a fenced call SUCCEEDING here proves
    // the source held the credential epoch across the transfer, the history
    // fetch, and this moment. The listing is that PROOF and nothing more —
    // the epoch-history install is bounded by the transfer's own verified
    // end, because this listing can already include segments the source
    // sealed after the transfer listed its prefix (#407).
    let listing = client
        .list_sealed_segments(
            addr,
            &source.server_name,
            source.node_uuid,
            &config.range.identity(),
            fencing_epoch,
        )
        .await
        .map_err(|error| {
            format!(
                "the source refused to confirm that it still serves epoch {fencing_epoch}: \
                 {error}. Without that, the fetched history cannot be trusted to describe the \
                 transferred bytes; repair again once the source is stable"
            )
        })?;
    // The proof listing's contents beyond the proof itself are deliberately
    // unused: `transferred_end` is the bound everything below works from.
    drop(listing);
    // Before the history is installed and the tail adopted: a node refuses to
    // start on what is here until then.
    if let Some(check) = check {
        check
            .source(from, fencing_epoch, &history, sealed_tail_end)
            .await
            .map_err(|refusal| match refusal {
                // It may be hours of copying, and nothing speaks against it.
                Refusal::NotAsked(error) => format!(
                    "metadata could not be asked whether the copy fits the range: {error}. The \
                     copy in {} is kept but not finished, and no node starts on it. Run the same \
                     command again into the same directory once metadata answers: what is there \
                     is not copied again. If {from} no longer leads at epoch {fencing_epoch} by \
                     then, start over in a new, empty directory",
                    into.display()
                ),
                Refusal::TooOld => format!(
                    "{}, so whether the copy fits the range is not known. The copy in {} is kept \
                     but not finished, and no node starts on it. While {from} leads at epoch \
                     {fencing_epoch}, the same command finishes it in the same directory after \
                     metadata was upgraded, or, unchecked, without --meta-config and --topic",
                    crate::repair_check::TOO_OLD,
                    into.display()
                ),
                Refusal::Contradicted(why) => {
                    // A repair into the same directory would keep the segments
                    // that are there, whatever its own source has.
                    // A node prints this too, after words that fit a finished
                    // range: this one does not open without the verdict either.
                    let detail = format!(
                        "{why}\n(source {from} at epoch {fencing_epoch})\nThis copy was never \
                         finished: removing this verdict does not make it a range. Remove the \
                         directory."
                    );
                    let unrecorded = match record_divergence(&diverged, &detail) {
                        Ok(()) => String::new(),
                        Err(error) => format!(
                            ". This verdict could not be recorded there ({error}), so a later \
                             repair will not know of it"
                        ),
                    };
                    format!(
                        "{why}. The copy in {} was not finished, and no node starts on it: \
                         remove it, and give the next repair a new, empty directory{unrecorded}",
                        into.display()
                    )
                }
            })?;
    }
    // The seal's promise is checked against what the TRANSFER actually held:
    // retention runs after every append on the leader, so a produce landing
    // between the seal and the transfer's listing can reclaim the freshly
    // sealed segment under a bytes bound smaller than it. Nothing lies —
    // the gap is measured and reported below — but the operator deserves
    // the CAUSE named rather than a mysteriously shorter prefix (#306
    // review).
    if let (Some(promised), Some(listed)) = (sealed_tail_end, transferred_end) {
        if listed < promised && !json {
            vtop_log::stdout_line!(
                "note: the leader sealed through offset {promised}, but the transfer listing \
                 reaches only {listed} — the leader's retention reclaimed sealed segments \
                 between the two (its bound is smaller than what was sealed). The repair \
                 carries what remained; the reported gap below includes the reclaimed records"
            );
        }
    }
    if let Some(newest) = history.last() {
        if newest.epoch > fencing_epoch {
            return Err(format!(
                "the source's history reaches epoch {} but this repair was authorized under \
                 epoch {fencing_epoch}; the source has moved on — repair again with a current \
                 fencing epoch",
                newest.epoch
            ));
        }
    }
    if history.is_empty() {
        // A legal answer (the client's contract maps a peer that does not
        // know the request to an empty vector), but it leaves a replica that
        // received records unable to prove lineage; say so now instead of
        // letting the operator find out at the next failover.
        if let Some(warning) = empty_history_warning(&from.to_string(), transferred_end) {
            vtop_log::stderr_line!("{warning}");
        }
    } else if let Some(tail) = transferred_end {
        let entries: Vec<vtop_broker::fencing_epochs::EpochStart> = history
            .iter()
            .map(|entry| vtop_broker::fencing_epochs::EpochStart {
                epoch: entry.epoch,
                start_offset: entry.start_offset,
            })
            .collect();
        vtop_broker::fencing_epochs::install_transferred_history(
            &env,
            into.join("fencing-epochs"),
            &entries,
            tail,
        )
        .map_err(|error| format!("install epoch history in {}: {error}", into.display()))?;
    }

    // A repaired directory holds the source's history, so no broken-history
    // mark (#881) may stand in it. Repair only writes into a fresh directory
    // or one an earlier repair owns, so there is normally none; one there
    // would refuse every session to a replica that is now whole.
    vtop_broker::fencing_epochs::BreakMarker::beside(&env, into.join("fencing-epochs"))
        .clear()
        .map_err(|error| {
            format!(
                "clear the broken-history mark in {}: {error}",
                into.display()
            )
        })?;

    // ADOPT, so the result is a range and not a pile of segments. The successor
    // id is minted here because nothing else in this command owns one, and a
    // fresh id is correct: this tail has never existed anywhere else.
    let set = SegmentSet::adopt_in(&env, into, Uuid::new_v4()).map_err(|error| {
        format!(
            "adopt the transferred prefix in {}: {error}",
            into.display()
        )
    })?;
    let sealed = set.sealed().len();
    let next_offset = set.next_offset();
    drop(set);

    // A REPAIR CAN LEAVE THE REPLICA STILL STRANDED, and saying "repaired"
    // without checking would be the most expensive kind of wrong answer.
    //
    // Only SEALED segments transfer — the active tail is still being appended
    // to, so its bytes can be superseded by a truncation mid-copy. So the
    // rebuilt replica starts at the end of the sealed prefix, and the leader
    // may be far beyond it. The leader sends the rest from its log when the
    // replica connects (#881), but not what retention removed meanwhile, and
    // an operator who was told "repaired" has no reason to look here.
    //
    // The gap is measured and reported rather than assumed away. This asks the
    // source where it actually is instead of trusting the listing, because the
    // listing describes the sealed prefix and the question is about the tail.
    // (The client was built before the adopt, where it also fetched the epoch
    // history.)
    let source_tip = status_client
        .status(
            addr,
            &source.server_name,
            source.node_uuid,
            &config.range.identity(),
        )
        .await
        .map(|status| status.next_offset);

    // THE PREFIX IS ALREADY ADOPTED by the time this runs, so a status failure
    // is not a failed repair and must not be reported as one. Returning an
    // error here said "the prefix landed, but..." and exited as though the
    // command had not worked, which pushes an operator toward deleting the
    // directory and re-downloading a prefix that is intact — the most expensive
    // wrong move available, and its cost grows with the size of the range.
    //
    // What actually happened is narrower: the range is servable and the gap is
    // UNKNOWN. That deserves a non-zero exit, because an unmeasured gap is not
    // a measured zero, but the guidance is to measure it rather than to repeat
    // the transfer.
    let source_tip = match source_tip {
        Ok(tip) => tip,
        Err(error) => {
            let message = format!(
                "the prefix landed and was adopted, but {from}'s current offset could not be \
                 read, so whether the replica can still catch up is UNKNOWN: {error}"
            );
            let (report, warning) = if json {
                let report = crate::report::report_json!({
                    "from": from.to_string(),
                    "directory": into.display().to_string(),
                    "segments_installed": installed.len(),
                    "sealed_segments": sealed,
                    "next_offset": next_offset,
                    // BOTH null, not just the gap. Automation reading this
                    // asks for a field that is always present in the success
                    // shape; dropping one on the error path makes the two
                    // shapes different objects and a consumer indexing the
                    // field fails on the branch it most needs to handle.
                    "source_next_offset": serde_json::Value::Null,
                    "remaining_gap": serde_json::Value::Null,
                    "error": message,
                });
                (Some(report.to_string()), None)
            } else {
                let advice = after_an_unmeasured_repair(&from.to_string(), next_offset, seal_tail);
                (None, Some(format!("warning: {message}\n{advice}")))
            };
            return Ok(RepairedCopy {
                next_offset,
                gap: None,
                report,
                warning,
            });
        }
    };
    let gap = match remaining_gap(source_tip, next_offset) {
        Ok(gap) => gap,
        Err(error) => {
            // RECORDED BEFORE RETURNING, because the tail is already adopted and
            // the marker already says this directory is reusable. Without a
            // durable verdict the next invocation reads those two facts as a
            // finished repair and tells the operator to start the replica —
            // undoing this diagnosis with the one instruction it forbids.
            let detail = format!("{error}\n(source {from}, checked against offset {next_offset})");
            if let Err(write_error) = record_divergence(&diverged, &detail) {
                return Err(format!(
                    "{error} Delete {} and repair again once {from} is stable. (This verdict could \
                     ALSO not be recorded in the directory — {write_error} — so a later repair \
                     will not know about it. Delete the directory now rather than relying on being \
                     warned again.)",
                    into.display()
                ));
            }
            return Err(format!(
                "{error} Delete {} and repair again once {from} is stable.",
                into.display()
            ));
        }
    };

    let report = if json {
        crate::report::report_json!({
            "from": from.to_string(),
            "directory": into.display().to_string(),
            "segments_installed": installed.len(),
            "sealed_segments": sealed,
            "next_offset": next_offset,
            "source_next_offset": source_tip,
            "remaining_gap": gap,
        })
        .to_string()
    } else {
        format!(
            "repaired {} from {from}\n  \
               segments transferred : {}\n  \
               sealed segments      : {sealed}\n  \
               tail begins at offset: {next_offset}\n  \
               source is at offset  : {source_tip}\n  \
               remaining gap        : {gap} record(s)\n\
             {}",
            into.display(),
            installed.len(),
            after_a_repair(&from.to_string(), gap, seal_tail)
        )
    };
    Ok(RepairedCopy {
        next_offset,
        gap: Some(gap),
        report: Some(report),
        warning: None,
    })
}

/// A repair that ended with a range in its destination.
struct RepairedCopy {
    next_offset: u64,
    /// How many records the source was ahead when the copy was done; `None`
    /// when its offset could not be read.
    gap: Option<u64>,
    /// What stdout is told of it, once it is recorded.
    report: Option<String>,
    /// And stderr.
    warning: Option<String>,
}

impl RepairedCopy {
    /// NON-ZERO when a gap remains. A script must not read "the transfer
    /// succeeded" as "the replica is back", and a human should have to look.
    fn exit_code(&self) -> i32 {
        match self.gap {
            Some(0) => 0,
            Some(_) => 1,
            None => 2,
        }
    }
}

/// The client's audit record of a repair, by what happened and not by the exit
/// status: a copy that is done is a success, and says how far behind the
/// source it was. Under load that is seldom zero (#727).
fn repair_record(
    range: Option<String>,
    repaired: &Result<RepairedCopy, String>,
) -> vtop_observe::audit::AuditEvent {
    use vtop_observe::audit::{Action, Actor, AuditEvent, Outcome, Stage, Target};
    let record = |outcome| {
        AuditEvent::new(
            Action::NodeRepair,
            Stage::Local,
            Actor::local(),
            Target::new("range", range),
            outcome,
        )
        .param("side", "client")
    };
    match repaired {
        Ok(copy) => record(Outcome::Success)
            .after("next_offset", copy.next_offset)
            .after("remaining_gap", copy.gap),
        Err(error) => record(Outcome::Failure).reason(error),
    }
}

/// What an operator should do with a copy that ends `gap` records before the
/// leader. With `--seal-tail` those records were written after the copy was
/// taken. Without it they can be ones this replica acknowledged before it was
/// rebuilt. Started from such a copy it counts in elections as if it had never
/// held them (#727), so nothing here may tell the operator to do that.
fn after_a_repair(from: &str, gap: u64, seal_tail: bool) -> String {
    match (gap, seal_tail) {
        // The replica was stopped, so it acknowledged nothing after this copy
        // was made, and the leader holds nothing that the copy lacks.
        (0, _) => "start the replica against this directory to resume replication".to_string(),
        (gap, true) => format!(
            "\nThe {gap} record(s) between this prefix and {from}'s current position are in its \
             ACTIVE segment, which does not transfer — a tail is still being appended to, so its \
             bytes can be superseded by a truncation mid-copy. The tail WAS sealed for this \
             repair, so these records arrived after the seal. Start the replica: the leader \
             sends them from its log. If the replica does not catch up, the leader's log says \
             why; when retention has removed those records already, run a FRESH repair into an \
             empty directory with --seal-tail — this directory is adopted now, and a second \
             repair over it is refused."
        ),
        (gap, false) => format!(
            "\nwarning: this copy ends {gap} record(s) before {from}'s current position, and may \
             miss records this replica acknowledged. They are in the leader's ACTIVE segment, \
             which does not transfer. Do not put a replica back into service from this copy: it \
             would count in elections as if it had never held them. Run a fresh repair with \
             --seal-tail into an empty directory; it seals the tail first, so the copy reaches \
             the leader's position (#306)."
        ),
    }
}

/// The same advice when the leader's offset could not be read afterwards, so
/// that how much the copy lacks is unknown.
fn after_an_unmeasured_repair(from: &str, next_offset: u64, seal_tail: bool) -> String {
    if seal_tail {
        format!(
            "The directory is repaired and servable. Do NOT repair it again — that would \
             re-download an intact prefix. Read {from}'s offset with `vtopctl node status` and \
             compare it against {next_offset}, or start the replica: the leader sends it the \
             records it lacks from its log. If the replica does not catch up, the leader's log \
             says why; when retention has removed those records already, run a FRESH repair into \
             an empty directory with --seal-tail."
        )
    } else {
        format!(
            "The copy is intact and ends at offset {next_offset}, but the tail was not sealed, so \
             it may miss records this replica acknowledged. Do not put a replica back into \
             service from it: run a fresh repair with --seal-tail into an empty directory."
        )
    }
}

fn common_config_hint() -> &'static str {
    "the node client config"
}

/// What `vtopctl node repair` says when the source reported no epoch history
/// (#612). Nothing when no records were transferred: a replica holding none
/// disputes nothing, and its answer of 0 is Agreed at the next fence (#577).
/// With records, the answer is Unknown, and the message must not promise a
/// remedy that cannot run.
fn empty_history_warning(from: &str, transferred_end: Option<u64>) -> Option<String> {
    if transferred_end.unwrap_or(0) == 0 {
        return None;
    }
    Some(format!(
        "warning: {from} reported no epoch history, so none was installed; the repaired \
         replica holds records it cannot vouch for and will answer \"unknown\" at its next \
         reconciliation. A lineage-aware promotion (feature level 6, every data node on a \
         release with #577) never counts such an answer; a promotion recorded without \
         verdicts counts it by offset. Repair from a replica that has epoch history. If no \
         replica of this range has one, repair cannot restore it and a range holding records \
         cannot promote: restore it from backup, and failing that, the last resort is \
         `vtopctl node promote-unproven`, which loses every record the replica it names does \
         not hold (#636, docs/PRODUCTION_HA.md)"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #727: a replica started from a copy that stops short of what it once
    /// acknowledged can help elect a leader that lacks those records. Only
    /// `--seal-tail` makes the copy reach them, so without it the command
    /// must not send the operator on to starting the node.
    #[test]
    fn a_repair_without_seal_tail_warns_and_does_not_say_to_start_the_node() {
        for advice in [
            after_a_repair("leader", 7, false),
            after_an_unmeasured_repair("leader", 40, false),
        ] {
            assert!(
                advice.contains("may miss records this replica acknowledged"),
                "{advice}"
            );
            assert!(
                advice.contains("a fresh repair with --seal-tail into an empty directory"),
                "{advice}"
            );
            assert!(!advice.to_lowercase().contains("start"), "{advice}");
        }
        for advice in [
            after_a_repair("leader", 0, true),
            // It reaches the leader's last record, so it lacks nothing.
            after_a_repair("leader", 0, false),
            after_a_repair("leader", 7, true),
            after_an_unmeasured_repair("leader", 40, true),
        ] {
            assert!(
                advice.to_lowercase().contains("start") && !advice.contains("may miss"),
                "{advice}"
            );
        }
    }

    /// #240 (review): a node listed twice is refused, so a set is one entry
    /// per replica before anything is asked of it.
    #[test]
    fn a_replicas_config_naming_one_node_twice_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replicas.yaml");
        std::fs::write(
            &path,
            "range: { topic: t, topic_epoch: 1, range_id: 00000000-0000-0000-0000-000000000001, range_generation: 1 }\n\
             ca_cert: ca.pem\nclient_cert: c.pem\nclient_key: k.pem\n\
             replicas:\n\
               - { node_uuid: 00000000-0000-0000-0000-00000000000a, addr: \"127.0.0.1:1\", server_name: a }\n\
               - { node_uuid: 00000000-0000-0000-0000-00000000000a, addr: \"127.0.0.1:2\", server_name: a }\n",
        )
        .unwrap();
        let refused = load_config(&path).unwrap_err();
        assert!(
            refused.contains("more than once") && refused.contains("0000000a"),
            "{refused}"
        );
    }

    /// #240 (review): the replicas config must be for the range being
    /// audited, or its vectors would be read as that range's.
    #[test]
    fn a_replicas_config_for_another_range_is_refused_by_name() {
        let path = Path::new("replicas.yaml");
        let (this, other) = (Uuid::from_u128(1), Uuid::from_u128(2));
        assert!(refuse_other_range(path, this, this).is_ok());
        let refused = refuse_other_range(path, other, this).unwrap_err();
        assert!(
            refused.contains("replicas.yaml")
                && refused.contains(&other.to_string())
                && refused.contains(&this.to_string()),
            "{refused}"
        );
    }
    use vtop_protocol::ReplicaStatusResponse;

    fn config() -> NodeClientConfig {
        NodeClientConfig {
            range: RangeConfig {
                topic: "telemetry".into(),
                topic_epoch: 1,
                range_id: Uuid::from_u128(7),
                range_generation: 0,
            },
            transport: StatusTransport::default(),
            ca_cert: Some(PathBuf::from("ca.pem")),
            client_cert: Some(PathBuf::from("client.pem")),
            client_key: Some(PathBuf::from("client.key")),
            replicas: Vec::new(),
        }
    }

    fn report(role: ReplicaRole, committed: Option<u64>) -> ReplicaReport {
        ReplicaReport {
            node_uuid: Uuid::from_u128(committed.unwrap_or(0) as u128 + 1),
            addr: "127.0.0.1:9300".into(),
            role,
            outcome: match committed {
                Some(offset) => Ok(ReplicaStatusResponse {
                    local_committed_offset: offset,
                    next_offset: offset,
                }),
                None => Err("connection refused".into()),
            },
        }
    }

    #[test]
    fn lag_is_measured_against_the_declared_leader() {
        let reports = vec![
            report(ReplicaRole::Follower, Some(120)),
            report(ReplicaRole::Leader, Some(100)),
        ];
        let reference = reference(&reports).unwrap();
        assert_eq!(reference.offset, 100);
        assert!(
            reference.source == ReferenceSource::Leader,
            "a follower reading ahead of the leader must not become the reference; \
             the leader's boundary is what defines the range"
        );
    }

    #[test]
    fn without_a_leader_the_furthest_ahead_replica_is_the_reference_and_says_so() {
        let reports = vec![
            report(ReplicaRole::Follower, Some(80)),
            report(ReplicaRole::Follower, Some(140)),
        ];
        let reference = reference(&reports).unwrap();
        assert_eq!(reference.offset, 140);
        assert_eq!(
            reference.source,
            ReferenceSource::NoLeaderConfigured,
            "the weaker claim must be flagged as weaker"
        );
    }

    /// An unreachable leader must not silently promote a follower into the
    /// reference role without the output saying so.
    #[test]
    fn an_unreachable_leader_falls_back_to_a_flagged_reference() {
        let reports = vec![
            report(ReplicaRole::Leader, None),
            report(ReplicaRole::Follower, Some(60)),
        ];
        let reference = reference(&reports).unwrap();
        assert_eq!(reference.offset, 60);
        assert_eq!(
            reference.source,
            ReferenceSource::LeaderUnreachable,
            "a leader that was configured but did not answer is an outage, not a \
             deliberate leaderless query; reporting them identically hides the failure"
        );
    }

    #[test]
    fn nothing_answering_yields_no_reference_rather_than_zero() {
        let reports = vec![report(ReplicaRole::Leader, None)];
        assert!(
            reference(&reports).is_none(),
            "a reference of 0 would report every replica as perfectly caught up"
        );
    }

    #[test]
    fn json_reports_unreachable_replicas_instead_of_omitting_them() {
        let reports = vec![
            report(ReplicaRole::Leader, Some(100)),
            report(ReplicaRole::Follower, None),
        ];
        let reference = reference(&reports);
        let value = json_output(&config(), &reports, reference.as_ref());
        let replicas = value["replicas"].as_array().unwrap();
        assert_eq!(replicas.len(), 2);
        assert_eq!(replicas[1]["reachable"], serde_json::json!(false));
        assert!(replicas[1]["error"].is_string());
        assert_eq!(replicas[0]["lag_records"], serde_json::json!(0));
    }

    #[test]
    fn two_declared_leaders_are_rejected_rather_than_silently_picking_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.yaml");
        std::fs::write(
            &path,
            r#"
range:
  topic: telemetry
  topic_epoch: 1
  range_id: 00000000-0000-0000-0000-000000000007
  range_generation: 0
ca_cert: ca.pem
client_cert: client.pem
client_key: client.key
replicas:
  - node_uuid: 00000000-0000-0000-0000-000000000001
    addr: "127.0.0.1:9300"
    server_name: a
    role: leader
  - node_uuid: 00000000-0000-0000-0000-000000000002
    addr: "127.0.0.1:9301"
    server_name: b
    role: leader
"#,
        )
        .unwrap();
        let error = load_config(&path).unwrap_err();
        assert!(error.contains("more than one replica as leader"), "{error}");
    }

    #[test]
    fn a_config_with_no_replicas_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.yaml");
        std::fs::write(
            &path,
            r#"
range:
  topic: telemetry
  topic_epoch: 1
  range_id: 00000000-0000-0000-0000-000000000007
  range_generation: 0
ca_cert: ca.pem
client_cert: client.pem
client_key: client.key
replicas: []
"#,
        )
        .unwrap();
        assert!(load_config(&path).unwrap_err().contains("no replicas"));
    }

    /// A source ahead of the prefix is the ordinary case, and the gap is exact.
    #[test]
    fn the_gap_is_the_distance_from_the_adopted_prefix_to_the_source() {
        assert_eq!(remaining_gap(1_000, 940).unwrap(), 60);
        assert_eq!(
            remaining_gap(940, 940).unwrap(),
            0,
            "a source sitting exactly at the prefix end is caught up, not behind"
        );
    }

    /// A source BEHIND the adopted prefix is refused rather than reported as
    /// caught up.
    ///
    /// This is the case `saturating_sub` silently turned into success: the
    /// destination holds records the source disowned, and clamping to zero made
    /// the worst outcome the command can reach indistinguishable from the best
    /// one — the operator is told to start a replica that would serve a history
    /// the range no longer has.
    #[test]
    fn a_source_behind_the_adopted_prefix_is_refused_not_clamped_to_zero() {
        let error = remaining_gap(900, 940)
            .expect_err("a prefix ahead of its own source is divergence, not progress");
        assert!(
            error.contains("40 record(s) the source does not"),
            "the message must quantify the divergence so the operator can judge it: {error}"
        );
        // One record apart is still divergence. The check is not a tolerance.
        assert!(remaining_gap(939, 940).is_err());
    }

    /// A recorded divergence verdict outlives the command that reached it.
    ///
    /// This is the case that made the fix necessary: divergence is detected
    /// AFTER the tail is adopted, so the directory then looks exactly like a
    /// finished repair — marked, with an active segment. Without a durable
    /// verdict the next run reads it that way and tells the operator to start
    /// the replica, which would serve the very suffix the source disowned.
    #[test]
    fn a_recorded_divergence_verdict_refuses_a_later_repair() {
        let dir = tempfile::tempdir().unwrap();
        let diverged = dir.path().join(".vtop-repair-diverged");

        check_prior_divergence(dir.path(), &diverged)
            .expect("a directory nothing has condemned is repairable");

        std::fs::write(
            &diverged,
            b"the source is at offset 900 but the adopted prefix ends at 940",
        )
        .unwrap();
        let error = check_prior_divergence(dir.path(), &diverged)
            .expect_err("a condemned directory must not be repaired or started");
        assert!(
            error.contains("Do not start a replica"),
            "the verdict must contradict the start guidance explicitly: {error}"
        );
        assert!(
            error.contains("offset 900"),
            "the original finding must be carried forward, not just its existence: {error}"
        );
    }

    /// Repair's own bookkeeping is not content; anything else is.
    #[test]
    fn only_files_repair_did_not_write_make_a_directory_occupied() {
        let dir = tempfile::tempdir().unwrap();
        let occupied =
            |path: &Path| directory_is_occupied(path, std::fs::read_dir(path).unwrap()).unwrap();

        assert!(!occupied(dir.path()), "an empty directory is repairable");

        // All three of repair's own files, including the lock that is created
        // BEFORE the marker — the window a crash can leave behind.
        for name in [
            ".vtop-repair-owned",
            ".vtop-repair-lock",
            ".vtop-repair-diverged",
        ] {
            std::fs::write(dir.path().join(name), b"").unwrap();
        }
        assert!(
            !occupied(dir.path()),
            "a directory holding only files this command wrote must stay repairable, or a crash \
             between taking the lock and writing the marker strands it forever"
        );

        // A file that merely LOOKS like repair bookkeeping is not. This command
        // writes exactly three names, and log discovery ignores whatever it
        // does not recognise — so exempting the prefix would let a destination
        // somebody else left notes in pass as empty and be repaired over.
        std::fs::write(dir.path().join(".vtop-repair-notes"), b"not ours").unwrap();
        assert!(
            occupied(dir.path()),
            "only the three names this command writes are exempt, not the prefix"
        );
        std::fs::remove_file(dir.path().join(".vtop-repair-notes")).unwrap();

        std::fs::write(
            dir.path().join("00000000000000000000.segment"),
            b"real data",
        )
        .unwrap();
        assert!(
            occupied(dir.path()),
            "a sealed segment is somebody's history and must block an unmarked repair"
        );
    }

    /// #727: a copy that is done was recorded as a failure whenever the
    /// leader had taken a record meanwhile. The exit status still says so.
    #[test]
    fn a_finished_copy_is_audited_as_a_success_with_the_records_still_to_catch_up() {
        use vtop_observe::audit::Outcome;
        for (gap, exit_code) in [(Some(0), 0), (Some(3), 1), (None, 2)] {
            let copy = RepairedCopy {
                next_offset: 40,
                gap,
                report: None,
                warning: None,
            };
            assert_eq!(copy.exit_code(), exit_code);
            let record = repair_record(None, &Ok(copy));
            assert_eq!(record.outcome, Outcome::Success, "{gap:?}");
            assert_eq!(record.reason, None);
            assert_eq!(record.after["next_offset"], 40);
            assert_eq!(record.after["remaining_gap"], serde_json::json!(gap));
        }
        let record = repair_record(None, &Err("transfer from the leader: refused".to_owned()));
        assert_eq!(record.outcome, Outcome::Failure);
        assert!(record.reason.is_some_and(|why| why.contains("refused")));
        assert!(record.after.is_empty());
    }

    /// #727: a second repair must not call a directory repaired when no
    /// repair copied anything into it.
    #[test]
    fn a_tail_without_a_copied_segment_is_not_called_a_finished_repair() {
        let answer = |files: &[&str]| {
            let dir = tempfile::tempdir().unwrap();
            for file in files {
                std::fs::write(dir.path().join(file), b"").unwrap();
            }
            refuse_an_adopted_range(dir.path())
        };
        const FIRST: &str = "range-00000000000000000000.active";
        const LATER: &str = "range-00000000000000000040.active";
        const COPIED: &str = "range-00000000000000000000.segment";

        // Nothing yet, or a transfer cut short: the repair goes on.
        assert_eq!(answer(&[OWNER_MARKER, LOCK_FILE]), Ok(()));
        assert_eq!(answer(&[OWNER_MARKER, LOCK_FILE, COPIED]), Ok(()));

        let empty = answer(&[OWNER_MARKER, LOCK_FILE, FIRST, "epochs"]).unwrap_err();
        assert!(empty.contains("no repair copied anything"), "{empty}");
        assert!(!empty.contains("repaired already"), "{empty}");
        // Retention may since have removed every segment that was copied.
        for finished in [&[OWNER_MARKER, COPIED, LATER][..], &[OWNER_MARKER, LATER]] {
            let refusal = answer(finished).unwrap_err();
            assert!(refusal.contains("was repaired already"), "{refusal}");
        }
    }

    /// The verdict is on the disk, not merely in the page cache.
    #[test]
    fn the_divergence_verdict_is_written_durably() {
        let dir = tempfile::tempdir().unwrap();
        let diverged = dir.path().join(".vtop-repair-diverged");
        record_divergence(&diverged, "source at 900, prefix ends at 940").unwrap();
        assert_eq!(
            std::fs::read_to_string(&diverged).unwrap(),
            "source at 900, prefix ends at 940"
        );
        // And the precheck built on it agrees, so the two halves are wired
        // together rather than each correct alone.
        check_prior_divergence(dir.path(), &diverged)
            .expect_err("a recorded verdict must refuse the next repair");
    }

    // ----- reconfigure-range (#314) ----------------------------------------

    fn create_range(directory: &std::path::Path) -> SegmentSet {
        SegmentSet::create_in(
            &Env::real(),
            directory,
            vtop_log::SegmentDescriptor {
                segment_id: Uuid::from_u128(81),
                topic: "telemetry".into(),
                topic_epoch: 1,
                lineage: vtop_log::RangeLineage::root(Uuid::from_u128(82)),
                base_offset: 0,
            },
            vtop_log::SegmentConfig {
                max_record_bytes: 256,
                max_group_bytes: 512,
                max_segment_bytes: 512,
                max_segment_records: 100,
                index_stride: 2,
            },
        )
        .expect("the test range must build through the real create path")
    }

    /// The operator path end to end: a directory built through the real
    /// create path, reconfigured through the command's own function, opened
    /// again to prove the change is what a restarted node will read.
    #[test]
    fn reconfigure_range_applies_and_reports_through_the_operator_path() {
        let directory = tempfile::tempdir().unwrap();
        drop(create_range(directory.path()));

        reconfigure_range(
            directory.path(),
            vtop_log::RollThresholds {
                max_segment_bytes: Some(4096),
                max_group_bytes: Some(1024),
                ..Default::default()
            },
            false,
        )
        .expect("reconfiguring a healthy stopped range must succeed");

        let reopened = SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .expect("the reconfigured range must still open");
        assert_eq!(
            reopened.active().config().max_segment_bytes,
            4096,
            "the next node start reads the limits this command just wrote"
        );
    }

    /// The P1 the review caught: an interruption between a roll's seal and
    /// its successor-create leaves a tail-less range `open_in` refuses.
    /// Rerunning the command must BE the recovery, or a routine threshold
    /// change interrupted at the wrong instant strands the range.
    #[test]
    fn reconfigure_range_resumes_a_range_whose_tail_was_sealed_without_a_successor() {
        let directory = tempfile::tempdir().unwrap();
        let set = create_range(directory.path());
        drop(set);
        // Stage the crash layout through the real seal path: recover the
        // tail, append, and seal it with no successor — exactly what an
        // interruption between roll_in's two steps leaves behind.
        let active_path = directory
            .path()
            .join(format!("{}.active", vtop_log::segment_stem(0)));
        let mut active =
            vtop_log::ActiveSegment::recover(&active_path).expect("the created tail must recover");
        active
            .append_group(
                &[vtop_log::LogRecord {
                    producer_id: Uuid::from_u128(83),
                    producer_epoch: 0,
                    sequence: 0,
                    timestamp_millis: 1_700_000_000_000,
                    attributes: 0,
                    key: b"key".to_vec(),
                    value: b"value".to_vec(),
                }],
                vtop_log::Durability::Fsync,
            )
            .unwrap();
        drop(
            active
                .seal()
                .expect("sealing the tail stages the crash layout"),
        );

        reconfigure_range(
            directory.path(),
            vtop_log::RollThresholds {
                max_segment_bytes: Some(4096),
                max_group_bytes: Some(1024),
                ..Default::default()
            },
            false,
        )
        .expect("rerunning reconfigure-range must recover the interrupted layout, not refuse it");

        let reopened = SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .expect("the resumed range must open as a normal range again");
        assert_eq!(
            reopened.active().config().max_segment_bytes,
            4096,
            "the adopted tail must carry the reconfigured limits"
        );
        assert_eq!(
            reopened.sealed().len(),
            1,
            "the sealed segment from before the interruption is still the prefix"
        );
        assert_eq!(
            reopened.next_offset(),
            1,
            "the record sealed before the interruption is still the range's content"
        );
    }

    #[test]
    fn reconfigure_range_refuses_an_empty_override() {
        let directory = tempfile::tempdir().unwrap();
        drop(create_range(directory.path()));
        let error = reconfigure_range(directory.path(), vtop_log::RollThresholds::default(), false)
            .expect_err("an override that names no threshold has nothing to apply");
        assert!(
            error.contains("--max-"),
            "the refusal must name the flags that fix it, got: {error}"
        );
    }

    #[test]
    fn reconfigure_range_refuses_a_directory_holding_no_range() {
        let directory = tempfile::tempdir().unwrap();
        let error = reconfigure_range(
            directory.path(),
            vtop_log::RollThresholds {
                max_segment_bytes: Some(4096),
                ..Default::default()
            },
            false,
        )
        .expect_err("an empty directory holds nothing to reconfigure");
        assert!(
            error.contains("node YAML"),
            "the refusal must point a not-yet-created range at the YAML path, got: {error}"
        );
    }

    fn reconfigure_records(directory: &std::path::Path) -> Result<String, String> {
        reconfigure_range(
            directory,
            vtop_log::RollThresholds {
                max_segment_records: Some(200),
                ..Default::default()
            },
            false,
        )
    }

    fn files_in(directory: &std::path::Path) -> Vec<(std::ffi::OsString, Vec<u8>)> {
        let mut files: Vec<_> = std::fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap())
            .map(|entry| (entry.file_name(), std::fs::read(entry.path()).unwrap()))
            .collect();
        files.sort();
        files
    }

    /// A data node takes the lock file for a repair that was cut short, and
    /// does not start. So a refusal must not leave one where the node has yet
    /// to create its range, or to finish creating it (#727).
    #[test]
    fn a_refused_reconfigure_range_leaves_no_lock_where_a_first_start_is_due() {
        let whole = tempfile::tempdir().unwrap();
        drop(create_range(whole.path()));
        let name = format!("{}.active", vtop_log::segment_stem(0));
        let header = std::fs::read(whole.path().join(&name)).unwrap();

        // What a first start leaves when it is cut short: a part of the first
        // segment's header, or all of it without the commit boundary.
        for left in [None, Some(0), Some(header.len() / 2), Some(header.len())] {
            let directory = tempfile::tempdir().unwrap();
            if let Some(cut) = left {
                std::fs::write(directory.path().join(&name), &header[..cut]).unwrap();
            }
            let before = files_in(directory.path());
            let error = reconfigure_records(directory.path())
                .expect_err("there is no range whose thresholds could change");
            assert_eq!(
                files_in(directory.path()),
                before,
                "first segment cut at {left:?}: {error}"
            );
            let expected = if left.is_some() {
                "Start the node"
            } else {
                "node YAML"
            };
            assert!(error.contains(expected), "cut at {left:?}: {error}");
        }
    }

    /// A data node has the directory, also a paused one. The command waits for it to
    /// end, and then says who is in the way. It changes nothing.
    #[tokio::test]
    async fn reconfigure_range_is_refused_beside_a_data_node() {
        let directory = tempfile::tempdir().unwrap();
        drop(create_range(directory.path()));
        let node = directory_lock::RANGE.take(directory.path()).await.unwrap();
        let node = node.expect("a lock");
        let before = files_in(directory.path());
        let thresholds = vtop_log::RollThresholds {
            max_segment_records: Some(7),
            ..Default::default()
        };
        let error = reconfigure_locked(directory.path(), thresholds, false)
            .await
            .expect_err("a data node has the directory");
        assert!(error.contains("a data node runs on it already"), "{error}");
        assert_eq!(files_in(directory.path()), before);

        drop(node);
        reconfigure_locked(directory.path(), thresholds, false)
            .await
            .unwrap();
    }

    /// A lock that was there before can come from a real repair, so it stays.
    #[test]
    fn a_refused_reconfigure_range_keeps_a_lock_it_did_not_create() {
        let directory = tempfile::tempdir().unwrap();
        let lock = std::fs::File::create(directory.path().join(LOCK_FILE)).unwrap();
        let before = files_in(directory.path());

        // While the repair runs, the command says so.
        rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive).unwrap();
        let error = reconfigure_records(directory.path()).expect_err("a repair holds the lock");
        assert!(error.contains("already running"), "{error}");
        assert_eq!(files_in(directory.path()), before);

        // After it stopped, there is still no range, and its lock is evidence.
        drop(lock);
        let error = reconfigure_records(directory.path()).expect_err("there is no range");
        assert!(error.contains("no range found"), "{error}");
        assert_eq!(files_in(directory.path()), before);
    }
}

#[cfg(test)]
mod empty_history_warning_tests {
    use super::empty_history_warning;

    /// #618 review: the warning holds only when records were transferred.
    #[test]
    fn the_empty_history_warning_is_only_for_a_repair_that_moved_records() {
        assert_eq!(empty_history_warning("peer", None), None);
        assert_eq!(empty_history_warning("peer", Some(0)), None);
        let warning = empty_history_warning("peer", Some(40)).expect("records moved");
        assert!(warning.contains("\"unknown\""), "{warning}");
        assert!(warning.contains("recorded without verdicts"), "{warning}");
        assert!(warning.contains("restore it from backup"), "{warning}");
        assert!(warning.contains("promote-unproven"), "{warning}");
    }
}

#[cfg(test)]
mod promote_unproven_tests {
    use super::attesting_operator;

    /// #636: the override is refused without the explicit acceptance of
    /// data loss, before anything is sent, and it always names an operator.
    #[test]
    fn the_override_needs_the_acceptance_and_an_operator() {
        let refused = attesting_operator(false, Some("oncall".to_owned()), None).unwrap_err();
        assert!(refused.contains("--i-accept-data-loss"), "{refused}");
        assert!(refused.contains("backup"), "{refused}");
        assert_eq!(
            attesting_operator(true, Some(" oncall ".to_owned()), Some("env".to_owned())),
            Ok("oncall".to_owned()),
            "the flag wins over the environment"
        );
        assert_eq!(
            attesting_operator(true, None, Some("env-user".to_owned())),
            Ok("env-user".to_owned())
        );
        assert!(attesting_operator(true, None, None)
            .unwrap_err()
            .contains("--operator"));
        assert!(attesting_operator(true, Some("   ".to_owned()), None).is_err());
        assert!(attesting_operator(
            true,
            Some("x".repeat(vtop_meta::MAX_ATTESTATION_OPERATOR_BYTES + 1)),
            None
        )
        .is_err());
    }
}
