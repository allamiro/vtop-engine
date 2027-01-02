//! `vtopctl node accept-lost-records`: for a range whose acknowledged records are
//! on no replica any more (from v0.14.0, metadata feature level 12).
//!
//! No replica leads while it lacks records that a majority once confirmed, also not
//! under `promote-unproven`. That is so for ever if the disks that had them are gone.
//! Then an operator can say so, and the replica named here leads with what it has.
//!
//! The command first only shows what would be lost, and changes nothing. To accept
//! the loss it is run again with the mark that it showed. Metadata refuses any other
//! one, so nobody gives up more than was shown.

use crate::meta_tools::{published_through, ReplicaEpochVector};
use std::path::{Path, PathBuf};
use std::time::Duration;
use uuid::Uuid;
use vtop_meta::transport::AdminReadRangeReplicaPositionsResponse;
use vtop_meta::{ConfirmedOffset, EpochOf, Standing};
use vtop_protocol::ReplicaEpochStart;

/// What a copy of every directory is for, and what not to do meanwhile.
const FIRST: &str =
    "Before you accept it: bring back every replica whose disk may still hold the records; one \
     of them leads without this command. Then stop the replicas, copy every replica's data \
     directory aside, and start them again. Delete no file";

/// The transition records in one page.
const PAGE: u16 = 256;

#[derive(clap::Args, Debug)]
pub struct AcceptLostArgs {
    /// A `vtopctl meta` admin client YAML (endpoint and PEM paths).
    #[arg(long)]
    pub meta_config: PathBuf,
    /// The range's topic UUID.
    #[arg(long)]
    pub topic: Uuid,
    /// The range's UUID.
    #[arg(long)]
    pub range: Uuid,
    /// The replica (registered node UUID) that leads with what it has.
    #[arg(long)]
    pub replica: Uuid,
    /// A `vtopctl node status` config that names the range's replicas: ask
    /// each what it holds now, and compare --replica with what was
    /// confirmed.
    #[arg(long)]
    pub replicas: Option<PathBuf>,
    /// Per-replica deadline for --replicas.
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..=3600))]
    pub timeout_seconds: u64,
    /// The mark this command showed, OFFSET@EPOCH: the records below it may
    /// be lost.
    #[arg(long, value_parser = parse_mark)]
    pub accepted_mark: Option<vtop_meta::ConfirmedOffset>,
    /// Required with --accepted-mark: the statement that acknowledged
    /// records which --replica does not hold are given up.
    #[arg(long)]
    pub i_accept_data_loss: bool,
    /// Who accepts it, recorded with the acceptance [default: $USER].
    #[arg(long)]
    pub operator: Option<String>,
    /// The id of the acceptance [default: a new one, printed on stderr]. A
    /// run that timed out may or may not have been recorded: retry it with
    /// the SAME --request-id.
    #[arg(long)]
    pub request_id: Option<Uuid>,
}

/// The range, and the replica that is to lead with what it has.
#[derive(Clone, Copy, Debug)]
struct Named {
    topic: Uuid,
    range: Uuid,
    replica: Uuid,
}

/// What one replica said about itself: where its durable log ends, and its history.
type Holds = Result<(u64, Vec<ReplicaEpochStart>), String>;

/// What would be lost, as far as metadata and the replicas can say.
struct Shown {
    named: Named,
    recorded: AdminReadRangeReplicaPositionsResponse,
    /// The newest boundary that binds a promotion: its epoch and its offset.
    published: Option<(u64, u64)>,
    /// What each replica holds now. Empty if nobody was asked.
    holds: Vec<(Uuid, Holds)>,
}

/// `OFFSET@EPOCH`, as the command shows it.
fn mark_text(mark: ConfirmedOffset) -> String {
    format!("{}@{}", mark.offset, mark.epoch)
}

fn parse_mark(text: &str) -> Result<ConfirmedOffset, String> {
    let parsed = text.split_once('@').and_then(|(offset, epoch)| {
        Some(ConfirmedOffset {
            offset: offset.parse().ok()?,
            epoch: epoch.parse().ok()?,
        })
    });
    parsed.ok_or_else(|| {
        "the mark as this command shows it, OFFSET@EPOCH, for example 500@3".to_owned()
    })
}

/// The mark to accept, or why nothing is sent. Both flags are needed: one says that
/// records are lost, the other which.
fn accepted(
    mark: Option<ConfirmedOffset>,
    i_accept_data_loss: bool,
) -> Result<Option<ConfirmedOffset>, String> {
    match (mark, i_accept_data_loss) {
        (None, false) => Ok(None),
        (Some(mark), true) => Ok(Some(mark)),
        (Some(_), false) => Err(
            "every acknowledged record that --replica does not hold is given up by this. Bring \
             back a replica that holds them if you can. To proceed anyway, pass \
             --i-accept-data-loss as well (see docs/operate/lost-replica-disk.md)"
                .to_owned(),
        ),
        (None, true) => Err(
            "say which records are given up: run this without --i-accept-data-loss first. It shows \
             what is lost and the --accepted-mark to pass"
                .to_owned(),
        ),
    }
}

/// Read what metadata recorded and, if there is a client config for them, what the
/// replicas hold.
async fn read(
    meta_config: &Path,
    named: Named,
    replicas: Option<&Path>,
    timeout: Duration,
) -> Result<Shown, String> {
    let client = crate::meta_tools::open_client(meta_config)?;
    let client = &client;
    let recorded = client
        .read_range_replica_positions(named.topic, named.range)
        .await
        .map_err(|error| crate::meta_tools::replica_positions_unreadable(&error))?;
    let chain = crate::meta_tools::read_chain_consistently(
        move |from, limit| async move {
            client
                .read_range_transitions(named.topic, named.range, from, limit)
                .await
                .map_err(|error| error.to_string())
        },
        1,
        PAGE,
    )
    .await?;
    crate::meta_tools::note_redirects(client);
    let holds = match replicas {
        Some(path) => holdings(path, timeout, named.range).await?,
        None => Vec::new(),
    };
    let Some((chain, _)) = chain.filter(|_| recorded.range_found) else {
        return Err(format!("range {} not found", named.range));
    };
    Ok(Shown {
        named,
        recorded,
        published: published_through(&chain),
        holds,
    })
}

async fn holdings(
    path: &Path,
    timeout: Duration,
    range: Uuid,
) -> Result<Vec<(Uuid, Holds)>, String> {
    let histories: Vec<ReplicaEpochVector> =
        crate::node_tools::epoch_vectors(path, timeout, range).await?;
    let ends = crate::node_tools::durable_ends(path, timeout).await?;
    let holds = histories.into_iter().map(|(node, _, history)| {
        let end = ends.iter().find(|(asked, _)| *asked == node);
        let end = end.map_or(Err("not asked".to_owned()), |(_, end)| end.clone());
        (node, end.and_then(|end| Ok((end, history?))))
    });
    Ok(holds.collect())
}

impl Shown {
    /// The mark that an operator accepts: offset and epoch 0 if none is recorded.
    fn mark(&self) -> ConfirmedOffset {
        let mark = self.recorded.positions.as_ref().map(|record| record.mark);
        mark.map_or_else(ConfirmedOffset::default, |mark| ConfirmedOffset {
            offset: mark.offset,
            epoch: mark.epoch,
        })
    }

    /// Below the level no mark is recorded and no loss can be accepted.
    fn can_be_accepted(&self) -> bool {
        self.recorded.feature_level >= vtop_meta::REPLICA_POSITIONS_FEATURE_LEVEL
    }

    /// Up to where the named replica has to hold the range's records.
    fn needed(&self) -> u64 {
        let published = self.published.map_or(0, |(_, boundary)| boundary);
        published.max(self.mark().offset)
    }

    /// How the named replica's log compares, if it was asked and answered: by the
    /// rule that the replica itself goes by.
    fn standing(&self) -> Option<(u64, Standing)> {
        let (_, holds) = self
            .holds
            .iter()
            .find(|(node, _)| *node == self.named.replica)?;
        let (end, history) = holds.as_ref().ok()?;
        let epoch_of = |offset: u64| {
            let owner = history.iter().rev().find(|it| it.start_offset <= offset);
            owner.map(|owner| owner.epoch)
        };
        let epoch_of: Option<EpochOf<'_>> = match history.is_empty() {
            true => None,
            false => Some(&epoch_of),
        };
        let below = Standing::EndsBelow {
            mark: self.needed(),
        };
        let standing = match &self.recorded.positions {
            _ if *end < self.needed() => below,
            Some(record) => record.standing_of(*end, epoch_of),
            None => Standing::HoldsTheMark,
        };
        Some((*end, standing))
    }

    /// What the named replica lacks, in words.
    fn loss(&self) -> String {
        let replica = self.named.replica;
        let needed = self.needed();
        match self.standing() {
            None => format!(
                "{replica} did not say what it holds. Every record below offset {needed} that it \
                 does not hold is lost"
            ),
            Some((end, Standing::EndsBelow { mark })) => format!(
                "{replica} ends at offset {end}: {} acknowledged record(s), from offset {end} to \
                 {}, are lost, and so are the newer ones that it does not hold",
                mark - end,
                mark - 1
            ),
            Some((_, Standing::AnotherRecord(found))) => format!(
                "{replica} has as many records, and another one before offset {}: of epoch {}, and \
                 not of epoch {}. Every acknowledged record that it has another one for is lost",
                found.offset,
                found.own.map_or("unknown".to_owned(), |own| own.to_string()),
                found.recorded
            ),
            Some((_, Standing::AnotherName(found))) => {
                format!(
                "{replica} may have another record before offset {}: its history says epoch {}, \
                 and epoch {} was reported. It leads without this command once every replica \
                 answers and agrees with it",
                found.offset,
                found.own.map_or("unknown".to_owned(), |own| own.to_string()),
                found.recorded
            )
            }
            Some((end, Standing::HoldsTheMark)) => format!(
                "{replica} ends at offset {end} and nothing says that it lacks an acknowledged \
                 record. If it does not lead, look for another reason first: its log says which"
            ),
        }
    }

    /// `again`: the command that accepts what is shown here.
    fn lines(&self, again: &str) -> Vec<String> {
        let mut lines =
            crate::meta_tools::replica_positions_lines(self.named.range, &self.recorded);
        lines.extend(self.published.map(|(epoch, boundary)| {
            format!("published boundary offset {boundary} at epoch {epoch}")
        }));
        for (node, holds) in &self.holds {
            lines.push(match holds {
                Ok((end, history)) => {
                    let last = history
                        .last()
                        .map_or("no epoch history".to_owned(), |last| {
                            format!("newest epoch {}", last.epoch)
                        });
                    format!("{node} holds records up to offset {end} now, {last}")
                }
                Err(error) => format!("{node} did not say what it holds: {error}"),
            });
        }
        if !self.can_be_accepted() {
            lines.push(format!(
                "no loss can be accepted below metadata feature level {}. The way out there is \
                 `vtopctl node promote-unproven` (docs/operate/lost-replica-disk.md)",
                vtop_meta::REPLICA_POSITIONS_FEATURE_LEVEL
            ));
        } else {
            lines.push(self.loss());
            lines.push(format!("{FIRST} (docs/operate/lost-replica-disk.md)"));
            lines.push(format!("To accept the loss: {again}"));
        }
        lines.push("nothing was recorded".to_owned());
        lines
    }

    fn json(&self) -> serde_json::Value {
        let (topic, range) = (self.named.topic, self.named.range);
        let mut report = crate::meta_tools::replica_positions_json(topic, range, &self.recorded);
        report["replica_node_uuid"] = serde_json::json!(self.named.replica);
        report["published_boundary"] = serde_json::json!(self.published.map(|(_, at)| at));
        let holds = self.holds.iter().map(|(node, holds)| {
            let (end, error) = match holds {
                Ok((end, _)) => (Some(*end), None),
                Err(error) => (None, Some(error)),
            };
            serde_json::json!({ "node_uuid": node, "offset": end, "error": error })
        });
        report["holds_now"] = holds.collect();
        report["replica_finding"] = serde_json::json!(self.standing().map(|(_, it)| match it {
            Standing::HoldsTheMark => "holds_the_mark",
            Standing::EndsBelow { .. } => "ends_below",
            Standing::AnotherRecord(_) => "another_record",
            Standing::AnotherName(_) => "another_epoch",
        }));
        let mark = self.can_be_accepted().then(|| mark_text(self.mark()));
        report["accepted_mark_to_pass"] = serde_json::json!(mark);
        report["loss_accepted"] = serde_json::json!(false);
        report
    }
}

/// Show the loss, or record that an operator accepts it.
pub(crate) async fn run(args: AcceptLostArgs, json: bool) -> Result<i32, String> {
    let AcceptLostArgs {
        meta_config,
        topic,
        range,
        replica,
        replicas,
        timeout_seconds,
        accepted_mark,
        i_accept_data_loss,
        operator,
        request_id,
    } = args;
    let request_id = request_id.unwrap_or_else(Uuid::new_v4);
    let agreed = accepted(accepted_mark, i_accept_data_loss).and_then(|mark| match mark {
        Some(mark) => Ok(Some((
            mark,
            crate::node_tools::operator_of_this_run(operator)?,
        ))),
        None => Ok(None),
    });
    let (mark, operator) = match agreed {
        Ok(Some(agreed)) => agreed,
        Ok(None) => {
            let named = Named {
                topic,
                range,
                replica,
            };
            let timeout = Duration::from_secs(timeout_seconds);
            let shown = read(&meta_config, named, replicas.as_deref(), timeout).await?;
            if json {
                let report = crate::report::pretty(&shown.json());
                println!("{}", report.map_err(|error| error.to_string())?);
            } else {
                let again = format!(
                    "vtopctl node accept-lost-records --meta-config {} --topic {topic} --range \
                     {range} --replica {replica} --accepted-mark {} --i-accept-data-loss",
                    meta_config.display(),
                    mark_text(shown.mark())
                );
                for line in shown.lines(&again) {
                    println!("{line}");
                }
            }
            return Ok(0);
        }
        Err(refusal) => {
            // A refused destructive action is on the record as well (#694).
            let mut params = Vec::new();
            if let Some(mark) = accepted_mark {
                params.push(("accepted_mark", mark.offset));
                params.push(("accepted_mark_epoch", mark.epoch));
            }
            crate::node_tools::refused_attestation(
                request_id, topic, range, replica, params, &refusal,
            );
            return Err(refusal);
        }
    };
    let given_up = mark_text(mark);
    // On stderr in both modes, so a --json run still learns the id it must retry with.
    eprintln!(
        "recording acceptance {request_id}: {replica} leads range {range} with what it holds at \
         its next promotion, and every other record below the mark {given_up} is given up \
         (operator {operator:?}). If this run times out, retry with --request-id {request_id}"
    );
    let command = vtop_meta::MetadataCommand::AcceptLostRecords {
        env: vtop_meta::CommandEnvelope {
            request_id,
            issued_at_ms: chrono::Utc::now().timestamp_millis(),
        },
        topic_uuid: topic,
        range_uuid: range,
        replica_node_uuid: replica,
        operator,
        accepted_mark: mark,
    };
    crate::meta_tools::propose_and_print(&meta_config, command, json)
        .await
        .map_err(|error| explain_refusal(&error))?;
    if !json {
        println!(
            "acceptance {request_id} recorded. {replica} uses it up with its next promotion, if \
             it runs as a candidate; `vtopctl meta transitions` shows that as ATTESTED. Until \
             then a replica that holds the records can still lead, and nothing is lost"
        );
    }
    Ok(0)
}

/// What the command says when metadata refuses the acceptance for its level. The
/// rest is passed on: a wrong mark is refused with the recorded one.
fn explain_refusal(error: &str) -> String {
    let needed = vtop_meta::REPLICA_POSITIONS_FEATURE_LEVEL;
    let refusal = vtop_meta::transport::TransportError::Protocol(error.to_owned());
    if vtop_meta::transport::refuses_replica_positions(&refusal)
        || error.contains("unknown command kind tag 43")
    {
        return format!(
            "no loss can be accepted below metadata feature level {needed}, and nothing was \
             recorded. Below it the way out is `vtopctl node promote-unproven`. Metadata said: \
             {error}"
        );
    }
    error.to_owned()
}

#[cfg(test)]
mod tests;
