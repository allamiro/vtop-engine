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
//!
//! It offers no loss to accept where there may be none: nobody asked the replicas, one of
//! them holds the mark, the named one did not answer, or somebody leads the range. What it
//! says of a replica is by where its log ends and by its epoch history, as far as they
//! tell. They do not show that a record is the acknowledged one, only that it may be
//! another one.

use crate::meta_tools::{published_boundaries, ReplicaEpochVector};
use std::path::{Path, PathBuf};
use std::time::Duration;
use uuid::Uuid;
use vtop_broker::fencing_epochs::{compare_lineages, end_on_disk, EpochStart, Lineage};
use vtop_meta::transport::{
    AdminLeaseView, AdminReadRangeReplicaPositionsResponse, AdminTransitionView,
};
use vtop_meta::{
    ConfirmedOffset, Disagreement, EpochOf, PromotionAttestation, PromotionOutcome, Standing,
    TransitionOutcome,
};
use vtop_protocol::ReplicaEpochStart;

/// What a copy of every directory is for, and what not to do meanwhile.
const FIRST: &str =
    "Before you accept it: bring back every replica whose disk may still hold the records; one \
     of them can lead without this command. Then stop the replicas, copy every replica's data \
     directory aside, and start them again. Delete no file";

/// For a replica that holds the mark, and is no candidate that could win.
const CANNOT_LEAD: &str =
    "If it can never lead, because it is not in the replica set or its disk is failing, put it \
     back in the set, or copy its log to a good disk if it can be read. Stop it and run this again \
     only if it is given up";

/// The transition records in one page.
const PAGE: u16 = 256;

/// The deadline per replica if none is given.
const ASKED_FOR_SECONDS: u64 = 5;

/// A leader renews its lease within this, with the default timing (every 5 seconds).
const RENEWED_WITHIN: Duration = Duration::from_secs(6);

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
    /// each what it holds now, and compare it with what was confirmed. With
    /// --accepted-mark the same is asked again before anything is sent. No loss
    /// is offered or accepted without it: one of them may hold the records.
    #[arg(long)]
    pub replicas: Option<PathBuf>,
    /// Per-replica deadline for --replicas.
    #[arg(long, default_value_t = ASKED_FOR_SECONDS, value_parser = clap::value_parser!(u64).range(1..=3600))]
    pub timeout_seconds: u64,
    /// The mark this command showed, OFFSET@EPOCH: the records below it may
    /// be lost.
    #[arg(long, value_parser = parse_mark)]
    pub accepted_mark: Option<vtop_meta::ConfirmedOffset>,
    /// Required with --accepted-mark: the statement that acknowledged
    /// records which --replica does not hold are given up.
    #[arg(long)]
    pub i_accept_data_loss: bool,
    /// The id of the statement that this acceptance takes the place of: an
    /// attestation or an accepted loss that no promotion has used yet. This
    /// command shows it, and accepts nothing while there is one that is not
    /// named here.
    #[arg(long)]
    pub replaces: Option<Uuid>,
    /// Who accepts it, recorded with the acceptance [default: $USER].
    #[arg(long)]
    pub operator: Option<String>,
    /// The id of the acceptance [default: a new one, printed on stderr]. A
    /// run that timed out may or may not have been recorded: retry it with
    /// the SAME --request-id. Only the same run: another --replica or
    /// --accepted-mark needs a new id.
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
type Holds = Result<(u64, Vec<EpochStart>), String>;

/// The attestation that the next promotion can use, or why it is not known.
type Live = Result<Option<PromotionAttestation>, String>;

/// Who was granted the range last, if the lease was not released.
#[derive(Clone, Copy, Debug)]
struct Holder {
    lease: AdminLeaseView,
    /// The lease has not run out at `read_at_ms`, by the clock of this machine.
    is_live: bool,
    read_at_ms: i64,
    /// Its promotion was recorded.
    was_promoted: bool,
}

impl Holder {
    /// Until when the lease runs, and what to do if its holder is gone. By the clock of
    /// this machine, which metadata judges the acceptance by as well.
    fn until(&self, now_ms: i64) -> String {
        let Some(deadline) = self.lease.expires_at_ms else {
            return "Its lease has no end. If that node is gone, release the lease first, with the \
                    program that granted it (docs/operate/troubleshooting.md)"
                .to_owned();
        };
        let at = chrono::DateTime::from_timestamp_millis(deadline);
        let at = at.map_or(format!("{deadline} ms"), |at| {
            at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        });
        let left = deadline.saturating_sub(now_ms).max(0) as u64;
        format!(
            "Its lease runs until {at}, {} s from now by the clock of this machine. If that node \
             is gone, run this again after that",
            left.div_ceil(1000)
        )
    }
}

/// What would be lost, as far as metadata and the replicas can say.
struct Shown {
    named: Named,
    recorded: AdminReadRangeReplicaPositionsResponse,
    /// The epoch and the boundary of every promotion that binds a later one.
    published: Vec<(u64, u64)>,
    holder: Option<Holder>,
    live: Live,
    /// What each replica holds now. `None` if nobody was asked.
    holds: Option<Vec<(Uuid, Holds)>>,
    /// Who led the range once, and who answered for a promotion of it.
    took_part: Vec<Uuid>,
    /// The recorded replica set, empty if none is recorded, or why it is not known.
    replica_set: Result<Vec<Uuid>, String>,
}

/// How what one replica holds compares with what was acknowledged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Judged {
    /// Where its log ends at least.
    end: u64,
    standing: Standing,
    /// From here on its records may be others than the acknowledged ones, as far as the
    /// epochs tell.
    may_differ_from: Option<u64>,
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

/// `path` for a shell, which may have spaces in it.
fn quoted(path: &Path) -> String {
    let text = path.display().to_string();
    let is_plain = |c: char| c.is_ascii_alphanumeric() || "/._-+:@%,=".contains(c);
    match !text.is_empty() && text.chars().all(is_plain) {
        true => text,
        false => format!("'{}'", text.replace('\'', r"'\''")),
    }
}

/// Read what metadata recorded and, if there is a client config for them, what the
/// replicas hold. The transition chain comes with it.
async fn read(
    meta_config: &Path,
    named: Named,
    replicas: Option<&Path>,
    timeout: Duration,
) -> Result<(Shown, Vec<AdminTransitionView>), String> {
    let client = crate::meta_tools::open_client(meta_config)?;
    let client = &client;
    let recorded = client
        .read_range_replica_positions(named.topic, named.range)
        .await
        .map_err(|error| crate::meta_tools::replica_positions_unreadable(&error))?;
    // Before the chain. A promotion that is recorded between the two is in the chain then,
    // and its holder is taken for the leader that it is.
    let lease = client
        .read_range_lease(named.topic, named.range)
        .await
        .map_err(|error| error.to_string())?
        .lease;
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
    let Some((chain, _)) = chain.filter(|_| recorded.range_found) else {
        return Err(format!("range {} not found", named.range));
    };
    let live = live_statement(client, named).await;
    let replica_set = match client
        .read_range_replica_set(named.topic, named.range)
        .await
    {
        Ok(Some(answer)) => Ok(answer.replica_set.map_or(Vec::new(), |set| set.members)),
        Ok(None) => Err("the metadata leader is of a release that does not say it".to_owned()),
        Err(error) => Err(error.to_string()),
    };
    crate::meta_tools::note_redirects(client);
    let holds = match replicas {
        Some(path) => Some(holdings(path, timeout, named.range).await?),
        None => None,
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    let holder = lease.map(|lease| Holder {
        lease,
        is_live: lease.expires_at_ms.is_none_or(|expires| expires > now_ms),
        read_at_ms: now_ms,
        was_promoted: chain
            .iter()
            .any(|view| view.epoch_to == lease.fencing_epoch && established(view).is_some()),
    });
    let shown = Shown {
        named,
        recorded,
        published: published_boundaries(&chain),
        holder,
        live,
        holds,
        took_part: took_part(&chain),
        replica_set,
    };
    Ok((shown, chain))
}

async fn live_statement(client: &vtop_meta::AdminClient, named: Named) -> Live {
    let read = client
        .read_promotion_attestation(named.topic, named.range)
        .await;
    read.map(|answer| answer.attestation)
        .map_err(|error| error.to_string())
}

/// Every node that led the range by a promotion in `chain`, or answered for it.
fn took_part(chain: &[AdminTransitionView]) -> Vec<Uuid> {
    let mut nodes: Vec<Uuid> = Vec::new();
    for view in chain {
        if let Some(PromotionOutcome::Established { quorum, .. }) = established(view) {
            let answered = quorum.iter().map(|answer| answer.node_uuid);
            nodes.extend(answered.chain([view.holder_to]));
        }
    }
    nodes.sort_unstable();
    nodes.dedup();
    nodes
}

/// The promotion that `view` records, if there was one.
fn established(view: &AdminTransitionView) -> Option<&PromotionOutcome> {
    match &view.outcome {
        TransitionOutcome::Reported {
            outcome: outcome @ PromotionOutcome::Established { .. },
            ..
        } => Some(outcome),
        _ => None,
    }
}

/// A lease that has run out by the clock of this machine may be a live one: the clock can
/// be ahead. Metadata refuses an acceptance by a clock that is far ahead. By one that is
/// only some seconds ahead it takes a short lease for one that ran out as well, or one
/// whose renewal is late. A leader that is there renews it, so that is waited for. The same
/// look finds an election that took place meanwhile.
async fn is_still_led(
    meta_config: &Path,
    named: Named,
    holder: Option<Holder>,
) -> Result<(), String> {
    let Some(holder) = holder.filter(|it| it.was_promoted && !it.is_live) else {
        return Ok(());
    };
    eprintln!(
        "the lease of {} has run out by the clock of this machine; looking for {} s whether it is \
         renewed",
        holder.lease.holder_node_uuid,
        RENEWED_WITHIN.as_secs()
    );
    let client = crate::meta_tools::open_client(meta_config)?;
    let until = tokio::time::Instant::now() + RENEWED_WITHIN;
    while tokio::time::Instant::now() < until {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let now = client
            .read_range_lease(named.topic, named.range)
            .await
            .map_err(|error| error.to_string())?
            .lease;
        if let Some(why) = now.and_then(|now| what_became_of(&holder.lease, &now)) {
            return Err(why);
        }
    }
    Ok(())
}

/// Why no loss is accepted now that the lease `was` is `now`. `None` if nothing changed.
fn what_became_of(was: &AdminLeaseView, now: &AdminLeaseView) -> Option<String> {
    let (holder, epoch) = (now.holder_node_uuid, now.fencing_epoch);
    if epoch != was.fencing_epoch {
        // An election, which says nothing about a clock.
        return Some(format!(
            "{holder} was granted epoch {epoch} meanwhile. Run this again: it shows whether the \
             range is led now, and what would be lost"
        ));
    }
    let is_later = now.expires_at_ms.zip(was.expires_at_ms);
    if is_later.is_some_and(|(now, was)| now > was) {
        return Some(format!(
            "the lease of the range was renewed while this ran: {holder} holds epoch {epoch}. So \
             the range may be led, and the clock of this machine is ahead. Compare it with the \
             clocks of the data nodes, and run this again without --accepted-mark"
        ));
    }
    (now != was).then(|| {
        format!(
            "the lease of the range changed while this ran: {holder} holds epoch {epoch}. Run this \
             again without --accepted-mark"
        )
    })
}

/// Why an acceptance that `replaces` a statement, or none, is not sent: another one is
/// there that nobody has used, and it would be gone without a word.
fn is_replaced_unseen(live: &Live, replaces: Option<Uuid>) -> Option<String> {
    match live {
        Err(error) => Some(format!(
            "whether somebody else named a replica or accepted a loss for this range could not be \
             read: {error}. This would replace that, so nothing was sent. Run it again"
        )),
        Ok(Some(live)) if replaces != Some(live.attestation_id) => Some(format!(
            "{} This would take its place, so nothing was sent. If you mean that, pass --replaces \
             {}. If not, ask {:?} first, or wait for {} to lead",
            stated(live),
            live.attestation_id,
            live.operator,
            live.replica_node_uuid
        )),
        Ok(_) => None,
    }
}

/// A statement that no promotion has used yet, in words.
fn stated(live: &PromotionAttestation) -> String {
    let what = live.accepted_mark.map_or(
        "a plain attestation, which accepts no loss,".to_owned(),
        |mark| format!("an accepted loss up to {}", mark_text(mark)),
    );
    format!(
        "{what} is recorded for {} as {} by {:?}, and no promotion has used it yet.",
        live.replica_node_uuid, live.attestation_id, live.operator
    )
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
        (node, end.and_then(|end| Ok((end, began(&history?)))))
    });
    Ok(holds.collect())
}

fn began(history: &[ReplicaEpochStart]) -> Vec<EpochStart> {
    let entry = |it: &ReplicaEpochStart| EpochStart {
        epoch: it.epoch,
        start_offset: it.start_offset,
    };
    history.iter().map(entry).collect()
}

/// The entry of `history` that the record at `offset` belongs to.
fn owner(history: &[EpochStart], offset: u64) -> Option<EpochStart> {
    let mut newest_first = history.iter().rev();
    newest_first.find(|it| it.start_offset <= offset).copied()
}

/// Where a log with `history` really ends whose status says `end`.
fn ends_at(end: u64, history: &[EpochStart]) -> u64 {
    end_on_disk(end, history.last().map(|last| last.start_offset))
}

impl Judged {
    fn finding(&self) -> &'static str {
        match self.standing {
            Standing::HoldsTheMark => "holds_the_mark",
            Standing::EndsBelow { .. } => "ends_below",
            Standing::AnotherRecord(_) => "another_record",
            Standing::AnotherName(_) => "another_epoch",
        }
    }

    /// It has every record up to `needed`, as far as anything tells.
    fn holds(&self, needed: u64) -> bool {
        self.standing == Standing::HoldsTheMark
            && self.may_differ_from.is_none_or(|from| from >= needed)
    }

    /// It may have every record up to `needed` or others in their place, and nothing but
    /// an operator's attestation of its log keeps it from leading.
    fn may_hold(&self, needed: u64) -> bool {
        let is_known_to_lack = matches!(
            self.standing,
            Standing::EndsBelow { .. } | Standing::AnotherRecord(_)
        );
        self.end >= needed && !is_known_to_lack && !self.holds(needed)
    }

    /// As the other replicas judge this one before they use an acceptance
    /// (`crates/vtop-node/src/lease_agent/recorded.rs`): by its disk it may have every
    /// record up to `needed`. One whose history does not reach down to the mark does not
    /// show that it has another record there.
    fn keeps_a_loss_unused(&self, needed: u64) -> bool {
        let shows_another = matches!(
            self.standing,
            Standing::AnotherRecord(Disagreement { own: Some(_), .. })
        );
        self.end >= needed && !shows_another
    }

    fn may_be_others(&self) -> String {
        self.may_differ_from.map_or(String::new(), |from| {
            format!(
                ". Its records from offset {from} on may be others than the acknowledged ones, and \
                 then those are lost as well"
            )
        })
    }
}

impl Shown {
    /// The mark that an operator accepts, as metadata works it out as well: offset and
    /// epoch 0 if no record is known to be acknowledged.
    fn mark(&self) -> ConfirmedOffset {
        vtop_meta::acknowledged_through(self.recorded.positions.as_ref(), &self.published)
    }

    /// Below the level no mark is recorded and no loss can be accepted.
    fn can_be_accepted(&self) -> bool {
        self.recorded.feature_level >= vtop_meta::REPLICA_POSITIONS_FEATURE_LEVEL
    }

    /// Those that were asked and said what they hold.
    fn answered(&self) -> impl Iterator<Item = (Uuid, u64, &[EpochStart])> {
        self.holds.iter().flatten().filter_map(|(node, holds)| {
            let (end, history) = holds.as_ref().ok()?;
            Some((*node, ends_at(*end, history), history.as_slice()))
        })
    }

    /// How what `node` holds compares, if it was asked and answered: by the rule that
    /// the replica itself goes by when it stands for election.
    fn judged(&self, node: Uuid) -> Option<Judged> {
        let (_, end, history) = self.answered().find(|(asked, ..)| *asked == node)?;
        let epoch_of = |offset: u64| owner(history, offset).map(|owner| owner.epoch);
        let epoch_of: Option<EpochOf<'_>> = match history.is_empty() {
            true => None,
            false => Some(&epoch_of),
        };
        let needed = self.mark().offset;
        let standing = match &self.recorded.positions {
            _ if end < needed => Standing::EndsBelow { mark: needed },
            Some(record) => record.standing_of(end, epoch_of),
            None => Standing::HoldsTheMark,
        };
        Some(Judged {
            end,
            standing,
            may_differ_from: self.may_differ_from(node, end, history, standing),
        })
    }

    /// The recorded mark, if it is all that is known to be acknowledged: then a
    /// comparison with it says something about every such record. `None` if a promotion
    /// published a boundary above it.
    fn mark_that_says_all(&self) -> Option<&vtop_meta::RecordedOffset> {
        let mark = self.recorded.positions.as_ref().map(|record| &record.mark);
        mark.filter(|mark| mark.offset >= self.mark().offset)
    }

    /// Why nobody can tell whether the records of `node`, which reaches the mark, are the
    /// acknowledged ones. `None` if the one at the mark was compared by its epoch.
    fn not_compared(&self, node: Uuid) -> Option<&'static str> {
        let (.., history) = self.answered().find(|(asked, ..)| *asked == node)?;
        if history.is_empty() {
            return Some("it has no epoch history that would show");
        }
        match self.mark_that_says_all() {
            None => Some(
                "a promotion published more than the leaders reported, and no epoch is known \
                 there that would show",
            ),
            Some(mark) if mark.epoch == 0 => {
                Some("metadata has no epoch for the record there that would show")
            }
            Some(_) => None,
        }
    }

    /// Every replica that holds all that is known to be acknowledged, as far as anything
    /// tells, with what follows from that.
    fn holders(&self) -> Vec<String> {
        let needed = self.mark().offset;
        let nodes = self.holds.iter().flatten().map(|(node, _)| *node);
        let holders = nodes.filter(|node| self.judged(*node).is_some_and(|it| it.holds(needed)));
        let said = holders.map(|node| match self.not_compared(node) {
            None => format!(
                "{node} holds the mark. Start it as a candidate: with enough others it leads, and \
                 no record up to offset {needed} is lost"
            ),
            Some(why) => format!(
                "{node} holds the mark by its offset, and {why} whether its records are the \
                 acknowledged ones. Start it as a candidate"
            ),
        });
        said.collect()
    }

    /// From where on the log of `node` may have parted from the acknowledged one: the
    /// first of
    ///
    /// * the record that metadata knows under another epoch, and the older ones of
    ///   that epoch if the acknowledged one is from before it,
    /// * the boundary of a promotion that is newer than everything in the log. The log
    ///   goes on behind it with records that this leader may not have had,
    /// * where another replica has records of a newer epoch.
    ///
    /// Not below a mark that was compared by its epoch. Nothing for a log without a
    /// history: there its records are not known at all.
    fn may_differ_from(
        &self,
        node: Uuid,
        end: u64,
        history: &[EpochStart],
        standing: Standing,
    ) -> Option<u64> {
        let newest = owner(history, end.checked_sub(1)?)?.epoch;
        let at_the_mark = match standing {
            Standing::AnotherRecord(found) | Standing::AnotherName(found) => {
                let last = found.offset.saturating_sub(1);
                let own = owner(history, last).filter(|own| own.epoch > found.recorded);
                Some(own.map_or(last, |own| own.start_offset))
            }
            Standing::HoldsTheMark | Standing::EndsBelow { .. } => None,
        };
        let promotions = self.published.iter();
        let not_followed = promotions
            .filter(|(epoch, boundary)| *epoch > newest && *boundary < end)
            .map(|(_, boundary)| *boundary);
        let of_another = self.answered().filter_map(|(other, other_end, theirs)| {
            let Lineage::DivergesAt(at) = compare_lineages(history, theirs) else {
                return None;
            };
            let is_newer = owner(theirs, at)?.epoch > owner(history, at)?.epoch;
            (other != node && at < end.min(other_end) && is_newer).then_some(at)
        });
        let compared = self.recorded.positions.as_ref().map(|record| record.mark);
        let compared =
            compared.filter(|mark| standing == Standing::HoldsTheMark && mark.epoch != 0);
        let first = not_followed.chain(of_another).chain(at_the_mark).min()?;
        let from = first.max(compared.map_or(0, |mark| mark.offset));
        (from < end).then_some(from)
    }

    /// Why there is no loss to accept, or none that is shown well enough.
    fn withheld(&self) -> Option<String> {
        let named = self.named.replica;
        if !self.can_be_accepted() {
            return Some(format!(
                "no loss can be accepted below metadata feature level {}. The way out there is \
                 `vtopctl node promote-unproven` (docs/operate/lost-replica-disk.md)",
                vtop_meta::REPLICA_POSITIONS_FEATURE_LEVEL
            ));
        }
        let leads = self.holder.filter(|it| it.is_live && it.was_promoted);
        if let Some(holder) = leads {
            let lease = holder.lease;
            return Some(format!(
                "{} leads the range at epoch {}, so there is no loss to accept. A replica that \
                 lacks records gets them from the leader, or from `vtopctl node repair`. {}",
                lease.holder_node_uuid,
                lease.fencing_epoch,
                holder.until(holder.read_at_ms)
            ));
        }
        let needed = self.mark().offset;
        if needed == 0 {
            return Some(
                "metadata knows of no acknowledged record of this range, so there is no loss to \
                 accept. The log of a candidate says why it does not lead"
                    .to_owned(),
            );
        }
        let holders = self.holders();
        if !holders.is_empty() {
            return Some(self.with_the_unheard(format!(
                "{}. If it cannot lead because the others have new disks, hold less than they \
                 confirmed, or have no epoch history, `vtopctl node promote-unproven` for it is \
                 enough. {CANNOT_LEAD}. No loss is offered here",
                holders.join(". ")
            )));
        }
        let Some(asked) = &self.holds else {
            return Some(
                "nobody asked the replicas what they hold, and one of them may have the records. \
                 Name them with --replicas, a `vtopctl node status` config. No loss is offered or \
                 accepted without it"
                    .to_owned(),
            );
        };
        match asked.iter().find(|(node, _)| *node == named) {
            None => Some(format!(
                "--replica {named} is not one of the replicas in the --replicas file, so nobody \
                 asked it what it holds. Name it there as well"
            )),
            Some((_, Err(error))) => Some(self.with_the_unheard(format!(
                "{named} did not say what it holds: {error}. So nobody can tell what would be \
                 lost, and it may hold the records itself. Start it, or run this where it can be \
                 reached. No loss is offered or accepted without its answer"
            ))),
            Some((_, Ok(_))) => None,
        }
    }

    /// `why` there is no loss to accept, and who may have the records besides.
    fn with_the_unheard(&self, why: String) -> String {
        [vec![why], self.unheard_lines()].concat().join(". ")
    }

    /// The replicas that may have records of this range, and did not say now what they
    /// hold: those that a leader reported, and where none did, and for one that came or
    /// went since, those in the file, those that took part in a promotion, and the
    /// replica set. One of them may be up, or come back.
    fn unheard(&self) -> Vec<Uuid> {
        let recorded = self.recorded.positions.iter().flat_map(|it| &it.positions);
        let recorded = recorded.map(|position| position.node_uuid);
        let asked = self.holds.iter().flatten().map(|(node, _)| *node);
        let set = self.replica_set.iter().flatten().copied();
        let known = recorded.chain(asked).chain(set);
        let mut unheard: Vec<Uuid> = Vec::new();
        for node in known.chain(self.took_part.iter().copied()) {
            let has_answered = self.answered().any(|(answered, ..)| answered == node);
            if !has_answered && !unheard.contains(&node) {
                unheard.push(node);
            }
        }
        unheard
    }

    fn unheard_lines(&self) -> Vec<String> {
        let named = self.named.replica;
        let unheard = self.unheard();
        let unheard = unheard.iter().filter(|node| **node != named).map(|node| {
            let was_asked = self.holds.iter().flatten().any(|(asked, _)| asked == node);
            let why = match was_asked {
                true => "did not say what it holds",
                false => "is not in the --replicas file",
            };
            format!("{node} {why}: it may hold the records")
        });
        let unread = self.replica_set.as_ref().err().map(|error| {
            format!(
                "the replica set of the range could not be read: {error}. A replica of it that is \
                 not named here may hold the records"
            )
        });
        unheard.chain(unread).collect()
    }

    /// What to know of the other replicas before the loss is accepted.
    fn others(&self) -> Vec<String> {
        let named = self.named.replica;
        let needed = self.mark().offset;
        let in_the_way = |node: Uuid| {
            let judged = self.judged(node);
            node != named && judged.is_some_and(|it| it.keeps_a_loss_unused(needed))
        };
        let nodes = self.answered().map(|(node, ..)| node);
        let keeping = nodes.filter(|node| in_the_way(*node)).map(|node| {
            format!(
                "{node} reaches the mark by what is on its disk, and may have the acknowledged \
                 records. While it answers, no loss that is accepted for {named} is used. Let it \
                 lead instead, with `vtopctl node promote-unproven` if it needs that. Stop it \
                 only if it can never lead, or if you know that its records are others"
            )
        });
        // As each says it, which is what it answers a candidate.
        let ends = self.holds.iter().flatten();
        let ends = ends.filter_map(|(node, holds)| Some((*node, holds.as_ref().ok()?.0)));
        let own_end = ends.clone().find(|(node, _)| *node == named);
        let longer = ends
            .filter(|(node, end)| own_end.is_some_and(|(_, own)| *end > own) && !in_the_way(*node));
        let longer = longer.map(|(node, end)| {
            format!(
                "{node} ends at offset {end}, above {named}. While it answers, {named} leads only \
                 if a majority ends no higher than {named}, and then {node} discards the rest if \
                 it does not know it to be acknowledged. Name {node} if it lacks less. If not, \
                 stop it, and start it on a new, empty directory once the loss is accepted"
            )
        });
        let mut others = self.unheard_lines();
        others.extend(keeping);
        others.extend(longer);
        others
    }

    /// What the named replica lacks, in words.
    fn loss(&self) -> String {
        let replica = self.named.replica;
        // Up to a boundary a majority held the records. Whether a producer was told so is
        // not known there.
        let (acknowledged, or_could_be) = match self.mark_that_says_all() {
            Some(_) => ("acknowledged record(s)", ""),
            None => ("record(s)", " that were acknowledged, or could have been"),
        };
        let Some(judged) = self.judged(replica) else {
            return format!("{replica} did not say what it holds");
        };
        let end = judged.end;
        let epoch = |epoch: Option<u64>| epoch.map_or("unknown".to_owned(), |it| it.to_string());
        let lacks = match judged.standing {
            Standing::EndsBelow { mark } => format!(
                "{replica} ends at offset {end}: at least {} {acknowledged}{or_could_be}, from \
                 offset {end} to {}, are lost, and so are newer ones that it does not hold",
                mark - end,
                mark - 1
            ),
            Standing::AnotherRecord(found) => format!(
                "{replica} has as many records, and another one before offset {}: of epoch {}, and \
                 not of epoch {}. Every acknowledged record that it has another one for is lost",
                found.offset,
                epoch(found.own),
                found.recorded
            ),
            Standing::AnotherName(found) => format!(
                "{replica} may have another record before offset {}: its history says epoch {}, \
                 and epoch {} was reported. It leads without this command once every replica \
                 answers and agrees with it, or with `vtopctl node promote-unproven`",
                found.offset,
                epoch(found.own),
                found.recorded
            ),
            Standing::HoldsTheMark => format!("{replica} ends at offset {end}"),
        };
        format!("{lacks}{}", judged.may_be_others())
    }

    /// What one replica holds, in words.
    fn holds_now(&self, node: Uuid, holds: &Holds) -> String {
        let (end, history) = match holds {
            Ok(holds) => holds,
            Err(error) => return format!("{node} did not say what it holds: {error}"),
        };
        let last = history.last();
        let last = last.map_or("no epoch history".to_owned(), |last| {
            format!("newest epoch {}", last.epoch)
        });
        let on_disk = ends_at(*end, history);
        let disputed = match on_disk > *end {
            true => format!(
                ". Its disk has more, up to offset {on_disk}: it keeps them apart, because the \
                 last candidate did not have them"
            ),
            false => String::new(),
        };
        let needed = self.mark().offset;
        let judged = self.judged(node);
        let more = judged.map_or(String::new(), |it| it.may_be_others());
        let is_enough = match judged.is_some_and(|it| needed > 0 && it.may_hold(needed)) {
            true => format!(
                ". It reaches the mark: it may have the acknowledged records or others, and \
                 `vtopctl node promote-unproven` is enough for it. That accepts no loss up to \
                 offset {needed}"
            ),
            false => String::new(),
        };
        format!("{node} holds records up to offset {end} now, {last}{disputed}{more}{is_enough}")
    }

    fn lease_line(&self) -> String {
        let Some(holder) = self.holder else {
            return "nobody holds the lease".to_owned();
        };
        let state = match (holder.is_live, holder.was_promoted) {
            (true, true) => "and leads",
            (true, false) => "and was not promoted yet",
            (false, _) => "which has run out by the clock of this machine",
        };
        format!(
            "{} holds the lease of epoch {}, {state}",
            holder.lease.holder_node_uuid, holder.lease.fencing_epoch
        )
    }

    /// What an operator stated before, and no promotion has used yet.
    fn live_line(&self) -> Option<String> {
        let live = match &self.live {
            Ok(live) => live.as_ref()?,
            Err(error) => {
                return Some(format!("whether a loss was accepted is not known: {error}"))
            }
        };
        Some(format!(
            "{} A new one takes its place, and has to name it with --replaces",
            stated(live)
        ))
    }

    /// The id of a statement that the acceptance takes the place of.
    fn replaces(&self) -> Option<Uuid> {
        let live = self.live.as_ref().ok()?.as_ref();
        live.map(|live| live.attestation_id)
    }

    /// The command that accepts what is shown here.
    fn again(&self, meta_config: &Path, replicas: Option<&Path>, timeout_seconds: u64) -> String {
        let Named {
            topic,
            range,
            replica,
        } = self.named;
        let mut again = format!(
            "vtopctl node accept-lost-records --meta-config {} --topic {topic} --range {range} \
             --replica {replica}",
            quoted(meta_config)
        );
        if let Some(path) = replicas {
            again += &format!(" --replicas {}", quoted(path));
        }
        if timeout_seconds != ASKED_FOR_SECONDS {
            again += &format!(" --timeout-seconds {timeout_seconds}");
        }
        if let Some(replaces) = self.replaces() {
            again += &format!(" --replaces {replaces}");
        }
        let mark = mark_text(self.mark());
        again + &format!(" --accepted-mark {mark} --i-accept-data-loss")
    }

    /// `again`: the command that accepts what is shown here.
    fn lines(&self, again: &str) -> Vec<String> {
        let mut lines =
            crate::meta_tools::replica_positions_lines(self.named.range, &self.recorded);
        let published = vtop_meta::published_through(&self.published);
        lines.extend(published.map(|(epoch, boundary)| {
            format!("published boundary offset {boundary} at epoch {epoch}")
        }));
        lines.push(self.lease_line());
        lines.extend(self.live_line());
        let asked = self.holds.iter().flatten();
        lines.extend(asked.map(|(node, holds)| self.holds_now(*node, holds)));
        match self.withheld() {
            Some(why) => lines.push(why),
            None => {
                lines.push(self.loss());
                lines.extend(self.others());
                lines.push(format!("{FIRST} (docs/operate/lost-replica-disk.md)"));
                lines.push(format!("To accept the loss: {again}"));
            }
        }
        lines.push("nothing was recorded".to_owned());
        lines
    }

    fn json(&self) -> serde_json::Value {
        let (topic, range) = (self.named.topic, self.named.range);
        let mut report = crate::meta_tools::replica_positions_json(topic, range, &self.recorded);
        let published = vtop_meta::published_through(&self.published);
        report["replica_node_uuid"] = serde_json::json!(self.named.replica);
        report["published_boundary"] = serde_json::json!(published.map(|(_, at)| at));
        report["lease"] = serde_json::json!(self.holder.map(|holder| serde_json::json!({
            "holder_node_uuid": holder.lease.holder_node_uuid,
            "fencing_epoch": holder.lease.fencing_epoch,
            "expires_at_ms": holder.lease.expires_at_ms,
            "live": holder.is_live,
            "promoted": holder.was_promoted,
        })));
        let live = self.live.as_ref().ok().and_then(Option::as_ref);
        report["live_attestation"] = serde_json::json!(live.map(|live| serde_json::json!({
            "attestation_id": live.attestation_id,
            "replica_node_uuid": live.replica_node_uuid,
            "operator": live.operator,
            "accepted_mark": live.accepted_mark.map(mark_text),
        })));
        report["live_attestation_error"] = serde_json::json!(self.live.as_ref().err());
        let holds = self.holds.iter().flatten().map(|(node, holds)| {
            let (end, error) = match holds {
                Ok((end, _)) => (Some(*end), None),
                Err(error) => (None, Some(error)),
            };
            let judged = self.judged(*node);
            let on_disk = judged.map(|it| it.end);
            serde_json::json!({
                "node_uuid": node,
                "offset": end,
                "offset_on_disk": on_disk,
                "finding": judged.map(|it| it.finding()),
                "may_differ_from": judged.and_then(|it| it.may_differ_from),
                "error": error,
            })
        });
        report["holds_now"] = holds.collect();
        report["may_hold_the_records"] = serde_json::json!(self.unheard());
        report["replica_set_error"] = serde_json::json!(self.replica_set.as_ref().err());
        let named = self.judged(self.named.replica);
        report["replica_finding"] = serde_json::json!(named.map(|it| it.finding()));
        let withheld = self.withheld();
        let mark = withheld.is_none().then(|| mark_text(self.mark()));
        let replaces = self.replaces().filter(|_| mark.is_some());
        report["accepted_mark_to_pass"] = serde_json::json!(mark);
        report["replaces_to_pass"] = serde_json::json!(replaces);
        report["withheld"] = serde_json::json!(withheld);
        report["loss_accepted"] = serde_json::json!(false);
        report
    }
}

/// What metadata has of an acceptance with the id of this run already.
#[derive(Debug, PartialEq, Eq)]
enum Earlier {
    /// Nothing.
    None,
    /// The same one. It is sent again, and answered as the first time.
    Live,
    /// The same one, and the promotion at this epoch used it up.
    UsedAt(u64),
}

/// Whether metadata has an acceptance under `id`. It answers a request id as the first
/// time and does not look at the command again, so one that differs is refused here.
fn earlier(
    id: Uuid,
    replica: Uuid,
    mark: ConfirmedOffset,
    live: Option<&PromotionAttestation>,
    chain: &[AdminTransitionView],
) -> Result<Earlier, String> {
    let used = chain.iter().rev().find_map(|view| {
        let used = established(view)?.attestation()?;
        (used.attestation_id == id).then_some((used, Earlier::UsedAt(view.epoch_to)))
    });
    let live = live.filter(|live| live.attestation_id == id);
    let Some((stated, found)) = live.map(|live| (live, Earlier::Live)).or(used) else {
        return Ok(Earlier::None);
    };
    if stated.replica_node_uuid == replica && stated.accepted_mark == Some(mark) {
        return Ok(found);
    }
    let accepted = stated.accepted_mark.map_or("no loss".to_owned(), |mark| {
        format!("a loss up to {}", mark_text(mark))
    });
    Err(format!(
        "--request-id {id} was used for replica {}, and {accepted} was accepted. Metadata would \
         answer that one again and record nothing. Leave --request-id out to get a new id",
        stated.replica_node_uuid
    ))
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
        replaces,
        operator,
        request_id,
    } = args;
    let is_retry = request_id.is_some();
    let request_id = request_id.unwrap_or_else(Uuid::new_v4);
    let agreed = accepted(accepted_mark, i_accept_data_loss).and_then(|mark| match mark {
        Some(mark) => Ok(Some((
            mark,
            crate::node_tools::operator_of_this_run(operator)?,
        ))),
        None => Ok(None),
    });
    let named = Named {
        topic,
        range,
        replica,
    };
    let timeout = Duration::from_secs(timeout_seconds);
    let asked = match agreed {
        Ok(Some((mark, operator))) => {
            // Once more, now that it is about to be recorded. Below the level metadata
            // refuses it, and says why.
            match read(&meta_config, named, replicas.as_deref(), timeout).await {
                Ok((shown, chain)) => {
                    let live = shown.live.as_ref().ok().and_then(Option::as_ref);
                    match earlier(request_id, replica, mark, live, &chain) {
                        Ok(Earlier::UsedAt(epoch)) => {
                            eprintln!(
                                "acceptance {request_id} was recorded, and {replica} used it up \
                                 with its promotion at epoch {epoch}. Nothing was sent"
                            );
                            if json {
                                let found = crate::report::pretty(&serde_json::json!({
                                    "request_id": request_id,
                                    "used_up_at_epoch": epoch,
                                    "sent": false,
                                }));
                                println!("{}", found.map_err(|error| error.to_string())?);
                            }
                            return Ok(0);
                        }
                        Ok(Earlier::Live) => {
                            // It was recorded when nobody was known to hold them.
                            for holder in shown.holders() {
                                eprintln!("{holder}. The acceptance is not used while it answers");
                            }
                            Ok((mark, operator))
                        }
                        Ok(Earlier::None) => {
                            let may_be_sent = may_be_sent(&meta_config, &shown, replaces).await;
                            may_be_sent.map(|()| (mark, operator))
                        }
                        Err(differs) => Err(differs),
                    }
                }
                Err(unread) => Err(unread),
            }
        }
        Ok(None) => {
            let (shown, _) = read(&meta_config, named, replicas.as_deref(), timeout).await?;
            if json {
                let report = crate::report::pretty(&shown.json());
                println!("{}", report.map_err(|error| error.to_string())?);
            } else {
                let again = shown.again(&meta_config, replicas.as_deref(), timeout_seconds);
                for line in shown.lines(&again) {
                    println!("{line}");
                }
            }
            return Ok(0);
        }
        Err(refusal) => Err(refusal),
    };
    let (mark, operator) = match asked {
        Ok(agreed) => agreed,
        Err(refusal) => {
            // A refused destructive action is on the record as well (#694).
            let mut params = Vec::new();
            if let Some(mark) = accepted_mark {
                params.push(("accepted_mark", mark.offset.to_string()));
                params.push(("accepted_mark_epoch", mark.epoch.to_string()));
            }
            params.extend(replaces.map(|id| ("replaces", id.to_string())));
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
    let is_there = async {
        // Metadata answers a request id that it knows without a look at the command.
        if !is_retry {
            return Ok(());
        }
        let unread = |error: String| {
            format!(
                "acceptance {request_id} was sent, and metadata answered. Whether it is recorded \
                 could not be read: {error}. Run this again with the same --request-id"
            )
        };
        let (shown, chain) = read(&meta_config, named, None, timeout)
            .await
            .map_err(unread)?;
        let other = shown.live_line();
        let live = shown.live.map_err(unread)?;
        match earlier(request_id, replica, mark, live.as_ref(), &chain)? {
            Earlier::None => Err(format!(
                "metadata has no acceptance {request_id}. It answered an earlier request with that \
                 id, or another statement has replaced this one{}. Leave --request-id out to get a \
                 new id",
                other.map_or(String::new(), |other| format!(": {other}"))
            )),
            Earlier::Live | Earlier::UsedAt(_) => Ok(()),
        }
    };
    let noted = crate::meta_tools::Noted {
        params: Vec::from_iter(replaces.map(|id| ("replaces", id.to_string()))),
        before: Vec::new(),
    };
    crate::meta_tools::propose_and_print_checked(&meta_config, command, json, noted, is_there)
        .await
        .map_err(|error| explain_refusal(&error, is_retry.then_some(request_id)))?;
    if !json {
        println!(
            "acceptance {request_id} recorded. {replica} uses it up with its next promotion, if \
             it runs as a candidate; `vtopctl meta transitions` shows that as ATTESTED. Until \
             then another replica can still lead, one that holds the records too. While one that \
             may have them answers, {replica} does not lead: its log names it. To take the \
             acceptance back, run `vtopctl node promote-unproven` for the replica that is to lead \
             instead"
        );
    }
    Ok(0)
}

/// Whether an acceptance of what is `shown` is sent, which takes the place of the
/// statement that it `replaces`. If not, why.
async fn may_be_sent(
    meta_config: &Path,
    shown: &Shown,
    replaces: Option<Uuid>,
) -> Result<(), String> {
    // Below the level metadata refuses it, and says why.
    if let Some(why) = shown.withheld().filter(|_| shown.can_be_accepted()) {
        return Err(why);
    }
    if let Some(why) = is_replaced_unseen(&shown.live, replaces) {
        return Err(why);
    }
    for other in shown.others() {
        eprintln!("{other}");
    }
    is_still_led(meta_config, shown.named, shown.holder).await?;
    // Once more, as somebody may have stated something while this looked at the lease.
    let client = crate::meta_tools::open_client(meta_config)?;
    let live = live_statement(&client, shown.named).await;
    is_replaced_unseen(&live, replaces).map_or(Ok(()), Err)
}

/// What the command says when metadata refuses the acceptance for its level, or refuses
/// it under an id that was `given`. The rest is passed on: a wrong mark is refused with
/// the recorded one.
fn explain_refusal(error: &str, given: Option<Uuid>) -> String {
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
    match given.filter(|_| error == crate::meta_tools::REJECTED) {
        Some(id) => format!(
            "{error}. Metadata answers --request-id {id} as it did the first time, whatever has \
             changed since. Leave --request-id out to ask anew"
        ),
        None => error.to_owned(),
    }
}

#[cfg(test)]
mod tests;
