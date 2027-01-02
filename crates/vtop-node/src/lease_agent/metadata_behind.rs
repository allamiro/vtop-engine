//! A node does not follow metadata that is older than its own epoch history.
//!
//! Every epoch a replica files comes from a grant of metadata, and metadata only
//! counts up. So once a range has been led, metadata that names a lower epoch than
//! a replica holds was put back from an older copy, or is not the metadata this
//! replica followed. It has forgotten more than the number: who the replicas are,
//! what the promotions proved, and that an override was used up. None of that can
//! be told from its answers. The number can, for as long as metadata has not
//! counted past it.
//!
//! So a node that finds it stops there. A follower takes no grant, and with it no
//! append and no fence at a later epoch. A leader stops serving, and nobody renews or
//! asks for the lease. An answer of one other replica is enough to stop a candidate:
//! with a set of replicas that metadata has forgotten, one is all there may be.
//!
//! What is no such case, and how it is told apart:
//!
//! * A grant between two reads. A node reads its own number before it asks
//!   metadata, and reads the lease again after it has heard the others.
//! * An epoch from the configuration. Up to `fencing_epoch` a number says nothing.
//!   Nor does one of a replica without records.
//! * A range that was led before it had a lease, or not at all. Metadata has no
//!   promotion for it. The node climbs above the numbers as it always did.
//! * An epoch that one replica names and has no entry for. It can be from that one's
//!   configuration, or from a leader that had not caught it up, and the answer does
//!   not tell the two apart. It does not count against a majority that holds records
//!   and knows nothing of it. While one of those is missing it does.
//!
//! The stop ends when metadata has counted past the number, above all when the newer
//! metadata is back. A node that only heard the number from others asks them again in
//! every round, whoever has the lease by then, and its stop ends when none of them
//! names it any more. Until then it follows nobody.
//!
//! If there is no newer metadata, an operator names a replica
//! (`vtopctl node promote-unproven`). That one then climbs above every number it has
//! heard and asks for the votes, as under any attestation: answers whose history does not
//! fit count as well. What the older copy still has is checked: the named replica does not
//! lead if its log ends below the copy's mark, or has another record there than the leader
//! that reported it wrote (feature level 12, [`super::recorded`]). Nothing stops an
//! operator who names a replica that lacks records acknowledged after the copy was made.
//! The runbook says how to choose. An attestation that may have been used before the copy
//! was put back does not count: see [`Found::takes`].
//!
//! LIMITS. Nothing of this is written down. Once metadata has counted past the
//! number there is nothing to see any more, whoever made it do that. Nor is there
//! where the copy is from before the first promotion, and where the replicas that
//! hold the number do not answer.

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

/// How far the clock of the operator's machine may be behind this node's. An
/// attestation that is older than the stop by more than this was not made because of
/// it.
const OPERATORS_CLOCK_BEHIND_MS: i64 = 5_000;

/// The longest wait of [`while_it_is_behind`], give or take a quarter.
const SLOWEST_WHILE_BEHIND: Duration = Duration::from_secs(8);

/// How long a node waits after `stops` rounds in a row that ended because metadata is
/// behind; `poll` if none did.
///
/// Metadata that was put back stops every node of every range at once. They all keep
/// asking, and the operator's commands and the ranges that go on need the same metadata.
/// So the wait doubles twice, and no two nodes wait as long as each other. It stays near
/// [`SLOWEST_WHILE_BEHIND`], because nothing else tells a node that the stop is over.
pub(crate) fn while_it_is_behind(stops: u32, poll: Duration, random: u64) -> Duration {
    let Some(doubled) = stops.checked_sub(1) else {
        return poll;
    };
    let whole = poll.saturating_mul(1 << doubled.min(2));
    let whole = whole.min(SLOWEST_WHILE_BEHIND).max(poll);
    let drawn = (whole / 2).mul_f64((random % 1_001) as f64 / 1_000.0);
    (whole - whole / 4 + drawn).max(poll)
}

/// Whether a node has stopped because metadata is behind, for its metrics.
#[derive(Debug, Default)]
pub struct MetadataBehind(AtomicBool);

impl MetadataBehind {
    pub fn is_behind(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }

    pub(crate) fn set(&self, behind: bool) {
        self.0.store(behind, Ordering::Relaxed);
    }
}

/// The epochs this node has on its own disk, to hold metadata against.
pub struct OwnEpochs {
    node_uuid: Uuid,
    view: BesideTheRuntime,
    /// `fencing_epoch` of this node's configuration. Its replica starts at it,
    /// whatever metadata has granted.
    configured: u64,
    shown: Arc<MetadataBehind>,
    /// For a follower: metadata's applied index at the last stop in a row, if there
    /// was one. The range was led in that metadata, and nothing takes that back.
    led_at: std::sync::Mutex<Option<u64>>,
}

impl OwnEpochs {
    pub fn new(
        node_uuid: Uuid,
        view: Arc<dyn CandidateLocalView>,
        configured: u64,
        shown: Arc<MetadataBehind>,
    ) -> Self {
        Self {
            node_uuid,
            view: BesideTheRuntime(view),
            configured,
            shown,
            led_at: std::sync::Mutex::default(),
        }
    }

    /// The highest epoch this node knows from a grant. Read it BEFORE metadata is
    /// asked: then no grant in between can make it the higher one. `None` when there
    /// is none, or the node cannot tell.
    pub(crate) fn number(&self) -> Option<u64> {
        let known = self.view.highest_epoch();
        // A file with the leader's history that cannot be read leaves its own.
        let known = known.or_else(|| self.view.epoch_starts().last().map(|last| last.epoch));
        known.filter(|epoch| *epoch > self.configured)
    }

    /// Without records there is nothing that metadata could make this node lose.
    fn holds_records(&self) -> bool {
        self.view.local_next_offset() != Some(0)
    }

    pub(crate) fn show(&self, behind: bool) {
        self.shown.set(behind);
    }

    /// Whether `recorded`, the range's epoch in an answer that was asked for after
    /// `number` was read, is behind it. Metadata's applied `index` is from the same
    /// answer. For a follower, which waits for what ends it.
    pub(crate) async fn finds_metadata_behind(
        &self,
        number: Option<u64>,
        (recorded, index): (u64, u64),
        admin: &dyn LeaseMetadata,
        (topic_uuid, range_uuid): (Uuid, Uuid),
        limit: Duration,
    ) -> Result<bool, String> {
        let led_at = self.led_at().take();
        let Some(number) = number.filter(|number| *number > recorded) else {
            return Ok(false);
        };
        if !self.holds_records() {
            return Ok(false);
        }
        // Once for each metadata, as an agent does.
        let is_known = led_at.is_some_and(|led_at| led_at <= index);
        if !is_known && !was_led(admin, topic_uuid, range_uuid, limit).await? {
            return Ok(false);
        }
        *self.led_at() = Some(index);
        say_it_stops(
            range_uuid,
            self.node_uuid,
            recorded,
            number,
            &[self.node_uuid],
        );
        Ok(true)
    }

    fn led_at(&self) -> std::sync::MutexGuard<'_, Option<u64>> {
        let led_at = self.led_at.lock();
        led_at.unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Whether metadata has a promotion of the range that succeeded. An error if it does
/// not say so within `limit`. The first grants are asked for alone: one of them mostly
/// led to one, and metadata keeps those.
async fn was_led(
    admin: &dyn LeaseMetadata,
    topic_uuid: Uuid,
    range_uuid: Uuid,
    limit: Duration,
) -> Result<bool, String> {
    let scan = async {
        let (mut from, mut limit) = (1, 8);
        loop {
            let page = admin
                .look_at_range_transitions(topic_uuid, range_uuid, from, limit)
                .await
                .map_err(|error| format!("read range transitions: {error}"))?;
            let established = |grant: &vtop_meta::AdminTransitionView| {
                matches!(
                    grant.outcome,
                    vtop_meta::TransitionOutcome::Reported {
                        outcome: vtop_meta::PromotionOutcome::Established { .. },
                        ..
                    }
                )
            };
            if page.transitions.iter().any(established) {
                return Ok::<bool, String>(true);
            }
            match page.transitions.last() {
                Some(last) if page.transitions.len() >= usize::from(limit) => {
                    (from, limit) = (last.epoch_to + 1, 256);
                }
                _ => return Ok(false),
            }
        }
    };
    tokio::time::timeout(limit, scan).await.unwrap_or_else(|_| {
        Err(format!(
            "read range transitions: no answer within {limit:?}"
        ))
    })
}

/// The highest epoch above `floor` among the `answers` of a set of `size`, and who
/// names one. Only replicas that hold records are heard.
///
/// One whose history has such an epoch has followed a leader there. One that names
/// it and has no entry may only have it from its configuration, so a majority that
/// knows nothing of it outweighs that one.
fn named_above(answers: &[EpochAnswer], floor: u64, size: usize) -> Option<(u64, Vec<Uuid>)> {
    let holding = || answers.iter().filter(|answer| answer.holds_records());
    let know_no_more = holding()
        .filter(|answer| answer.number().is_some_and(|number| number <= floor))
        .count();
    let outweighed = know_no_more >= crate::promotion::majority(size);
    let named: Vec<&EpochAnswer> = holding()
        .filter(|answer| {
            answer.last_epoch > Some(floor) || (!outweighed && answer.number() > Some(floor))
        })
        .collect();
    let highest = named
        .iter()
        .filter_map(|answer| answer.number().max(answer.last_epoch))
        .max()?;
    Some((
        highest,
        named.iter().map(|answer| answer.node_uuid).collect(),
    ))
}

/// What to do about a number above metadata's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Above {
    /// Nobody was promoted in this metadata: climb above it.
    NeverLed,
    /// Metadata is behind.
    Stop,
    /// It is, and an operator has named this node since: climb above it.
    Named,
}

/// A number above metadata's that replicas named.
struct Judged {
    number: u64,
    /// Metadata's epoch, read after they answered.
    recorded: u64,
    named_by: Vec<Uuid>,
    what: Above,
}

/// Since when metadata is behind, and which attestation is no answer to that.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Found {
    /// The highest number that was above metadata's.
    number: u64,
    /// When this node first saw that, in this metadata.
    at_ms: i64,
    /// The attestation that does not count, if there is one.
    had: Option<Uuid>,
    /// Metadata's applied index when the attestation was read last. It only grows,
    /// unless metadata is exchanged.
    index: u64,
}

impl Found {
    fn new(number: u64, read: &AdminReadPromotionAttestationResponse) -> Self {
        Self {
            number,
            at_ms: now_ms(),
            had: read.attestation.as_ref().map(|live| live.attestation_id),
            index: read.read_at_applied_index,
        }
    }

    /// Whether the attestation in `read` was made because of this stop. Metadata that
    /// is put back can bring one that was used up since the copy was made, and to this
    /// node it looks unused. So it does not count
    ///
    /// * if it was there when the node stopped,
    /// * if metadata's applied index went back: that is another copy, and what it has
    ///   came with it. The stop begins anew then, see
    ///   [`LeaseAgent::judge_a_higher_number`],
    /// * if it was made before the stop. Only this tells of a second copy that is newer
    ///   than the first.
    ///
    /// One that does not count never will: the operator gives the word again.
    fn takes(&mut self, read: &AdminReadPromotionAttestationResponse) -> bool {
        self.index = read.read_at_applied_index;
        let Some(live) = &read.attestation else {
            return false;
        };
        let since = self.at_ms.saturating_sub(OPERATORS_CLOCK_BEHIND_MS);
        if live.attested_at_ms < since {
            self.had = Some(live.attestation_id);
        }
        self.had != Some(live.attestation_id)
    }
}

/// What the agent remembers of metadata that is behind.
#[derive(Default)]
pub(super) struct Behind {
    own_epochs: Option<OwnEpochs>,
    /// How many rounds in a row ended for it.
    pub(super) stops: u32,
    /// This node's own number, while it is above metadata's.
    own: Option<u64>,
    /// The number of another replica that is, and who named it, when this node asked
    /// last. It asks again in every round.
    heard: Option<(u64, Vec<Uuid>)>,
    /// Until metadata has passed the number.
    found: Option<Found>,
    /// This node's own number, if an operator named this node in spite of it. It
    /// leads only above it.
    pub(super) climbs_above: Option<u64>,
    /// Metadata's epoch when this process began to take epochs for that. A grant to
    /// this node above it is its own, and no other process ever led under it.
    pub(super) climbs_from: Option<u64>,
}

impl Behind {
    /// Who has to be heard before this node may take it that nobody names a higher
    /// number any more.
    pub(super) fn has_to_hear(&self) -> Vec<Uuid> {
        let named_by = self.heard.as_ref().map(|(_, named_by)| named_by.clone());
        named_by.unwrap_or_default()
    }

    /// Whether a number is above metadata's. An operator may have named this node since.
    pub(super) fn has_stopped(&self) -> bool {
        self.own.is_some() || self.heard.is_some()
    }

    /// Metadata has the range at `epoch`. Once it is past the number, an attestation is
    /// used up by the promotion that follows. It must not count once more if metadata
    /// is exchanged before this node reads it again.
    pub(super) fn metadata_is_at(&mut self, epoch: u64) {
        self.found = self.found.filter(|found| found.number > epoch);
        self.own = self.own.filter(|number| *number > epoch);
        self.heard = self.heard.take().filter(|(number, _)| *number > epoch);
    }

    pub(super) fn wait(&self, poll: Duration) -> Duration {
        while_it_is_behind(self.stops, poll, random())
    }
}

/// Whether a node that an operator named can take the lease now. Another node's is not
/// followed, and an operator's own grant cannot be taken anew.
fn may_take_one(decision: LeaseDecision) -> bool {
    matches!(
        decision,
        LeaseDecision::Renew { .. } | LeaseDecision::Acquire { .. }
    )
}

impl LeaseAgent {
    /// Hold metadata against the epochs on this node's own disk, and stop while it is
    /// behind them.
    pub fn with_own_epochs(mut self, own: OwnEpochs) -> Self {
        self.behind.own_epochs = Some(own);
        self
    }

    /// See [`OwnEpochs::number`]. A leader has led at its epoch, and does not ask its
    /// log, which a slow disk may hold.
    pub(super) fn own_number(&self) -> Option<u64> {
        let own = self.behind.own_epochs.as_ref()?;
        match self.state {
            LeaseState::Held { fencing_epoch } => Some(fencing_epoch),
            LeaseState::NotHeld => own.number(),
        }
    }

    pub(super) fn show_whether_metadata_is_behind(&self) {
        if let Some(own) = &self.behind.own_epochs {
            own.show(self.behind.has_stopped());
        }
    }

    /// Whether this round ends here, because metadata answered with `view` and is
    /// behind `number`, which was read before it was asked.
    pub(super) async fn stops_for_older_metadata(
        &mut self,
        view: &vtop_meta::AdminReadRangeLeaseResponse,
        number: Option<u64>,
    ) -> Result<bool, String> {
        let recorded = view.fencing_epoch;
        let behind = &mut self.behind;
        behind.climbs_above = None;
        behind.metadata_is_at(recorded);
        let number = number.filter(|number| view.found && *number > recorded);
        let own = behind.own_epochs.as_ref();
        let number = number.filter(|_| own.is_some_and(OwnEpochs::holds_records));
        let decision = decide(view, self.node_uuid, now_ms());
        let stops = match number {
            None => false,
            Some(number) => {
                let named_by = [self.node_uuid];
                match self
                    .judge_a_higher_number(number, recorded, &named_by)
                    .await?
                {
                    Above::NeverLed => false,
                    Above::Stop => true,
                    Above::Named if may_take_one(decision) => {
                        self.say_it_goes_on(recorded, number, &named_by);
                        self.behind.climbs_above = Some(number);
                        false
                    }
                    Above::Named => {
                        self.say_whose_lease_it_waits_for(view, number);
                        true
                    }
                }
            }
        };
        // Also while a named node climbs: until it leads, nobody does.
        let counts = stops || self.behind.climbs_above.is_some();
        self.behind.own = number.filter(|_| counts);
        if self.behind.climbs_above.is_none() {
            self.behind.climbs_from = None;
        }
        if stops {
            self.campaign_withheld = matches!(decision, LeaseDecision::Acquire { .. });
            self.stop_serving();
        }
        Ok(stops)
    }

    /// Serve nobody and follow nobody in this round.
    fn stop_serving(&mut self) {
        // Suspended and not ended: the metadata that has this lease may come back.
        // Metadata takes no second promotion for an epoch, so a leader goes on
        // with the next one then, and keeps its role until it does.
        if let LeaseState::Held { fencing_epoch } = self.state {
            self.promoter.suspended(fencing_epoch);
            self.state = LeaseState::NotHeld;
            self.held_until = None;
        } else if let Some(epoch) = self.observed_rival {
            self.promoter.publisher.suspend(epoch);
        }
        if let Some(holder) = &self.holder {
            holder.send_if_modified(|current| current.take().is_some());
        }
    }

    /// Whether this round ends here, because a replica named a number above metadata's
    /// when this node asked last, and one still does. Asked in every round, and not only
    /// before this node asks for the lease: another one may lead by now, and then this
    /// node would neither find out that the number is gone nor keep its vote from a
    /// node that could not hear it.
    pub(super) async fn still_hears_a_higher_number(
        &mut self,
        view: &vtop_meta::AdminReadRangeLeaseResponse,
    ) -> Result<bool, String> {
        if self.behind.heard.is_none() {
            return Ok(false);
        }
        let decision = decide(view, self.node_uuid, now_ms());
        let asks = matches!(decision, LeaseDecision::Wait { .. }) || may_take_one(decision);
        let Some(probe) = self.others_to_ask().filter(|_| asks) else {
            // The range is gone, or an operator granted it to this node: see
            // `judge_an_operators_grant`.
            self.behind.heard = None;
            return Ok(false);
        };
        let recorded = view.fencing_epoch;
        let (answers, _) = self.hear_the_replicas(&probe, recorded).await;
        let size = probe.replication_factor();
        let judged = self.judge_the_answers(&answers, size, recorded).await?;
        let stops = match judged {
            Some(judged) if judged.what == Above::Stop => true,
            Some(judged) if judged.what == Above::Named && !may_take_one(decision) => {
                self.say_whose_lease_it_waits_for(view, judged.number);
                true
            }
            _ => false,
        };
        if stops {
            self.campaign_withheld = matches!(decision, LeaseDecision::Acquire { .. });
            self.stop_serving();
        }
        Ok(stops)
    }

    /// Hold what the others said against metadata, whose epoch was `recorded` before
    /// they were asked. `None` when this node has to leave the lease alone. Else the
    /// epoch it has to get above on their account, 0 if on none.
    pub(super) async fn hold_the_answers_against_metadata(
        &mut self,
        answers: &[EpochAnswer],
        size: usize,
        recorded: u64,
    ) -> Result<Option<u64>, String> {
        let own = self.behind.climbs_above.unwrap_or(0);
        let judged = self.judge_the_answers(answers, size, recorded).await?;
        let Some(judged) = judged else {
            return Ok(Some(own));
        };
        let (number, recorded) = (judged.number, judged.recorded);
        Ok(match judged.what {
            // Above all of them, and not only what a majority may have followed: the
            // first promotion is what makes a number that is left above it count.
            Above::NeverLed if number - recorded <= EPOCH_CLIMB_LIMIT => Some(number),
            Above::NeverLed => Some(own),
            Above::Named => {
                self.say_it_goes_on(recorded, number, &judged.named_by);
                Some(number.max(own))
            }
            Above::Stop => {
                self.campaign_withheld = true;
                // At once: until the next round this node would go on taking the records
                // of the leader it followed last.
                self.stop_serving();
                None
            }
        })
    }

    /// The number in `answers` that is above metadata's, if there is one, and what to do
    /// about it. Metadata's epoch was `recorded` before they were asked.
    async fn judge_the_answers(
        &mut self,
        answers: &[EpochAnswer],
        size: usize,
        recorded: u64,
    ) -> Result<Option<Judged>, String> {
        let configured = self
            .behind
            .own_epochs
            .as_ref()
            .map_or(0, |own| own.configured);
        let above = |recorded: u64| named_above(answers, recorded.max(configured), size);
        let Some((number, _)) = above(recorded) else {
            self.behind.heard = None;
            return Ok(None);
        };
        let heard = self.behind.heard.as_ref();
        let recorded = if heard.is_some_and(|(before, _)| *before == number) {
            // The same as in the last round, and metadata was asked since.
            recorded
        } else {
            // Another node may have been granted the lease since, and they follow it.
            let read = self
                .admin
                .read_range_lease(self.topic_uuid, self.range_uuid);
            self.bounded("read range lease", read).await?.fencing_epoch
        };
        let Some((number, named_by)) = above(recorded) else {
            self.behind.heard = None;
            return Ok(None);
        };
        let what = self
            .judge_a_higher_number(number, recorded, &named_by)
            .await?;
        // Also if an operator named this node: until it leads, nobody does.
        self.behind.heard = (what != Above::NeverLed).then(|| (number, named_by.clone()));
        Ok(Some(Judged {
            number,
            recorded,
            named_by,
            what,
        }))
    }

    /// Judge `number`, which `named_by` hold and which is above `recorded`.
    async fn judge_a_higher_number(
        &mut self,
        number: u64,
        recorded: u64,
        named_by: &[Uuid],
    ) -> Result<Above, String> {
        let read = self
            .admin
            .read_promotion_attestation(self.topic_uuid, self.range_uuid);
        let read = self.bounded("read promotion attestation", read).await;
        // Without an answer nobody is named in this round.
        let index = read.as_ref().map(|read| read.read_at_applied_index).ok();
        let found = self.behind.found;
        let found = found.filter(|found| index.is_none_or(|index| found.index <= index));
        // Asked once for each metadata: nothing takes a promotion back, and that answer
        // is the long one.
        if found.is_none() {
            self.behind.found = None;
            let limit = self.round_clock.budget(self.rpc_deadline());
            if !was_led(&*self.admin, self.topic_uuid, self.range_uuid, limit).await? {
                return Ok(Above::NeverLed);
            }
        }
        if let Ok(read) = read {
            let mut found = found.unwrap_or_else(|| Found::new(number, &read));
            found.number = found.number.max(number);
            let counts = found.takes(&read);
            self.behind.found = Some(found);
            let here = read
                .attestation
                .filter(|live| live.replica_node_uuid == self.node_uuid);
            match here {
                Some(_) if counts => return Ok(Above::Named),
                Some(live) => self.say_it_does_not_count(&live, found.at_ms),
                None => {}
            }
        }
        say_it_stops(self.range_uuid, self.node_uuid, recorded, number, named_by);
        Ok(Above::Stop)
    }

    fn say_it_goes_on(&self, recorded_epoch: u64, known_epoch: u64, named_by: &[Uuid]) {
        if !warn_due(&format!("lease-metadata-behind-named-{}", self.range_uuid)) {
            return;
        }
        tracing::warn!(
            range = %self.range_uuid,
            node = %self.node_uuid,
            recorded_epoch,
            known_epoch,
            epochs_to_pass = known_epoch.saturating_sub(recorded_epoch),
            ?named_by,
            "metadata is older than the replicas of this range, and an operator named this node \
             to go on all the same. It takes the epochs up to known_epoch without leading under \
             them, about {EPOCH_CLIMB_LIMIT} in a round, and asks to lead above it. An epoch that \
             was taken cannot be given back. If epochs_to_pass is large, stop this node and look \
             for a mistyped `fencing_epoch` in the configuration of the replicas in named_by"
        );
    }

    /// An operator named this node, and the older metadata has the range with another.
    fn say_whose_lease_it_waits_for(
        &self,
        view: &vtop_meta::AdminReadRangeLeaseResponse,
        known_epoch: u64,
    ) {
        let Some(lease) = &view.lease else {
            return;
        };
        if !warn_due(&format!("lease-metadata-behind-waits-{}", self.range_uuid)) {
            return;
        }
        let what_to_do = if lease.expires_at_ms.is_some() {
            "That lease runs out by itself"
        } else {
            "That lease has no end: an operator's program granted it. Stop the node in \
             held_by in the ordinary way, and it gives the lease back. If that node is gone, \
             the program that granted the lease has to release it"
        };
        tracing::warn!(
            range = %self.range_uuid,
            node = %self.node_uuid,
            recorded_epoch = view.fencing_epoch,
            known_epoch,
            held_by = %lease.holder_node_uuid,
            "metadata is older than the replicas of this range. An operator named this node to go \
             on all the same, but this metadata has the lease with held_by, so this node takes no \
             epoch and waits. {what_to_do}"
        );
    }

    fn say_it_does_not_count(&self, live: &vtop_meta::PromotionAttestation, stopped_at_ms: i64) {
        if !warn_due(&format!("lease-metadata-behind-had-{}", self.range_uuid)) {
            return;
        }
        tracing::warn!(
            range = %self.range_uuid,
            node = %self.node_uuid,
            attestation = %live.attestation_id,
            attested_at_ms = live.attested_at_ms,
            stopped_at_ms,
            "metadata has an attestation that names this node, and it does not count here. It was \
             made before this node found metadata older than the replicas, or came with metadata \
             that was put back since, so it may be one that was used before. To go on with this \
             node, run `vtopctl node promote-unproven` again while the node runs, without the \
             --request-id of the first time. If attested_at_ms is before stopped_at_ms although \
             the command was given later, one of the two clocks was wrong, and giving it again is \
             not enough. If the clock of the machine it was given on is behind, correct that \
             first, or wait until it has passed stopped_at_ms. Do not restart this node for that: \
             stopped_at_ms is later then. If this node's clock was ahead when it stopped and has \
             been corrected since, restart this node first"
        );
    }
}

fn say_it_stops(range: Uuid, node: Uuid, recorded_epoch: u64, known_epoch: u64, named_by: &[Uuid]) {
    if !warn_due(&format!("lease-metadata-behind-{range}")) {
        return;
    }
    tracing::error!(
        %range,
        %node,
        recorded_epoch,
        known_epoch,
        ?named_by,
        "metadata is older than the replicas of this range: it has the range at recorded_epoch, and \
         the replicas in named_by hold known_epoch. So this node does not follow it: it takes no \
         writes of the range, gives no vote and does not ask to lead. That is a sign of metadata \
         that was put back from an older copy, and no proof. First check that this node asks the \
         right metadata, and that `fencing_epoch` in the configuration of the replicas in named_by \
         is not above recorded_epoch. If it is, lower it to recorded_epoch and restart that \
         replica. If metadata is an older copy, keep every disk and put back the metadata that the \
         replicas followed: this node goes on by itself then. If that is lost, take the steps under \
         VtopMetadataBehind in docs/operate/runbooks.md, which begin with a copy of every data_dir \
         and every metadata directory"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use vtop_broker::replication::HighestEpoch;

    /// At the default of 2 s: 2, 4, and then 8 s, each by up to a quarter more or less
    /// and never less than a poll. A node with a longer poll keeps about to that.
    #[test]
    fn a_stopped_node_asks_less_often_and_notices_within_ten_seconds() {
        let waits = |poll: u64, random: u64| {
            let poll = Duration::from_secs(poll);
            [0, 1, 2, 3, 4, u32::MAX].map(|stops| while_it_is_behind(stops, poll, random))
        };
        let ms = |waits: [u64; 6]| waits.map(Duration::from_millis);
        assert_eq!(waits(2, 0), ms([2_000, 2_000, 3_000, 6_000, 6_000, 6_000]));
        assert_eq!(
            waits(2, 500),
            ms([2_000, 2_000, 4_000, 8_000, 8_000, 8_000])
        );
        assert_eq!(
            waits(2, 1_000),
            ms([2_000, 2_500, 5_000, 10_000, 10_000, 10_000])
        );
        assert_eq!(waits(20, 0), [Duration::from_secs(20); 6]);
    }

    fn answer(node: u128, records: u64, last: Option<u64>, highest: HighestEpoch) -> EpochAnswer {
        EpochAnswer {
            node_uuid: Uuid::from_u128(node),
            next_offset: Some(records),
            last_epoch: last,
            highest,
        }
    }

    /// A replica with records whose history ends with the epoch it names.
    fn filed(node: u128, epoch: u64) -> EpochAnswer {
        answer(node, 9, Some(epoch), HighestEpoch::AtLeast(epoch))
    }

    /// One that names an epoch it has no entry for.
    fn heard_of(node: u128, epoch: u64) -> EpochAnswer {
        answer(node, 9, Some(5), HighestEpoch::AtLeast(epoch))
    }

    /// Metadata is at epoch 5 in each case.
    #[test]
    fn what_counts_as_an_epoch_that_metadata_has_forgotten() {
        use HighestEpoch::{AtLeast, NotTold, Unknown};
        let cases = vec![
            ("the same", vec![filed(1, 5), filed(2, 5)], 3, None),
            ("lower", vec![filed(1, 5), filed(2, 4)], 3, None),
            (
                "one that followed it is enough",
                vec![filed(1, 5), filed(2, 8), filed(3, 5)],
                3,
                Some((8, vec![2])),
            ),
            (
                "an older release has its history",
                vec![filed(1, 5), answer(2, 9, Some(8), NotTold), filed(3, 5)],
                3,
                Some((8, vec![2])),
            ),
            (
                "and so has one that cannot tell",
                vec![filed(1, 5), answer(2, 9, Some(8), Unknown), filed(3, 5)],
                3,
                Some((8, vec![2])),
            ),
            (
                "one that holds no records",
                vec![filed(1, 5), answer(2, 0, Some(8), AtLeast(8))],
                3,
                None,
            ),
            (
                "one without an entry, beside a majority that knows nothing of it",
                vec![filed(1, 5), heard_of(2, 8), filed(3, 5)],
                3,
                None,
            ),
            (
                "the same while one is missing",
                vec![filed(1, 5), heard_of(2, 8)],
                3,
                Some((8, vec![2])),
            ),
            (
                "one that lost its disk does not speak against it",
                vec![filed(1, 5), heard_of(2, 8), answer(3, 0, None, AtLeast(0))],
                3,
                Some((8, vec![2])),
            ),
            (
                "nor does one that cannot tell",
                vec![filed(1, 5), heard_of(2, 8), answer(3, 9, Some(5), Unknown)],
                3,
                Some((8, vec![2])),
            ),
            (
                "the highest of two",
                vec![filed(1, 7), heard_of(2, 9), filed(3, 5)],
                3,
                Some((9, vec![1, 2])),
            ),
            (
                "this node between two roles counts as one that holds records",
                vec![EpochAnswer {
                    next_offset: None,
                    ..filed(1, 8)
                }],
                3,
                Some((8, vec![1])),
            ),
            (
                "three of five know nothing of it",
                vec![filed(1, 5), filed(2, 5), filed(3, 5), heard_of(4, 8)],
                5,
                None,
            ),
            (
                "two of five do not outweigh it",
                vec![filed(1, 5), filed(2, 5), heard_of(4, 8)],
                5,
                Some((8, vec![4])),
            ),
        ];
        for (case, answers, size, expected) in cases {
            let expected = expected.map(|(epoch, nodes): (u64, Vec<u128>)| {
                (epoch, nodes.into_iter().map(Uuid::from_u128).collect())
            });
            assert_eq!(named_above(&answers, 5, size), expected, "{case}");
        }
    }
}
