//! Followers learn granted epochs without being restarted (#239).
//!
//! A follower validates every replica append against the epoch it serves. That
//! epoch used to come only from static configuration, and nothing on a
//! follower watched metadata — so the first grant whose epoch differed from
//! the followers' config fenced the leader out of its own quorum. The range
//! stopped, and the only way to restart it was to restart every follower with
//! a new config. That is a workable stopgap for a test harness and not a thing
//! anyone should have to do to a running cluster.
//!
//! # Observing, not competing
//!
//! This is deliberately NOT a lease agent. The agent on a leader acquires and
//! renews — it is trying to *hold* the range. A follower has no claim to make:
//! it reads what metadata already decided and moves its own epoch to match.
//! Giving followers an agent would put every replica in the election, which is
//! the opposite of what a follower is for.
//!
//! # Why adopting an epoch is safe
//!
//! Metadata is authoritative about who leads at which epoch, and the epoch is
//! strictly monotonic — a grant always mints `epoch + 1`, so the previous
//! holder is fenced by construction. A follower that adopts epoch `N` is
//! therefore agreeing to serve whoever metadata says holds `N`, and refusing
//! everyone else: the epoch refuses every other leadership, and the holder
//! this watcher reads with it (published first, R8) refuses a member of the
//! replica set that copies `N` into its frames without holding the lease.
//! Two properties keep that honest:
//!
//! * **Adoption only moves forward.** [`InProcessFollower::adopt_fencing_epoch`]
//!   is a `fetch_max`, so a stale read is a no-op rather than a rewind. A
//!   follower walked backward would start accepting appends from a leader
//!   metadata had already fenced — the split-brain write the epoch exists to
//!   prevent — and no polling loop can be trusted to deliver observations in
//!   order.
//! * **It fails closed while stale.** Until an observation lands, the follower
//!   still holds its previous epoch and rejects the new leader. Rejecting a
//!   legitimate leader for one poll interval costs latency; accepting a fenced
//!   one costs data.
//!
//! So the failure mode of a watcher that is slow, wedged, or entirely dead is
//! a follower that stops accepting appends — never one that accepts the wrong
//! ones.

use crate::lease_agent::{
    follower_retry, random, while_it_is_behind, LeaseMetadata, LeasePublisher, OwnEpochs,
};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;
use vtop_broker::inherited::Rival;
use vtop_broker::lease_term::LeaseTerm;
use vtop_broker::replication::{beside_the_runtime, InProcessFollower};
use vtop_meta::AdminClient;
use vtop_observe::ReadinessGate;

/// Drives one follower's epoch from the metadata plane.
pub struct FollowerLeasePublisher {
    follower: Arc<InProcessFollower>,
}

impl FollowerLeasePublisher {
    pub fn new(follower: Arc<InProcessFollower>) -> Self {
        Self { follower }
    }
}

impl LeasePublisher for FollowerLeasePublisher {
    fn promote(&self, fencing_epoch: u64, _: Option<u64>, _: &[Rival]) {
        // "Promote" is the trait's word for the leader case; here it means
        // "serve this epoch". The committed offset is deliberately ignored: a
        // follower's boundary is whatever it has durably replicated, and
        // advancing it from a metadata read would claim durability for records
        // this replica may not hold.
        //
        // Both values must end up equal or the follower refuses every append.
        // Order is not a safety question — the check requires equality, so any
        // window between the two writes fails closed — but both must happen.
        self.follower.adopt_fencing_epoch(fencing_epoch);
        self.follower.meta_fencing_epoch().set(fencing_epoch);
    }

    fn demote(&self, fencing_epoch: u64) {
        // Only the metadata view is cleared. The held epoch stays where it is:
        // it records the newest epoch this follower has seen, and rewinding it
        // would let a later stale grant look current.
        self.follower
            .meta_fencing_epoch()
            .clear_lease(fencing_epoch);
    }

    fn observe_holder(&self, fencing_epoch: u64, holder: Uuid) {
        // Recorded before `promote` publishes the epoch (R8), so there is no
        // moment in which this follower serves the epoch without knowing who
        // may write under it.
        self.follower
            .meta_fencing_epoch()
            .observe_holder(fencing_epoch, holder);
    }

    /// Nothing to keep: a follower goes by its leader's epoch. A deadline of its
    /// own would only cost the leader acknowledgements.
    fn observe_term(&self, _: u64, _: LeaseTerm) {}

    fn suspend(&self, fencing_epoch: u64) {
        // NOT `clear_lease`: that records the epoch in `released_through`,
        // after which observing the same epoch again could never reactivate
        // the view. A suspend means "I lost sight of metadata", not "the lease
        // ended" — and the difference decides whether this follower can rejoin
        // its own leader without a restart.
        self.follower.meta_fencing_epoch().suspend(fencing_epoch);
    }
}

pub struct LeaseWatcherConfig {
    /// How often the lease is read. After a read that got no answer it is read
    /// again sooner: [`follower_retry`].
    pub poll_interval: Duration,
    /// How long a single admin read may take before it is abandoned.
    ///
    /// Bounded for the same reason the agent bounds its calls: a metadata node
    /// that accepts a connection and then stops answering would otherwise wedge
    /// this loop forever, and a wedged watcher is a follower that never learns
    /// another epoch.
    pub request_timeout: Duration,
}

impl LeaseWatcherConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.poll_interval.is_zero() {
            return Err("lease watcher poll_interval must be non-zero".to_owned());
        }
        if self.request_timeout.is_zero() {
            return Err("lease watcher request_timeout must be non-zero".to_owned());
        }
        Ok(())
    }
}

/// Why a read of the lease told this follower nothing it can serve under.
#[derive(Debug)]
enum NotObserved {
    /// Metadata could not be asked, or could not say.
    NoAnswer(String),
    /// It answered, and does not know the range.
    UnknownRange(Uuid),
}

impl std::fmt::Display for NotObserved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoAnswer(why) => f.write_str(why),
            Self::UnknownRange(range) => write!(f, "range {range} is unknown to metadata"),
        }
    }
}

/// What metadata says about the range.
#[derive(Debug)]
enum Observed {
    /// The epoch of a lease, and its holder.
    Lease(u64, Uuid),
    /// That there is none.
    NoLease,
    /// Nothing this follower may act on: metadata is older than its own history.
    OlderThanThis,
}

/// Polls the committed range lease and publishes it into a follower.
pub struct LeaseWatcher {
    admin: Arc<dyn LeaseMetadata>,
    topic_uuid: Uuid,
    range_uuid: Uuid,
    config: LeaseWatcherConfig,
    publisher: Arc<dyn LeasePublisher>,
    /// See [`Self::with_own_epochs`].
    own_epochs: Option<OwnEpochs>,
    /// Marked once the first observation lands.
    ///
    /// A follower that has not yet read metadata does not know which epoch it
    /// serves, and it fails closed — so it is not ready in the only sense the
    /// word can mean here. Reporting ready before that first read is what made
    /// a freshly started follower refuse its leader's opening appends and sit
    /// at offset 0 while the range moved on without it: a scenario would start
    /// a follower, see /readyz go green, produce, and only discover later that
    /// this replica had never joined.
    ready: Option<ReadinessGate>,
}

impl LeaseWatcher {
    pub fn new(
        admin: AdminClient,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        config: LeaseWatcherConfig,
        publisher: Arc<dyn LeasePublisher>,
        ready: Option<ReadinessGate>,
    ) -> Result<Self, String> {
        let admin = Arc::new(admin);
        Self::over(admin, topic_uuid, range_uuid, config, publisher, ready)
    }

    /// [`Self::new`] over any metadata plane.
    pub fn over(
        admin: Arc<dyn LeaseMetadata>,
        topic_uuid: Uuid,
        range_uuid: Uuid,
        config: LeaseWatcherConfig,
        publisher: Arc<dyn LeasePublisher>,
        ready: Option<ReadinessGate>,
    ) -> Result<Self, String> {
        config.validate()?;
        Ok(Self {
            admin,
            topic_uuid,
            range_uuid,
            config,
            publisher,
            own_epochs: None,
            ready,
        })
    }

    /// Hold metadata against the epochs on this follower's own disk, and publish
    /// nothing of it while it is behind them.
    pub fn with_own_epochs(mut self, own: OwnEpochs) -> Self {
        self.own_epochs = Some(own);
        self
    }

    pub async fn run(self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        // The epoch this watcher has already published, so a steady state does
        // not re-publish the same grant every poll. Purely to keep the logs
        // and the atomics quiet — correctness does not depend on it, because
        // publishing is idempotent.
        let mut published: Option<u64> = None;
        // Reads in a row that got no answer: see `follower_retry`.
        let mut failed_reads: u32 = 0;
        let mut unknown_leader = crate::unknown_leader::UnknownLeader::default();
        // Answers in a row that were older than this follower: see
        // `while_it_is_behind`.
        let mut stops: u32 = 0;
        // Whether the next read comes after a short wait: see
        // `LeaseMetadata::look_at_range_lease`.
        let mut looks = false;
        // Consumed on the first observation of ANY outcome that tells us what
        // metadata thinks — a grant or a definite "no lease". Both are answers;
        // only an unreachable metadata plane leaves this follower ignorant.
        let mut ready = self.ready.clone();
        // A watch that CLOSED without ever publishing `true` is "no shutdown
        // will ever be requested", not "shutdown now" — the same rule the
        // oneshot adapter pins (#408). Tracked so the loop stops selecting on
        // a channel that would complete instantly forever.
        let mut watch_closed = false;
        loop {
            // Raced against shutdown, and the abandoned result never
            // publishes (#408): a SIGTERM landing mid-read used to wait out
            // the request timeout before the drain could proceed — on an
            // unresponsive metadata plane, the full five seconds — and a
            // watcher that is stopping has no business acting on whatever
            // that read eventually says.
            let observed = if watch_closed {
                self.observe(looks).await
            } else {
                tokio::select! {
                    observed = self.observe(looks) => observed,
                    changed = shutdown.changed() => {
                        // The VALUE decides before the closure does
                        // (review): a sender that published `true` and was
                        // then dropped is a shutdown whose channel closed,
                        // not a closure to park on.
                        if *shutdown.borrow() {
                            return;
                        }
                        if changed.is_err() {
                            watch_closed = true;
                            self.observe(looks).await
                        } else {
                            continue;
                        }
                    }
                }
            };
            stops = match &observed {
                Ok(Observed::OlderThanThis) => stops.saturating_add(1),
                Ok(_) => 0,
                Err(_) => stops,
            };
            let mut wait = while_it_is_behind(stops, self.config.poll_interval, random());
            failed_reads = match &observed {
                Err(NotObserved::NoAnswer(_)) => failed_reads.saturating_add(1),
                Ok(_) | Err(NotObserved::UnknownRange(_)) => 0,
            };
            if failed_reads == 0 {
                unknown_leader = Default::default();
            }
            match observed {
                Ok(Observed::Lease(epoch, holder)) => {
                    // The holder first (R8): see `observe_holder`.
                    // An append holds the lock both need over its write.
                    beside_the_runtime(|| {
                        self.publisher.observe_holder(epoch, holder);
                        self.publisher.promote(epoch, None, &[]);
                    });
                    // After it: a full stderr makes the line wait.
                    if published != Some(epoch) {
                        tracing::info!(
                            range = %self.range_uuid,
                            fencing_epoch = epoch,
                            %holder,
                            "follower adopting metadata's fencing epoch"
                        );
                    }
                    published = Some(epoch);
                    if let Some(gate) = ready.take() {
                        gate.mark_ready();
                    }
                }
                Ok(Observed::OlderThanThis) => {
                    // What it served under is from newer metadata than this, and
                    // that may come back before the leader has noticed anything. So
                    // it is suspended and not ended.
                    if let Some(epoch) = published {
                        beside_the_runtime(|| self.publisher.suspend(epoch));
                    }
                    // An answer, as below: this follower knows that it serves
                    // nobody, and its log and its gauge say why.
                    if let Some(gate) = ready.take() {
                        gate.mark_ready();
                    }
                }
                Ok(Observed::NoLease) => {
                    // Metadata says no live lease. Clear the view so this
                    // follower refuses appends from a leader that no longer
                    // holds the range, but keep the held epoch: it is the
                    // floor a future grant must beat.
                    if let Some(epoch) = published.take() {
                        // First, and then the line: a full stderr makes it wait.
                        beside_the_runtime(|| self.publisher.demote(epoch));
                        tracing::info!(
                            range = %self.range_uuid,
                            fencing_epoch = epoch,
                            "range lease released; follower is fenced until a new grant"
                        );
                    }
                    // A leaderless range is a real answer: this follower now
                    // knows it serves nothing, which is a state it can report.
                    // Withholding readiness here would wedge a range that is
                    // simply between leaders.
                    if let Some(gate) = ready.take() {
                        gate.mark_ready();
                    }
                }
                Err(error) => {
                    // Losing sight of metadata is NOT the same as the lease
                    // ending, and conflating them is what would make a
                    // transient admin outage need an operator. Suspend keeps
                    // the epoch reactivatable; `demote` would not.
                    if let Some(epoch) = published {
                        beside_the_runtime(|| self.publisher.suspend(epoch));
                    }
                    if let Some(leader) = self.admin.leader_without_address() {
                        unknown_leader.report(self.range_uuid, leader);
                        tracing::debug!(
                            range = %self.range_uuid,
                            %error,
                            "lease watch round failed; follower fails closed until it can read \
                             again"
                        );
                    } else {
                        tracing::warn!(
                            range = %self.range_uuid,
                            %error,
                            "lease watch round failed; follower fails closed until it can read \
                             again"
                        );
                    }
                    // Also with no grant to suspend: after a restart it refuses
                    // its leader's writes until the first answer.
                    if failed_reads > 0 && stops == 0 {
                        wait = follower_retry(failed_reads, wait, random());
                    }
                }
            }
            looks = wait < self.config.poll_interval;
            if watch_closed {
                tokio::time::sleep(wait).await;
                continue;
            }
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                changed = shutdown.changed() => {
                    // A closed watch completes instantly forever; without
                    // the flag this select would never sleep again and the
                    // watcher would hot-poll metadata (#408).
                    if changed.is_err() {
                        watch_closed = true;
                    }
                }
            }
            if *shutdown.borrow() {
                // Nothing to release: a watcher only observes the lease. It
                // just stops observing (#280).
                return;
            }
        }
    }

    async fn observe(&self, looks: bool) -> Result<Observed, NotObserved> {
        // Before metadata is asked: see `OwnEpochs::number`.
        let own_number = self.own_epochs.as_ref().and_then(OwnEpochs::number);
        let read = if looks {
            self.admin
                .look_at_range_lease(self.topic_uuid, self.range_uuid)
        } else {
            self.admin
                .read_range_lease(self.topic_uuid, self.range_uuid)
        };
        let view = tokio::time::timeout(self.config.request_timeout, read)
            .await
            .map_err(|_| NotObserved::NoAnswer("read range lease timed out".to_owned()))?
            .map_err(|error| NotObserved::NoAnswer(error.to_string()))?;

        if !view.found {
            // The range is not in metadata at all. Distinct from "exists with
            // no lease": this is a configuration fault, not a leaderless
            // range, and treating it as a release would quietly fence a
            // follower whose range uuid is simply wrong.
            return Err(NotObserved::UnknownRange(self.range_uuid));
        }
        if let Some(own) = &self.own_epochs {
            let is_behind = own
                .finds_metadata_behind(
                    own_number,
                    (view.fencing_epoch, view.read_at_applied_index),
                    &*self.admin,
                    (self.topic_uuid, self.range_uuid),
                    self.config.request_timeout,
                )
                .await
                .map_err(NotObserved::NoAnswer)?;
            own.show(is_behind);
            if is_behind {
                return Ok(Observed::OlderThanThis);
            }
        }
        Ok(view.lease.map_or(Observed::NoLease, |lease| {
            Observed::Lease(lease.fencing_epoch, lease.holder_node_uuid)
        }))
    }
}
