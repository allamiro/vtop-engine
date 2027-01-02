//! The node's operational surface: what a scrape sees, and what `/readyz`
//! means for each role (#224).
//!
//! # Pull-time collection, not a background poller
//!
//! Every metric here is a [`prometheus::core::Collector`] that reads live
//! process state during `gather()`. There is no sampling task and no cached
//! snapshot, so a panel can never show a value the node stopped believing
//! minutes ago — the classic failure where an operator stares at a stale
//! "committed offset" while the range is wedged.
//!
//! The cost of that choice is that a collector must never block. The append
//! paths hold their state locks across fsync, and under exactly the conditions
//! an operator needs metrics most — a disk that stopped acknowledging writes —
//! a blocking read would take the scrape endpoint down along with the disk. So
//! offsets are read through the non-blocking `try_local_offsets` accessors and a
//! contended read simply leaves the previous gauge value in place. A gauge that
//! stops advancing is the honest signal; a scrape that hangs is not.
//!
//! # Monotonic sources are exported, not mirrored
//!
//! The broker's own counters are plain monotonic atomics, deliberately free of
//! any Prometheus dependency. Exporting them as gauges would break `rate()`, so
//! they become counter families whose value *is* the source total (see
//! [`CounterFamily`]). The tempting alternative — mirror into an `IntCounter`
//! by `inc_by(source - mirror)` — is racy under concurrent scrapes and drifts
//! permanently upward once it loses that race.
//!
//! # Label cardinality
//!
//! Same rule as the archive engine: labels are closed sets. `role`, `state`,
//! `reason`, and `scope` are enums. `topic`/`range` are bounded by the ranges
//! this process hosts, and `peer`/`follower` by cluster membership — both are
//! deployment-sized, not request-sized. Offsets, request ids, and paths are
//! never labels.

use crate::config::ObservabilityConfig;
use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::{GaugeVec, IntGauge, IntGaugeVec, Opts};
use std::sync::Arc;
use uuid::Uuid;
use vtop_broker::journal_fill::JournalFill;
use vtop_broker::log_health::LogFailing;
use vtop_broker::memory_budget::BudgetRejectReason;
use vtop_broker::replication::{
    FollowerLink, InProcessFollower, NetworkedReplicaSet, ReplicaSet as _,
};
use vtop_broker::retention_stats::RetentionSnapshot;
use vtop_broker::server_metrics;
use vtop_broker::{
    LocalBroker, RequestKind, RequestOutcome, ServerMetrics, LATENCY_BUCKETS_MICROS,
};
use vtop_log::{RecoveryReport, RetentionBlocked};
use vtop_meta::{MetaStateSize, OpenraftConsensus, RaftObservation, RaftServerState};
use vtop_observe::{Readiness, ReadinessGate};
// Keeps what is registered in it, for the surface snapshot (#719).
use vtop_surface::Registry;

/// A live readiness condition evaluated at request time.
///
/// Kept as a probe rather than a background poller for the same reason the
/// metrics are pull-time: a cached readiness bit is a readiness bit that can be
/// wrong for a whole poll interval, and the interval a fenced leader keeps
/// answering "ready" is exactly the window in which someone routes writes at it.
pub type ReadinessProbe = Arc<dyn Fn() -> Readiness + Send + Sync>;

/// A registry plus the readiness level served next to it.
pub struct NodeObservability {
    pub registry: Registry,
    /// Startup gate: flipped once the node's listeners are bound.
    pub gate: ReadinessGate,
    /// Optional live condition ANDed with the gate.
    ///
    /// Behind a shared cell so it can be installed AFTER the endpoint is
    /// serving, and so a process hosting more than one role (#215) can hand
    /// every role a `&NodeObservability` rather than making one of them the
    /// owner. The served source holds the same cell, so a probe installed late
    /// takes effect on the next request rather than the next restart.
    probe: Arc<std::sync::RwLock<Option<ReadinessProbe>>>,
    /// The capped listeners of every role in this process (#732), read by
    /// one collector registered at construction. One, not one per role:
    /// a co-located process runs the metadata and the data role against
    /// this one registry, and a second collector with the same family name
    /// would be refused at registration and stop the process.
    connection_limits: ConnectionLimits,
}

/// The listeners [`ConnectionLimitCollector`] reports, shared with the
/// [`NodeObservability`] that roles add them through.
type ConnectionLimits = Arc<std::sync::Mutex<Vec<Arc<vtop_meta::transport::ConnectionLimit>>>>;

/// Serves this node's registry, and its readiness as `gate AND probe`.
struct NodeSource {
    registry: Registry,
    gate: ReadinessGate,
    probe: Arc<std::sync::RwLock<Option<ReadinessProbe>>>,
}

impl vtop_observe::MetricsSource for NodeSource {
    fn encode(&self) -> Result<Vec<u8>, vtop_observe::MetricsError> {
        let mut buf = Vec::new();
        prometheus::Encoder::encode(
            &prometheus::TextEncoder::new(),
            &self.registry.gather(),
            &mut buf,
        )
        .map_err(|error| vtop_observe::MetricsError::Encode(error.to_string()))?;
        Ok(buf)
    }

    fn readiness(&self) -> Readiness {
        // The gate wins when it is closed: a node that has not finished
        // starting has nothing useful to say about its lease.
        let gated = self.gate.get();
        if !gated.is_ready() {
            return gated;
        }
        let probe = match self.probe.read() {
            Ok(guard) => guard.clone(),
            // A poisoned probe cell means some task panicked while installing
            // one. Reporting not-ready is the safe read: the process is in an
            // unknown state.
            Err(_) => return Readiness::not_ready("readiness probe state poisoned"),
        };
        match probe {
            Some(probe) => probe(),
            None => Readiness::Ready,
        }
    }
}

impl NodeObservability {
    /// Build a registry carrying the `vtop_` prefix the dashboards expect, plus
    /// a gate that starts NOT ready. A node that forgets to flip the gate stays
    /// visibly unavailable rather than advertising itself half-initialized.
    pub fn new(role: &str, node_id: &str) -> Result<Self, String> {
        let registry = Registry::new_custom(Some("vtop".into()), None)
            .map_err(|error| format!("build metrics registry: {error}"))?;
        let info = IntGaugeVec::new(
            Opts::new(
                "node_info",
                "Always 1; carries this process's role and node id as labels",
            ),
            &["role", "node_id"],
        )
        .map_err(|error| format!("build node_info: {error}"))?;
        info.with_label_values(&[role, node_id]).set(1);
        registry
            .register(Box::new(info))
            .map_err(|error| format!("register node_info: {error}"))?;
        // The OpenTelemetry exporter's own counters, and the registry its
        // metrics export reads (#683). Registered whether export is on or not,
        // so the series read 0 rather than being absent.
        vtop_observe::otel::register_registry(&registry)
            .map_err(|error| format!("register OpenTelemetry counters: {error}"))?;
        // The audit trail's counters (#694), at 0 from the first scrape.
        vtop_observe::audit::register_counters(&registry)
            .map_err(|error| format!("register audit counters: {error}"))?;
        // When each loaded certificate ends (#727). For the process, like the
        // two above: the roles load them where they need them.
        vtop_observe::certificates::register(&registry)
            .map_err(|error| format!("register certificate end dates: {error}"))?;
        vtop_observe::certificates::register_reloads(&registry)
            .map_err(|error| format!("register certificate reloads: {error}"))?;
        vtop_observe::server::register_failures(&registry)
            .map_err(|error| format!("register failed scrapes: {error}"))?;
        let connection_limits = ConnectionLimits::default();
        registry
            .register(Box::new(ConnectionLimitCollector::new(Arc::clone(
                &connection_limits,
            ))?))
            .map_err(|error| format!("register listener connection limits: {error}"))?;
        registry
            .register(Box::new(VoterChangeCollector::new()?))
            .map_err(|error| format!("register metadata voter changes: {error}"))?;
        Ok(Self {
            registry,
            gate: ReadinessGate::starting("node is still starting"),
            probe: Arc::new(std::sync::RwLock::new(None)),
            connection_limits,
        })
    }

    /// Report a capped listener's refusals (#732) on this node's metrics,
    /// under `vtop_listener_connections_refused_total{plane}`.
    pub fn watch_connection_limit(&self, limit: Arc<vtop_meta::transport::ConnectionLimit>) {
        self.connection_limits
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(limit);
    }

    /// Install a live readiness condition, evaluated on every `/readyz`
    /// request. Takes effect immediately, including on an endpoint that is
    /// already serving.
    pub fn set_readiness_probe(&self, probe: ReadinessProbe) {
        match self.probe.write() {
            Ok(mut guard) => *guard = Some(probe),
            Err(mut poisoned) => {
                **poisoned.get_mut() = Some(probe);
                drop(poisoned);
                self.probe.clear_poison();
            }
        }
    }

    pub fn register(&self, collector: Box<dyn Collector>) -> Result<(), String> {
        self.registry
            .register(collector)
            .map_err(|error| format!("register collector: {error}"))
    }

    /// Bind the endpoint if the config names an address. Returns the bound
    /// address, or `None` when the node was configured without one.
    ///
    /// A configured address that cannot bind is an error, not a warning: see
    /// [`crate::config::ObservabilityConfig`].
    pub async fn serve(
        &self,
        config: &ObservabilityConfig,
    ) -> Result<Option<std::net::SocketAddr>, String> {
        let Some(listen) = config.listen.as_ref() else {
            return Ok(None);
        };
        let addr = vtop_meta::resolve_endpoint(listen).map_err(|error| error.to_string())?;
        let source = Arc::new(NodeSource {
            registry: self.registry.clone(),
            gate: self.gate.clone(),
            probe: Arc::clone(&self.probe),
        });
        // Over TLS when the config says so (#294 slice 4); a material problem
        // is fatal like a bind failure, never a plaintext endpoint instead.
        let bound = match config.tls.as_ref() {
            Some(tls) => {
                let paths = vtop_observe::renewal::Paths {
                    cert: tls.cert.clone(),
                    key: tls.key.clone(),
                    ca: tls.client_ca.clone(),
                };
                let settings =
                    vtop_observe::TlsSettings::load(&paths, crate::tls::read_observability)
                        .map_err(|error| format!("observability tls: {error}"))?;
                vtop_observe::start_tls(addr, source, settings).await
            }
            None => vtop_observe::start(addr, source).await,
        }
        .map_err(|error| format!("bind observability endpoint {listen}: {error}"))?;
        Ok(Some(bound))
    }
}

/// A counter family whose exported value *is* the source total.
///
/// The obvious implementation — mirror a monotonic atomic into an `IntCounter`
/// by `inc_by(source - mirror)` — is racy. The endpoint serves up to
/// [`vtop_observe::MAX_CONNECTIONS`] scrapes concurrently on a multi-threaded
/// runtime, so two gathers can read the same stale mirror and each add the full
/// delta, leaving the exported counter permanently above its source. Reading
/// the source and emitting it directly has no shared mutable state to race on,
/// and is also the more honest export: the number served is the number the
/// broker actually holds, not a reconstruction of it.
struct CounterFamily {
    desc: Desc,
    label_names: Vec<String>,
}

impl CounterFamily {
    fn new(name: &str, help: &str, label_names: &[&str]) -> Result<Self, String> {
        let label_names: Vec<String> = label_names.iter().map(|l| (*l).to_string()).collect();
        Ok(Self {
            desc: Desc::new(
                name.to_string(),
                help.to_string(),
                label_names.clone(),
                Default::default(),
            )
            .map_err(|error| format!("build {name}: {error}"))?,
            label_names,
        })
    }

    /// Build the family from `(label values, total)` pairs.
    ///
    /// Label values are positional against the names given at construction.
    fn family<'a>(&self, samples: impl IntoIterator<Item = (Vec<&'a str>, u64)>) -> MetricFamily {
        self.family_f64(
            samples
                .into_iter()
                .map(|(values, total)| (values, total as f64)),
        )
    }

    /// The same from nanosecond totals, exported in seconds: a `_seconds`
    /// name carries seconds, whatever the source counts in.
    fn family_seconds_from_nanos<'a>(
        &self,
        samples: impl IntoIterator<Item = (Vec<&'a str>, u64)>,
    ) -> MetricFamily {
        self.family_f64(
            samples
                .into_iter()
                .map(|(values, nanos)| (values, nanos as f64 / 1e9)),
        )
    }

    fn family_f64<'a>(
        &self,
        samples: impl IntoIterator<Item = (Vec<&'a str>, f64)>,
    ) -> MetricFamily {
        let mut family = MetricFamily::default();
        family.set_name(self.desc.fq_name.clone());
        family.set_help(self.desc.help.clone());
        family.set_field_type(prometheus::proto::MetricType::COUNTER);
        family.set_metric(
            samples
                .into_iter()
                .map(|(values, total)| {
                    let mut counter = prometheus::proto::Counter::default();
                    // Prometheus counters are f64 on the wire. u64 is exact
                    // there below 2^53, which for a byte counter is nine
                    // petabytes — far past the point where a process restart
                    // has reset it anyway.
                    counter.set_value(total);
                    let mut metric = prometheus::proto::Metric::default();
                    metric.set_label(
                        self.label_names
                            .iter()
                            .zip(values)
                            .map(|(name, value)| {
                                let mut label = prometheus::proto::LabelPair::default();
                                label.set_name(name.clone());
                                label.set_value(value.to_string());
                                label
                            })
                            .collect(),
                    );
                    metric.set_counter(counter);
                    metric
                })
                .collect(),
        );
        family
    }
}

fn gauge(name: &str, help: &str) -> Result<IntGauge, String> {
    IntGauge::with_opts(Opts::new(name, help)).map_err(|error| format!("build {name}: {error}"))
}

fn gauge_vec(name: &str, help: &str, labels: &[&str]) -> Result<IntGaugeVec, String> {
    IntGaugeVec::new(Opts::new(name, help), labels)
        .map_err(|error| format!("build {name}: {error}"))
}

/// One name, one help text and one label set for all three roles' collectors.
fn log_failing_gauge() -> Result<IntGaugeVec, String> {
    gauge_vec(
        "broker_log_failing",
        "1 while this replica's storage refuses the operation: \"append\" is a write to the \
         log, back to 0 with the next record written; \"read\" is a read of the log, on a leader \
         only; \"producer_epoch\" is the record of a new producer epoch, without which new \
         producers are refused; \"leader_history\" is a read of the damaged file \
         fencing-epochs.leader, back to 0 when a leader has written it anew. A leader keeps its \
         lease meanwhile (#727)",
        &["topic", "range", "operation"],
    )
}

fn set_log_failing(gauge: &IntGaugeVec, range: &[&str; 2], failing: LogFailing) {
    for (operation, now) in [
        ("append", Some(failing.append)),
        ("read", failing.read),
        ("producer_epoch", Some(failing.producer_epoch)),
        ("leader_history", Some(failing.leader_history)),
    ] {
        let labels = [range[0], range[1], operation];
        match now {
            Some(now) => gauge.with_label_values(&labels).set(i64::from(now)),
            // A follower serves no reads: a series left from when this
            // replica led would never move again. An error only says that
            // there is none.
            None => drop(gauge.remove_label_values(&labels)),
        }
    }
}

/// One name, one help text and one label set for all three roles' collectors.
fn journal_fill_gauge() -> Result<GaugeVec, String> {
    let name = "broker_journal_fill_ratio";
    let help = "How full a journal of this replica is, from 0 to 1. \"epoch_history\" \
                takes an entry for every change of leader (4,096 at most) and is never shortened; \
                at 1 the next one marks it broken. \"producer_epochs\" has the producers whose \
                entry is still needed (about 1.2 million at most) and shortens itself; at 1 new \
                producers are refused (#727)";
    GaugeVec::new(Opts::new(name, help), &["topic", "range", "journal"])
        .map_err(|error| format!("build {name}: {error}"))
}

fn set_journal_fill(gauge: &GaugeVec, range: &[&str; 2], fill: JournalFill) {
    for (journal, ratio) in [
        ("epoch_history", fill.epoch_history),
        ("producer_epochs", fill.producer_epochs),
    ] {
        gauge
            .with_label_values(&[range[0], range[1], journal])
            .set(ratio);
    }
}

/// The most consumer-group cursor series one metadata node exports. Each is
/// one (topic, range, group); past this many the rest are left out and
/// `meta_group_cursor_series_truncated` says so, instead of the scrape growing
/// without bound (#571).
pub const MAX_GROUP_CURSOR_SERIES: usize = 10_000;

/// A replica's log start, as a collector sees it (review of #574).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogStart {
    /// The first offset the replica holds.
    At(u64),
    /// The read would have waited: the last value stands.
    Busy,
    /// No role is installed (a candidate mid-transition): there is no log
    /// start, and the previous role's must not stand in for one.
    NoRole,
}

/// Where the group cursors come from; [`OpenraftConsensus`] in production.
pub trait GroupCursorSource: Send + Sync {
    /// `None` when the read would wait (the collector then leaves the last
    /// values standing); otherwise up to `limit` cursors, and whether there
    /// were more.
    fn group_cursor_positions(
        &self,
        limit: usize,
    ) -> Option<(Vec<vtop_meta::GroupCursorPosition>, bool)>;
}

impl GroupCursorSource for OpenraftConsensus {
    fn group_cursor_positions(
        &self,
        limit: usize,
    ) -> Option<(Vec<vtop_meta::GroupCursorPosition>, bool)> {
        OpenraftConsensus::group_cursor_positions(self, limit)
    }
}

/// Every consumer group's durable cursor, per range (#571), from a metadata
/// node's applied state.
///
/// A group whose cursor falls below a range's log start is told
/// `OffsetOutOfRange`, and nothing warned before it happened. The data nodes
/// export the range's `broker_log_start_offset` and offsets under the same
/// `topic` (name) and `range` (UUID) labels as these series, so lag and
/// time-to-eviction are a PromQL join (the shipped alert rules), not a second
/// place that has to read both. Only the metadata LEADER exports them: a
/// follower's copy can lag behind a cursor that moved backwards, and no
/// aggregate across nodes can tell which copy is current (review of #574).
pub struct MetaGroupCursorCollector {
    source: Arc<dyn GroupCursorSource>,
    limit: usize,
    offset: IntGaugeVec,
    truncated: IntGauge,
    /// Refresh and read-out under one lock: concurrent scrapes interleaving
    /// one's reset with another's writes could emit a mixture of two
    /// readings, or bring back a deleted cursor (review of #574).
    scrape: std::sync::Mutex<()>,
}

impl MetaGroupCursorCollector {
    pub fn new(source: Arc<dyn GroupCursorSource>) -> Result<Self, String> {
        Self::with_limit(source, MAX_GROUP_CURSOR_SERIES)
    }

    fn with_limit(source: Arc<dyn GroupCursorSource>, limit: usize) -> Result<Self, String> {
        Ok(Self {
            source,
            limit,
            offset: gauge_vec(
                "meta_group_cursor_offset",
                "Next offset a consumer group will read on a range, from its durable cursor",
                &["topic", "range", "group"],
            )?,
            truncated: gauge(
                "meta_group_cursor_series_truncated",
                "1 when some group cursors are not exported: more than the series bound \
                 exist, or an offset is beyond what a gauge can carry",
            )?,
            scrape: std::sync::Mutex::new(()),
        })
    }

    fn refresh(&self) {
        let Some((positions, mut truncated)) = self.source.group_cursor_positions(self.limit)
        else {
            return; // busy: the last values stand, as for every other gauge
        };
        // Rebuilt every scrape: a deleted group or topic must disappear, not
        // keep reporting the last place it stood.
        self.offset.reset();
        for position in &positions {
            let Some(topic) = position.topic_name.as_deref() else {
                // The cursor outlived its topic: nothing to join it to and no
                // log for it to lag behind. Not `truncated` - that would pin
                // the flag at 1 after every topic deletion (review of #574).
                continue;
            };
            let range = position.range_uuid.to_string();
            let group = position
                .group_name
                .clone()
                .unwrap_or_else(|| position.group_uuid.to_string());
            // A gauge is an i64: an offset beyond it is not exported rather
            // than exported wrapped to a negative number (review of #574).
            let Ok(offset) = i64::try_from(position.record_offset) else {
                truncated = true;
                continue;
            };
            self.offset
                .with_label_values(&[topic, &range, &group])
                .set(offset);
        }
        self.truncated.set(i64::from(truncated));
    }
}

impl Collector for MetaGroupCursorCollector {
    fn desc(&self) -> Vec<&Desc> {
        descs_of(&[&self.offset, &self.truncated])
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let _serialized = self
            .scrape
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.refresh();
        collect_all(&[&self.offset, &self.truncated])
    }
}

/// Where the metadata state's size comes from; [`OpenraftConsensus`] in
/// production.
pub trait MetaStateSizeSource: Send + Sync {
    /// `None` when the read would wait, or the node has no applied state.
    fn state_size(&self) -> Option<MetaStateSize>;
}

impl MetaStateSizeSource for OpenraftConsensus {
    fn state_size(&self) -> Option<MetaStateSize> {
        OpenraftConsensus::state_size(self)
    }
}

/// How big the replicated metadata state is on this node (#727).
///
/// Every metadata node holds the whole state in memory and writes all of it
/// into each snapshot, and in the seven-day soak it grew by one record per
/// refused promotion for six days with no metric that showed it. Every node
/// reports its own copy; two series, no labels, whatever the state holds.
///
/// With them, what the node refused as leader because the state is large.
pub struct MetaStateCollector {
    source: Arc<dyn MetaStateSizeSource>,
    records: IntGauge,
    snapshot_bytes: IntGauge,
    group_refusals: CounterFamily,
    /// The refusals as last read, `None` until a size has been read. Until then
    /// nothing is exported: a zero would read as an empty state. Held across
    /// refresh and read-out, as every collector here does.
    read: std::sync::Mutex<Option<(u64, u64)>>,
}

impl MetaStateCollector {
    pub fn new(source: Arc<dyn MetaStateSizeSource>) -> Result<Self, String> {
        Ok(Self {
            source,
            records: gauge(
                "meta_state_records",
                "Records in this node's applied metadata state, all kinds together; the whole \
                 state is held in memory and written into every snapshot",
            )?,
            snapshot_bytes: gauge(
                "meta_snapshot_bytes",
                "Size of the newest metadata snapshot file on this node; 0 before the first",
            )?,
            group_refusals: CounterFamily::new(
                "meta_group_refusals_total",
                "New consumer groups (what=group), and new members or positions of known ones \
                 (what=position), this node refused as leader because the metadata state is large",
                &["what"],
            )?,
            read: std::sync::Mutex::new(None),
        })
    }
}

impl Collector for MetaStateCollector {
    fn desc(&self) -> Vec<&Desc> {
        let mut descs = descs_of(&[&self.records, &self.snapshot_bytes]);
        descs.push(&self.group_refusals.desc);
        descs
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut read = self
            .read
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Busy: the last values stand, as for every other gauge.
        if let Some(size) = self.source.state_size() {
            self.records.set(size.records as i64);
            self.snapshot_bytes
                .set(size.newest_snapshot_bytes.unwrap_or(0) as i64);
            *read = Some((size.groups_refused, size.positions_refused));
        }
        let Some((groups, positions)) = *read else {
            return Vec::new();
        };
        let mut families = collect_all(&[&self.records, &self.snapshot_bytes]);
        families.push(
            self.group_refusals
                .family([(vec!["group"], groups), (vec!["position"], positions)]),
        );
        families
    }
}

/// Retention on one range (#561), shared by every data-plane collector so the
/// names are the same whichever role a replica holds.
///
/// Gauges, not counters: a candidate's role object is replaced on every
/// transition, and a counter that restarted with it would read as a reset.
/// What an alert needs is the CURRENT state - over the bound and why, or
/// failing - and how far over.
struct RetentionGauges {
    retained_bytes: IntGaugeVec,
    producer_state_bytes: IntGaugeVec,
    bound_bytes: IntGaugeVec,
    blocked: IntGaugeVec,
    failing: IntGaugeVec,
    log_start: IntGaugeVec,
}

impl RetentionGauges {
    fn new() -> Result<Self, String> {
        Ok(Self {
            retained_bytes: gauge_vec(
                "broker_retention_retained_bytes",
                "Content bytes the range holds after the latest retention pass",
                &["topic", "range"],
            )?,
            producer_state_bytes: gauge_vec(
                "broker_retention_producer_state_bytes",
                "Bytes of the producer sidecars kept beside the range's segments after the \
                 latest retention pass; they count toward the bound",
                &["topic", "range"],
            )?,
            bound_bytes: gauge_vec(
                "broker_retention_bound_bytes",
                "The range's retention bound in bytes (absent while retention is disabled)",
                &["topic", "range"],
            )?,
            blocked: gauge_vec(
                "broker_retention_blocked",
                "1 while the latest retention pass ended above the bound, by reason: \
                 committed_floor (the oldest segment holds records a follower or the quorum \
                 mark has not passed), active_segment (the bound is smaller than one segment) \
                 or producer_state (the records fit the bound and the producer sidecars beside \
                 them do not)",
                &["topic", "range", "reason"],
            )?,
            failing: gauge_vec(
                "broker_retention_last_pass_failed",
                "1 while the latest retention pass failed outright (it is retried after the \
                 next append, and every 10 seconds while the producer epoch journal is nearly \
                 full)",
                &["topic", "range"],
            )?,
            log_start: gauge_vec(
                "broker_log_start_offset",
                "First offset the replica still holds; retention moves it. A consumer \
                 positioned below it is told OffsetOutOfRange",
                &["topic", "range"],
            )?,
        })
    }

    fn members(&self) -> [&dyn Collector; 6] {
        [
            &self.retained_bytes,
            &self.producer_state_bytes,
            &self.bound_bytes,
            &self.blocked,
            &self.failing,
            &self.log_start,
        ]
    }

    /// The log start, beside the cursor that must stay above it (#571). A
    /// read that would block leaves the last value standing, as the other
    /// offset gauges do.
    fn refresh_log_start(&self, range: &[&str; 2], log_start: LogStart) {
        match log_start {
            LogStart::At(offset) => match i64::try_from(offset) {
                Ok(offset) => self.log_start.with_label_values(range).set(offset),
                Err(_) => self.log_start.reset(),
            },
            LogStart::Busy => {}
            // A departed role's floor would let the eviction rules judge a
            // group against a log nobody serves now.
            LogStart::NoRole => self.log_start.reset(),
        }
    }

    /// `None` - no pass has run on the role holding the range - removes the
    /// series rather than leaving them standing. A candidate keeps this
    /// collector across promotion and demotion, but each new role starts with
    /// empty stats: holding the old role's values would keep a `blocked` or
    /// `last_pass_failed` alert firing on an idle range for as long as no
    /// append arrives, about a role that no longer exists (review on #572).
    /// Each collector owns one range, so a reset clears exactly that range.
    fn refresh(&self, range: &[&str; 2], snapshot: Option<RetentionSnapshot>) {
        let Some(snapshot) = snapshot else {
            for vec in [
                &self.retained_bytes,
                &self.producer_state_bytes,
                &self.bound_bytes,
                &self.blocked,
                &self.failing,
            ] {
                vec.reset();
            }
            return;
        };
        // A size only once a pass has measured one: a failed first pass
        // exports its failure, not a retained size of zero.
        for (gauge, measured) in [
            (&self.retained_bytes, snapshot.retained_bytes),
            (&self.producer_state_bytes, snapshot.producer_state_bytes),
        ] {
            match measured {
                Some(bytes) => gauge.with_label_values(range).set(bytes as i64),
                None => gauge.reset(),
            }
        }
        self.bound_bytes
            .with_label_values(range)
            .set(snapshot.bound_bytes as i64);
        for reason in RetentionBlocked::ALL {
            self.blocked
                .with_label_values(&[range[0], range[1], reason.as_str()])
                .set(i64::from(snapshot.blocked == Some(reason)));
        }
        self.failing
            .with_label_values(range)
            .set(i64::from(snapshot.last_pass_failed));
    }
}

/// A leader's replication streams, one series per follower, shared by the
/// rendered leader's collector and the candidate's so that the names, labels
/// and meaning are the same whichever way a range got its leader (#727).
struct FollowerGauges {
    durable_offset: IntGaugeVec,
    lag_records: IntGaugeVec,
    connected: IntGaugeVec,
    below_catch_up_horizon: IntGaugeVec,
    behind_confirmed: IntGaugeVec,
}

impl FollowerGauges {
    fn new() -> Result<Self, String> {
        Ok(Self {
            durable_offset: gauge_vec(
                "broker_follower_durable_offset",
                "Highest offset each follower has acknowledged as durable",
                &["follower"],
            )?,
            lag_records: gauge_vec(
                "broker_follower_lag_records",
                "Records by which each follower trails the leader's durable boundary",
                &["follower"],
            )?,
            connected: gauge_vec(
                "broker_follower_connected",
                "1 while the leader holds a live replication stream to the follower",
                &["follower"],
            )?,
            below_catch_up_horizon: gauge_vec(
                "broker_follower_below_catch_up_horizon",
                "1 while the follower is durable only below this leader's log start: retention \
                 reclaimed the records it lacks, so no append can catch it up and it needs a \
                 rebuild (#881)",
                &["follower"],
            )?,
            behind_confirmed: gauge_vec(
                "broker_follower_behind_confirmed",
                "1 while the follower holds fewer records than it confirmed to this leader: its \
                 disk went back to an older copy or was replaced, and this leader is sending it \
                 the records again",
                &["follower"],
            )?,
        })
    }

    fn members(&self) -> [&dyn Collector; 5] {
        [
            &self.durable_offset,
            &self.lag_records,
            &self.connected,
            &self.below_catch_up_horizon,
            &self.behind_confirmed,
        ]
    }

    /// Lag needs both ends: when the leader's boundary was contended this
    /// scrape, the last lag stands rather than one computed against a stale
    /// leader offset.
    fn set(&self, link: &FollowerLink, leader_committed: Option<u64>) {
        let follower = link.node_id.to_string();
        let labels = [follower.as_str()];
        self.durable_offset
            .with_label_values(&labels)
            .set(link.durable_offset as i64);
        if let Some(committed) = leader_committed {
            self.lag_records
                .with_label_values(&labels)
                .set(committed.saturating_sub(link.durable_offset) as i64);
        }
        self.connected
            .with_label_values(&labels)
            .set(i64::from(link.connected));
        self.below_catch_up_horizon
            .with_label_values(&labels)
            .set(i64::from(link.below_catch_up_horizon));
        self.behind_confirmed
            .with_label_values(&labels)
            .set(i64::from(link.behind_confirmed));
    }

    /// This node does not lead, so it has no followers. A value left
    /// standing would report a stream that no longer exists, beside the new
    /// leader's true one for the same follower.
    fn clear(&self) {
        for vec in [
            &self.durable_offset,
            &self.lag_records,
            &self.connected,
            &self.below_catch_up_horizon,
            &self.behind_confirmed,
        ] {
            vec.reset();
        }
    }
}

fn descs_of<'a>(members: &[&'a dyn Collector]) -> Vec<&'a Desc> {
    members.iter().flat_map(|m| m.desc()).collect()
}

fn collect_all(members: &[&dyn Collector]) -> Vec<MetricFamily> {
    members.iter().flat_map(|m| m.collect()).collect()
}

// ---------------------------------------------------------------------------
// Metadata Raft
// ---------------------------------------------------------------------------

/// Raft term, role, and progress, from the metadata plane's own
/// [`RaftObservation`] rather than any consensus-library type.
///
/// Answers the questions a metadata incident starts with: who thinks it is
/// leader, how far behind is each follower, and how long since a quorum
/// acknowledged the leader — the last of which is the signal that separates
/// "partitioned leader" from "slow cluster".
pub struct MetaRaftCollector {
    consensus: Arc<OpenraftConsensus>,
    gauges: MetaRaftGauges,
}

impl MetaRaftCollector {
    pub fn new(consensus: Arc<OpenraftConsensus>) -> Result<Self, String> {
        Ok(Self {
            consensus,
            gauges: MetaRaftGauges::new()?,
        })
    }
}

impl Collector for MetaRaftCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.gauges.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        // `observe()` is a lock-free read of the metadata plane's latest
        // published Raft snapshot; it never messages the Raft core.
        self.gauges.publish(&self.consensus.observe());
        self.gauges.collect()
    }
}

/// A metadata node's applied-audit delivery (#706): records delivered
/// again, ranges it could not re-derive, and how far delivery trails apply.
pub struct MetaAuditCollector {
    consensus: Arc<OpenraftConsensus>,
    metrics: MetaAuditMetrics,
}

impl MetaAuditCollector {
    pub fn new(consensus: Arc<OpenraftConsensus>) -> Result<Self, String> {
        Ok(Self {
            consensus,
            metrics: MetaAuditMetrics::new()?,
        })
    }
}

impl Collector for MetaAuditCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.metrics.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        if let Some(progress) = self.consensus.audit_progress() {
            self.metrics.publish(&progress);
        }
        self.metrics.collect()
    }
}

/// The `reason` values of `vtop_audit_replayed_total`, in
/// [`vtop_meta::raft::AuditProgressSnapshot::replayed`] order.
pub const AUDIT_REPLAY_REASONS: [&str; 3] = ["restart", "retry", "snapshot"];
/// The `reason` values of `vtop_audit_gaps_total`, in
/// [`vtop_meta::raft::AuditProgressSnapshot::gaps`] order.
pub const AUDIT_GAP_REASONS: [&str; 3] = ["snapshot_install", "log_purged", "tail_evicted"];

/// Split from the collector so the mapping is asserted without a consensus
/// node. The counters follow the replica's own monotonic counts.
struct MetaAuditMetrics {
    replayed: prometheus::IntCounterVec,
    gaps: prometheus::IntCounterVec,
    lag: IntGauge,
    seen: std::sync::Mutex<vtop_meta::raft::AuditProgressSnapshot>,
}

impl MetaAuditMetrics {
    fn new() -> Result<Self, String> {
        let counter_vec = |name: &str, help: &str| {
            prometheus::IntCounterVec::new(Opts::new(name, help), &["reason"])
                .map_err(|error| format!("build {name}: {error}"))
        };
        let replayed = counter_vec(
            "audit_replayed_total",
            "Applied audit records this metadata node delivered again, marked replayed: at \
             restart, after its sink refused them, or from a snapshot's attributed tail",
        )?;
        let gaps = counter_vec(
            "audit_gaps_total",
            "audit.gap records: ranges of applied audit records this metadata node could not \
             re-derive (a snapshot install, a log purged past its audit frontier, or entries \
             the attributed tail no longer held)",
        )?;
        for reason in AUDIT_REPLAY_REASONS {
            replayed.with_label_values(&[reason]);
        }
        for reason in AUDIT_GAP_REASONS {
            gaps.with_label_values(&[reason]);
        }
        Ok(Self {
            replayed,
            gaps,
            lag: gauge(
                "audit_delivery_lag_entries",
                "Applied log entries whose audit records this metadata node has not delivered \
                 yet; above 0 for more than a retry interval means its audit sink is failing",
            )?,
            seen: std::sync::Mutex::new(Default::default()),
        })
    }

    fn publish(&self, progress: &vtop_meta::raft::AuditProgressSnapshot) {
        let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        for (slot, reason) in AUDIT_REPLAY_REASONS.iter().enumerate() {
            let delta = progress.replayed[slot].saturating_sub(seen.replayed[slot]);
            self.replayed.with_label_values(&[reason]).inc_by(delta);
        }
        for (slot, reason) in AUDIT_GAP_REASONS.iter().enumerate() {
            let delta = progress.gaps[slot].saturating_sub(seen.gaps[slot]);
            self.gaps.with_label_values(&[reason]).inc_by(delta);
        }
        self.lag
            .set(i64::try_from(progress.lag()).unwrap_or(i64::MAX));
        *seen = *progress;
    }

    fn members(&self) -> Vec<&dyn Collector> {
        vec![&self.replayed, &self.gaps, &self.lag]
    }
}

impl Collector for MetaAuditMetrics {
    fn desc(&self) -> Vec<&Desc> {
        descs_of(&self.members())
    }

    fn collect(&self) -> Vec<MetricFamily> {
        collect_all(&self.members())
    }
}

/// A gauge has half the range of a term or an index. The highest value stands for
/// all above it, because a negative one means that there is none.
fn up_to_the_highest(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// The gauge set, split from the collector so the observation-to-metric mapping
/// can be asserted without standing up a consensus node.
struct MetaRaftGauges {
    running: IntGauge,
    term: IntGauge,
    state: IntGaugeVec,
    leader_id: IntGauge,
    last_log_index: IntGauge,
    last_applied_index: IntGauge,
    snapshot_index: IntGauge,
    purged_index: IntGauge,
    voters: IntGauge,
    learners: IntGauge,
    millis_since_quorum_ack: IntGauge,
    peer_matched_index: IntGaugeVec,
    peer_lag_entries: IntGaugeVec,
}

impl MetaRaftGauges {
    fn new() -> Result<Self, String> {
        Ok(Self {
            running: gauge(
                "meta_raft_running",
                "1 while the Raft node is running; 0 after a fatal error stopped it",
            )?,
            term: gauge("meta_raft_term", "Current Raft term")?,
            state: gauge_vec(
                "meta_raft_state",
                "1 for the node's current Raft server state, 0 for the others",
                &["state"],
            )?,
            leader_id: gauge(
                "meta_raft_leader_id",
                "Node id this node currently believes is leader; -1 when none is known",
            )?,
            last_log_index: gauge("meta_raft_last_log_index", "Last index in the local log")?,
            last_applied_index: gauge(
                "meta_raft_last_applied_index",
                "Last index applied to the metadata state machine",
            )?,
            snapshot_index: gauge(
                "meta_raft_snapshot_index",
                "Last index included in the newest local snapshot",
            )?,
            purged_index: gauge(
                "meta_raft_purged_index",
                "Last index purged from the local log, inclusive",
            )?,
            voters: gauge(
                "meta_raft_voters",
                "Voting members in the committed membership config",
            )?,
            learners: gauge(
                "meta_raft_learners",
                "Learners in the committed membership config",
            )?,
            millis_since_quorum_ack: gauge(
                "meta_raft_millis_since_quorum_ack",
                "Milliseconds since a quorum last acknowledged this leader; -1 when not leading \
                 or not yet acknowledged. A climbing value on a self-declared leader is the \
                 signature of a partition",
            )?,
            peer_matched_index: gauge_vec(
                "meta_raft_peer_matched_index",
                "Highest log index each peer has acknowledged; leader only",
                &["peer"],
            )?,
            peer_lag_entries: gauge_vec(
                "meta_raft_peer_lag_entries",
                "Entries by which each peer trails this leader's last log index",
                &["peer"],
            )?,
        })
    }

    fn members(&self) -> Vec<&dyn Collector> {
        vec![
            &self.running,
            &self.term,
            &self.state,
            &self.leader_id,
            &self.last_log_index,
            &self.last_applied_index,
            &self.snapshot_index,
            &self.purged_index,
            &self.voters,
            &self.learners,
            &self.millis_since_quorum_ack,
            &self.peer_matched_index,
            &self.peer_lag_entries,
        ]
    }

    /// `-1` is the sentinel for "no value yet" throughout: a Raft node with no
    /// log has no last index, and exporting `0` there would be indistinguishable
    /// from a node whose log genuinely sits at the first VTOP index.
    fn publish(&self, observation: &RaftObservation) {
        self.running.set(i64::from(observation.running));
        self.term.set(up_to_the_highest(observation.current_term));

        for state in RaftServerState::ALL {
            self.state
                .with_label_values(&[state.as_str()])
                .set(i64::from(state == observation.server_state));
        }

        let or_absent = |value: Option<u64>| value.map(up_to_the_highest).unwrap_or(-1);
        self.leader_id
            .set(or_absent(observation.current_leader.map(|id| id.0)));
        self.last_log_index
            .set(or_absent(observation.last_log_index));
        self.last_applied_index
            .set(or_absent(observation.last_applied_index));
        self.snapshot_index
            .set(or_absent(observation.snapshot_index));
        self.purged_index.set(or_absent(observation.purged_index));
        self.voters.set(observation.voters as i64);
        self.learners.set(observation.learners as i64);
        self.millis_since_quorum_ack
            .set(or_absent(observation.millis_since_quorum_ack));

        // Per-peer replication exists only on a leader, and the observation
        // reports it empty elsewhere. Reset rather than leave stale series
        // behind when leadership moves: a demoted node still exporting
        // yesterday's follower lag is actively misleading.
        self.peer_matched_index.reset();
        self.peer_lag_entries.reset();
        let leader_index = observation.last_log_index.unwrap_or(0);
        for (peer, matched) in &observation.peer_matched_index {
            let peer = peer.to_string();
            // A peer that has acknowledged nothing reports the same `-1`
            // sentinel as every other absent index here. Reporting `0` would
            // make "this learner has never replied" indistinguishable from
            // "this peer is caught up to the first entry", and the lag would
            // read as the leader's whole log rather than as unknown.
            self.peer_matched_index
                .with_label_values(&[&peer])
                .set(or_absent(*matched));
            self.peer_lag_entries
                .with_label_values(&[&peer])
                .set(or_absent(
                    matched.map(|index| leader_index.saturating_sub(index)),
                ));
        }
    }
}

impl Collector for MetaRaftGauges {
    fn desc(&self) -> Vec<&Desc> {
        descs_of(&self.members())
    }

    fn collect(&self) -> Vec<MetricFamily> {
        collect_all(&self.members())
    }
}

// ---------------------------------------------------------------------------
// Data plane, leader / standalone
// ---------------------------------------------------------------------------

/// Range progress and replication health for a leader or standalone broker.
pub struct BrokerCollector {
    broker: Arc<LocalBroker>,
    replicas: Option<Arc<NetworkedReplicaSet>>,
    followers: Vec<Uuid>,
    range_labels: [String; 2],

    local_committed: IntGaugeVec,
    next_offset: IntGaugeVec,
    cluster_committed: IntGaugeVec,
    held_fencing_epoch: IntGaugeVec,
    meta_fencing_epoch: IntGaugeVec,
    lease_active: IntGaugeVec,
    boundary_pending: IntGaugeVec,
    epoch_history_broken: IntGaugeVec,
    epoch_history_write_pending: IntGaugeVec,
    log_failing: IntGaugeVec,
    journal_fill: GaugeVec,

    follower_gauges: FollowerGauges,
    retention: RetentionGauges,
    /// Refresh and read-out under one lock, as in `CandidateCollector`: an
    /// overlapping scrape that read no retention snapshot must not reset the
    /// series after another wrote a newer one (review of #572).
    scrape: std::sync::Mutex<()>,

    group_commit_last_batch_records: IntGauge,
    group_commit_last_batch_bytes: IntGauge,
    group_commit_enabled: IntGauge,
    memory_used_bytes: IntGaugeVec,
    memory_queue_depth: IntGauge,

    group_commits: CounterFamily,
    group_commit_requests: CounterFamily,
    group_commit_records: CounterFamily,
    group_commit_bytes: CounterFamily,
    group_commit_sync_nanos: CounterFamily,
    group_commit_queue_wait_nanos: CounterFamily,
    group_commit_overloaded: CounterFamily,
    group_commit_split_groups: CounterFamily,
    group_commit_overlapped: CounterFamily,
    produce_phase_seconds: CounterFamily,
    memory_rejections: CounterFamily,
    backpressure_nanos: CounterFamily,
    backpressure_events: CounterFamily,
}

impl BrokerCollector {
    pub fn new(
        broker: Arc<LocalBroker>,
        replicas: Option<Arc<NetworkedReplicaSet>>,
        followers: Vec<Uuid>,
    ) -> Result<Self, String> {
        let range = broker.range();
        let range_labels = [range.topic.clone(), range.range_id.to_string()];
        Ok(Self {
            broker,
            replicas,
            followers,
            range_labels,
            local_committed: gauge_vec(
                "broker_local_committed_offset",
                "Durable commit boundary of this replica's active segment",
                &["topic", "range"],
            )?,
            next_offset: gauge_vec(
                "broker_next_offset",
                "Next offset the segment will assign, including records not yet durable",
                &["topic", "range"],
            )?,
            cluster_committed: gauge_vec(
                "broker_cluster_committed_offset",
                "Quorum-committed high-water mark; fetch never exposes records above it",
                &["topic", "range"],
            )?,
            held_fencing_epoch: gauge_vec(
                "broker_held_fencing_epoch",
                "Fencing epoch this process was granted as range leaseholder",
                &["topic", "range"],
            )?,
            meta_fencing_epoch: gauge_vec(
                "broker_meta_fencing_epoch",
                "Latest metadata-committed fencing epoch observed for the range",
                &["topic", "range"],
            )?,
            lease_active: gauge_vec(
                "broker_lease_active",
                "1 while metadata still records a live lease for this leaseholder; 0 once fenced, \
                 and while its lease was not renewed in time",
                &["topic", "range"],
            )?,
            boundary_pending: gauge_vec(
                "broker_boundary_pending",
                "1 while a promotion's boundary may not be shown yet, and the cluster HWM gauge \
                 shows the durable floor: on a v2 range its epoch's marker awaits a quorum and \
                 fetch refuses (#240); on a v1 range reads stop at the mark until a new record \
                 is written (#727); the leader's log says whether a node's return ends it too",
                &["topic", "range"],
            )?,
            epoch_history_broken: gauge_vec(
                "broker_epoch_history_broken",
                "1 while this replica's epoch history is broken and may have a hole: it answers \
                 every fence with no history and gets no replication session until \
                 `vtopctl node repair` (#881)",
                &["topic", "range"],
            )?,
            epoch_history_write_pending: gauge_vec(
                "broker_epoch_history_write_pending",
                "1 while the disk refuses a write to this replica's epoch history (a full disk, \
                 say): the replica takes no record and gives no vote until the write succeeds, \
                 and retries it by itself. Free space, then wait; it needs no repair (#727)",
                &["topic", "range"],
            )?,
            log_failing: log_failing_gauge()?,
            journal_fill: journal_fill_gauge()?,
            follower_gauges: FollowerGauges::new()?,
            retention: RetentionGauges::new()?,
            scrape: std::sync::Mutex::new(()),
            group_commits: CounterFamily::new(
                "broker_group_commits_total",
                "Commit groups sealed and fsynced",
                &[],
            )?,
            group_commit_requests: CounterFamily::new(
                "broker_group_commit_requests_total",
                "Produce requests folded into commit groups",
                &[],
            )?,
            group_commit_records: CounterFamily::new(
                "broker_group_commit_records_total",
                "Records folded into commit groups",
                &[],
            )?,
            group_commit_bytes: CounterFamily::new(
                "broker_group_commit_bytes_total",
                "Record bytes folded into commit groups",
                &[],
            )?,
            group_commit_sync_nanos: CounterFamily::new(
                "broker_group_commit_sync_nanoseconds_total",
                "Nanoseconds spent flushing commit groups: the local fsync, the replication \
                 round and the commit together, not the fsync alone; \
                 vtop_broker_produce_phase_seconds_total splits them",
                &[],
            )?,
            group_commit_queue_wait_nanos: CounterFamily::new(
                "broker_group_commit_queue_wait_nanoseconds_total",
                "Nanoseconds the longest-waiting request of each group waited to join it, \
                 summed over groups (one wait per group, not per request)",
                &[],
            )?,
            group_commit_overloaded: CounterFamily::new(
                "broker_group_commit_overloaded_total",
                "Produce requests answered Overloaded (retryable, nothing appended) because \
                 the group-commit queue was full",
                &[],
            )?,
            group_commit_split_groups: CounterFamily::new(
                "broker_group_commit_split_groups_total",
                "Commit groups the log refused as a whole for something one member caused \
                 (a sequence, fencing or size refusal) and re-ran request by request, so \
                 only that member failed",
                &[],
            )?,
            group_commit_overlapped: CounterFamily::new(
                "broker_group_commit_overlapped_total",
                "Commit groups sealed while the previous group was still in its replication \
                 round, so their local append and fsync overlapped it; zero while the \
                 range has only one produce request at a time in the broker, from all its \
                 connections together",
                &[],
            )?,
            produce_phase_seconds: CounterFamily::new(
                "broker_produce_phase_seconds_total",
                "Seconds produce flushes spent in each phase: local_fsync (the leader's \
                 append and fsync), replicate (until a quorum acked), commit (the \
                 high-water mark advance and its propagation). One flush per request, \
                 or per group with group commit on",
                &["phase"],
            )?,
            group_commit_enabled: gauge(
                "broker_group_commit_enabled",
                "1 when concurrent produce requests on this range share one fsync and one \
                 replication round (group commit), 0 when each request has its own",
            )?,
            group_commit_last_batch_records: gauge(
                "broker_group_commit_last_batch_records",
                "Records in the most recently sealed commit group",
            )?,
            group_commit_last_batch_bytes: gauge(
                "broker_group_commit_last_batch_bytes",
                "Bytes in the most recently sealed commit group",
            )?,
            memory_used_bytes: gauge_vec(
                "broker_memory_used_bytes",
                "Bytes currently charged to each memory-budget ledger",
                &["scope"],
            )?,
            memory_queue_depth: gauge(
                "broker_memory_queue_depth",
                "Admissions currently blocked waiting for budget",
            )?,
            memory_rejections: CounterFamily::new(
                "broker_memory_rejections_total",
                "Admissions refused by a memory budget, by which ledger refused",
                &["reason"],
            )?,
            backpressure_nanos: CounterFamily::new(
                "broker_backpressure_nanoseconds_total",
                "Nanoseconds spent blocked on memory-budget admission",
                &[],
            )?,
            backpressure_events: CounterFamily::new(
                "broker_backpressure_events_total",
                "Admission attempts that had to wait for budget",
                &[],
            )?,
        })
    }

    fn members(&self) -> Vec<&dyn Collector> {
        let mut members: Vec<&dyn Collector> = vec![
            &self.local_committed,
            &self.next_offset,
            &self.cluster_committed,
            &self.held_fencing_epoch,
            &self.boundary_pending,
            &self.epoch_history_broken,
            &self.epoch_history_write_pending,
            &self.log_failing,
            &self.journal_fill,
            &self.meta_fencing_epoch,
            &self.lease_active,
            &self.group_commit_last_batch_records,
            &self.group_commit_last_batch_bytes,
            &self.group_commit_enabled,
            &self.memory_used_bytes,
            &self.memory_queue_depth,
        ];
        members.extend(self.follower_gauges.members());
        members.extend(self.retention.members());
        members
    }

    fn range(&self) -> [&str; 2] {
        [&self.range_labels[0], &self.range_labels[1]]
    }

    fn refresh(&self) {
        let range = self.range();

        // `None` means the append path holds the lock; leaving the previous
        // value in place is deliberate (see the module docs).
        let mut leader_committed = None;
        if let Some((committed, next)) = self.broker.try_local_offsets() {
            self.local_committed
                .with_label_values(&range)
                .set(committed as i64);
            self.next_offset.with_label_values(&range).set(next as i64);
            leader_committed = Some(committed);
        }

        if let Some(cluster) = self.broker.cluster_committed() {
            self.cluster_committed
                .with_label_values(&range)
                .set(cluster.get() as i64);
        }
        // One non-blocking snapshot for both metadata fields: reading the
        // epoch and the lease bit through separate locks could straddle a
        // grant and report an epoch from before it beside a lease bit from
        // after. The published pair, which a produce does not hold (#727).
        //
        // The metadata snapshot is read BEFORE the held epoch, deliberately.
        // Promotion writes the held epoch first, then activates the metadata
        // view, and both are monotonic — so a snapshot showing epoch E active
        // proves the held epoch is already at least E, and `1` below is never
        // reported for a broker still mid-promotion (which would claim
        // ownership while the next produce gets refused). The reverse order
        // could do exactly that.
        let (meta_epoch, lease_active) = self.broker.published_lease();
        self.boundary_pending
            .with_label_values(&range)
            .set(i64::from(self.broker.mark_waits()));
        self.epoch_history_broken
            .with_label_values(&range)
            .set(i64::from(self.broker.epoch_history_broken()));
        self.epoch_history_write_pending
            .with_label_values(&range)
            .set(i64::from(self.broker.epoch_history_write_pending()));
        set_log_failing(&self.log_failing, &range, self.broker.log_failing());
        set_journal_fill(&self.journal_fill, &range, self.broker.journal_fill());
        let held = self.broker.held_fencing_epoch();
        self.held_fencing_epoch
            .with_label_values(&range)
            .set(held as i64);
        self.meta_fencing_epoch
            .with_label_values(&range)
            .set(meta_epoch as i64);
        // Authorization, not merely "some lease exists somewhere". After a
        // steal the metadata lease is live for the NEW holder while this
        // broker is fenced, and a `1` here would tell an operator the
        // opposite of what the broker will do with the next produce. The same
        // for a lease that was not renewed in time.
        self.lease_active
            .with_label_values(&range)
            .set(i64::from(lease_active && meta_epoch == held));

        if let Some(replicas) = self.replicas.as_ref() {
            for link in replicas.follower_links() {
                if self.followers.contains(&link.node_id) {
                    self.follower_gauges.set(&link, leader_committed);
                }
            }
        }

        self.group_commit_enabled
            .set(i64::from(self.broker.group_commit().is_some()));
        if let Some(coordinator) = self.broker.group_commit() {
            let last = coordinator.metrics().last_sample();
            self.group_commit_last_batch_records
                .set(last.records as i64);
            self.group_commit_last_batch_bytes.set(last.bytes as i64);
        }

        self.retention
            .refresh(&range, self.broker.retention_stats().snapshot());
        self.retention
            .refresh_log_start(&range, ReplicaObservation::log_start(self.broker.as_ref()));

        let budget = self.broker.memory_budget().metrics();
        for (scope, used) in [
            ("process", budget.process_used_bytes()),
            ("shard", budget.shard_used_bytes()),
            ("fetch_queue", budget.fetch_queue_used_bytes()),
            ("replica", budget.replica_used_bytes()),
        ] {
            self.memory_used_bytes
                .with_label_values(&[scope])
                .set(used as i64);
        }
        self.memory_queue_depth.set(budget.queue_depth() as i64);
    }

    /// Counter families read straight from the broker's monotonic atomics.
    fn counter_families(&self) -> Vec<MetricFamily> {
        let mut families = Vec::new();
        let phases = self.broker.produce_phases();
        families.push(
            self.produce_phase_seconds.family_seconds_from_nanos(
                vtop_broker::produce_phases::ProducePhase::ALL
                    .into_iter()
                    .map(|phase| (vec![phase.as_str()], phases.nanos(phase))),
            ),
        );
        if let Some(coordinator) = self.broker.group_commit() {
            let metrics = coordinator.metrics();
            for (family, total) in [
                (&self.group_commits, metrics.commits_total()),
                (&self.group_commit_requests, metrics.requests_total()),
                (&self.group_commit_records, metrics.records_total()),
                (&self.group_commit_bytes, metrics.bytes_total()),
                (&self.group_commit_sync_nanos, metrics.sync_nanos_total()),
                (
                    &self.group_commit_queue_wait_nanos,
                    metrics.queue_wait_nanos_total(),
                ),
                (&self.group_commit_overloaded, metrics.overloaded_total()),
                (
                    &self.group_commit_split_groups,
                    metrics.split_groups_total(),
                ),
                (&self.group_commit_overlapped, metrics.overlapped_total()),
            ] {
                families.push(family.family([(Vec::new(), total)]));
            }
        }

        let budget = self.broker.memory_budget().metrics();
        families.push(
            self.memory_rejections.family(
                BudgetRejectReason::ALL
                    .into_iter()
                    .map(|reason| (vec![reason.as_str()], budget.rejections(reason))),
            ),
        );
        families.push(
            self.backpressure_nanos
                .family([(Vec::new(), budget.backpressure_nanos_total())]),
        );
        families.push(
            self.backpressure_events
                .family([(Vec::new(), budget.backpressure_events())]),
        );
        families
    }

    fn counter_descs(&self) -> Vec<&Desc> {
        vec![
            &self.group_commits.desc,
            &self.group_commit_requests.desc,
            &self.group_commit_records.desc,
            &self.group_commit_bytes.desc,
            &self.group_commit_sync_nanos.desc,
            &self.group_commit_queue_wait_nanos.desc,
            &self.group_commit_overloaded.desc,
            &self.group_commit_split_groups.desc,
            &self.group_commit_overlapped.desc,
            &self.produce_phase_seconds.desc,
            &self.memory_rejections.desc,
            &self.backpressure_nanos.desc,
            &self.backpressure_events.desc,
        ]
    }
}

impl Collector for BrokerCollector {
    fn desc(&self) -> Vec<&Desc> {
        let mut descs = descs_of(&self.members());
        descs.extend(self.counter_descs());
        descs
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let _serialized = self
            .scrape
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.refresh();
        let mut families = collect_all(&self.members());
        families.extend(self.counter_families());
        families
    }
}

// ---------------------------------------------------------------------------
// Data plane, follower
// ---------------------------------------------------------------------------

/// A follower's own view: how far its disk has gone, and whether it is
/// accepting replication at all.
pub struct FollowerCollector {
    follower: Arc<InProcessFollower>,
    range_labels: [String; 2],
    local_committed: IntGaugeVec,
    next_offset: IntGaugeVec,
    cluster_committed: IntGaugeVec,
    meta_fencing_epoch: IntGaugeVec,
    online: IntGaugeVec,
    epoch_history_broken: IntGaugeVec,
    epoch_history_write_pending: IntGaugeVec,
    log_failing: IntGaugeVec,
    journal_fill: GaugeVec,
    retention: RetentionGauges,
    /// Refresh and read-out under one lock, as in `CandidateCollector`: an
    /// overlapping scrape that read no retention snapshot must not reset the
    /// series after another wrote a newer one (review of #572).
    scrape: std::sync::Mutex<()>,
}

impl FollowerCollector {
    pub fn new(follower: Arc<InProcessFollower>) -> Result<Self, String> {
        let range = follower.range();
        let range_labels = [range.topic.clone(), range.range_id.to_string()];
        Ok(Self {
            follower,
            range_labels,
            local_committed: gauge_vec(
                "broker_local_committed_offset",
                "Durable commit boundary of this replica's active segment",
                &["topic", "range"],
            )?,
            next_offset: gauge_vec(
                "broker_next_offset",
                "Next offset the segment will assign, including records not yet durable",
                &["topic", "range"],
            )?,
            cluster_committed: gauge_vec(
                "broker_cluster_committed_offset",
                "Quorum-committed high-water mark this follower has observed",
                &["topic", "range"],
            )?,
            meta_fencing_epoch: gauge_vec(
                "broker_meta_fencing_epoch",
                "Latest metadata-committed fencing epoch observed for the range",
                &["topic", "range"],
            )?,
            online: gauge_vec(
                "broker_follower_online",
                "1 while this follower accepts replication appends",
                &["topic", "range"],
            )?,
            epoch_history_broken: gauge_vec(
                "broker_epoch_history_broken",
                "1 while this replica's epoch history is broken and may have a hole: it answers \
                 every fence with no history and gets no replication session until \
                 `vtopctl node repair` (#881)",
                &["topic", "range"],
            )?,
            epoch_history_write_pending: gauge_vec(
                "broker_epoch_history_write_pending",
                "1 while the disk refuses a write to this replica's epoch history (a full disk, \
                 say): the replica takes no record and gives no vote until the write succeeds, \
                 and retries it by itself. Free space, then wait; it needs no repair (#727)",
                &["topic", "range"],
            )?,
            log_failing: log_failing_gauge()?,
            journal_fill: journal_fill_gauge()?,
            retention: RetentionGauges::new()?,
            scrape: std::sync::Mutex::new(()),
        })
    }

    fn members(&self) -> Vec<&dyn Collector> {
        let mut members: Vec<&dyn Collector> = vec![
            &self.local_committed,
            &self.next_offset,
            &self.cluster_committed,
            &self.meta_fencing_epoch,
            &self.online,
            &self.epoch_history_broken,
            &self.epoch_history_write_pending,
            &self.log_failing,
            &self.journal_fill,
        ];
        members.extend(self.retention.members());
        members
    }

    fn refresh(&self) {
        let range = [self.range_labels[0].as_str(), self.range_labels[1].as_str()];
        if let Some((committed, next)) = self.follower.try_local_offsets() {
            self.local_committed
                .with_label_values(&range)
                .set(committed as i64);
            self.next_offset.with_label_values(&range).set(next as i64);
        }
        self.cluster_committed
            .with_label_values(&range)
            .set(self.follower.cluster_committed().get() as i64);
        // The published copy for the same reason as the leader's collector,
        // and for the same failure: `InProcessFollower::apply_append` takes
        // the lease lock before the append and holds it through
        // `append_group(.., Fsync)`, so a follower whose disk has stalled
        // would park every scrape on a runtime worker.
        let (epoch, _) = self.follower.meta_fencing_epoch().published();
        self.meta_fencing_epoch
            .with_label_values(&range)
            .set(epoch as i64);
        self.online
            .with_label_values(&range)
            .set(i64::from(self.follower.is_online()));
        self.epoch_history_broken
            .with_label_values(&range)
            .set(i64::from(self.follower.epoch_history_broken()));
        self.epoch_history_write_pending
            .with_label_values(&range)
            .set(i64::from(self.follower.epoch_history_write_pending()));
        set_log_failing(&self.log_failing, &range, self.follower.log_failing());
        set_journal_fill(&self.journal_fill, &range, self.follower.journal_fill());
        self.retention
            .refresh(&range, self.follower.retention_stats().snapshot());
        self.retention.refresh_log_start(
            &range,
            ReplicaObservation::log_start(self.follower.as_ref()),
        );
    }
}

impl Collector for FollowerCollector {
    fn desc(&self) -> Vec<&Desc> {
        descs_of(&self.members())
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let _serialized = self
            .scrape
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.refresh();
        collect_all(&self.members())
    }
}

// ---------------------------------------------------------------------------
// Data plane, candidate (role follows the lease)
// ---------------------------------------------------------------------------

/// What a candidate's collector reads, whichever role currently owns the
/// range (#284).
///
/// NON-BLOCKING throughout, for the reason the module docs give: both role
/// objects hold their state lock across fsync, and a scrape that parks a
/// runtime worker behind a stalled disk takes the observability endpoint
/// down exactly when it is needed most. This is deliberately NOT
/// [`crate::lease_agent::CandidateLocalView`], whose accessors block on
/// purpose — a promotion probe must have the true offset and can afford to
/// wait for it; a scrape must never wait and can afford a stale gauge.
pub trait ReplicaObservation: Send + Sync {
    /// `(committed, next)`, or `None` while the append path holds the lock.
    fn try_local_offsets(&self) -> Option<(u64, u64)>;
    /// The quorum high-water mark, where the role tracks one.
    fn cluster_committed_offset(&self) -> Option<u64>;
    /// `(epoch, lease_active)`, or `None` from a view that cannot say now —
    /// one snapshot for both, so the pair cannot straddle a grant. Both roles
    /// always answer: an append under way must not hide who leads (#727).
    fn try_meta_fencing_epoch(&self) -> Option<(u64, bool)>;
    /// The epoch this role object was granted or adopted.
    fn held_fencing_epoch(&self) -> u64;
    /// Whether this replica currently SERVES the range. The installed role
    /// object is the answer: a broker leads, a follower does not.
    fn is_leading(&self) -> bool;
    /// Whether a leading role is still waiting for its boundary marker to
    /// be quorum-acknowledged (#240): fetch is refused meanwhile, and the
    /// cluster high-water mark may read the older durable floor. Or, on a v1
    /// range, whether the boundary its promotion counted may not be shown yet
    /// (#727): reads stop at the mark. A role that does not lead has nothing
    /// pending.
    fn boundary_pending(&self) -> bool {
        false
    }

    /// What retention has been doing on the range (#561); `None` before any
    /// pass, or from a view with no role installed.
    fn retention(&self) -> Option<RetentionSnapshot> {
        None
    }

    /// The first offset the replica holds (#571).
    fn log_start(&self) -> LogStart {
        LogStart::NoRole
    }

    /// Whether the replica's epoch history is broken (#881): `None` with no
    /// role installed. An atomic load on every role, so never blocks.
    fn epoch_history_broken(&self) -> Option<bool> {
        None
    }

    /// Each follower's replication stream, on a role that leads (#727); empty
    /// on one that does not. Atomic loads, so never blocks.
    fn follower_links(&self) -> Vec<FollowerLink> {
        Vec::new()
    }

    /// Whether a write to the replica's epoch history waits for the disk
    /// (#727), read as [`Self::epoch_history_broken`] is.
    fn epoch_history_write_pending(&self) -> Option<bool> {
        None
    }

    /// What the replica's storage refuses now, read as
    /// [`Self::epoch_history_broken`] is.
    fn log_failing(&self) -> Option<LogFailing> {
        None
    }

    /// How full the replica's two journals are, read as
    /// [`Self::epoch_history_broken`] is.
    fn journal_fill(&self) -> Option<JournalFill> {
        None
    }

    /// Everything the authorization gauges are derived from, AS ONE
    /// OBSERVATION. `None` means no role owns the range right now.
    ///
    /// A concrete role always owns it — it IS the role — so the default
    /// composes its own accessors and can never answer `None`. Only a
    /// switching view mid-transition has an identity to lose, and the
    /// distinction matters twice over: "nobody owns this yet" is knowledge
    /// while a contended lock is ignorance, and the two call for opposite
    /// treatment of an authorization gauge (review).
    ///
    /// It is ONE call rather than an ownership question followed by three
    /// answers because asking separately let a transition land in the middle
    /// (review): a scrape could read "a role owns this", then have `clear()`
    /// land, and go on to publish the empty view's held epoch of 0 beside the
    /// departed leader's `lease_active` of 1 — a rewound monotonic gauge and a
    /// false leaseholder, the exact pair the conditional writes below exist to
    /// prevent. A switching view overrides this to answer under ONE lock
    /// acquisition, which makes that interleaving unrepresentable rather than
    /// merely unlikely.
    fn role_reading(&self) -> Option<RoleReading> {
        Some(RoleReading {
            meta: self.try_meta_fencing_epoch(),
            held: self.held_fencing_epoch(),
            leading: self.is_leading(),
            boundary_pending: self.boundary_pending(),
            followers: self.follower_links(),
        })
    }
}

/// One role's answer to every authorization question a scrape asks, taken at
/// one instant (#284).
pub struct RoleReading {
    /// `(epoch, lease_active)` from metadata, `None` from a view that cannot
    /// say — the same ignorance a `try_` accessor reports, and treated the
    /// same way.
    pub meta: Option<(u64, bool)>,
    /// The epoch this role was granted or adopted.
    pub held: u64,
    /// Whether this replica SERVES the range.
    pub leading: bool,
    /// Whether the serving role's boundary marker is still pending (#240).
    /// Part of the SAME reading as `leading` (review): read separately, a
    /// transition between the two calls could pair the departed leader's
    /// `leading` with the follower's `pending`, or the inverse — and the
    /// gauge's whole purpose is to be read beside `leading`.
    pub boundary_pending: bool,
    /// The serving role's replication streams (#727); empty on a role that
    /// does not lead. Part of the same reading, so a departed leader's
    /// streams are never published beside its successor's role.
    pub followers: Vec<FollowerLink>,
}

impl ReplicaObservation for LocalBroker {
    fn try_local_offsets(&self) -> Option<(u64, u64)> {
        LocalBroker::try_local_offsets(self)
    }

    fn cluster_committed_offset(&self) -> Option<u64> {
        self.cluster_committed().map(|cluster| cluster.get())
    }

    fn try_meta_fencing_epoch(&self) -> Option<(u64, bool)> {
        Some(self.published_lease())
    }

    fn held_fencing_epoch(&self) -> u64 {
        LocalBroker::held_fencing_epoch(self)
    }

    fn is_leading(&self) -> bool {
        true
    }

    fn boundary_pending(&self) -> bool {
        LocalBroker::mark_waits(self)
    }

    fn retention(&self) -> Option<RetentionSnapshot> {
        self.retention_stats().snapshot()
    }

    fn log_start(&self) -> LogStart {
        Self::try_log_start_offset(self).map_or(LogStart::Busy, LogStart::At)
    }

    fn epoch_history_broken(&self) -> Option<bool> {
        Some(Self::epoch_history_broken(self))
    }

    fn follower_links(&self) -> Vec<FollowerLink> {
        Self::follower_links(self)
    }

    fn epoch_history_write_pending(&self) -> Option<bool> {
        Some(Self::epoch_history_write_pending(self))
    }

    fn log_failing(&self) -> Option<LogFailing> {
        Some(Self::log_failing(self))
    }

    fn journal_fill(&self) -> Option<JournalFill> {
        Some(Self::journal_fill(self))
    }
}

impl ReplicaObservation for InProcessFollower {
    fn try_local_offsets(&self) -> Option<(u64, u64)> {
        InProcessFollower::try_local_offsets(self)
    }

    fn cluster_committed_offset(&self) -> Option<u64> {
        Some(self.cluster_committed().get())
    }

    fn try_meta_fencing_epoch(&self) -> Option<(u64, bool)> {
        Some(self.meta_fencing_epoch().published())
    }

    fn held_fencing_epoch(&self) -> u64 {
        InProcessFollower::held_fencing_epoch(self)
    }

    fn is_leading(&self) -> bool {
        false
    }

    fn retention(&self) -> Option<RetentionSnapshot> {
        self.retention_stats().snapshot()
    }

    fn log_start(&self) -> LogStart {
        Self::try_log_start_offset(self).map_or(LogStart::Busy, LogStart::At)
    }

    fn epoch_history_broken(&self) -> Option<bool> {
        Some(Self::epoch_history_broken(self))
    }

    fn epoch_history_write_pending(&self) -> Option<bool> {
        Some(Self::epoch_history_write_pending(self))
    }

    fn log_failing(&self) -> Option<LogFailing> {
        Some(Self::log_failing(self))
    }

    fn journal_fill(&self) -> Option<JournalFill> {
        Some(Self::journal_fill(self))
    }
}

/// A candidate's range progress, read through whichever role holds it now.
///
/// ONE collector for the life of the process, which is what makes candidate
/// mode observable at all. Registering `BrokerCollector` on promotion and
/// `FollowerCollector` on demotion cannot work: the two export the same
/// descriptors, the registry refuses duplicates, and there is no unregister
/// — so the first transition would either fail or leave the process
/// exporting a role it no longer has. This collector is registered once and
/// reads through the switching view, so the metric names stay stable across
/// every transition and a dashboard does not have to know which pod
/// currently leads.
///
/// The names match the leader's and the follower's deliberately: a panel
/// built for a statically-rendered range keeps working against a candidate
/// deployment, which is the whole point of retiring the rendered role.
///
/// # Two gauges, because a candidate has two states worth telling apart
///
/// `broker_candidate_leading` reports which ROLE is installed;
/// `broker_lease_active` reports whether that role is AUTHORIZED right now.
/// They differ in a case that matters and that neither one can express
/// alone: a leading candidate whose agent lost sight of metadata is
/// suspended — fenced, refusing writes, not ready — but still the leader
/// role, and its supervisor deliberately does not rebuild it as a follower
/// because a transient quorum miss is not a role change. Such a node reads
/// `leading=1, lease_active=0`, and that pair is the whole diagnosis:
/// which pod is the leader, and whether it can currently act as one
/// (review). Collapsing `leading` into authorization would make the two
/// gauges identical and lose the ability to say "the leader is fenced"
/// rather than "there is no leader".
pub struct CandidateCollector {
    view: Arc<dyn ReplicaObservation>,
    range_labels: [String; 2],
    local_committed: IntGaugeVec,
    next_offset: IntGaugeVec,
    cluster_committed: IntGaugeVec,
    held_fencing_epoch: IntGaugeVec,
    meta_fencing_epoch: IntGaugeVec,
    lease_active: IntGaugeVec,
    leading: IntGaugeVec,
    boundary_pending: IntGaugeVec,
    epoch_history_broken: IntGaugeVec,
    follower_gauges: FollowerGauges,
    epoch_history_write_pending: IntGaugeVec,
    log_failing: IntGaugeVec,
    journal_fill: GaugeVec,
    retention: RetentionGauges,
    /// Serializes refresh-plus-collect (#411 review): the coherent-pair
    /// guarantee on `leading`/`lease_active` holds within one refresh, but
    /// two concurrent scrapes could interleave their gauge writes between
    /// one scrape's refresh and its read-out — emitting a pair no single
    /// snapshot produced. Scrapes are rare and cheap; serializing them is
    /// the whole fix.
    scrape: std::sync::Mutex<()>,
}

impl CandidateCollector {
    pub fn new(
        view: Arc<dyn ReplicaObservation>,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<Self, String> {
        Ok(Self {
            view,
            range_labels: [range.topic.clone(), range.range_id.to_string()],
            local_committed: gauge_vec(
                "broker_local_committed_offset",
                "Durable commit boundary of this replica's active segment",
                &["topic", "range"],
            )?,
            next_offset: gauge_vec(
                "broker_next_offset",
                "Next offset the segment will assign, including records not yet durable",
                &["topic", "range"],
            )?,
            cluster_committed: gauge_vec(
                "broker_cluster_committed_offset",
                "Quorum-committed high-water mark this replica has observed",
                &["topic", "range"],
            )?,
            held_fencing_epoch: gauge_vec(
                "broker_held_fencing_epoch",
                "Fencing epoch this replica was granted or has adopted",
                &["topic", "range"],
            )?,
            meta_fencing_epoch: gauge_vec(
                "broker_meta_fencing_epoch",
                "Latest metadata-committed fencing epoch observed for the range",
                &["topic", "range"],
            )?,
            lease_active: gauge_vec(
                "broker_lease_active",
                "1 while THIS replica is the authorized leaseholder; 0 while it \
                 follows another holder, is fenced, or did not renew its lease in time",
                &["topic", "range"],
            )?,
            leading: gauge_vec(
                "broker_candidate_leading",
                "1 while the LEADER role is installed on this candidate; 0 while it \
                 follows another holder. Read with broker_lease_active — the two are \
                 written together from one snapshot, so within a scrape the pair is \
                 coherent: leading=1 with lease_active=0 is a leader that is \
                 currently fenced, and refusing writes",
                &["topic", "range"],
            )?,
            boundary_pending: gauge_vec(
                "broker_boundary_pending",
                "1 while a leading candidate's boundary may not be shown yet, and the cluster \
                 high-water mark may still read the older durable floor: on a v2 range the \
                 marker for the current epoch is not yet quorum-acknowledged and fetch is \
                 refused (#240); on a v1 range reads stop at the mark until a new record is \
                 written (#727); the leader's log says whether a node's return ends it too. \
                 Read it beside broker_candidate_leading — 0 on a replica that does not lead.",
                &["topic", "range"],
            )?,
            epoch_history_broken: gauge_vec(
                "broker_epoch_history_broken",
                "1 while this replica's epoch history is broken and may have a hole: it answers \
                 every fence with no history and gets no replication session until \
                 `vtopctl node repair` (#881)",
                &["topic", "range"],
            )?,
            epoch_history_write_pending: gauge_vec(
                "broker_epoch_history_write_pending",
                "1 while the disk refuses a write to this replica's epoch history (a full disk, \
                 say): the replica takes no record and gives no vote until the write succeeds, \
                 and retries it by itself. Free space, then wait; it needs no repair (#727)",
                &["topic", "range"],
            )?,
            log_failing: log_failing_gauge()?,
            journal_fill: journal_fill_gauge()?,
            follower_gauges: FollowerGauges::new()?,
            retention: RetentionGauges::new()?,
            scrape: std::sync::Mutex::new(()),
        })
    }

    fn members(&self) -> Vec<&dyn Collector> {
        let mut members: Vec<&dyn Collector> = vec![
            &self.local_committed,
            &self.next_offset,
            &self.cluster_committed,
            &self.held_fencing_epoch,
            &self.meta_fencing_epoch,
            &self.lease_active,
            &self.leading,
            &self.boundary_pending,
            &self.epoch_history_broken,
            &self.epoch_history_write_pending,
            &self.log_failing,
            &self.journal_fill,
        ];
        members.extend(self.follower_gauges.members());
        members.extend(self.retention.members());
        members
    }

    fn refresh(&self) {
        let range = [self.range_labels[0].as_str(), self.range_labels[1].as_str()];
        // A contended read leaves the previous value standing (module docs).
        // Mid-transition the switching view holds no role at all and answers
        // the same way — the gauges pause for the length of a transition
        // rather than reporting a zero the replica never went back to.
        let mut local_committed = None;
        if let Some((committed, next)) = self.view.try_local_offsets() {
            self.local_committed
                .with_label_values(&range)
                .set(committed as i64);
            self.next_offset.with_label_values(&range).set(next as i64);
            local_committed = Some(committed);
        }
        if let Some(cluster) = self.view.cluster_committed_offset() {
            self.cluster_committed
                .with_label_values(&range)
                .set(cluster as i64);
        }
        self.retention.refresh(&range, self.view.retention());
        self.retention
            .refresh_log_start(&range, self.view.log_start());
        // No role installed keeps the last reading: a break does not clear
        // across a role switch, since the journal belongs to the directory.
        if let Some(broken) = self.view.epoch_history_broken() {
            self.epoch_history_broken
                .with_label_values(&range)
                .set(i64::from(broken));
        }
        if let Some(pending) = self.view.epoch_history_write_pending() {
            self.epoch_history_write_pending
                .with_label_values(&range)
                .set(i64::from(pending));
        }
        if let Some(failing) = self.view.log_failing() {
            set_log_failing(&self.log_failing, &range, failing);
        }
        if let Some(fill) = self.view.journal_fill() {
            set_journal_fill(&self.journal_fill, &range, fill);
        }
        // ONE observation of the role rather than an ownership question
        // followed by three answers, so a transition cannot land in the middle
        // of a scrape and have it publish half of each role (review; the
        // reasoning is on `ReplicaObservation::role_reading`). Inside it, the
        // metadata snapshot is still taken BEFORE the held epoch, matching the
        // leader's collector for the reason recorded there: both writes are
        // monotonic and promotion orders them, so this order can never report
        // ownership for a replica still mid-promotion.
        match self.view.role_reading() {
            Some(RoleReading {
                meta,
                held,
                leading,
                boundary_pending,
                followers,
            }) => {
                self.held_fencing_epoch
                    .with_label_values(&range)
                    .set(held as i64);
                // The streams belong to the installed role, not to the
                // metadata snapshot below, so a contended snapshot does not
                // hold them back: what a scrape reports is what this role has.
                if leading {
                    for link in &followers {
                        self.follower_gauges.set(link, local_committed);
                    }
                } else {
                    self.follower_gauges.clear();
                }
                // ONE COHERENT PAIR OR NONE (#411): `leading` and
                // `lease_active` are documented to be read together, and
                // writing a fresh role beside a stale lease sample would
                // manufacture exactly the fenced-leader signature the help
                // text tells an operator to act on — from a scrape that
                // merely landed during a contended metadata read. When the
                // snapshot is contended BOTH gauges keep their last values
                // (ignorance keeps the last value, the module's doctrine);
                // the held epoch still writes, because it is monotonic and
                // read without contention.
                if let Some((epoch, active)) = meta {
                    self.meta_fencing_epoch
                        .with_label_values(&range)
                        .set(epoch as i64);
                    // AUTHORIZATION, exactly as the leader's collector defines
                    // it — and with one more term, because a candidate can be
                    // neither fenced nor the holder. A FOLLOWING candidate
                    // adopts the holder's granted epoch and activates its view
                    // at it (that is how it accepts replication), so `active &&
                    // epoch == held` is true on all three replicas at once:
                    // without the role term this gauge would report three
                    // leaseholders for one range and tell an operator the
                    // opposite of what two of them will do with a produce
                    // (review).
                    self.lease_active
                        .with_label_values(&range)
                        .set(i64::from(active && epoch == held && leading));
                    self.leading
                        .with_label_values(&range)
                        .set(i64::from(leading));
                    // Under the SAME condition as `leading` (review): the
                    // pair is read together, so it is written together — a
                    // contended snapshot leaves both standing, and a fresh
                    // one writes both from one observation.
                    self.boundary_pending
                        .with_label_values(&range)
                        .set(i64::from(boundary_pending));
                }
            }
            None => {
                // BETWEEN ROLES, and that is NOT the same as a contended read
                // (review). This replica is certainly not the authorized
                // holder, and leaving the previous 1 standing would advertise a
                // leaseholder through a transition whose quiesce and reopen can
                // stall on disk — a false claim that outlives the moment it was
                // true. Ignorance keeps the last value; knowledge writes it
                // down.
                self.lease_active.with_label_values(&range).set(0);
                self.leading.with_label_values(&range).set(0);
                // No role, nothing pending — knowledge, written down.
                self.boundary_pending.with_label_values(&range).set(0);
                self.follower_gauges.clear();
                // The epoch gauges keep their last reading on purpose: the
                // switching view would answer 0, and writing that rewinds a
                // monotonic gauge to a number this replica left long ago,
                // which reads as a replica that lost its history.
            }
        }
    }
}

impl Collector for CandidateCollector {
    fn desc(&self) -> Vec<&Desc> {
        descs_of(&self.members())
    }

    fn collect(&self) -> Vec<MetricFamily> {
        // Refresh and read-out under one lock (#411 review): two concurrent
        // scrapes could otherwise interleave their gauge writes between one
        // scrape's refresh and its collect, emitting a leading/lease_active
        // pair no single snapshot produced — the coherence the help text
        // promises has to hold across scrapes, not only within a refresh.
        let _serialized = self
            .scrape
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.refresh();
        collect_all(&self.members())
    }
}

// ---------------------------------------------------------------------------
// Native server request path
// ---------------------------------------------------------------------------

/// Request rates, latency quantiles, and session counts from the native
/// server's own atomics.
///
/// The latency families are built as protobuf by hand rather than mirrored into
/// a `prometheus::Histogram`: the broker records bucket counts in atomics (it
/// owns no Prometheus types by design), and there is no API to push existing
/// counts into a `Histogram`. Emitting the family directly is the honest
/// translation; re-observing every sample at scrape time would be a fabrication
/// and would also lose the sum.
pub struct ServerCollector {
    metrics: Arc<ServerMetrics>,
    sessions_active: IntGaugeVec,
    requests: CounterFamily,
    sessions_accepted: CounterFamily,
    sessions_refused: CounterFamily,
    sessions_failed: CounterFamily,
    produced_records: CounterFamily,
    produced_bytes: CounterFamily,
    fetched_records: CounterFamily,
    fetched_bytes: CounterFamily,
    latency_desc: Desc,
}

/// Name of the request-latency family, before the registry's `vtop_` prefix.
const LATENCY_METRIC: &str = "broker_request_duration_seconds";

impl ServerCollector {
    pub fn new(metrics: Arc<ServerMetrics>) -> Result<Self, String> {
        Ok(Self {
            metrics,
            sessions_active: gauge_vec(
                "broker_sessions_active",
                "Authenticated sessions currently open, by role",
                &["role"],
            )?,
            requests: CounterFamily::new(
                "broker_requests_total",
                "Requests the broker answered, by request kind and whether it was served or \
                 refused",
                &["kind", "outcome"],
            )?,
            sessions_accepted: CounterFamily::new(
                "broker_sessions_accepted_total",
                "Sessions that completed authorization and negotiation, by role",
                &["role"],
            )?,
            sessions_refused: CounterFamily::new(
                "broker_sessions_refused_total",
                "Connections that never became a session, by why they were turned away",
                &["reason"],
            )?,
            sessions_failed: CounterFamily::new(
                "broker_sessions_failed_total",
                "Sessions that ended on a fault of this node; the other sessions went on",
                &[],
            )?,
            produced_records: CounterFamily::new(
                "broker_produced_records_total",
                "Records accepted by successful produce requests",
                &[],
            )?,
            produced_bytes: CounterFamily::new(
                "broker_produced_bytes_total",
                "Key and value bytes accepted by successful produce requests",
                &[],
            )?,
            fetched_records: CounterFamily::new(
                "broker_fetched_records_total",
                "Records returned by successful fetch requests",
                &[],
            )?,
            fetched_bytes: CounterFamily::new(
                "broker_fetched_bytes_total",
                "Key and value bytes returned by successful fetch requests",
                &[],
            )?,
            latency_desc: Desc::new(
                LATENCY_METRIC.to_string(),
                "Time the broker held a request, measured around its own work and not the \
                 socket write, so a slow consumer's backpressure cannot be mistaken for a slow \
                 log"
                .to_string(),
                vec!["kind".to_string()],
                Default::default(),
            )
            .map_err(|error| format!("build {LATENCY_METRIC}: {error}"))?,
        })
    }

    fn members(&self) -> Vec<&dyn Collector> {
        vec![&self.sessions_active]
    }

    fn refresh(&self) {
        for role in server_metrics::ROLES {
            self.sessions_active
                .with_label_values(&[server_metrics::role_label(role)])
                .set(self.metrics.sessions_active(role) as i64);
        }
    }

    /// Counter families read straight from the server's monotonic atomics.
    fn counter_families(&self) -> Vec<MetricFamily> {
        vec![
            self.requests
                .family(RequestKind::ALL.into_iter().flat_map(|kind| {
                    RequestOutcome::ALL.into_iter().map(move |outcome| {
                        (
                            vec![kind.as_str(), outcome.as_str()],
                            self.metrics.requests_total(kind, outcome),
                        )
                    })
                })),
            self.sessions_accepted
                .family(server_metrics::ROLES.into_iter().map(|role| {
                    (
                        vec![server_metrics::role_label(role)],
                        self.metrics.sessions_accepted(role),
                    )
                })),
            self.sessions_refused.family([
                (
                    vec!["capacity"],
                    self.metrics.sessions_refused_at_capacity_total(),
                ),
                (
                    vec!["unauthorized"],
                    self.metrics.sessions_refused_unauthorized_total(),
                ),
                (
                    vec!["handshake"],
                    self.metrics.sessions_refused_handshake_total(),
                ),
                // A candidate that is not currently leading (#284): the
                // remedy is "produce to the leader", which is the opposite
                // of capacity's "scale or shed".
                (
                    vec!["no_broker"],
                    self.metrics.sessions_refused_no_broker_total(),
                ),
            ]),
            self.sessions_failed
                .family([(Vec::new(), self.metrics.sessions_failed_total())]),
            self.produced_records
                .family([(Vec::new(), self.metrics.records_produced_total())]),
            self.produced_bytes
                .family([(Vec::new(), self.metrics.bytes_produced_total())]),
            self.fetched_records
                .family([(Vec::new(), self.metrics.records_fetched_total())]),
            self.fetched_bytes
                .family([(Vec::new(), self.metrics.bytes_fetched_total())]),
        ]
    }

    /// Emit one histogram family carrying every request kind as a series.
    fn latency_family(&self) -> MetricFamily {
        let mut family = MetricFamily::default();
        family.set_name(LATENCY_METRIC.to_string());
        family.set_help(self.latency_desc.help.clone());
        family.set_field_type(prometheus::proto::MetricType::HISTOGRAM);

        let mut series = Vec::with_capacity(RequestKind::ALL.len());
        for kind in RequestKind::ALL {
            let snapshot = self.metrics.latency(kind);
            let mut histogram = prometheus::proto::Histogram::default();
            histogram.set_sample_count(snapshot.count);
            histogram.set_sample_sum(snapshot.total_seconds);
            histogram.set_bucket(
                LATENCY_BUCKETS_MICROS
                    .iter()
                    .zip(snapshot.cumulative_counts.iter())
                    .map(|(bound_micros, cumulative)| {
                        let mut bucket = prometheus::proto::Bucket::default();
                        // Prometheus bounds are seconds; the broker's ladder is
                        // in microseconds because that is the resolution the
                        // data path is measured at.
                        bucket.set_upper_bound(*bound_micros as f64 / 1e6);
                        bucket.set_cumulative_count(*cumulative);
                        bucket
                    })
                    .collect(),
            );

            let mut label = prometheus::proto::LabelPair::default();
            label.set_name("kind".to_string());
            label.set_value(kind.as_str().to_string());
            let mut metric = prometheus::proto::Metric::default();
            metric.set_label(vec![label]);
            metric.set_histogram(histogram);
            series.push(metric);
        }
        family.set_metric(series);
        family
    }
}

impl Collector for ServerCollector {
    fn desc(&self) -> Vec<&Desc> {
        let mut descs = descs_of(&self.members());
        descs.extend([
            &self.requests.desc,
            &self.sessions_accepted.desc,
            &self.sessions_refused.desc,
            &self.sessions_failed.desc,
            &self.produced_records.desc,
            &self.produced_bytes.desc,
            &self.fetched_records.desc,
            &self.fetched_bytes.desc,
            &self.latency_desc,
        ]);
        descs
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.refresh();
        let mut families = collect_all(&self.members());
        families.extend(self.counter_families());
        families.push(self.latency_family());
        families
    }
}

// ---------------------------------------------------------------------------
// Listener connection caps
// ---------------------------------------------------------------------------

/// Connections a capped listener closed (#732: M6, R7), by listener and why.
///
/// `reason` is `capacity` (closed at accept, the cap was reached) or
/// `handshake_timeout` (no first request within the handshake deadline, so
/// a silent socket cannot keep its slot) or `idle_timeout` (no further request
/// on a metadata plane within the idle limit). `plane` is a closed set: `meta_peer` and `meta_admin` on a metadata node,
/// `replica` on a data node. Any increase means a peer opened more
/// connections than the node's `max_*_connections` allows: legitimate load
/// that needs a higher cap, or a flood.
pub struct ConnectionLimitCollector {
    limits: ConnectionLimits,
    refused: CounterFamily,
    failed: CounterFamily,
}

impl ConnectionLimitCollector {
    fn new(limits: ConnectionLimits) -> Result<Self, String> {
        Ok(Self {
            limits,
            refused: CounterFamily::new(
                "listener_connections_refused_total",
                "Connections a capped listener closed, by listener and why: capacity (closed at \
                 accept, the listener already held its max_*_connections), handshake_timeout \
                 (no first request within the handshake deadline) or idle_timeout (no further \
                 request, or an answer not taken, within the idle limit; the replica plane has \
                 no idle limit)",
                &["plane", "reason"],
            )?,
            failed: CounterFamily::new(
                "listener_connections_failed_total",
                "Connections of a capped listener that ended on a fault of this node, by \
                 listener; the listener and its other connections went on",
                &["plane"],
            )?,
        })
    }
}

impl Collector for ConnectionLimitCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.refused.desc, &self.failed.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let limits = self
            .limits
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let refused = self.refused.family(limits.iter().flat_map(|limit| {
            [
                (vec![limit.label(), "capacity"], limit.refused_total()),
                (
                    vec![limit.label(), "handshake_timeout"],
                    limit.handshake_timeouts_total(),
                ),
                (
                    vec![limit.label(), "idle_timeout"],
                    limit.idle_timeouts_total(),
                ),
            ]
        }));
        let failed = self.failed.family(
            limits
                .iter()
                .map(|limit| (vec![limit.label()], limit.failed_total())),
        );
        vec![refused, failed]
    }
}

// ---------------------------------------------------------------------------
// Metadata clients: changes of voter (#727)
// ---------------------------------------------------------------------------

/// Times a metadata client of this process went to another voter, by why it
/// left the one before ([`crate::meta_voters`]).
pub struct VoterChangeCollector {
    changes: CounterFamily,
}

impl VoterChangeCollector {
    fn new() -> Result<Self, String> {
        Ok(Self {
            changes: CounterFamily::new(
                "meta_client_voter_changes_total",
                "Times a metadata client of this process went to another voter, by why it left \
                 the one before: unreachable, no_answer, error (it said that it cannot serve, \
                 as when its Raft core stopped or it has no quorum) or not_leader (normal after an election)",
                &["reason"],
            )?,
        })
    }
}

impl Collector for VoterChangeCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.changes.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        vec![self.changes.family(
            crate::meta_voters::VOTER_CHANGES
                .snapshot()
                .map(|(reason, count)| (vec![reason], count)),
        )]
    }
}

// ---------------------------------------------------------------------------
// Replica plane: writes refused by the lease holder check (R8)
// ---------------------------------------------------------------------------

/// Replicated writes this node's replica of the range refused, by reason
/// (R8, #727).
///
/// `reason="not_lease_holder"`: an append, a high-water mark or a fence from
/// a member of the replica set at an epoch metadata granted to another node.
/// A healthy cluster never counts one: the sender is either a node writing
/// without the lease (a stale or misconfigured role, a compromised member) or
/// one whose replica certificate's CN is not its node UUID.
///
/// `reason="lease_view_inactive"`: an append or a high-water mark at the epoch
/// this replica serves, while its view of the lease was inactive because
/// metadata could not be read or the lease had ended. One lease read that
/// fails can count a few; it should not go on.
///
/// Both are read from the range's shared lease view, so a candidate's counts
/// survive its role changes; exported from the first scrape, at zero.
pub struct ReplicaWriteRefusalCollector {
    lease: vtop_broker::MetaFencingEpoch,
    range_labels: [String; 2],
    refused: CounterFamily,
}

impl ReplicaWriteRefusalCollector {
    pub fn new(
        lease: vtop_broker::MetaFencingEpoch,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<Self, String> {
        Ok(Self {
            lease,
            range_labels: [range.topic.clone(), range.range_id.to_string()],
            refused: CounterFamily::new(
                "broker_replica_writes_refused_total",
                "Replicated writes (appends, high-water marks, fences) this replica refused, by \
                 reason; not_lease_holder is a member of the replica set writing at an epoch \
                 metadata granted to another node, lease_view_inactive is a write while this \
                 replica could not read the range's lease or the lease had ended",
                &["topic", "range", "reason"],
            )?,
        })
    }
}

impl Collector for ReplicaWriteRefusalCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.refused.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let [topic, range] = &self.range_labels;
        let reason = |reason, count| (vec![topic.as_str(), range.as_str(), reason], count);
        vec![self.refused.family([
            reason("not_lease_holder", self.lease.writes_refused_not_holder()),
            reason(
                "lease_view_inactive",
                self.lease.writes_refused_view_inactive(),
            ),
        ])]
    }
}

/// Requests this node refused as the leader of its range because its lease had
/// not been renewed in time (#727), as
/// `broker_requests_refused_past_lease_deadline_total`. A healthy cluster counts
/// none. A few now and then mean that metadata sometimes answers a renewal late;
/// a pause that goes on is `VtopRangeWithoutLeader`.
pub struct LeaseDeadlineCollector {
    lease: vtop_broker::MetaFencingEpoch,
    range_labels: [String; 2],
    refused: CounterFamily,
}

impl LeaseDeadlineCollector {
    pub fn new(
        lease: vtop_broker::MetaFencingEpoch,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<Self, String> {
        Ok(Self {
            lease,
            range_labels: [range.topic.clone(), range.range_id.to_string()],
            refused: CounterFamily::new(
                "broker_requests_refused_past_lease_deadline_total",
                "Produces and fetches this node's broker refused as the leader because its lease \
                 was not renewed in time; it serves again at the same epoch once the renewal is \
                 granted",
                &["topic", "range"],
            )?,
        })
    }
}

impl Collector for LeaseDeadlineCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.refused.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let [topic, range] = &self.range_labels;
        vec![self.refused.family([(
            vec![topic.as_str(), range.as_str()],
            self.lease.refused_past_the_deadline(),
        )])]
    }
}

// ---------------------------------------------------------------------------
// Replica set: configured against recorded
// ---------------------------------------------------------------------------

/// Whether this node's configured replica set differs from the one metadata
/// recorded for the range (#727): such a node cannot lead it, and while
/// another one does nothing else says so. No series until metadata has
/// answered once, and none on a node without a lease, whose set nothing
/// records. After that the last answer stands while metadata does not answer
/// this node, and can be out of date: the record can change meanwhile.
pub struct ReplicaSetCollector {
    agreement: Arc<crate::replica_set_watch::ReplicaSetAgreement>,
    range_labels: [String; 2],
    mismatch: IntGaugeVec,
}

impl ReplicaSetCollector {
    pub fn new(
        agreement: Arc<crate::replica_set_watch::ReplicaSetAgreement>,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<Self, String> {
        Ok(Self {
            agreement,
            range_labels: [range.topic.clone(), range.range_id.to_string()],
            mismatch: gauge_vec(
                "broker_replica_set_mismatch",
                "1 while this node's configured replica set is not the one metadata recorded for \
                 the range, so this node cannot lead it; 0 also while none is recorded",
                &["topic", "range"],
            )?,
        })
    }
}

impl Collector for ReplicaSetCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.mismatch.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        if let Some(differs) = self.agreement.differs() {
            let [topic, range] = &self.range_labels;
            self.mismatch
                .with_label_values(&[topic.as_str(), range.as_str()])
                .set(i64::from(differs));
        }
        self.mismatch.collect()
    }
}

// ---------------------------------------------------------------------------
// Promotion
// ---------------------------------------------------------------------------

/// Why this node's promotions of its range were refused, by reason, and how
/// many it made under an operator's attestation (#636).
///
/// `reason="lineage_unproven"` is the one to alert on: enough replicas
/// answered, and too few could be counted. Either they could not prove their
/// lineage, which waiting will not change - unlike `quorum_unavailable`, which
/// more replicas coming back cures - or they hold nothing (#727), which ends
/// when a replica with records is back. `vtop_broker_promotions_attested_total` should be zero for the
/// life of a cluster; each increment is a promotion that may have lost
/// records, made because an operator said so.
pub struct PromotionRefusalCollector {
    counts: Arc<crate::lease_agent::PromotionRefusals>,
    range_labels: [String; 2],
    refusals: CounterFamily,
    attested: CounterFamily,
    epochs_not_used: CounterFamily,
    campaign_withheld: IntGaugeVec,
}

impl PromotionRefusalCollector {
    pub fn new(
        counts: Arc<crate::lease_agent::PromotionRefusals>,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<Self, String> {
        Ok(Self {
            counts,
            range_labels: [range.topic.clone(), range.range_id.to_string()],
            refusals: CounterFamily::new(
                "broker_promotion_refusals_total",
                "Promotions of this range this node refused, by reason; lineage_unproven is a \
                 quorum that answered, some of it without provable lineage or with an empty log, \
                 which waiting for those replicas does not cure",
                &["topic", "range", "reason"],
            )?,
            attested: CounterFamily::new(
                "broker_promotions_attested_total",
                "Promotions this node made under an operator's attestation, counting answers \
                 of unproven lineage (vtopctl node promote-unproven); each may have lost records",
                &["topic", "range"],
            )?,
            epochs_not_used: CounterFamily::new(
                "broker_epochs_not_used_total",
                "Epochs of this range that metadata granted this node and it did not lead under, \
                 because replicas knew them already; most likely metadata was restored from an \
                 older copy",
                &["topic", "range"],
            )?,
            campaign_withheld: gauge_vec(
                "broker_campaign_withheld",
                "1 while this range's lease is free and this node is not campaigning for it, \
                 because its last attempt to lead was refused or failed, or too few replicas say \
                 which epochs were used, or it gave the range up when it found that another \
                 replica holds acknowledged records it lacks",
                &["topic", "range"],
            )?,
        })
    }
}

impl Collector for PromotionRefusalCollector {
    fn desc(&self) -> Vec<&Desc> {
        let mut descs = vec![
            &self.refusals.desc,
            &self.attested.desc,
            &self.epochs_not_used.desc,
        ];
        descs.extend(self.campaign_withheld.desc());
        descs
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let [topic, range] = &self.range_labels;
        let by_reason = self.counts.snapshot();
        self.campaign_withheld
            .with_label_values(&[topic.as_str(), range.as_str()])
            .set(i64::from(self.counts.campaign_withheld()));
        let mut families = vec![
            self.refusals
                .family(by_reason.iter().map(|(reason, total)| {
                    (
                        vec![topic.as_str(), range.as_str(), reason.as_str()],
                        *total,
                    )
                })),
            self.attested
                .family([(vec![topic.as_str(), range.as_str()], self.counts.attested())]),
            self.epochs_not_used.family([(
                vec![topic.as_str(), range.as_str()],
                self.counts.unused_epochs(),
            )]),
        ];
        families.extend(self.campaign_withheld.collect());
        families
    }
}

/// Whether this node has stopped acting on metadata, because that is older than the
/// replicas' epoch histories: it was put back from an older copy. Exported by every node
/// with a lease, in whatever role, at 0 from the first scrape.
pub struct MetadataBehindCollector {
    state: Arc<crate::lease_agent::MetadataBehind>,
    range_labels: [String; 2],
    behind: IntGaugeVec,
}

impl MetadataBehindCollector {
    pub fn new(
        state: Arc<crate::lease_agent::MetadataBehind>,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<Self, String> {
        Ok(Self {
            state,
            range_labels: [range.topic.clone(), range.range_id.to_string()],
            behind: gauge_vec(
                "broker_metadata_behind",
                "1 while this node, or a replica it asked, has a higher epoch for this range than \
                 metadata has, a sign that metadata was restored from an older copy; until an \
                 operator names it, the node then takes no writes, gives no vote and does not ask \
                 to lead; back to 0 once metadata has passed every higher epoch the node knows, \
                 or no replica names one that only another replica has",
                &["topic", "range"],
            )?,
        })
    }
}

impl Collector for MetadataBehindCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.behind.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let [topic, range] = &self.range_labels;
        self.behind
            .with_label_values(&[topic.as_str(), range.as_str()])
            .set(i64::from(self.state.is_behind()));
        self.behind.collect()
    }
}

// ---------------------------------------------------------------------------
// Kafka gateway
// ---------------------------------------------------------------------------

/// Requests this node's Kafka gateway refused, by API and reason (#596).
///
/// The gateway logs each kind at powers of two only, so the log alone
/// cannot say how often a client is refused; this can. Both labels are a
/// closed set ([`vtop_kafka::Refusal`]): an api key a client sends is never a
/// label, and every key the gateway does not serve is `api="unserved"`.
/// Every series is exported from the first scrape, at zero.
///
/// And the gateway's sessions that ended on a fault of this node, as
/// `vtop_kafka_sessions_failed_total`, and the produce requests that were not
/// let in beside others, as `vtop_kafka_produce_waited_total`.
pub struct KafkaRefusalCollector {
    refusals: Arc<vtop_kafka::Refusals>,
    family: CounterFamily,
    sessions_failed: CounterFamily,
    produce_waited: CounterFamily,
}

impl KafkaRefusalCollector {
    pub fn new(refusals: Arc<vtop_kafka::Refusals>) -> Result<Self, String> {
        Ok(Self {
            refusals,
            family: CounterFamily::new(
                "kafka_requests_refused_total",
                "Kafka requests this node's gateway refused, by api and reason; \
                 no_offset_store is an OffsetCommit on a node with no metadata plane, \
                 unserved_api a request (CreateTopics, DescribeConfigs, ...) the gateway \
                 does not serve, not_leader a produce, fetch or list-offsets this node \
                 answered NOT_LEADER_OR_FOLLOWER because it does not hold the range",
                &["api", "reason"],
            )?,
            sessions_failed: CounterFamily::new(
                "kafka_sessions_failed_total",
                "Kafka sessions that ended on a fault of this node; the other sessions went on",
                &[],
            )?,
            produce_waited: CounterFamily::new(
                "kafka_produce_waited_total",
                "Kafka produce requests that waited for the one before them on their \
                 connection, although kafka.max_in_flight_produce would have let them in, \
                 because all connections together had as many under way as the gateway allows",
                &[],
            )?,
        })
    }
}

impl Collector for KafkaRefusalCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![
            &self.family.desc,
            &self.sessions_failed.desc,
            &self.produce_waited.desc,
        ]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        vec![
            self.family.family(
                self.refusals
                    .snapshot()
                    .into_iter()
                    .map(|(refusal, total)| (vec![refusal.api(), refusal.reason()], total)),
            ),
            self.sessions_failed
                .family([(Vec::new(), self.refusals.sessions_failed())]),
            self.produce_waited
                .family([(Vec::new(), self.refusals.produces_waited())]),
        ]
    }
}

/// Whether this node's Kafka gateway serves its range now (#751), as
/// `vtop_kafka_gateway_serving`: 1 while it appends and reads for the range,
/// 0 while it only redirects (a candidate that follows, a leader whose lease
/// is gone). Read at scrape time, so it is never a stale copy of the role.
/// One series, no labels: a node runs at most one gateway.
pub struct KafkaGatewayServingCollector {
    serving: Arc<dyn Fn() -> bool + Send + Sync>,
    gauge: IntGauge,
}

impl KafkaGatewayServingCollector {
    pub fn new(serving: Arc<dyn Fn() -> bool + Send + Sync>) -> Result<Self, String> {
        Ok(Self {
            serving,
            gauge: gauge(
                "kafka_gateway_serving",
                "1 while this node's Kafka gateway serves its range (produce, fetch, offsets), \
                 0 while it only redirects clients to the node that holds the range",
            )?,
        })
    }
}

impl Collector for KafkaGatewayServingCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.gauge.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.gauge.set(i64::from((self.serving)()));
        self.gauge.collect()
    }
}

// ---------------------------------------------------------------------------
// Integrity
// ---------------------------------------------------------------------------

/// What recovery had to throw away when this segment was re-opened.
///
/// The differentiator neither Kafka nor Northguard exposes: an operator can
/// alert on *verification* health, not just throughput. A non-zero
/// `truncated_bytes` after a crash is expected and benign — it is the torn tail
/// beyond the durable boundary — but a node that truncates on every restart is
/// telling you its fsync story is wrong.
pub struct SegmentRecoveryCollector {
    truncated_bytes: IntGauge,
    recovered_bytes: IntGauge,
    recovered_records: IntGauge,
    recovered: IntGauge,
}

impl SegmentRecoveryCollector {
    /// `report` is `None` when the segment was created fresh rather than
    /// recovered, which is reported as `broker_segment_recovered=0` instead of
    /// silently exporting zeros that look like a clean recovery.
    pub fn new(report: Option<&RecoveryReport>) -> Result<Self, String> {
        let collector = Self {
            truncated_bytes: gauge(
                "broker_segment_recovery_truncated_bytes",
                "Bytes discarded past the durable boundary when this segment was re-opened",
            )?,
            recovered_bytes: gauge(
                "broker_segment_recovery_recovered_bytes",
                "Bytes accepted as durable when this segment was re-opened",
            )?,
            recovered_records: gauge(
                "broker_segment_recovery_recovered_records",
                "Records accepted as durable when this segment was re-opened",
            )?,
            recovered: gauge(
                "broker_segment_recovered",
                "1 when this process re-opened an existing segment, 0 when it created a fresh one",
            )?,
        };
        match report {
            Some(report) => {
                collector.recovered.set(1);
                collector.truncated_bytes.set(report.truncated_bytes as i64);
                collector.recovered_bytes.set(report.recovered_bytes as i64);
                collector.recovered_records.set(report.records as i64);
            }
            None => collector.recovered.set(0),
        }
        Ok(collector)
    }

    fn members(&self) -> Vec<&dyn Collector> {
        vec![
            &self.truncated_bytes,
            &self.recovered_bytes,
            &self.recovered_records,
            &self.recovered,
        ]
    }
}

impl Collector for SegmentRecoveryCollector {
    fn desc(&self) -> Vec<&Desc> {
        descs_of(&self.members())
    }

    fn collect(&self) -> Vec<MetricFamily> {
        collect_all(&self.members())
    }
}

// The command tree and every family the node exports, against docs/surface/ (#719).
#[cfg(test)]
mod surface_snapshot;

#[cfg(test)]
mod tests {
    use super::*;
    use prometheus::{Encoder, TextEncoder};

    fn scrape(registry: &Registry) -> String {
        let mut buf = Vec::new();
        TextEncoder::new()
            .encode(&registry.gather(), &mut buf)
            .unwrap();
        String::from_utf8(buf).unwrap()
    }

    #[test]
    fn node_info_carries_the_role_and_prefixes_with_vtop() {
        let observability = NodeObservability::new("meta", "7").unwrap();
        let text = scrape(&observability.registry);
        assert!(
            text.contains(r#"vtop_node_info{node_id="7",role="meta"} 1"#),
            "{text}"
        );
    }

    /// A candidate exports range progress under the SAME metric names a
    /// statically-rendered leader or follower does, through whichever role
    /// currently holds the range.
    ///
    /// This pins a real regression: candidate mode registered no role
    /// collector at all, so `vtop_broker_local_committed_offset` — the metric
    /// the k8s smoke, the chaos harness and every dashboard read — simply did
    /// not exist on a candidate pod. A replica nobody can measure is one
    /// nobody can operate, and the gap was invisible until a live cluster
    /// asked the question.
    #[test]
    fn a_candidate_exports_range_progress_through_whichever_role_holds_it() {
        struct Role {
            offsets: Option<(u64, u64)>,
            leading: bool,
        }
        impl ReplicaObservation for Role {
            fn try_local_offsets(&self) -> Option<(u64, u64)> {
                self.offsets
            }
            fn cluster_committed_offset(&self) -> Option<u64> {
                Some(40)
            }
            fn try_meta_fencing_epoch(&self) -> Option<(u64, bool)> {
                Some((3, true))
            }
            fn held_fencing_epoch(&self) -> u64 {
                3
            }
            fn is_leading(&self) -> bool {
                self.leading
            }
        }

        let range = test_range();
        // The node's OWN registry, not a bare one: the `vtop_` prefix is
        // applied by the registry, and a test that scrapes an unprefixed
        // registry would assert a name no operator ever sees.
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        let leading = Arc::new(Role {
            offsets: Some((41, 42)),
            leading: true,
        });
        let collector =
            CandidateCollector::new(Arc::clone(&leading) as Arc<dyn ReplicaObservation>, &range)
                .unwrap();
        registry.register(Box::new(collector)).unwrap();
        let text = scrape(&registry);
        assert!(
            text.contains(&format!(
                r#"vtop_broker_local_committed_offset{{range="{}",topic="{}"}} 41"#,
                range.range_id, range.topic
            )),
            "a leading candidate must export the durable boundary under the \
             shared name, so a dashboard built for a rendered leader keeps \
             working: {text}"
        );
        assert!(
            text.contains("vtop_broker_candidate_leading"),
            "the one question candidate mode adds — who serves the range — \
             must be answerable from metrics: {text}"
        );
        assert!(
            text.lines()
                .any(|line| line.starts_with("vtop_broker_candidate_leading")
                    && line.ends_with(" 1")),
            "the installed role is the answer, and this one leads: {text}"
        );

        // A FOLLOWING candidate reports the same names with leading=0, and a
        // contended (or mid-transition) read leaves the last value standing
        // rather than reporting a zero the replica never returned to.
        let following = Registry::new_custom(Some("vtop".into()), None).unwrap();
        let follower = Arc::new(Role {
            offsets: None,
            leading: false,
        });
        following
            .register(Box::new(
                CandidateCollector::new(
                    Arc::clone(&follower) as Arc<dyn ReplicaObservation>,
                    &range,
                )
                .unwrap(),
            ))
            .unwrap();
        let text = scrape(&following);
        assert!(
            text.lines()
                .any(|line| line.starts_with("vtop_broker_candidate_leading")
                    && line.ends_with(" 0")),
            "a following candidate must say so: {text}"
        );
        assert!(
            !text.contains("vtop_broker_local_committed_offset"),
            "an offset that could not be read must be ABSENT, never zero: a \
             zero here reads as an empty replica and would send an operator \
             hunting a replication failure that did not happen: {text}"
        );
        // A following candidate adopts the HOLDER's epoch and activates its
        // view at it — that is how it accepts replication — so every term of
        // the leader's own authorization test is satisfied on all three
        // replicas at once. Only the role separates them, and without it this
        // gauge would report three leaseholders for one range.
        assert!(
            text.lines()
                .any(|line| line.starts_with("vtop_broker_lease_active{") && line.ends_with(" 0")),
            "a following candidate must NOT report itself the authorized \
             leaseholder, however live the lease it observes: {text}"
        );

        // BETWEEN roles, the authorization gauges fail closed. A transition
        // quiesces and reopens the range and can stall on a slow disk, so a
        // 1 left standing from the role that just ended would advertise a
        // leaseholder for as long as the stall lasts. The progress gauges
        // behave the opposite way on purpose: they keep their last reading
        // rather than rewinding to a number the replica left long ago.
        struct Nothing;
        impl ReplicaObservation for Nothing {
            fn try_local_offsets(&self) -> Option<(u64, u64)> {
                None
            }
            fn cluster_committed_offset(&self) -> Option<u64> {
                None
            }
            fn try_meta_fencing_epoch(&self) -> Option<(u64, bool)> {
                None
            }
            fn held_fencing_epoch(&self) -> u64 {
                0
            }
            fn is_leading(&self) -> bool {
                false
            }
            fn role_reading(&self) -> Option<RoleReading> {
                None
            }
        }
        let between = Registry::new_custom(Some("vtop".into()), None).unwrap();
        between
            .register(Box::new(
                CandidateCollector::new(Arc::new(Nothing) as Arc<dyn ReplicaObservation>, &range)
                    .unwrap(),
            ))
            .unwrap();
        let text = scrape(&between);
        assert!(
            text.lines()
                .any(|line| line.starts_with("vtop_broker_lease_active{") && line.ends_with(" 0")),
            "a replica between roles must say it holds nothing, not leave the \
             previous leader's claim standing: {text}"
        );
        assert!(
            !text.contains("vtop_broker_held_fencing_epoch"),
            "the held epoch must not be rewound to zero mid-transition — a \
             monotonic gauge that goes backwards reads as a replica that lost \
             its history: {text}"
        );

        // A SUSPENDED LEADER: still the leader role, currently unauthorized.
        // The agent suspends the broker when it loses sight of metadata and
        // deliberately leaves the supervisor leading, because a transient
        // quorum miss is not a role change. The two gauges must say exactly
        // that — leading=1, lease_active=0 — because neither one alone can:
        // collapsing `leading` into authorization would make the pair
        // identical and lose the difference between "the leader is fenced"
        // and "there is no leader" (review).
        struct Fenced;
        impl ReplicaObservation for Fenced {
            fn try_local_offsets(&self) -> Option<(u64, u64)> {
                Some((41, 42))
            }
            fn cluster_committed_offset(&self) -> Option<u64> {
                Some(41)
            }
            fn try_meta_fencing_epoch(&self) -> Option<(u64, bool)> {
                Some((3, false))
            }
            fn held_fencing_epoch(&self) -> u64 {
                3
            }
            fn is_leading(&self) -> bool {
                true
            }
            fn role_reading(&self) -> Option<RoleReading> {
                Some(RoleReading {
                    // Suspension deactivates the view WITHOUT advancing the
                    // epoch: the grant is still this node's, which is why it
                    // can be reactivated by the next successful read.
                    meta: Some((3, false)),
                    held: 3,
                    leading: true,
                    boundary_pending: false,
                    followers: Vec::new(),
                })
            }
        }
        let fenced = Registry::new_custom(Some("vtop".into()), None).unwrap();
        fenced
            .register(Box::new(
                CandidateCollector::new(Arc::new(Fenced) as Arc<dyn ReplicaObservation>, &range)
                    .unwrap(),
            ))
            .unwrap();
        let text = scrape(&fenced);
        assert!(
            text.lines()
                .any(|line| line.starts_with("vtop_broker_candidate_leading{")
                    && line.ends_with(" 1")),
            "a fenced leader is still the leader ROLE, and an operator hunting \
             the leader must still find it: {text}"
        );
        assert!(
            text.lines()
                .any(|line| line.starts_with("vtop_broker_lease_active{") && line.ends_with(" 0")),
            "a fenced leader is NOT authorized and will refuse the next write, \
             so the authorization gauge must say so even while the role stands: \
             {text}"
        );
    }

    /// A scrape asks the role ONCE. Asking whether a role owns the range and
    /// then asking that role three questions is four reads, and a transition
    /// landing between them makes the collector publish half of each role: the
    /// empty view's held epoch of 0 written as though a role gave it (a
    /// monotonic gauge rewound), beside the departed leader's `lease_active`
    /// of 1 that the no-role reset was skipped for.
    ///
    /// The interleaving cannot be reproduced deterministically, so the pin is
    /// STRUCTURAL: the collector must not reach past `role_reading()` for any
    /// value that decides authorization. A fake that counts both is the only
    /// way to assert that from outside.
    #[test]
    fn a_scrape_reads_the_role_through_one_observation() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Default)]
        struct Counting {
            readings: AtomicUsize,
            piecemeal: AtomicUsize,
        }
        impl ReplicaObservation for Counting {
            fn try_local_offsets(&self) -> Option<(u64, u64)> {
                Some((7, 8))
            }
            fn cluster_committed_offset(&self) -> Option<u64> {
                Some(7)
            }
            fn try_meta_fencing_epoch(&self) -> Option<(u64, bool)> {
                self.piecemeal.fetch_add(1, Ordering::SeqCst);
                Some((4, true))
            }
            fn held_fencing_epoch(&self) -> u64 {
                self.piecemeal.fetch_add(1, Ordering::SeqCst);
                4
            }
            fn is_leading(&self) -> bool {
                self.piecemeal.fetch_add(1, Ordering::SeqCst);
                true
            }
            fn role_reading(&self) -> Option<RoleReading> {
                self.readings.fetch_add(1, Ordering::SeqCst);
                Some(RoleReading {
                    meta: Some((4, true)),
                    held: 4,
                    leading: true,
                    boundary_pending: false,
                    followers: Vec::new(),
                })
            }
        }

        let range = test_range();
        let view = Arc::new(Counting::default());
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                CandidateCollector::new(Arc::clone(&view) as Arc<dyn ReplicaObservation>, &range)
                    .unwrap(),
            ))
            .unwrap();
        let text = scrape(&registry);

        assert_eq!(
            view.readings.load(Ordering::SeqCst),
            1,
            "one scrape must take exactly one observation of the role"
        );
        assert_eq!(
            view.piecemeal.load(Ordering::SeqCst),
            0,
            "the collector must not reach past role_reading() for the values \
             that decide authorization — reading them separately is what let a \
             role change land mid-scrape"
        );
        assert!(
            text.lines()
                .any(|line| line.starts_with("vtop_broker_lease_active{") && line.ends_with(" 1")),
            "the one observation must still drive the gauges: {text}"
        );
    }

    /// The boundary gate is exported on the candidate topology, where the
    /// marker gating actually happens (#240, review): 1 while a leading
    /// role's marker is pending, 0 the moment it is acknowledged — written
    /// on every scrape, so an operator reading a cluster high-water mark
    /// below the durable floor can tell a pending proof from a regression.
    #[test]
    fn a_candidate_exports_its_pending_boundary_marker() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct Gated {
            pending: AtomicBool,
        }
        impl ReplicaObservation for Gated {
            fn try_local_offsets(&self) -> Option<(u64, u64)> {
                Some((9, 9))
            }
            fn cluster_committed_offset(&self) -> Option<u64> {
                Some(5)
            }
            fn try_meta_fencing_epoch(&self) -> Option<(u64, bool)> {
                Some((2, true))
            }
            fn held_fencing_epoch(&self) -> u64 {
                2
            }
            fn is_leading(&self) -> bool {
                true
            }
            fn boundary_pending(&self) -> bool {
                self.pending.load(Ordering::SeqCst)
            }
        }

        let range = test_range();
        let view = Arc::new(Gated {
            pending: AtomicBool::new(true),
        });
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                CandidateCollector::new(Arc::clone(&view) as Arc<dyn ReplicaObservation>, &range)
                    .unwrap(),
            ))
            .unwrap();
        let pending_line = |text: &str| {
            text.lines()
                .find(|line| line.starts_with("vtop_broker_boundary_pending{"))
                .map(str::to_owned)
        };
        let text = scrape(&registry);
        assert!(
            pending_line(&text).is_some_and(|line| line.ends_with(" 1")),
            "a leading candidate whose marker is pending must say so under the same name \
             the leader's collector uses: {text}"
        );
        view.pending.store(false, Ordering::SeqCst);
        let text = scrape(&registry);
        assert!(
            pending_line(&text).is_some_and(|line| line.ends_with(" 0")),
            "acknowledged on the very next scrape: {text}"
        );
    }

    /// #561: a range whose retention is blocked used to look exactly like one
    /// under its bound. The state is exported under one name whichever role
    /// holds the range, nothing is exported before a pass has run, and a role
    /// change clears what the previous role reported.
    #[test]
    fn a_candidate_exports_whether_retention_is_blocked_and_why() {
        use std::sync::Mutex;

        struct Retaining {
            snapshot: Mutex<Option<RetentionSnapshot>>,
            log_start: Mutex<LogStart>,
        }
        impl ReplicaObservation for Retaining {
            fn try_local_offsets(&self) -> Option<(u64, u64)> {
                Some((9, 9))
            }
            fn cluster_committed_offset(&self) -> Option<u64> {
                Some(9)
            }
            fn try_meta_fencing_epoch(&self) -> Option<(u64, bool)> {
                Some((2, true))
            }
            fn held_fencing_epoch(&self) -> u64 {
                2
            }
            fn is_leading(&self) -> bool {
                false
            }
            fn retention(&self) -> Option<RetentionSnapshot> {
                *self.snapshot.lock().unwrap()
            }
            fn log_start(&self) -> LogStart {
                *self.log_start.lock().unwrap()
            }
        }

        let range = test_range();
        let view = Arc::new(Retaining {
            snapshot: Mutex::new(None),
            log_start: Mutex::new(LogStart::At(3)),
        });
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                CandidateCollector::new(Arc::clone(&view) as Arc<dyn ReplicaObservation>, &range)
                    .unwrap(),
            ))
            .unwrap();
        let line = |text: &str, prefix: &str| {
            text.lines()
                .find(|line| line.starts_with(prefix))
                .map(str::to_owned)
        };

        let text = scrape(&registry);
        assert!(
            line(&text, "vtop_broker_retention_bound_bytes{").is_none(),
            "no pass has run: nothing to report, not a bound of zero: {text}"
        );
        // The log start is known before any pass (#571). A busy read leaves
        // it standing; with no role installed it is removed - a departed
        // role's floor must not stand in for one (review of #574).
        assert!(
            line(&text, "vtop_broker_log_start_offset{").is_some_and(|l| l.ends_with(" 3")),
            "{text}"
        );
        *view.log_start.lock().unwrap() = LogStart::Busy;
        assert!(line(&scrape(&registry), "vtop_broker_log_start_offset{")
            .is_some_and(|l| l.ends_with(" 3")));
        *view.log_start.lock().unwrap() = LogStart::NoRole;
        assert!(
            line(&scrape(&registry), "vtop_broker_log_start_offset{").is_none(),
            "the previous role's log start outlived it"
        );
        *view.log_start.lock().unwrap() = LogStart::At(3);

        *view.snapshot.lock().unwrap() = Some(RetentionSnapshot {
            retained_bytes: Some(900),
            producer_state_bytes: Some(70),
            bound_bytes: 500,
            blocked: Some(RetentionBlocked::CommittedFloor),
            last_pass_failed: false,
        });
        let text = scrape(&registry);
        let blocked = |text: &str, reason: &str| {
            text.lines()
                .find(|l| {
                    l.starts_with("vtop_broker_retention_blocked{")
                        && l.contains(&format!("reason=\"{reason}\""))
                })
                .map(str::to_owned)
        };
        assert!(
            blocked(&text, "committed_floor").is_some_and(|l| l.ends_with(" 1")),
            "{text}"
        );
        assert!(
            blocked(&text, "active_segment").is_some_and(|l| l.ends_with(" 0")),
            "{text}"
        );
        assert!(
            line(&text, "vtop_broker_retention_retained_bytes{")
                .is_some_and(|l| l.ends_with(" 900")),
            "{text}"
        );
        assert!(
            line(&text, "vtop_broker_retention_producer_state_bytes{")
                .is_some_and(|l| l.ends_with(" 70")),
            "{text}"
        );
        assert!(
            line(&text, "vtop_broker_retention_bound_bytes{").is_some_and(|l| l.ends_with(" 500")),
            "{text}"
        );

        *view.snapshot.lock().unwrap() = Some(RetentionSnapshot {
            retained_bytes: Some(400),
            producer_state_bytes: Some(300),
            bound_bytes: 500,
            blocked: Some(RetentionBlocked::ProducerState),
            last_pass_failed: true,
        });
        let text = scrape(&registry);
        assert!(
            blocked(&text, "producer_state").is_some_and(|l| l.ends_with(" 1")),
            "{text}"
        );
        assert!(
            blocked(&text, "committed_floor").is_some_and(|l| l.ends_with(" 0")),
            "{text}"
        );
        assert!(
            line(&text, "vtop_broker_retention_last_pass_failed{")
                .is_some_and(|l| l.ends_with(" 1")),
            "{text}"
        );

        // A role change installs a role with no passes yet. The failed pass
        // belonged to the role that was dropped: it must not keep alerting.
        *view.snapshot.lock().unwrap() = None;
        let text = scrape(&registry);
        for prefix in [
            "vtop_broker_retention_last_pass_failed{",
            "vtop_broker_retention_blocked{",
            "vtop_broker_retention_retained_bytes{",
            "vtop_broker_retention_producer_state_bytes{",
            "vtop_broker_retention_bound_bytes{",
        ] {
            assert!(
                line(&text, prefix).is_none(),
                "the new role has not run a pass; {prefix} still reports the old one: {text}"
            );
        }
    }

    /// #571: each durable group cursor is a series under the topic NAME and
    /// range UUID the data plane uses, so lag and time-to-eviction join in
    /// PromQL. A cursor that is gone disappears; a busy state machine leaves
    /// the last values standing; past the bound the rest are counted.
    #[test]
    fn group_cursors_are_exported_beside_the_data_planes_labels() {
        use std::sync::Mutex;
        use vtop_meta::GroupCursorPosition;

        struct Cursors(Mutex<Option<Vec<GroupCursorPosition>>>);
        impl GroupCursorSource for Cursors {
            fn group_cursor_positions(
                &self,
                limit: usize,
            ) -> Option<(Vec<GroupCursorPosition>, bool)> {
                let all = self.0.lock().unwrap().clone()?;
                let truncated = all.len() > limit;
                Some((all.into_iter().take(limit).collect(), truncated))
            }
        }
        let at =
            |group: u128, name: Option<&str>, topic: Option<&str>, offset| GroupCursorPosition {
                topic_uuid: Uuid::from_u128(1),
                topic_name: topic.map(str::to_owned),
                range_uuid: Uuid::from_u128(7),
                group_uuid: Uuid::from_u128(group),
                group_name: name.map(str::to_owned),
                record_offset: offset,
            };
        let source = Arc::new(Cursors(Mutex::new(Some(vec![
            at(10, Some("billing"), Some("telemetry"), 40),
            at(11, None, Some("telemetry"), 12),
            at(12, Some("orphan"), None, 3),
        ]))));
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                MetaGroupCursorCollector::with_limit(
                    Arc::clone(&source) as Arc<dyn GroupCursorSource>,
                    2,
                )
                .unwrap(),
            ))
            .unwrap();
        let range = Uuid::from_u128(7).to_string();
        let series = |text: &str, group: &str| {
            text.lines()
                .find(|l| {
                    l.starts_with("vtop_meta_group_cursor_offset{")
                        && l.contains(&format!("group=\"{group}\""))
                })
                .map(str::to_owned)
        };

        let text = scrape(&registry);
        let billing = series(&text, "billing").expect("billing exported");
        assert!(billing.ends_with(" 40"), "{billing}");
        assert!(
            billing.contains("topic=\"telemetry\"")
                && billing.contains(&format!("range=\"{range}\"")),
            "the labels must match broker_log_start_offset's: {billing}"
        );
        let unnamed = Uuid::from_u128(11).to_string();
        assert!(
            series(&text, &unnamed).is_some(),
            "a nameless group falls back to its UUID"
        );
        assert!(
            text.lines()
                .any(|l| l == "vtop_meta_group_cursor_series_truncated 1"),
            "the third cursor is past the bound of two: {text}"
        );

        // Busy: the last values stand.
        *source.0.lock().unwrap() = None;
        assert!(series(&scrape(&registry), "billing").is_some());

        // The group is gone: so is its series.
        *source.0.lock().unwrap() = Some(vec![at(11, None, Some("telemetry"), 13)]);
        let text = scrape(&registry);
        assert!(series(&text, "billing").is_none(), "{text}");
        assert!(series(&text, &unnamed).is_some_and(|l| l.ends_with(" 13")));
        assert!(text
            .lines()
            .any(|l| l == "vtop_meta_group_cursor_series_truncated 0"));

        // An offset no gauge can carry is left out, not wrapped negative.
        *source.0.lock().unwrap() = Some(vec![at(11, None, Some("telemetry"), u64::MAX)]);
        let text = scrape(&registry);
        assert!(series(&text, &unnamed).is_none(), "{text}");
        assert!(text
            .lines()
            .any(|l| l == "vtop_meta_group_cursor_series_truncated 1"));
    }

    /// #727: the size of the metadata state, which grew for six days of the
    /// soak with nothing on `/metrics` showing it.
    #[test]
    fn the_metadata_states_size_is_exported_once_read_and_stands_while_busy() {
        use std::sync::Mutex;

        struct Size(Mutex<Option<MetaStateSize>>);
        impl MetaStateSizeSource for Size {
            fn state_size(&self) -> Option<MetaStateSize> {
                *self.0.lock().unwrap()
            }
        }
        let source = Arc::new(Size(Mutex::new(None)));
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                MetaStateCollector::new(Arc::clone(&source) as Arc<dyn MetaStateSizeSource>)
                    .unwrap(),
            ))
            .unwrap();
        let samples = || -> Vec<String> {
            scrape(&registry)
                .lines()
                .filter(|line| !line.starts_with('#'))
                .map(str::to_owned)
                .collect()
        };

        assert_eq!(
            samples(),
            Vec::<String>::new(),
            "a state never read is absent, not empty"
        );

        *source.0.lock().unwrap() = Some(MetaStateSize {
            records: 87_021,
            newest_snapshot_bytes: Some(13_700_000),
            groups_refused: 7,
            positions_refused: 0,
        });
        let read = vec![
            r#"vtop_meta_group_refusals_total{what="group"} 7"#.to_owned(),
            r#"vtop_meta_group_refusals_total{what="position"} 0"#.to_owned(),
            "vtop_meta_snapshot_bytes 13700000".to_owned(),
            "vtop_meta_state_records 87021".to_owned(),
        ];
        assert_eq!(samples(), read, "four series, however large the state");

        *source.0.lock().unwrap() = None;
        assert_eq!(samples(), read, "busy: the last values stand");

        *source.0.lock().unwrap() = Some(MetaStateSize {
            records: 3,
            newest_snapshot_bytes: None,
            groups_refused: 0,
            positions_refused: 0,
        });
        assert_eq!(
            samples(),
            vec![
                r#"vtop_meta_group_refusals_total{what="group"} 0"#.to_owned(),
                r#"vtop_meta_group_refusals_total{what="position"} 0"#.to_owned(),
                "vtop_meta_snapshot_bytes 0".to_owned(),
                "vtop_meta_state_records 3".to_owned(),
            ],
            "no snapshot written yet"
        );
    }

    #[test]
    fn a_fresh_node_is_not_ready_until_it_says_so() {
        let observability = NodeObservability::new("data", "abc").unwrap();
        assert!(!observability.gate.is_ready());
        observability.gate.mark_ready();
        assert!(observability.gate.is_ready());
    }

    /// Repeated collection must be idempotent. A delta-mirroring exporter
    /// would pass a single scrape and then drift on every one after it, which
    /// is exactly the bug this design removes.
    #[test]
    fn a_counter_family_exports_the_source_total_however_often_it_is_read() {
        let family = CounterFamily::new("probe_total", "probe", &["reason"]).unwrap();
        for _ in 0..3 {
            let emitted = family.family([(vec!["disk"], 9_u64)]);
            assert_eq!(emitted.get_metric().len(), 1);
            assert_eq!(emitted.get_metric()[0].get_counter().get_value(), 9.0);
            assert_eq!(emitted.get_metric()[0].get_label()[0].value(), "disk");
        }
    }

    #[test]
    fn a_fresh_segment_is_distinguishable_from_a_recovered_one() {
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(SegmentRecoveryCollector::new(None).unwrap()))
            .unwrap();
        let text = scrape(&registry);
        assert!(text.contains("vtop_broker_segment_recovered 0"), "{text}");
    }

    #[test]
    fn a_recovery_report_is_exported_verbatim() {
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        let report = RecoveryReport {
            records: 12,
            recovered_bytes: 3400,
            truncated_bytes: 17,
            next_offset: 12,
        };
        registry
            .register(Box::new(
                SegmentRecoveryCollector::new(Some(&report)).unwrap(),
            ))
            .unwrap();
        let text = scrape(&registry);
        assert!(text.contains("vtop_broker_segment_recovered 1"), "{text}");
        assert!(
            text.contains("vtop_broker_segment_recovery_truncated_bytes 17"),
            "a torn tail must be visible, not rounded away: {text}"
        );
    }

    fn observation() -> RaftObservation {
        RaftObservation {
            node_id: vtop_meta::MetaNodeId(2),
            running: true,
            current_term: 5,
            server_state: RaftServerState::Leader,
            current_leader: Some(vtop_meta::MetaNodeId(2)),
            last_log_index: Some(40),
            last_applied_index: Some(39),
            snapshot_index: Some(20),
            purged_index: None,
            voters: 3,
            learners: 1,
            millis_since_quorum_ack: Some(12),
            peer_matched_index: [
                (vtop_meta::MetaNodeId(1), Some(38)),
                (vtop_meta::MetaNodeId(3), Some(40)),
            ]
            .into_iter()
            .collect(),
        }
    }

    fn meta_registry(collector: MetaRaftGauges) -> Registry {
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry.register(Box::new(collector)).unwrap();
        registry
    }

    /// #706: the applied-audit delivery metrics, with every bounded label
    /// value present from the first scrape and the counters following the
    /// replica's own counts.
    #[test]
    fn audit_delivery_metrics_follow_the_replicas_counts() {
        let metrics = MetaAuditMetrics::new().unwrap();
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        let progress =
            |replayed, gaps, delivered, applied| vtop_meta::raft::AuditProgressSnapshot {
                replayed,
                gaps,
                delivered_index: delivered,
                applied_index: applied,
            };
        metrics.publish(&progress([0; 3], [0; 3], 10, 10));
        registry.register(Box::new(metrics)).unwrap();
        let text = scrape(&registry);
        for reason in AUDIT_REPLAY_REASONS {
            assert!(
                text.contains(&format!(
                    r#"vtop_audit_replayed_total{{reason="{reason}"}} 0"#
                )),
                "{text}"
            );
        }
        for reason in AUDIT_GAP_REASONS {
            assert!(
                text.contains(&format!(r#"vtop_audit_gaps_total{{reason="{reason}"}} 0"#)),
                "{text}"
            );
        }
        assert!(text.contains("vtop_audit_delivery_lag_entries 0"), "{text}");

        let metrics = MetaAuditMetrics::new().unwrap();
        metrics.publish(&progress([3, 1, 0], [1, 0, 0], 10, 14));
        metrics.publish(&progress([5, 1, 0], [1, 2, 0], 12, 14));
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry.register(Box::new(metrics)).unwrap();
        let text = scrape(&registry);
        assert!(
            text.contains(r#"vtop_audit_replayed_total{reason="restart"} 5"#),
            "{text}"
        );
        assert!(
            text.contains(r#"vtop_audit_replayed_total{reason="retry"} 1"#),
            "{text}"
        );
        assert!(
            text.contains(r#"vtop_audit_gaps_total{reason="log_purged"} 2"#),
            "{text}"
        );
        assert!(text.contains("vtop_audit_delivery_lag_entries 2"), "{text}");
    }

    /// The state label is one-hot, so `sum by (state)` across a cluster counts
    /// leaders directly — the query an operator writes first.
    #[test]
    fn exactly_one_raft_state_series_is_hot() {
        let collector = MetaRaftGauges::new().unwrap();
        collector.publish(&observation());
        let text = scrape(&meta_registry(collector));
        assert!(
            text.contains(r#"vtop_meta_raft_state{state="leader"} 1"#),
            "{text}"
        );
        for cold in ["learner", "follower", "candidate", "shutdown"] {
            assert!(
                text.contains(&format!(r#"vtop_meta_raft_state{{state="{cold}"}} 0"#)),
                "state {cold} must be explicitly 0, not absent: {text}"
            );
        }
    }

    /// Follower lag is the number an operator acts on; it must be derived, not
    /// left for a dashboard expression to reconstruct.
    #[test]
    fn peer_lag_is_measured_against_the_leaders_last_index() {
        let collector = MetaRaftGauges::new().unwrap();
        collector.publish(&observation());
        let text = scrape(&meta_registry(collector));
        assert!(
            text.contains(r#"vtop_meta_raft_peer_lag_entries{peer="1"} 2"#),
            "{text}"
        );
        assert!(
            text.contains(r#"vtop_meta_raft_peer_lag_entries{peer="3"} 0"#),
            "{text}"
        );
    }

    /// A node that stops leading must stop publishing follower progress, or a
    /// dashboard keeps showing the lag it saw at the moment of the failover.
    #[test]
    fn losing_leadership_clears_stale_peer_series() {
        let collector = MetaRaftGauges::new().unwrap();
        collector.publish(&observation());
        let demoted = RaftObservation {
            server_state: RaftServerState::Follower,
            current_leader: Some(vtop_meta::MetaNodeId(3)),
            millis_since_quorum_ack: None,
            peer_matched_index: Default::default(),
            ..observation()
        };
        collector.publish(&demoted);
        let text = scrape(&meta_registry(collector));
        assert!(
            !text.contains("vtop_meta_raft_peer_lag_entries"),
            "a demoted node must publish no peer lag at all: {text}"
        );
        assert!(
            text.contains("vtop_meta_raft_millis_since_quorum_ack -1"),
            "not-leading must read as absent (-1), never as a healthy 0: {text}"
        );
    }

    /// An absent index must not be reported as 0; index 0 is a real value in
    /// the neighbouring series and the two would be indistinguishable.
    #[test]
    fn an_absent_index_is_reported_as_absent() {
        let collector = MetaRaftGauges::new().unwrap();
        collector.publish(&observation());
        let text = scrape(&meta_registry(collector));
        assert!(text.contains("vtop_meta_raft_purged_index -1"), "{text}");
    }

    /// A number that a gauge cannot hold is not a negative one: that would mean
    /// that there is none.
    #[test]
    fn a_number_above_the_range_of_a_gauge_is_the_highest_one() {
        let collector = MetaRaftGauges::new().unwrap();
        let mut observation = observation();
        observation.current_term = 1 << 63;
        observation.last_log_index = Some(u64::MAX);
        let peers = &mut observation.peer_matched_index;
        peers.insert(vtop_meta::MetaNodeId(4), Some(u64::MAX));
        peers.insert(vtop_meta::MetaNodeId(5), Some(0));
        collector.publish(&observation);
        let text = scrape(&meta_registry(collector));
        for name in [
            "term",
            "last_log_index",
            r#"peer_matched_index{peer="4"}"#,
            r#"peer_lag_entries{peer="5"}"#,
        ] {
            let line = format!("vtop_meta_raft_{name} {}", i64::MAX as f64);
            assert!(text.contains(&line), "{line}: {text}");
        }
    }

    /// A learner that has acknowledged nothing is not a peer sitting at the
    /// first index. Reporting 0 would show a brand-new replica as making real
    /// progress, and its lag as the leader's whole log.
    #[test]
    fn a_peer_that_has_never_acknowledged_is_absent_not_zero() {
        let collector = MetaRaftGauges::new().unwrap();
        let mut observation = observation();
        observation
            .peer_matched_index
            .insert(vtop_meta::MetaNodeId(4), None);
        collector.publish(&observation);
        let text = scrape(&meta_registry(collector));
        assert!(
            text.contains(r#"vtop_meta_raft_peer_matched_index{peer="4"} -1"#),
            "{text}"
        );
        assert!(
            text.contains(r#"vtop_meta_raft_peer_lag_entries{peer="4"} -1"#),
            "unknown lag must read as unknown, not as the whole log: {text}"
        );
    }

    fn server_registry(metrics: Arc<ServerMetrics>) -> Registry {
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(ServerCollector::new(metrics).unwrap()))
            .unwrap();
        registry
    }

    /// The hand-built histogram family has to satisfy the same shape a
    /// `prometheus::Histogram` would, or `histogram_quantile()` returns nothing
    /// and every p99 panel is empty while looking perfectly healthy.
    #[test]
    fn the_latency_family_is_a_well_formed_prometheus_histogram() {
        let metrics = Arc::new(ServerMetrics::new());
        metrics.request_completed(
            RequestKind::Produce,
            RequestOutcome::Ok,
            std::time::Duration::from_micros(400),
        );
        let text = scrape(&server_registry(metrics));

        assert!(
            text.contains("# TYPE vtop_broker_request_duration_seconds histogram"),
            "{text}"
        );
        assert!(
            text.contains(
                r#"vtop_broker_request_duration_seconds_bucket{kind="produce",le="0.0005"} 1"#
            ),
            "a 400us observation belongs to the 500us bucket, in seconds: {text}"
        );
        assert!(
            text.contains(r#"vtop_broker_request_duration_seconds_count{kind="produce"} 1"#),
            "{text}"
        );
        assert!(
            text.contains(r#"vtop_broker_request_duration_seconds_sum{kind="produce"}"#),
            "without _sum an average is unanswerable: {text}"
        );
    }

    /// #596: the gateway's refusals are exported under the bounded
    /// `{api,reason}` pair, every series at zero from the first scrape, and
    /// the value is the gateway's own total.
    /// `vtop_kafka_gateway_serving` follows the role at scrape time (#751).
    #[test]
    fn the_kafka_gateway_serving_gauge_reads_the_role_at_scrape_time() {
        let serving = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let read = Arc::clone(&serving);
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                KafkaGatewayServingCollector::new(Arc::new(move || {
                    read.load(std::sync::atomic::Ordering::SeqCst)
                }))
                .unwrap(),
            ))
            .unwrap();
        assert!(scrape(&registry).contains("vtop_kafka_gateway_serving 0"));
        serving.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(scrape(&registry).contains("vtop_kafka_gateway_serving 1"));
        serving.store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(scrape(&registry).contains("vtop_kafka_gateway_serving 0"));
    }

    #[test]
    fn kafka_refusals_are_exported_by_api_and_reason() {
        let refusals = Arc::new(vtop_kafka::Refusals::default());
        refusals.session_failed();
        refusals.produce_waited();
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                KafkaRefusalCollector::new(Arc::clone(&refusals)).unwrap(),
            ))
            .unwrap();
        let text = scrape(&registry);
        for series in [
            "vtop_kafka_sessions_failed_total 1",
            "vtop_kafka_produce_waited_total 1",
            r#"vtop_kafka_requests_refused_total{api="offset_commit",reason="no_offset_store"} 0"#,
            r#"vtop_kafka_requests_refused_total{api="unserved",reason="unserved_api"} 0"#,
            r#"vtop_kafka_requests_refused_total{api="produce",reason="not_leader"} 0"#,
            r#"vtop_kafka_requests_refused_total{api="fetch",reason="not_leader"} 0"#,
            r#"vtop_kafka_requests_refused_total{api="list_offsets",reason="not_leader"} 0"#,
            r#"vtop_kafka_requests_refused_total{api="offset_fetch",reason="not_read"} 0"#,
            r#"vtop_kafka_requests_refused_total{api="fetch",reason="not_read"} 0"#,
        ] {
            assert!(text.contains(series), "{series} missing: {text}");
        }
        refusals.count(vtop_kafka::Refusal::OffsetCommitWithoutStore);
        refusals.count(vtop_kafka::Refusal::OffsetCommitWithoutStore);
        refusals.count(vtop_kafka::Refusal::UnservedApi);
        refusals.count(vtop_kafka::Refusal::FetchNotLeader);
        let text = scrape(&registry);
        assert!(
            text.contains(
                r#"vtop_kafka_requests_refused_total{api="fetch",reason="not_leader"} 1"#
            ),
            "{text}"
        );
        assert!(
            text.contains(
                r#"vtop_kafka_requests_refused_total{api="offset_commit",reason="no_offset_store"} 2"#
            ),
            "{text}"
        );
        assert!(
            text.contains(
                r#"vtop_kafka_requests_refused_total{api="unserved",reason="unserved_api"} 1"#
            ),
            "{text}"
        );
        assert!(
            text.contains("# TYPE vtop_kafka_requests_refused_total counter"),
            "{text}"
        );
    }

    /// Both reasons a replica counts refused writes under have a series from the
    /// first scrape, so that an alert on one is not raised by the other (#727).
    #[test]
    fn refused_replicated_writes_are_exported_by_reason() {
        let range = vtop_protocol::RangeIdentity {
            topic: "events".to_owned(),
            topic_epoch: 1,
            range_id: Uuid::from_u128(21),
            range_generation: 0,
        };
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                ReplicaWriteRefusalCollector::new(vtop_broker::MetaFencingEpoch::new(1), &range)
                    .unwrap(),
            ))
            .unwrap();
        let text = scrape(&registry);
        for reason in ["not_lease_holder", "lease_view_inactive"] {
            let series = format!(
                "vtop_broker_replica_writes_refused_total{{topic=\"events\",range=\"{}\",\
                 reason=\"{reason}\"}} 0",
                range.range_id
            );
            assert!(text.contains(&series), "{series}: {text}");
        }
    }

    /// #636: a promotion refused for want of provable lineage is counted
    /// apart from one refused for want of replicas, and every reason is
    /// exported from the first scrape, at zero, so an alert on it has a
    /// series to watch before the first refusal.
    #[test]
    fn promotion_refusals_are_counted_by_reason() {
        let counts = Arc::new(crate::lease_agent::PromotionRefusals::default());
        let range = vtop_protocol::RangeIdentity {
            topic: "events".to_owned(),
            topic_epoch: 1,
            range_id: Uuid::from_u128(21),
            range_generation: 0,
        };
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                PromotionRefusalCollector::new(Arc::clone(&counts), &range).unwrap(),
            ))
            .unwrap();
        let series = |reason: &str| {
            format!(
                "vtop_broker_promotion_refusals_total{{topic=\"events\",range=\"{}\",reason=\"{reason}\"}}",
                range.range_id
            )
        };
        let text = scrape(&registry);
        for reason in ["quorum_unavailable", "lineage_unproven", "leader_behind"] {
            assert!(text.contains(&format!("{} 0", series(reason))), "{text}");
        }
        // #727: sitting out a free lease, for a reason counted above or not.
        let withheld = format!(
            "vtop_broker_campaign_withheld{{range=\"{}\",topic=\"events\"}}",
            range.range_id
        );
        assert!(text.contains(&format!("{withheld} 0")), "{text}");
        counts.set_campaign_withheld(true);
        let waiting = scrape(&registry);
        assert!(waiting.contains(&format!("{withheld} 1")), "{waiting}");
        counts.record(vtop_meta::PromotionRefusal::LineageUnproven);
        counts.record(vtop_meta::PromotionRefusal::LineageUnproven);
        counts.record(vtop_meta::PromotionRefusal::QuorumUnavailable);
        counts.record_attested();
        let not_used = format!(
            "vtop_broker_epochs_not_used_total{{topic=\"events\",range=\"{}\"}}",
            range.range_id
        );
        assert!(waiting.contains(&format!("{not_used} 0")), "{waiting}");
        counts.record_unused_epoch();
        let text = scrape(&registry);
        assert!(text.contains(&format!("{not_used} 1")), "{text}");
        assert!(
            text.contains(&format!("{} 2", series("lineage_unproven"))),
            "{text}"
        );
        assert!(
            text.contains(&format!("{} 1", series("quorum_unavailable"))),
            "{text}"
        );
        assert!(
            text.contains(&format!(
                "vtop_broker_promotions_attested_total{{topic=\"events\",range=\"{}\"}} 1",
                range.range_id
            )),
            "{text}"
        );
    }

    /// A refusal is the system working; it must not land in the success series.
    #[test]
    fn served_and_refused_requests_are_counted_apart() {
        let metrics = Arc::new(ServerMetrics::new());
        metrics.request_completed(
            RequestKind::Fetch,
            RequestOutcome::Ok,
            std::time::Duration::from_micros(30),
        );
        metrics.request_completed(
            RequestKind::Produce,
            RequestOutcome::Error,
            std::time::Duration::from_micros(30),
        );
        let text = scrape(&server_registry(metrics));
        assert!(
            text.contains(r#"vtop_broker_requests_total{kind="fetch",outcome="ok"} 1"#),
            "{text}"
        );
        assert!(
            text.contains(r#"vtop_broker_requests_total{kind="produce",outcome="error"} 1"#),
            "{text}"
        );
    }

    #[test]
    fn session_counts_are_exported_per_role() {
        let metrics = Arc::new(ServerMetrics::new());
        metrics.session_opened(vtop_protocol::Role::Producer);
        metrics.session_opened(vtop_protocol::Role::Consumer);
        metrics.session_closed(vtop_protocol::Role::Consumer);
        metrics.session_refused_at_capacity();
        metrics.session_failed();
        let text = scrape(&server_registry(metrics));
        assert!(
            text.contains("vtop_broker_sessions_failed_total 1"),
            "{text}"
        );
        assert!(
            text.contains(r#"vtop_broker_sessions_active{role="producer"} 1"#),
            "{text}"
        );
        assert!(
            text.contains(r#"vtop_broker_sessions_active{role="consumer"} 0"#),
            "a closed session must read as zero, not vanish: {text}"
        );
        assert!(
            text.contains(r#"vtop_broker_sessions_refused_total{reason="capacity"} 1"#),
            "{text}"
        );
    }

    fn test_range() -> vtop_protocol::RangeIdentity {
        vtop_protocol::RangeIdentity {
            topic: "telemetry".into(),
            topic_epoch: 1,
            range_id: Uuid::from_u128(7),
            // A root range: generation 0 is the only lineage with no parents.
            range_generation: 0,
        }
    }

    fn open_broker(dir: &std::path::Path) -> LocalBroker {
        let range = test_range();
        let descriptor = vtop_log::SegmentDescriptor {
            segment_id: Uuid::from_u128(9),
            topic: range.topic.clone(),
            topic_epoch: range.topic_epoch,
            lineage: vtop_log::RangeLineage {
                range_id: range.range_id,
                generation: range.range_generation,
                key_range: vtop_log::KeyRange::full(),
                parents: Vec::new(),
            },
            base_offset: 0,
        };
        let segment = vtop_log::ActiveSegment::create(
            dir.join("range.active"),
            descriptor,
            vtop_log::SegmentConfig::default(),
        )
        .unwrap();
        let epochs = vtop_broker::ProducerEpochJournal::open(dir.join("epochs")).unwrap();
        LocalBroker::new(segment, epochs, range, 4).unwrap()
    }

    /// The whole point of the leader metrics: an operator can see the range's
    /// durable boundary and its fencing state without reading a log file.
    #[test]
    fn a_leader_exports_its_range_state() {
        let dir = tempfile::tempdir().unwrap();
        let broker = Arc::new(open_broker(dir.path()));
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                BrokerCollector::new(Arc::clone(&broker), None, Vec::new()).unwrap(),
            ))
            .unwrap();

        let text = scrape(&registry);
        assert!(
            text.contains(r#"vtop_broker_held_fencing_epoch{range="00000000-0000-0000-0000-000000000007",topic="telemetry"} 4"#),
            "{text}"
        );
        assert!(
            text.contains(r#"vtop_broker_lease_active{range="00000000-0000-0000-0000-000000000007",topic="telemetry"} 1"#),
            "a live leaseholder must read as leased: {text}"
        );
    }

    /// A broker over `disk` at `/journal`, and what its exporter says.
    fn scraped_over(
        disk: &vtop_log::sim::SimStorage,
    ) -> (tempfile::TempDir, Arc<LocalBroker>, Registry) {
        let dir = tempfile::tempdir().unwrap();
        let broker = Arc::new(open_broker(dir.path()));
        broker.set_fencing_epoch_journal(
            vtop_broker::fencing_epochs::FencingEpochJournal::open_in(
                &disk.env(0x881),
                "/journal/fencing-epochs",
            )
            .unwrap(),
        );
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                BrokerCollector::new(Arc::clone(&broker), None, Vec::new()).unwrap(),
            ))
            .unwrap();
        (dir, broker, registry)
    }

    const HISTORY_BROKEN: &str = r#"vtop_broker_epoch_history_broken{range="00000000-0000-0000-0000-000000000007",topic="telemetry"}"#;
    const HISTORY_PENDING: &str = r#"vtop_broker_epoch_history_write_pending{range="00000000-0000-0000-0000-000000000007",topic="telemetry"}"#;

    /// #881: a replica whose epoch history is broken (here: marked so by an
    /// earlier run, whatever release that was) exports it, so the alert can
    /// name the replica that gets no session until it is repaired.
    #[test]
    fn a_broken_epoch_history_is_exported() {
        let disk = vtop_log::sim::SimStorage::new();
        disk.create_dir_all(std::path::Path::new("/journal"));
        let (_dir, _, registry) = scraped_over(&disk);
        let text = scrape(&registry);
        assert!(text.contains(&format!("{HISTORY_BROKEN} 0")), "{text}");
        assert!(text.contains(&format!("{HISTORY_PENDING} 0")), "{text}");

        {
            use std::io::Write;
            use vtop_log::env::OpenMode;
            let mut mark = disk
                .env(0x882)
                .storage
                .open(
                    std::path::Path::new("/journal/fencing-epochs.broken"),
                    OpenMode::CreateAppend,
                )
                .unwrap();
            mark.write_all(b"recording an epoch start: no space left on device")
                .unwrap();
            mark.sync_data().unwrap();
        }
        let (_dir, broker, registry) = scraped_over(&disk);
        assert!(broker.epoch_history_broken());
        let text = scrape(&registry);
        assert!(text.contains(&format!("{HISTORY_BROKEN} 1")), "{text}");
        assert!(text.contains(&format!("{HISTORY_PENDING} 0")), "{text}");
    }

    /// #727: a write the disk refuses is exported while it waits, as
    /// something other than a break: it asks for space, not for a repair.
    #[test]
    fn an_epoch_history_write_that_waits_for_the_disk_is_exported_until_it_is_done() {
        use vtop_log::sim::{FaultPlan, SimStorage};
        let disk = SimStorage::new();
        disk.create_dir_all(std::path::Path::new("/journal"));
        let (_dir, broker, registry) = scraped_over(&disk);

        disk.set_fault(FaultPlan::FailOpsFrom {
            op: disk.op_count(),
            kind: std::io::ErrorKind::StorageFull,
        });
        broker.adopt_fencing_epoch(5);
        let text = scrape(&registry);
        assert!(text.contains(&format!("{HISTORY_PENDING} 1")), "{text}");
        assert!(text.contains(&format!("{HISTORY_BROKEN} 0")), "{text}");

        disk.set_fault(FaultPlan::None);
        // What the lease watcher does on every poll.
        broker.adopt_fencing_epoch(5);
        let text = scrape(&registry);
        assert!(text.contains(&format!("{HISTORY_PENDING} 0")), "{text}");
        assert!(text.contains(&format!("{HISTORY_BROKEN} 0")), "{text}");
    }

    /// A leader nobody writes to gets no request that would retry the write,
    /// so its node does: the gauge, and the alert on it, clear by themselves
    /// once there is room (#727 review).
    #[tokio::test]
    async fn an_idle_leader_clears_the_pending_write_by_itself() {
        use vtop_log::sim::{FaultPlan, SimStorage};
        let disk = SimStorage::new();
        disk.create_dir_all(std::path::Path::new("/journal"));
        let (_dir, broker, registry) = scraped_over(&disk);
        crate::data_node::tend_leader(&broker);

        disk.set_fault(FaultPlan::FailOpsFrom {
            op: disk.op_count(),
            kind: std::io::ErrorKind::StorageFull,
        });
        broker.adopt_fencing_epoch(5);
        let text = scrape(&registry);
        assert!(text.contains(&format!("{HISTORY_PENDING} 1")), "{text}");

        disk.set_fault(FaultPlan::None);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !scrape(&registry).contains(&format!("{HISTORY_PENDING} 0")) {
            assert!(
                std::time::Instant::now() < deadline,
                "there is room and an idle leader still waits"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// `vtop_broker_log_failing` for `operation`, as a scrape has it.
    fn log_failing_of(registry: &Registry, operation: &str) -> Option<i64> {
        let series = format!(
            r#"vtop_broker_log_failing{{operation="{operation}",range="00000000-0000-0000-0000-000000000007",topic="telemetry"}} "#
        );
        scrape(registry)
            .lines()
            .find_map(|line| line.strip_prefix(&series))
            .map(|value| value.parse().unwrap())
    }

    /// What a replica keeps, on a disk each.
    struct ReplicaDisks {
        log: vtop_log::sim::SimStorage,
        journal: vtop_log::sim::SimStorage,
    }

    impl ReplicaDisks {
        fn new() -> Self {
            let (log, journal) = Default::default();
            let disks = Self { log, journal };
            disks.log.create_dir_all(std::path::Path::new("/range"));
            disks
                .journal
                .create_dir_all(std::path::Path::new("/journal"));
            disks
        }

        fn segments(&self) -> vtop_log::SegmentSet {
            let range = test_range();
            vtop_log::SegmentSet::create_in(
                &self.log.env(0xC4),
                "/range",
                vtop_log::SegmentDescriptor {
                    segment_id: Uuid::from_u128(9),
                    topic: range.topic,
                    topic_epoch: range.topic_epoch,
                    lineage: vtop_log::RangeLineage {
                        range_id: range.range_id,
                        generation: range.range_generation,
                        key_range: vtop_log::KeyRange::full(),
                        parents: Vec::new(),
                    },
                    base_offset: 0,
                },
                vtop_log::SegmentConfig::default(),
            )
            .unwrap()
        }

        fn epochs(&self) -> vtop_broker::ProducerEpochJournal {
            vtop_broker::ProducerEpochJournal::open_in(&self.journal.env(0xC5), "/journal/epochs")
                .unwrap()
        }

        fn leader(&self) -> Arc<LocalBroker> {
            Arc::new(LocalBroker::new(self.segments(), self.epochs(), test_range(), 4).unwrap())
        }
    }

    fn fill(disk: &vtop_log::sim::SimStorage) {
        disk.set_fault(vtop_log::sim::FaultPlan::FailOpsFrom {
            op: disk.op_count(),
            kind: std::io::ErrorKind::StorageFull,
        });
    }

    fn give_space(disk: &vtop_log::sim::SimStorage) {
        disk.set_fault(vtop_log::sim::FaultPlan::None);
    }

    /// Whether the broker took a record of `producer`.
    fn takes_a_record(broker: &LocalBroker, producer: u128, sequence: u64) -> bool {
        let frame = vtop_protocol::WireFrame {
            request_id: 1,
            stream_id: 1,
            message: vtop_protocol::Message::ProduceRequest(vtop_protocol::ProduceRequest {
                range: test_range(),
                fencing_epoch: 4,
                producer_id: Uuid::from_u128(producer),
                producer_epoch: 1,
                first_sequence: sequence,
                durability: vtop_protocol::Durability::LocalFsync,
                records: vec![vtop_protocol::ProduceRecord {
                    timestamp_millis: 0,
                    key: Vec::new(),
                    value: b"v".to_vec(),
                }],
            }),
        };
        let answer = broker.handle(vtop_protocol::Role::Producer, frame);
        matches!(answer.message, vtop_protocol::Message::ProduceResponse(_))
    }

    /// Whether the broker served a read from its first offset.
    fn serves_a_read(broker: &LocalBroker) -> bool {
        let frame = vtop_protocol::WireFrame {
            request_id: 1,
            stream_id: 1,
            message: vtop_protocol::Message::FetchRequest(vtop_protocol::FetchRequest {
                range: test_range(),
                fencing_epoch: 4,
                start_offset: 0,
                max_bytes: 1 << 20,
                max_records: 10,
            }),
        };
        let answer = broker.handle(vtop_protocol::Role::Consumer, frame);
        matches!(answer.message, vtop_protocol::Message::FetchResponse(_))
    }

    /// A leader whose disk is full keeps its lease and refuses every write,
    /// and every other series of it looks healthy (#727).
    #[test]
    fn a_leader_that_cannot_write_its_log_exports_it() {
        let disks = ReplicaDisks::new();
        let broker = disks.leader();
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                BrokerCollector::new(Arc::clone(&broker), None, Vec::new()).unwrap(),
            ))
            .unwrap();
        assert!(takes_a_record(&broker, 1, 0));
        for operation in ["append", "read", "producer_epoch", "leader_history"] {
            assert_eq!(log_failing_of(&registry, operation), Some(0), "{operation}");
        }

        fill(&disks.log);
        assert!(!takes_a_record(&broker, 1, 1), "the disk is full");
        let text = scrape(&registry);
        assert!(
            text.contains(r#"vtop_broker_lease_active{range="00000000-0000-0000-0000-000000000007",topic="telemetry"} 1"#),
            "{text}"
        );
        assert_eq!(
            log_failing_of(&registry, "append"),
            Some(1),
            "a leader refuses every write and exports nothing about it"
        );

        give_space(&disks.log);
        assert!(takes_a_record(&broker, 1, 1));
        assert_eq!(log_failing_of(&registry, "append"), Some(0));
    }

    /// The consumer whose read failed, and the producer that was refused, may
    /// never ask again. The node does, so both alerts clear by themselves.
    #[tokio::test]
    async fn a_leader_nobody_asks_again_clears_what_works_again() {
        let disks = ReplicaDisks::new();
        let broker = disks.leader();
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                BrokerCollector::new(Arc::clone(&broker), None, Vec::new()).unwrap(),
            ))
            .unwrap();
        crate::data_node::tend_leader(&broker);
        assert!(takes_a_record(&broker, 1, 0));

        fill(&disks.log);
        fill(&disks.journal);
        assert!(!serves_a_read(&broker));
        assert!(!takes_a_record(&broker, 2, 0));
        assert_eq!(log_failing_of(&registry, "read"), Some(1));
        assert_eq!(log_failing_of(&registry, "producer_epoch"), Some(1));

        give_space(&disks.log);
        give_space(&disks.journal);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        for operation in ["read", "producer_epoch"] {
            while log_failing_of(&registry, operation) != Some(0) {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the disk works again and an idle leader still exports a failing {operation}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
    }

    #[test]
    fn a_follower_that_cannot_write_its_log_exports_it() {
        let disks = ReplicaDisks::new();
        let follower = Arc::new(
            InProcessFollower::new(
                Uuid::from_u128(0xA2),
                disks.segments(),
                disks.epochs(),
                test_range(),
                4,
                vtop_broker::MetaFencingEpoch::new(4),
                vtop_broker::replication::ClusterCommittedOffset::new(0),
            )
            .unwrap(),
        );
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                FollowerCollector::new(Arc::clone(&follower)).unwrap(),
            ))
            .unwrap();
        assert_eq!(log_failing_of(&registry, "append"), Some(0));
        assert_eq!(
            log_failing_of(&registry, "read"),
            None,
            "a follower serves no reads"
        );
        fill(&disks.log);
        follower
            .apply_append(&vtop_protocol::ReplicaAppendRequest {
                range: test_range(),
                fencing_epoch: 4,
                leader_node_id: Uuid::from_u128(0xA1),
                expected_base_offset: 0,
                producer_id: Uuid::from_u128(1),
                producer_epoch: 1,
                first_sequence: 0,
                records: vec![vtop_protocol::ProduceRecord {
                    timestamp_millis: 0,
                    key: Vec::new(),
                    value: b"v".to_vec(),
                }],
            })
            .unwrap_err();
        assert_eq!(log_failing_of(&registry, "append"), Some(1));
    }

    /// How full the two journals are, in every role a replica can have.
    #[test]
    fn every_role_exports_how_full_its_journals_are() {
        let disks = ReplicaDisks::new();
        let broker = disks.leader();
        assert!(takes_a_record(&broker, 1, 0));
        assert!(takes_a_record(&broker, 2, 0));
        let view = Arc::clone(&broker) as Arc<dyn ReplicaObservation>;
        let other = ReplicaDisks::new();
        let follower = Arc::new(
            InProcessFollower::new(
                Uuid::from_u128(0xF1),
                other.segments(),
                other.epochs(),
                test_range(),
                4,
                vtop_broker::MetaFencingEpoch::new(4),
                vtop_broker::replication::ClusterCommittedOffset::new(0),
            )
            .unwrap(),
        );
        follower.set_fencing_epoch_journal(
            vtop_broker::fencing_epochs::FencingEpochJournal::open_in(
                &other.journal.env(0xC6),
                "/journal/fencing-epochs",
            )
            .unwrap(),
        );
        let roles: [(Box<dyn Collector>, f64, f64); 3] = [
            (
                Box::new(BrokerCollector::new(broker, None, Vec::new()).unwrap()),
                0.0,
                2.0,
            ),
            (
                Box::new(CandidateCollector::new(view, &test_range()).unwrap()),
                0.0,
                2.0,
            ),
            (
                Box::new(FollowerCollector::new(follower).unwrap()),
                1.0,
                0.0,
            ),
        ];
        for (collector, epochs, producers) in roles {
            let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
            registry.register(collector).unwrap();
            let text = scrape(&registry);
            for (journal, ratio) in [
                ("epoch_history", epochs / 4_096.0),
                (
                    "producer_epochs",
                    producers / vtop_broker::journal_fill::MAX_PRODUCER_EPOCH_ENTRIES as f64,
                ),
            ] {
                let series = format!(
                    r#"vtop_broker_journal_fill_ratio{{journal="{journal}",range="00000000-0000-0000-0000-000000000007",topic="telemetry"}} {ratio}"#
                );
                assert!(text.lines().any(|line| line == series), "{series}: {text}");
            }
        }
    }

    /// A candidate's series follow its role: between two roles the last
    /// answer stands, and a follower takes away the reads the leader had.
    #[test]
    fn a_candidate_exports_the_failing_log_of_the_role_it_has() {
        struct Role(std::sync::Mutex<Option<LogFailing>>);
        impl ReplicaObservation for Role {
            fn try_local_offsets(&self) -> Option<(u64, u64)> {
                None
            }
            fn cluster_committed_offset(&self) -> Option<u64> {
                None
            }
            fn try_meta_fencing_epoch(&self) -> Option<(u64, bool)> {
                None
            }
            fn held_fencing_epoch(&self) -> u64 {
                0
            }
            fn is_leading(&self) -> bool {
                false
            }
            fn log_failing(&self) -> Option<LogFailing> {
                *self.0.lock().unwrap()
            }
        }

        let role = Arc::new(Role(std::sync::Mutex::new(Some(LogFailing {
            append: true,
            read: Some(true),
            producer_epoch: false,
            leader_history: true,
        }))));
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        let view = Arc::clone(&role) as Arc<dyn ReplicaObservation>;
        registry
            .register(Box::new(
                CandidateCollector::new(view, &test_range()).unwrap(),
            ))
            .unwrap();
        let exported = || {
            ["append", "read", "producer_epoch", "leader_history"]
                .map(|operation| log_failing_of(&registry, operation))
        };
        assert_eq!(exported(), [Some(1), Some(1), Some(0), Some(1)]);
        *role.0.lock().unwrap() = None;
        assert_eq!(exported(), [Some(1), Some(1), Some(0), Some(1)]);
        *role.0.lock().unwrap() = Some(LogFailing {
            append: false,
            read: None,
            producer_epoch: false,
            leader_history: false,
        });
        assert_eq!(exported(), [Some(0), None, Some(0), Some(0)]);
    }

    /// The one that matters most: after a steal, metadata's lease is live for
    /// the NEW holder. Exporting "a lease is active" would tell an operator
    /// this broker can take writes at the exact moment it started refusing
    /// them.
    #[test]
    fn a_stolen_lease_is_not_reported_as_this_brokers_lease() {
        let dir = tempfile::tempdir().unwrap();
        let broker = Arc::new(open_broker(dir.path()));
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                BrokerCollector::new(Arc::clone(&broker), None, Vec::new()).unwrap(),
            ))
            .unwrap();

        // A newer grant: the lease is active, but for someone else.
        broker.meta_fencing_epoch().set(9);
        let text = scrape(&registry);
        assert!(
            text.contains(r#"vtop_broker_lease_active{range="00000000-0000-0000-0000-000000000007",topic="telemetry"} 0"#),
            "a fenced holder must not advertise the winner's lease as its own: {text}"
        );
        assert!(
            text.contains(r#"vtop_broker_meta_fencing_epoch{range="00000000-0000-0000-0000-000000000007",topic="telemetry"} 9"#),
            "the epoch that fenced it must still be visible: {text}"
        );
    }

    /// The collector must not park a runtime worker behind a produce that is
    /// mid-fsync — the module's central contract.
    #[test]
    fn a_contended_lease_view_leaves_the_previous_values_standing() {
        let dir = tempfile::tempdir().unwrap();
        let broker = Arc::new(open_broker(dir.path()));
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                BrokerCollector::new(Arc::clone(&broker), None, Vec::new()).unwrap(),
            ))
            .unwrap();
        // Prime the gauges, then hold the view exactly as an append does.
        let _primed = scrape(&registry);
        let held = broker.meta_fencing_epoch().hold_for_test();

        let text = scrape(&registry);
        drop(held);
        assert!(
            text.contains(r#"vtop_broker_lease_active{range="00000000-0000-0000-0000-000000000007",topic="telemetry"} 1"#),
            "a contended scrape must serve the last known value, not block: {text}"
        );
    }

    /// A leader that takes writes from its first moment holds the lease view
    /// at every scrape. It must read as leading all the same, or the gauge
    /// keeps the follower's 0 and VtopRangeWithoutLeader pages for a range
    /// that serves (#727).
    #[test]
    fn a_candidate_promoted_under_load_reads_as_leading_on_the_next_scrape() {
        let dir = tempfile::tempdir().unwrap();
        let broker = Arc::new(open_broker(dir.path()));
        broker.meta_fencing_epoch().suspend(4);
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                CandidateCollector::new(
                    Arc::clone(&broker) as Arc<dyn ReplicaObservation>,
                    &test_range(),
                )
                .unwrap(),
            ))
            .unwrap();
        let lease = r#"vtop_broker_lease_active{range="00000000-0000-0000-0000-000000000007",topic="telemetry"}"#;
        let text = scrape(&registry);
        assert!(text.contains(&format!("{lease} 0")), "{text}");

        broker.adopt_fencing_epoch(5);
        broker.meta_fencing_epoch().set(5);
        // Exactly as an append holds it, through its fsync.
        let held = broker.meta_fencing_epoch().hold_for_test();
        let text = scrape(&registry);
        assert!(
            text.contains(&format!("{lease} 1")),
            "a leader must not read as leaderless because it is busy: {text}"
        );
        drop(held);

        broker.meta_fencing_epoch().clear_lease(5);
        let text = scrape(&registry);
        assert!(text.contains(&format!("{lease} 0")), "{text}");
    }

    /// Fencing must be visible the instant metadata revokes the lease — this is
    /// the signal that separates "leader is down" from "leader is no longer
    /// allowed to be leader".
    #[test]
    fn revoking_the_lease_shows_up_on_the_very_next_scrape() {
        let dir = tempfile::tempdir().unwrap();
        let broker = Arc::new(open_broker(dir.path()));
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                BrokerCollector::new(Arc::clone(&broker), None, Vec::new()).unwrap(),
            ))
            .unwrap();

        broker.meta_fencing_epoch().clear_lease(4);
        let text = scrape(&registry);
        assert!(
            text.contains(r#"vtop_broker_lease_active{range="00000000-0000-0000-0000-000000000007",topic="telemetry"} 0"#),
            "a fenced leaseholder must stop reading as leased: {text}"
        );
    }

    fn local_produce(broker: &LocalBroker, producer: u128) -> vtop_protocol::WireFrame {
        broker.handle(
            vtop_protocol::Role::Producer,
            vtop_protocol::WireFrame {
                request_id: 1,
                stream_id: 1,
                message: vtop_protocol::Message::ProduceRequest(vtop_protocol::ProduceRequest {
                    range: test_range(),
                    fencing_epoch: 4,
                    producer_id: Uuid::from_u128(producer),
                    producer_epoch: 1,
                    first_sequence: 0,
                    durability: vtop_protocol::Durability::LocalFsync,
                    records: vec![vtop_protocol::ProduceRecord {
                        timestamp_millis: 1,
                        key: b"k".to_vec(),
                        value: b"v".to_vec(),
                    }],
                }),
            },
        )
    }

    /// The value of the one sample of `series` (name plus labels, exactly
    /// as the text format prints it), or `None` when it is absent.
    fn sample(text: &str, series: &str) -> Option<f64> {
        text.lines()
            .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
            .map(|value| value.parse().unwrap())
    }

    /// Where a produce's time goes (#752): the leader's local fsync, the
    /// replication round and the commit, each its own total, so the 6 to
    /// 7 ms a request costs can be split before the path is changed. All
    /// three series exist from the first scrape; a LocalFsync produce on a
    /// standalone broker spends time in the first only.
    #[test]
    fn a_leader_exports_where_its_produce_time_goes() {
        let dir = tempfile::tempdir().unwrap();
        let broker = Arc::new(open_broker(dir.path()));
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                BrokerCollector::new(Arc::clone(&broker), None, Vec::new()).unwrap(),
            ))
            .unwrap();
        let phase =
            |name: &str| format!("vtop_broker_produce_phase_seconds_total{{phase=\"{name}\"}}");

        let before = scrape(&registry);
        for name in ["local_fsync", "replicate", "commit"] {
            assert_eq!(
                sample(&before, &phase(name)),
                Some(0.0),
                "every phase must be exported from the start, at zero: {before}"
            );
        }
        let response = local_produce(&broker, 0xB1);
        assert!(
            matches!(response.message, vtop_protocol::Message::ProduceResponse(_)),
            "{response:?}"
        );
        let after = scrape(&registry);
        assert!(
            sample(&after, &phase("local_fsync")).unwrap() > 0.0,
            "a produce fsyncs, and that time must be counted: {after}"
        );
        assert_eq!(sample(&after, &phase("replicate")), Some(0.0), "{after}");
        assert_eq!(sample(&after, &phase("commit")), Some(0.0), "{after}");
    }

    /// Whether this broker batches its fsyncs is itself exported (#752), so
    /// a dashboard reading the group-commit series can tell "no groups
    /// sealed" from "group commit is off".
    #[test]
    fn a_leader_exports_whether_group_commit_is_on() {
        let off_dir = tempfile::tempdir().unwrap();
        let off = Arc::new(open_broker(off_dir.path()));
        let on_dir = tempfile::tempdir().unwrap();
        let on = Arc::new(
            open_broker(on_dir.path())
                .with_group_commit(vtop_broker::group_commit::GroupCommitConfig {
                    max_delay: std::time::Duration::ZERO,
                    ..Default::default()
                })
                .unwrap(),
        );
        for (broker, expected) in [(off, 0.0), (on, 1.0)] {
            let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
            registry
                .register(Box::new(
                    BrokerCollector::new(broker, None, Vec::new()).unwrap(),
                ))
                .unwrap();
            let text = scrape(&registry);
            assert_eq!(
                sample(&text, "vtop_broker_group_commit_enabled"),
                Some(expected),
                "{text}"
            );
        }
    }

    /// Cardinality guard, mirroring the archive engine's contract test: an
    /// unbounded label would grow the TSDB without limit.
    #[test]
    fn every_node_label_is_from_a_bounded_set() {
        // "signal" (traces, metrics) labels the OpenTelemetry exporter's
        // own counters (#683); its "reason" is already here. "phase" has
        // three values, the produce path's (#752), and "operation" three, what
        // a replica's storage can refuse (#727). "plane" and "part" name a
        // node's TLS files, six planes with two files each, and "journal" the
        // two of a replica that have a limit (#727). "result" has three values,
        // what came of a renewed certificate (#727).
        const BOUNDED: [&str; 15] = [
            "role",
            "node_id",
            "state",
            "reason",
            "scope",
            "topic",
            "range",
            "follower",
            "signal",
            "phase",
            "operation",
            "plane",
            "part",
            "journal",
            "result",
        ];
        let observability = NodeObservability::new("data", "abc").unwrap();
        let report = RecoveryReport {
            records: 1,
            recovered_bytes: 1,
            truncated_bytes: 0,
            next_offset: 1,
        };
        observability
            .register(Box::new(
                SegmentRecoveryCollector::new(Some(&report)).unwrap(),
            ))
            .unwrap();
        // A leader's own series too, the produce phases among them.
        let dir = tempfile::tempdir().unwrap();
        observability
            .register(Box::new(
                BrokerCollector::new(Arc::new(open_broker(dir.path())), None, Vec::new()).unwrap(),
            ))
            .unwrap();
        let text = scrape(&observability.registry);
        let mut seen = std::collections::BTreeSet::new();
        for line in text.lines().filter(|l| !l.starts_with('#')) {
            if let (Some(a), Some(b)) = (line.find('{'), line.find('}')) {
                for pair in line[a + 1..b].split(',') {
                    if let Some((key, _)) = pair.split_once('=') {
                        seen.insert(key.trim().to_string());
                    }
                }
            }
        }
        let unexpected: Vec<_> = seen
            .iter()
            .filter(|k| !BOUNDED.contains(&k.as_str()) && !k.is_empty())
            .collect();
        assert!(
            unexpected.is_empty(),
            "labels {unexpected:?} are not in the bounded set {BOUNDED:?}"
        );
    }

    /// #732: the refusals of every capped listener, from every role in the
    /// process, are exported under one family with a bounded `plane` label,
    /// at 0 before any refusal.
    #[test]
    fn listener_connection_refusals_are_exported_by_plane() {
        use std::net::SocketAddr;
        use vtop_meta::transport::ConnectionLimit;
        let peer = Arc::new(ConnectionLimit::meta_peer(1));
        let admin = Arc::new(ConnectionLimit::meta_admin(1));
        let from: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let _held = peer.admit(from).unwrap();
        assert!(peer.admit(from).is_none());
        assert!(peer.admit(from).is_none());
        admin.idle_expired(from);
        // One NodeObservability, as a co-located process shares between its
        // metadata and data roles: each role adds its listeners, and nothing
        // registers a second collector (review: that refused the process).
        let observability = NodeObservability::new("colocated", "1").unwrap();
        observability.watch_connection_limit(peer);
        observability.watch_connection_limit(admin);
        observability.watch_connection_limit(Arc::new(ConnectionLimit::replica(1)));
        let text = scrape(&observability.registry);
        assert!(
            text.contains(
                r#"vtop_listener_connections_refused_total{plane="meta_peer",reason="handshake_timeout"} 0"#
            ),
            "{text}"
        );
        assert!(
            text.contains(r#"vtop_listener_connections_failed_total{plane="replica"} 0"#),
            "{text}"
        );
        assert!(
            text.contains(
                r#"vtop_listener_connections_refused_total{plane="meta_admin",reason="idle_timeout"} 1"#
            ),
            "{text}"
        );
        assert!(
            text.contains(
                r#"vtop_listener_connections_refused_total{plane="meta_peer",reason="capacity"} 2"#
            ),
            "{text}"
        );
        assert!(
            text.contains(
                r#"vtop_listener_connections_refused_total{plane="meta_admin",reason="capacity"} 0"#
            ),
            "{text}"
        );
        assert!(
            text.contains(
                r#"vtop_listener_connections_refused_total{plane="replica",reason="capacity"} 0"#
            ),
            "{text}"
        );
    }
}
