//! Run one live data-plane node for a single range.
//!
//! Mirrors the library harnesses exactly — `InProcessFollower` behind
//! `ReplicaPeerServer` for follower duty, `NetworkedReplicaSet` +
//! `LocalBroker` + `NativeServer` for leader duty — but as a real OS process
//! on a real disk, so chaos scripts can kill, freeze, and starve it.
//!
//! Honest scope note: there is no data-plane leader election. Killing the
//! leader validates durability and recovery (acked records survive a restart
//! of the same directory), not failover.

use crate::config::{
    check_plaintext_bound, check_plaintext_exposure, kafka_producer_id, refuse_group_commit_misuse,
    refuse_kafka_gateway_misuse, refuse_plaintext_promotion, PlaneTransport,
};
use crate::config::{DataNodeConfig, DataRole};
use crate::native_auth::PrincipalAuthorizer;
use crate::observe::{
    BrokerCollector, FollowerCollector, NodeObservability, SegmentRecoveryCollector,
    ServerCollector,
};
use crate::tls;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use uuid::Uuid;
use vtop_broker::inherited::{InheritedNews, InheritedWait, Rival};
use vtop_broker::lease_term::{LeaseStanding, LeaseTerm};
use vtop_broker::replication::{
    beside_the_runtime, ClusterCommittedOffset, FlowControlConfig, InProcessFollower,
    LeaderSegmentTransferHandler, NetworkFollowerConfig, NetworkedReplicaSet, ReplicaPeerHandler,
    ReplicaPeerServer, ReplicaSet,
};
use vtop_broker::{
    LocalBroker, MetaFencingEpoch, NativeServer, ProducerEpochJournal, ServerConfig,
};
use vtop_log::env::Env;
use vtop_log::{
    ActiveSegment, KeyRange, RangeLineage, RecoveryReport, SegmentConfig, SegmentDescriptor,
    SegmentSet, UnprovenRoll,
};
use vtop_meta::directory_lock;
use vtop_observe::certificates::Plane;
use vtop_protocol::RangeIdentity;

pub const MAX_FRAME_BYTES: u32 = 32 * 1024 * 1024;
pub const MAX_RECORDS: u32 = 65_536;
pub const WINDOW_BYTES: u64 = 32 * 1024 * 1024;

/// Recover a quiesced active segment, discard any tail beyond its durable
/// commit boundary, and publish the sealed bundle consumed by `vtopctl
/// segment verify`.
///
/// On a rolled range this is handed the TAIL's path — its predecessors are
/// already sealed and verify as-is. Recovery seeds the tail's inherited
/// producer frontier from its `.producers` sidecar, so sealing a rolled
/// tail needs nothing beyond what sealing the first segment ever did.
pub async fn seal_active(path: &Path) -> Result<(), String> {
    let data_dir = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let _lock = directory_lock::RANGE.take(data_dir).await?;
    let segment = ActiveSegment::recover(path).map_err(|error| error.to_string())?;
    let committed = segment.committed_offset();
    segment.seal().map_err(|error| error.to_string())?;
    vtop_meta::stdout_line!(
        "segment_sealed path={} committed_offset={committed}",
        path.with_extension("segment").display()
    );
    Ok(())
}

/// Build the lease client with every metadata node it may be redirected to.
///
/// `admin_endpoint` is asked first and the peers are where a redirect leads.
/// Both matter: a client with only the first cannot follow a redirect at all,
/// and a client that ignored the first would stop preferring the local
/// endpoint under co-location, where it is genuinely the cheapest hop.
/// The range's lease as the broker holds it, for the Kafka gateway's offset
/// store (#457 slice 2b): the fencing epoch while the lease is active, none
/// otherwise — one snapshot where the broker can give one, so an epoch from
/// before a grant is never paired with a lease bit from after it.
struct BrokerLeaseView(Arc<vtop_broker::LocalBroker>);

impl vtop_kafka::metadata_offsets::LeaseView for BrokerLeaseView {
    fn lease(&self) -> vtop_kafka::metadata_offsets::LeaseState {
        broker_lease(&self.0)
    }
}

/// Whether the Kafka gateway reads and appends for the range in this state.
fn gateway_serves(lease: vtop_kafka::LeaseState) -> bool {
    use vtop_kafka::LeaseState;
    !matches!(lease, LeaseState::Gone | LeaseState::Paused(_))
}

/// Why a leader whose lease was not renewed in time is not ready. The other
/// reasons are the probes' own. Asked beside the lease view, which a produce
/// holds for as long as its disk takes.
fn past_the_deadline(broker: &LocalBroker) -> Option<vtop_observe::Readiness> {
    let held = broker.held_fencing_epoch();
    let view = broker.meta_fencing_epoch();
    if view.published() != (held, true) {
        return None;
    }
    let why = match view.standing(held) {
        LeaseStanding::InTime => return None,
        LeaseStanding::NotKnownYet => "has not renewed its lease since it took the range up",
        LeaseStanding::Paused | LeaseStanding::Over => "did not renew its lease in time",
    };
    Some(vtop_observe::Readiness::not_ready(format!(
        "leading at epoch {held}, but this node {why}; it refuses until the lease is renewed"
    )))
}

/// The range's lease as `broker` holds it, for the Kafka gateway.
pub(crate) fn broker_lease(broker: &LocalBroker) -> vtop_kafka::LeaseState {
    use vtop_kafka::LeaseState;
    // Never waits on the broker's lock (review): a produce holds it
    // through its fsync, and an offset commit that blocked there would
    // park a runtime worker past its own ceiling. A view that cannot
    // answer now says so, and the commit is retryable.
    let view = broker.meta_fencing_epoch();
    let snapshot = view.try_snapshot();
    // The deadline comes first, also when the view is busy: "busy" means "go
    // on", and the append that holds it may be what outlasts the lease.
    let (epoch, live) = snapshot.unwrap_or_else(|| view.published());
    if live {
        match view.standing(epoch) {
            LeaseStanding::InTime => {}
            LeaseStanding::Paused => return LeaseState::Paused(epoch),
            LeaseStanding::NotKnownYet | LeaseStanding::Over => return LeaseState::Gone,
        }
    }
    match snapshot {
        Some((epoch, true)) => LeaseState::Held(epoch),
        Some((_, false)) => LeaseState::Gone,
        None => LeaseState::Unknown,
    }
}

/// Bind the Kafka gateway's listener and judge the address it resolved to
/// (#225): bound at startup, before the lease agent exists, so a port that
/// cannot be bound refuses startup before this node could hold a lease it
/// would never serve.
async fn bind_kafka_listener(
    kafka: &crate::config::KafkaGatewayConfig,
) -> Result<(TcpListener, std::net::SocketAddr), String> {
    let listener = TcpListener::bind(&kafka.listen)
        .await
        .map_err(|error| format!("bind kafka {}: {error}", kafka.listen))?;
    let bound = listener.local_addr().map_err(|error| error.to_string())?;
    // The address the bind RESOLVED to is judged too (review): a
    // hostname in `listen` passes the literal check and can land
    // off loopback, and a wildcard bound with nothing to advertise
    // would publish 0.0.0.0 to every client.
    if !kafka.any_interface && !bound.ip().is_loopback() {
        return Err(format!(
            "`kafka.listen: {}` resolved off loopback at {bound}: Kafka's protocol carries \
             no vtop identity, so this listener admits any peer that can reach it. Bind it \
             to 127.0.0.1, or spell out `kafka.any_interface: true`",
            kafka.listen
        ));
    }
    if bound.ip().is_unspecified() && !kafka.advertises_a_host(kafka.partition) {
        return Err(format!(
            "`kafka.listen: {}` bound every interface at {bound} and nothing says what \
             to advertise: set `kafka.advertised_host` to what clients dial, or name \
             this node's host in `kafka.partitions` or `kafka.brokers`",
            kafka.listen
        ));
    }
    Ok((listener, bound))
}

/// How the native bridge behind a gateway appends (#225): as the gateway's
/// own producer, at the durability the range can honour.
fn kafka_bridge_config(
    topic: String,
    producer_id: Uuid,
    replicated: bool,
) -> vtop_kafka::NativeBridgeConfig {
    vtop_kafka::NativeBridgeConfig {
        topic,
        producer_id,
        durability: if replicated {
            vtop_protocol::Durability::Quorum
        } else {
            vtop_protocol::Durability::LocalFsync
        },
        fetch_max_records: MAX_RECORDS,
        // What one append may carry (review): on a replicated range, what
        // the replica plane frames — a follower refuses a larger frame, and
        // from here that looks like a quorum that never arrives (#453);
        // standalone, the node's own session limits, so a stock client's
        // default batch is one append and all-or-nothing.
        max_append_records: if replicated {
            vtop_protocol::DEFAULT_MAX_RECORDS as usize
        } else {
            MAX_RECORDS as usize
        },
        max_append_bytes: if replicated {
            (vtop_protocol::DEFAULT_MAX_FRAME_BYTES / 2) as usize
        } else {
            (MAX_FRAME_BYTES / 2) as usize
        },
    }
}

/// What the gateway tells clients and how it bounds itself (#225, #457,
/// #751). One place decides what clients are told to dial, and the topology
/// or a candidate's own `kafka.brokers` entry wins there (review):
/// FindCoordinator answers from this field, and on a wildcard listener the
/// bound address is `0.0.0.0`, which on the client's own machine is the
/// client.
fn kafka_gateway_config(
    config: &DataNodeConfig,
    kafka: &crate::config::KafkaGatewayConfig,
    bound: std::net::SocketAddr,
) -> vtop_kafka::GatewayConfig {
    let (advertised_host, advertised_port) = crate::config::kafka_advertised_endpoint(kafka, bound);
    vtop_kafka::GatewayConfig {
        advertised_host,
        advertised_port,
        node_id: kafka.node_id,
        partition: kafka.partition,
        partitions: kafka
            .partitions
            .iter()
            .map(|peer| vtop_kafka::PartitionLeader {
                index: peer.partition,
                node_id: peer.node_id,
                host: peer.host.clone(),
                port: i32::from(peer.port),
            })
            .collect(),
        brokers: kafka
            .brokers
            .iter()
            .map(|broker| vtop_kafka::KafkaBroker {
                node_id: broker.node_id,
                host: broker.host.clone(),
                port: i32::from(broker.port),
            })
            .collect(),
        cluster_id: Some(config.cluster_id.to_string()),
        max_fetch_wait: Duration::from_millis(kafka.max_fetch_wait_ms),
        max_in_flight_produce: kafka.max_in_flight_produce,
        ..vtop_kafka::GatewayConfig::default()
    }
}

/// How long a node joins its gateway's `serve` for at shutdown: longer than
/// every wait inside it (review). Its drain reports at `drain_timeout` and
/// gives up only past the bridge ceilings, so the handle is never dropped
/// while a session can still be inside a bridge call.
fn kafka_drain_budget(gateway: &vtop_kafka::GatewayConfig) -> Duration {
    gateway.drain_timeout
        + gateway.max_produce_wait
        + gateway.max_fetch_wait
        + gateway.max_offset_wait
        + Duration::from_secs(1)
}

/// What this node holds metadata against, in whatever role, and the gauge that says
/// that metadata is behind it.
fn own_epochs(
    config: &DataNodeConfig,
    view: Arc<dyn crate::lease_agent::CandidateLocalView>,
    observability: &NodeObservability,
    range: &RangeIdentity,
) -> Result<crate::lease_agent::OwnEpochs, String> {
    let shown = Arc::new(crate::lease_agent::MetadataBehind::default());
    let collector = crate::observe::MetadataBehindCollector::new(Arc::clone(&shown), range)?;
    observability.register(Box::new(collector))?;
    Ok(crate::lease_agent::OwnEpochs::new(
        config.node_uuid,
        view,
        config.fencing_epoch,
        shown,
    ))
}

/// The agent for the lease of this node's range, in whatever role.
fn lease_agent(
    config: &DataNodeConfig,
    lease: &crate::config::LeaseConfig,
    publisher: Arc<dyn crate::lease_agent::LeasePublisher>,
    probe: Option<Arc<dyn crate::lease_agent::QuorumProbe>>,
) -> Result<crate::lease_agent::LeaseAgent, String> {
    crate::lease_agent::LeaseAgent::new(
        lease_admin_client(lease)?,
        crate::lease_agent::LeaseAgentConfig {
            lease_duration: Duration::from_millis(lease.lease_duration_ms),
            renew_interval: Duration::from_millis(lease.renew_interval_ms),
            poll_interval: Duration::from_millis(lease.poll_interval_ms),
        },
        config.node_uuid,
        lease.topic_uuid,
        config.range.range_id,
        publisher,
        probe,
    )
}

fn lease_admin_client(
    lease: &crate::config::LeaseConfig,
) -> Result<vtop_meta::AdminClient, String> {
    let mut candidates = vec![vtop_meta::AdminCandidate {
        // The configured endpoint's node id is not stated, and is not needed:
        // it is tried first regardless. A redirect naming it will match a peer
        // entry if one is configured for the same node.
        node_id: None,
        endpoint: vtop_meta::resolve_endpoint(&lease.admin_endpoint)
            .map_err(|error| error.to_string())?,
        host: name_source(&lease.admin_endpoint),
        server_name: lease.server_name.clone(),
        // TLS remains the only mode this path builds. Slice 1 of #294 makes the
        // admin transport CAPABLE of plaintext; wiring a node's lease client to
        // choose it belongs with the config surface, not here.
        plaintext: !lease.transport.is_tls(),
    }];
    // THE PEERS MAY NOT EXIST YET; THIS NODE'S OWN ENDPOINT MUST (#367). The
    // configured endpoint above stays strict — a node that cannot resolve the
    // metadata address it was given has been misconfigured, and saying so at
    // startup is the kindest moment. A redirect target is different: in a
    // group created all at once, some of these names have not been published,
    // and refusing to start over a neighbour that is still being scheduled
    // makes a startup race look like a broken node.
    //
    // A candidate that never resolves is simply one the walk cannot reach,
    // which the walk already handles — and now handles quickly, since each
    // candidate has its own deadline.
    for peer in &lease.admin_peers {
        candidates.push(vtop_meta::AdminCandidate {
            node_id: Some(vtop_meta::MetaNodeId(peer.node_id)),
            endpoint: first_address_of(&peer.endpoint)?,
            host: name_source(&peer.endpoint),
            server_name: if peer.server_name.is_empty() {
                lease.server_name.clone()
            } else {
                peer.server_name.clone()
            },
            plaintext: !peer.transport_or(lease.transport).is_tls(),
        });
    }
    // Dialed the way each candidate listens (#294): TLS material is carried
    // when ANY of them needs it (review) — a tier migrated one node at a time
    // is mixed for the duration, and the leader may be on either side.
    if lease.needs_tls() {
        vtop_meta::AdminClient::with_candidates(
            tls::meta_material(Plane::LeaseAdmin, lease.tls_paths()?)?,
            candidates,
        )
    } else {
        vtop_meta::AdminClient::plaintext(candidates)
    }
    .map(|client| {
        let ms = Duration::from_millis;
        client
            .paced(vtop_meta::transport::VoterPace::of_lease(
                ms(lease.lease_duration_ms),
                ms(lease.renew_interval_ms),
                ms(lease.poll_interval_ms),
            ))
            .on_voter_change(crate::meta_voters::reporting())
    })
    .map_err(|error| error.to_string())
}

/// The catalog Metadata advertises (#458): each Kafka name to the backend
/// that answers it, and the receipt logs a cutover OffsetFetch must read.
/// Today's empty `kafka.topics` never reaches here.
struct BuiltKafkaTopics {
    map: vtop_kafka::TopicMap,
    cutovers: Vec<(String, Arc<vtop_kafka::ReceiptLog>)>,
}

fn kafka_topic_map(
    native: Arc<dyn vtop_kafka::Bridge>,
    native_topic: &str,
    kafka: &crate::config::KafkaGatewayConfig,
) -> Result<BuiltKafkaTopics, String> {
    let mut bindings = Vec::with_capacity(kafka.topics.len());
    let mut cutovers = Vec::new();
    for route in &kafka.topics {
        let remote_topic = route
            .remote_topic
            .clone()
            .unwrap_or_else(|| route.name.clone());
        let remote = || -> Result<Arc<dyn vtop_kafka::Bridge>, String> {
            Ok(
                Arc::new(vtop_kafka::RemoteBridge::new(vtop_kafka::RemoteConfig {
                    bootstrap: route.brokers.clone(),
                    topics: vec![remote_topic.clone()],
                    timeout: Duration::from_secs(10),
                })?) as Arc<dyn vtop_kafka::Bridge>,
            )
        };
        let receipts = |route: &crate::config::KafkaTopicRoute| -> Result<Arc<vtop_kafka::ReceiptLog>, String> {
            match route.receipts.as_deref() {
                Some(path) => vtop_kafka::ReceiptLog::create(path)
                    .map_err(|error| format!("kafka receipts {path}: {error}")),
                None => Ok(vtop_kafka::ReceiptLog::memory()),
            }
        };
        let binding = match route.backend.as_str() {
            "native" => {
                if route.cutover {
                    cutovers.push((route.name.clone(), receipts(route)?));
                }
                vtop_kafka::TopicBinding {
                    name: route.name.clone(),
                    backend: Arc::clone(&native),
                    backend_topic: native_topic.to_owned(),
                }
            }
            "kafka" => vtop_kafka::TopicBinding {
                name: route.name.clone(),
                backend: remote()?,
                backend_topic: remote_topic,
            },
            "dual" | "shadow" => {
                let read = match (route.backend.as_str(), route.read.as_deref()) {
                    ("shadow", None) | (_, Some("compare")) => vtop_kafka::DualRead::Compare,
                    (_, Some("kafka")) => vtop_kafka::DualRead::Shadow,
                    _ => vtop_kafka::DualRead::Primary,
                };
                let log = receipts(route)?;
                if route.cutover {
                    cutovers.push((route.name.clone(), Arc::clone(&log)));
                }
                let dual = vtop_kafka::DualBridge::new(
                    route.name.clone(),
                    Arc::clone(&native),
                    native_topic.to_owned(),
                    remote()?,
                    remote_topic,
                    read,
                    log,
                );
                vtop_kafka::TopicBinding {
                    name: route.name.clone(),
                    backend: Arc::new(dual),
                    backend_topic: route.name.clone(),
                }
            }
            other => {
                return Err(format!(
                    "kafka topic {:?}: backend {other:?} is not native, kafka, dual or shadow",
                    route.name
                ));
            }
        };
        bindings.push(binding);
    }
    Ok(BuiltKafkaTopics {
        map: vtop_kafka::TopicMap::routed(bindings)?,
        cutovers,
    })
}

/// Open the range through the startup catalog on every restart; create its
/// first segment on first start.
///
/// Opening through the catalog (#270) is what picks up a rolled range —
/// sealed segments plus the tail, read as one — instead of a single
/// hardcoded filename. It is also where a quarantined bundle refuses
/// startup with its reason named: a node must never silently serve
/// whichever subset of an ambiguous directory still looks healthy.
///
/// When a range rolls to a new segment. Passed rather than read from a
/// constant so a deployment can choose it: only SEALED segments transfer, so a
/// node that never rolls is one where `vtopctl node repair` has nothing to move
/// and a lost replica has no road back.
#[derive(Clone, Copy, Debug)]
pub struct SegmentRoll {
    pub max_bytes: u64,
    pub max_records: u64,
    /// Carried with the roll bounds because the engine refuses a segment
    /// smaller than a group: setting one without the other does not start.
    pub max_group_bytes: u64,
    pub max_record_bytes: u32,
}

/// A pre-#270 directory holding only the legacy single `range.active`
/// opens the same way, as a set of one — discovery keys segments by their
/// contents, not their stems — so no migration step exists to get wrong.
/// New ranges take offset-based stems (`range-<base>.active`), the naming
/// rolling itself produces.
/// What a NEW range is created as (#240): the on-disk format, and — for
/// v2, whose descriptor records its creator — the identity doing the
/// creating. Creation-time only: an existing range keeps the format its
/// tail already has, exactly as it keeps its roll thresholds.
#[derive(Clone, Copy, Debug)]
struct RangeCreation {
    format: crate::config::SegmentFormatConfig,
    node_uuid: Uuid,
    fencing_epoch: u64,
}

impl RangeCreation {
    fn from_config(config: &DataNodeConfig) -> Self {
        Self {
            format: config.segment_format,
            node_uuid: config.node_uuid,
            fencing_epoch: config.fencing_epoch,
        }
    }
}

/// The cluster high-water mark a LEADER build starts from (#240, #402): the
/// highest quorum mark this replica durably observed while following, read
/// back from the committed-floor sidecar it kept then. A promotion
/// publishes nothing until its own epoch's marker is proven, so this seed
/// is what fetch serves and what metrics show in the meantime — seeded at
/// zero, a failover exposed a mark below one the old leader had already
/// published, for as long as the marker took (review). Seeded from the
/// floor it serves only what a quorum once proved, and the cell only ever
/// moves up from there. A replica that never observed a mark — freshly
/// repaired, #402's stated residual — still starts at zero, because a floor
/// nobody recorded cannot be invented.
fn leader_cluster_cell(data_dir: &Path) -> Result<ClusterCommittedOffset, String> {
    let floor = committed_floor(&Env::real(), data_dir)?.floor();
    Ok(ClusterCommittedOffset::new(floor))
}

/// The file a replica keeps the mark in, as a follower and, when it stops, as
/// a leader (#727).
fn committed_floor(
    env: &Env,
    data_dir: &Path,
) -> Result<vtop_broker::committed_floor::CommittedFloorFile, String> {
    let path = data_dir.join("committed-floor");
    vtop_broker::committed_floor::CommittedFloorFile::open_in(env, path).map_err(|error| {
        format!(
            "{error}. This file says up to which offset this replica held acknowledged records, \
             and the range is not opened without it. Start the node again. If the file still \
             cannot be read, look at the disk"
        )
    })
}

/// Let `follower` keep its mark in `file`, and write it as soon as it moves, so
/// that an append does not wait for that sync after its own (#596).
fn keep_the_floor(
    follower: &InProcessFollower,
    file: vtop_broker::committed_floor::CommittedFloorFile,
    range_id: Uuid,
) {
    follower.set_committed_floor(file);
    if let Err(problem) = follower.write_floor_early() {
        tracing::warn!(
            range = %range_id,
            "this follower could not start the thread that stores its committed mark: \
             {problem}. Nothing is at risk: each append stores the mark itself, which makes its \
             acknowledgement one disk sync slower. Look at the limit of threads of this process \
             and start the node again"
        );
    }
}

/// The broker-side name of the format a set's tail is in.
fn format_of(set: &SegmentSet) -> vtop_broker::SegmentFormat {
    if set.active().format_version() == vtop_log::FORMAT_VERSION_V2 {
        vtop_broker::SegmentFormat::V2
    } else {
        vtop_broker::SegmentFormat::V1
    }
}

/// Files this node writes in the data directory only once its range has
/// opened. None can exist beside a first segment that was never finished.
const OPENED_RANGE_FILES: [&str; 4] = [
    "epochs",
    "committed-floor",
    "fencing-epochs",
    "fencing-epochs.broken",
];

/// The first of `names` that `data_dir` holds. A file that cannot be looked
/// up is an error, never an absent one.
fn first_present(env: &Env, data_dir: &Path, names: &[&str]) -> Result<Option<PathBuf>, String> {
    for name in names {
        let path = data_dir.join(name);
        if env
            .storage
            .exists(&path)
            .map_err(|error| format!("{}: {error}", path.display()))?
        {
            return Ok(Some(path));
        }
    }
    Ok(None)
}

/// Refuse a directory that `vtopctl node repair` began to fill and copied
/// nothing into, because the leader could not be reached, say. An empty range
/// created there would vote as a replica that never held a record, and a
/// second repair would find it and take the first for finished (#727).
///
/// Only for a directory without a finished segment: a repair that finished
/// leaves the same files beside the segments it copied.
fn refuse_an_unfinished_repair(env: &Env, data_dir: &Path) -> Result<(), String> {
    let repair_files = [vtop_log::REPAIR_OWNER_MARKER, vtop_log::REPAIR_LOCK_FILE];
    match first_present(env, data_dir, &repair_files)? {
        None => Ok(()),
        Some(left) => Err(format!(
            "{} shows that `vtopctl node repair` began to fill this directory, and no segment was \
             copied into it. The node does not start: with no records it can help elect a leader \
             that lacks acknowledged ones. Run the same repair again, with the same --into and \
             with --seal-tail; it goes on where it stopped",
            left.display()
        )),
    }
}

/// The first segment this configuration creates for a range that has none.
pub(crate) enum FirstSegment {
    V1(SegmentDescriptor, SegmentConfig),
    V2(vtop_log::SegmentDescriptorV2, vtop_log::SegmentConfigV2),
}

impl FirstSegment {
    fn new(
        segment_id: Uuid,
        range: &RangeIdentity,
        roll: SegmentRoll,
        creation: RangeCreation,
    ) -> Self {
        let lineage = RangeLineage {
            range_id: range.range_id,
            generation: range.range_generation,
            key_range: KeyRange::full(),
            parents: Vec::new(),
        };
        match creation.format {
            crate::config::SegmentFormatConfig::V1 => Self::V1(
                SegmentDescriptor {
                    segment_id,
                    topic: range.topic.clone(),
                    topic_epoch: range.topic_epoch,
                    lineage,
                    base_offset: 0,
                },
                SegmentConfig {
                    max_segment_bytes: roll.max_bytes,
                    max_segment_records: roll.max_records,
                    max_group_bytes: roll.max_group_bytes,
                    max_record_bytes: roll.max_record_bytes,
                    ..SegmentConfig::default()
                },
            ),
            crate::config::SegmentFormatConfig::V2 => Self::V2(
                vtop_log::SegmentDescriptorV2 {
                    segment_id,
                    topic: range.topic.clone(),
                    topic_epoch: range.topic_epoch,
                    lineage,
                    base_offset: 0,
                    segment_generation: 0,
                    creation_node_id: creation.node_uuid,
                    creation_fencing_epoch: creation.fencing_epoch,
                },
                vtop_log::SegmentConfigV2 {
                    max_segment_bytes: roll.max_bytes,
                    max_segment_records: roll.max_records,
                    max_group_bytes: roll.max_group_bytes,
                    max_record_bytes: roll.max_record_bytes,
                    ..vtop_log::SegmentConfigV2::default()
                },
            ),
        }
    }

    /// Finish what an interrupted first start left of this segment (#727).
    ///
    /// Not attempted beside a file that only an opened range writes: the range
    /// was served from here once, so a missing commit boundary is a loss to
    /// report, not a creation to finish.
    ///
    /// Returns why such a segment was left as found, for the refusal that
    /// opening the range then ends in.
    fn finish_creation(
        &self,
        env: &Env,
        data_dir: &Path,
        range: &RangeIdentity,
    ) -> Result<Option<String>, String> {
        let base_offset = match self {
            Self::V1(descriptor, _) => descriptor.base_offset,
            Self::V2(descriptor, _) => descriptor.base_offset,
        };
        let Some(segment) = SegmentSet::unfinished_first_segment_in(env, data_dir, base_offset)
            .map_err(|error| error.to_string())?
        else {
            return Ok(None);
        };
        let segment = segment.display();
        if let Some(evidence) = first_present(env, data_dir, &OPENED_RANGE_FILES)? {
            return Ok(Some(format!(
                "{segment} has no commit boundary, but {} shows that this range was opened \
                 before, so records may be missing and nothing was changed. \
                 {REBUILD_FROM_THE_LEADER}",
                evidence.display()
            )));
        }
        refuse_an_unfinished_repair(env, data_dir)?;
        let found = match self {
            Self::V1(descriptor, config) => {
                SegmentSet::finish_creation_in(env, data_dir, descriptor, *config)
            }
            Self::V2(descriptor, config) => {
                SegmentSet::finish_creation_v2_in(env, data_dir, descriptor, *config)
            }
        }
        .map_err(|error| error.to_string())?;
        let range = range_target(range);
        match found {
            vtop_log::UnfinishedCreation::NotFound => {}
            vtop_log::UnfinishedCreation::Unexplained => {
                return Ok(Some(format!(
                    "{segment} has no commit boundary and is not what an interrupted first start \
                     with this configuration leaves, so nothing was changed. If that first start \
                     used other settings (segment_id, segment_format, node_uuid, fencing_epoch or \
                     a max_* segment limit), restore them and start again to let it finish"
                )));
            }
            vtop_log::UnfinishedCreation::Discarded { header_bytes } => vtop_meta::stdout_line!(
                "first_segment_unfinished action=recreate range={range} segment={segment} \
                 header_bytes={header_bytes} \
                 note=\"an earlier start stopped while writing the header of the range's first \
                 segment; no record was ever stored in it, so it is created again\""
            ),
            vtop_log::UnfinishedCreation::Completed => vtop_meta::stdout_line!(
                "first_segment_unfinished action=complete range={range} segment={segment} \
                 note=\"an earlier start stopped before publishing the commit boundary of the \
                 range's first segment; no record was ever stored in it, so it opens empty\""
            ),
        }
        Ok(None)
    }

    fn create(self, env: &Env, data_dir: &Path) -> vtop_log::VtopLogResult<SegmentSet> {
        match self {
            Self::V1(descriptor, config) => {
                SegmentSet::create_in(env, data_dir, descriptor, config)
            }
            Self::V2(descriptor, config) => {
                SegmentSet::create_v2_in(env, data_dir, descriptor, config)
            }
        }
    }
}

/// What to do about a replica that lost records it may have acknowledged. The
/// source must be the leader and the tail must be sealed: only then does the
/// rebuilt log reach at least as far as anything this replica acknowledged.
const REBUILD_FROM_THE_LEADER: &str =
    "The node does not start, because a replica that has forgotten records can help elect a leader \
     that lacks them. Do not start it on an empty directory either. While the range has a leader, \
     rebuild this replica from it into a new, empty directory with `vtopctl node repair \
     --seal-tail`; see \"A data node refuses to start because records are missing\" in \
     docs/PRODUCTION_HA.md";

/// Refuse a log that ends below the mark this replica recorded (#727).
///
/// `committed-floor` is never ahead of the log it describes. A value is written
/// only after it was clamped to what this replica had synced, and
/// `truncate_to`, the one way records leave the end of the log, stops at the
/// same mark, on a follower and on a leader. Recovery keeps everything up to
/// the commit boundary. So a shorter log has lost records that a quorum
/// acknowledged, whatever the reason.
fn refuse_a_log_below_its_floor(
    env: &Env,
    data_dir: &Path,
    set: &SegmentSet,
) -> Result<(), String> {
    let floor = committed_floor(env, data_dir)?.floor();
    let end = set.next_offset();
    if floor <= end {
        return Ok(());
    }
    Err(format!(
        "the log in {} ends at offset {end}, but {} shows that this replica held acknowledged \
         records up to offset {floor}, so records are missing. {REBUILD_FROM_THE_LEADER}",
        data_dir.display(),
        data_dir.join("committed-floor").display()
    ))
}

/// Open a range whose newest segment is sealed with nothing after it (#727).
///
/// The marker a roll leaves while it is under way proves that a crash did
/// this, and the roll is finished. Deleting the newest segment's files leaves
/// the same directory without the marker, or with one of another roll, and that
/// stays refused.
fn finish_interrupted_roll(
    env: &Env,
    data_dir: &Path,
    range: &RangeIdentity,
    error: &vtop_log::LogError,
) -> Result<SegmentSet, String> {
    let set = SegmentSet::finish_interrupted_roll_in(env, data_dir)
        .map_err(|problem| format!("{error}, and finishing the roll failed: {problem}"))?
        .map_err(|unproven| {
            let marker = data_dir.join("range.roll-intent");
            let marker = marker.display();
            let why = match unproven {
                UnprovenRoll::NoMarker => format!(
                    "There is no {marker}, which a crash in the middle of a roll leaves, so \
                     nothing shows that a crash caused this"
                ),
                UnprovenRoll::UnreadableMarker => format!(
                    "{marker} is there, but it is damaged or from a newer release, so it does not \
                     show that a crash caused this"
                ),
                UnprovenRoll::MarkerOfAnotherRoll => format!(
                    "{marker} is there, but it is from another roll: it does not name the segment \
                     this log ends with, or not the offset where that segment ends. So it does \
                     not show that a crash caused this"
                ),
            };
            format!(
                "{error}. {why}, and the newest segment's files may have been deleted, and their \
                 records with them. (A crash in the middle of a roll under an older release \
                 leaves the same.) {REBUILD_FROM_THE_LEADER}"
            )
        })?;
    vtop_meta::stdout_line!(
        "interrupted_roll_finished range={} next_offset={} note=\"an earlier run stopped after it \
         sealed a segment and before it created the next; the next one is created now, and no \
         record is missing\"",
        range_target(range),
        set.next_offset()
    );
    Ok(set)
}

/// Open the range `data_dir` holds, or create its first segment when it holds
/// none. True when the range was created.
pub(crate) fn open_segments(
    env: &Env,
    data_dir: &Path,
    first_segment: FirstSegment,
    range: &RangeIdentity,
) -> Result<(SegmentSet, bool), String> {
    let left_unfinished = first_segment.finish_creation(env, data_dir, range)?;
    let opened = match SegmentSet::open_in(env, data_dir) {
        Err(error @ vtop_log::LogError::TailSealedWithoutSuccessor { .. }) => {
            Some(finish_interrupted_roll(env, data_dir, range, &error)?)
        }
        opened => opened.map_err(|error| match &left_unfinished {
            Some(reason) => format!("{error}. {reason}"),
            // Files that do not belong together, or a gap between segments.
            None if matches!(error, vtop_log::LogError::InvalidDescriptor(_)) => format!(
                "{error}. If segment files were deleted here, their records are gone, and \
                 deleting what is left of those segments would only hide that. \
                 {REBUILD_FROM_THE_LEADER}"
            ),
            None => error.to_string(),
        })?,
    };
    if let Some(set) = opened {
        refuse_a_log_below_its_floor(env, data_dir, &set)?;
        return Ok((set, false));
    }
    // The first segment is durable before any of these files is created, and
    // nothing removes a range's last segment, so finding one of them alone
    // means that segments were lost. An empty range in their place would be
    // counted in elections as a replica that never held a record.
    if let Some(evidence) = first_present(env, data_dir, &OPENED_RANGE_FILES)? {
        return Err(format!(
            "{} holds no segment files, but {} shows that this range was opened here before, so \
             records are missing. {REBUILD_FROM_THE_LEADER}",
            data_dir.display(),
            evidence.display()
        ));
    }
    refuse_an_unfinished_repair(env, data_dir)?;
    let set = first_segment
        .create(env, data_dir)
        .map_err(|error| error.to_string())?;
    Ok((set, true))
}

fn open_range(
    data_dir: &Path,
    segment_id: Uuid,
    range: &RangeIdentity,
    roll: SegmentRoll,
    creation: RangeCreation,
) -> Result<(SegmentSet, Option<RecoveryReport>), String> {
    let first_segment = FirstSegment::new(segment_id, range, roll, creation);
    let large = open_report::begin(data_dir, range);
    let (mut set, created) = open_segments(&Env::real(), data_dir, first_segment, range)?;
    // Clients wait for this log's commits, as the leader's and as a follower's.
    set.sync_marker_beside_records();
    if let Some(large) = large {
        large.done();
    }
    if !created {
        // The tail is the only segment recovery had judgement calls to make
        // about; sealed segments either validate or quarantine.
        let report = set.active().recovery_report().clone();
        vtop_meta::stdout_line!("segment_recovered report={report:?}");
        // An existing range runs the limits in its tail's HEADER; the YAML
        // only ever applies at creation. Said out loud when they disagree,
        // with the remedy — otherwise an operator who edited the config
        // watches nothing change and has no line telling them why (#314).
        let (record, group, bytes, records) = match set.active().config_v2() {
            Some(config) => (
                config.max_record_bytes,
                config.max_group_bytes,
                config.max_segment_bytes,
                config.max_segment_records,
            ),
            None => {
                let config = set.active().config();
                (
                    config.max_record_bytes,
                    config.max_group_bytes,
                    config.max_segment_bytes,
                    config.max_segment_records,
                )
            }
        };
        if (record, group, bytes, records)
            != (
                roll.max_record_bytes,
                roll.max_group_bytes,
                roll.max_bytes,
                roll.max_records,
            )
        {
            vtop_meta::stdout_line!(
                "roll_thresholds_differ configured=({},{},{},{}) header=({record},{group},{bytes},{records}) \
                 note=\"an existing range runs its header's limits; change them with vtopctl node \
                 reconfigure-range\"",
                roll.max_record_bytes, roll.max_group_bytes, roll.max_bytes, roll.max_records,
            );
        }
        return Ok((set, Some(report)));
    }
    vtop_meta::stdout_line!("range_created format=v{}", set.active().format_version());
    Ok((set, None))
}

/// Serves the replica-status RPC on a leader, and refuses everything else
/// (#224).
///
/// A leader is a replica of its own range, so `vtopctl node status` must be
/// able to ask it where the range's commit boundary actually is — without it,
/// follower lag can only be measured against the furthest-ahead follower, which
/// is a strictly weaker answer than measuring against the leader.
///
/// It is emphatically not a follower, though. Accepting an append here would
/// let another process replicate into a range this one still leads, so every
/// write path refuses rather than being left unimplemented and drifting into
/// working by accident.
struct LeaderStatusReplica {
    broker: Arc<LocalBroker>,
    node_id: Uuid,
    /// SEALED-SEGMENT TRANSFER, delegated (#270/#301).
    ///
    /// Nothing installed this handler, so every leader answered "this peer
    /// does not serve sealed-segment transfer" and `vtopctl node repair` could
    /// not work against any real cluster. The transfer plane, its client, its
    /// CLI and its tests all existed; the one line that put the server on a
    /// running node did not, and the tests wired it up themselves so nothing
    /// noticed.
    ///
    /// Delegated rather than substituted: this handler also answers
    /// `epoch_history`, which the transfer handler does not, and a leader must
    /// keep doing both.
    transfer: LeaderSegmentTransferHandler,
    /// Who may pull sealed segments from this leader.
    ///
    /// Its own followers, plus whatever `transfer_peers` names. A replacement
    /// replica is in the second set and not the first: it is being repaired
    /// because it is not a follower yet.
    transfer_allowed: std::collections::BTreeSet<Uuid>,
    /// Whether a peer's UUID comes from a certificate the replica plane
    /// verified (TLS) or only from its declaration (plaintext), for the
    /// transfer's audit record (#694).
    peer_verified: bool,
}

impl ReplicaPeerHandler for LeaderStatusReplica {
    fn node_id(&self) -> Uuid {
        self.node_id
    }

    fn apply_append(
        &self,
        _peer: Option<Uuid>,
        _request: &vtop_protocol::ReplicaAppendRequest,
    ) -> Result<vtop_protocol::ReplicaAppendResponse, (vtop_protocol::ErrorCode, String)> {
        Err(self.refuse_write())
    }

    fn apply_append_batch(
        &self,
        _peer: Option<Uuid>,
        _requests: &[vtop_protocol::ReplicaAppendRequest],
    ) -> Result<vtop_protocol::ReplicaAppendResponse, (vtop_protocol::ErrorCode, String)> {
        Err(self.refuse_write())
    }

    fn observe_hwm(
        &self,
        _peer: Option<Uuid>,
        _update: &vtop_protocol::CommittedHwmUpdate,
    ) -> Result<(), (vtop_protocol::ErrorCode, String)> {
        Err(self.refuse_write())
    }

    fn status(
        &self,
        range: &RangeIdentity,
    ) -> Result<vtop_protocol::ReplicaStatusResponse, (vtop_protocol::ErrorCode, String)> {
        if range != self.broker.range() {
            return Err((
                vtop_protocol::ErrorCode::WrongRange,
                "replica status range identity does not match this leader".to_owned(),
            ));
        }
        let (local_committed_offset, next_offset) = self.broker.local_offsets();
        Ok(vtop_protocol::ReplicaStatusResponse {
            local_committed_offset,
            next_offset,
        })
    }

    /// A leader is a replica of its own range, so it must be able to vouch for
    /// its own epoch history too — a promotion that could only read followers
    /// would be reconciling against a strict subset of the range's lineage.
    fn epoch_history(
        &self,
        range: &RangeIdentity,
    ) -> Result<Vec<vtop_protocol::ReplicaEpochStart>, (vtop_protocol::ErrorCode, String)> {
        self.known_epochs(range).map(|known| known.epoch_starts)
    }

    fn known_epochs(
        &self,
        range: &RangeIdentity,
    ) -> Result<vtop_broker::replication::ReplicaEpochs, (vtop_protocol::ErrorCode, String)> {
        if range != self.broker.range() {
            return Err((
                vtop_protocol::ErrorCode::WrongRange,
                "epoch history range identity does not match this leader".to_owned(),
            ));
        }
        Ok(self.broker.known_epochs().into())
    }

    // INSIDE THE TRAIT IMPL, deliberately noted: these first landed in an
    // inherent `impl` block, where they compiled cleanly, shadowed nothing,
    // and left the trait's refusing defaults in place — so the leader went on
    // answering "this peer does not serve sealed-segment transfer" while the
    // code that was supposed to fix it sat right there.
    fn list_sealed_segments(
        &self,
        peer: Uuid,
        range: &vtop_protocol::RangeIdentity,
        fencing_epoch: u64,
    ) -> Result<Vec<vtop_protocol::SealedSegmentEntry>, (vtop_protocol::ErrorCode, String)> {
        // The listing starts a transfer: audited granted or refused (#694).
        self.audited_authorization(peer, "list_sealed_segments", Some(range), true)?;
        self.transfer
            .list_sealed_segments(peer, range, fencing_epoch)
    }

    fn fetch_segment_chunk(
        &self,
        peer: Uuid,
        request: &vtop_protocol::FetchSegmentChunkRequest,
    ) -> Result<vtop_protocol::FetchSegmentChunkResponse, (vtop_protocol::ErrorCode, String)> {
        // CHECKED ON EVERY CHUNK, not only on the listing. A listing and a
        // fetch are separate requests on a connection that may be reused, and
        // authorizing only the cheap one would leave the expensive one — the
        // one that actually moves bytes — open.
        // Audited when refused only: a granted chunk is one of many in a
        // transfer whose listing was audited.
        self.audited_authorization(peer, "fetch_segment_chunk", None, false)?;
        self.transfer.fetch_segment_chunk(peer, request)
    }

    fn seal_tail(
        &self,
        peer: Uuid,
        range: &vtop_protocol::RangeIdentity,
        fencing_epoch: u64,
    ) -> Result<vtop_protocol::SealTailResponse, (vtop_protocol::ErrorCode, String)> {
        // The transfer allowlist gates the seal too: sealing exists FOR the
        // transfer, and a peer that may not pull the bytes has no business
        // reshaping the leader's segments to prepare for a pull it will be
        // refused.
        self.audited_authorization(peer, "seal_tail", Some(range), false)?;
        // Sealing changes the leader's segments: its outcome is audited.
        let sealed = self.transfer.seal_tail(peer, range, fencing_epoch);
        crate::audit::transfer(
            self.node_id,
            peer,
            self.peer_verified,
            "seal_tail",
            Some(range_target(range)),
            match &sealed {
                Ok(_) => vtop_observe::audit::Outcome::Success,
                Err(_) => vtop_observe::audit::Outcome::Failure,
            },
            sealed.as_ref().err().map(|(_, message)| message.as_str()),
        );
        sealed
    }
}

fn range_target(range: &vtop_protocol::RangeIdentity) -> String {
    format!("{}/{}", range.topic, range.range_id)
}

impl LeaderStatusReplica {
    /// [`Self::authorize_transfer`], with its audit record (#694): every
    /// refusal, and a grant when `audit_grant`.
    fn audited_authorization(
        &self,
        peer: Uuid,
        request: &str,
        range: Option<&vtop_protocol::RangeIdentity>,
        audit_grant: bool,
    ) -> Result<(), (vtop_protocol::ErrorCode, String)> {
        let decision = self.authorize_transfer(peer);
        if decision.is_err() || audit_grant {
            crate::audit::transfer(
                self.node_id,
                peer,
                self.peer_verified,
                request,
                range.map(range_target),
                if decision.is_ok() {
                    vtop_observe::audit::Outcome::Success
                } else {
                    vtop_observe::audit::Outcome::Refused
                },
                decision.as_ref().err().map(|(_, message)| message.as_str()),
            );
        }
        decision
    }

    /// Refuse a sealed-segment transfer to a peer that is neither a follower
    /// nor a named repair destination.
    fn authorize_transfer(&self, peer: Uuid) -> Result<(), (vtop_protocol::ErrorCode, String)> {
        if self.transfer_allowed.contains(&peer) {
            return Ok(());
        }
        Err((
            vtop_protocol::ErrorCode::InvalidRequest,
            format!(
                "{peer} is not authorized to pull sealed segments from this leader. A transfer \
                 hands over a whole range's bytes, so it is limited to this leader's followers \
                 and to the node UUIDs named in `transfer_peers`. Add the replacement replica \
                 there for the duration of its repair."
            ),
        ))
    }

    fn refuse_write(&self) -> (vtop_protocol::ErrorCode, String) {
        (
            vtop_protocol::ErrorCode::Fenced,
            "this node leads the range and does not accept replication appends".to_owned(),
        )
    }
}

/// What is wrong with the certificate this node shows on the replica plane, if
/// it does not name `node` (R8). Said at start: until this node leads, nothing
/// else says that its followers will refuse its writes. A certificate that does
/// not load is refused where the plane opens.
fn foreign_replica_certificate(paths: &crate::config::TlsPaths, node: Uuid) -> Option<String> {
    let chain = tls::replica_material(paths).ok()?.certificate_chain;
    let problem = vtop_broker::replication::certificate_names_node(chain.first()?, node).err()?;
    Some(format!(
        "the certificate in replica_tls.cert ({}) does not name this node: {problem}. While this \
         node leads, every replica that reads the range's lease refuses its writes; while it \
         follows, the leader does not replicate to it. Issue it a certificate of its own with CN={node}, this node's \
         node_uuid, and restart (R8)",
        paths.cert.display()
    ))
}

/// The replica plane's server for this node's transport (#294): TLS with
/// this node's identity, or plaintext with the exposure the config named.
fn replica_server(
    config: &DataNodeConfig,
    handler: Arc<dyn ReplicaPeerHandler>,
) -> Result<ReplicaPeerServer, String> {
    crate::config::check_connection_cap("max_replica_connections", config.max_replica_connections)?;
    Ok(match config.replica_transport {
        PlaneTransport::Tls => ReplicaPeerServer::new(
            tls::replica_material(config.replica_tls_paths()?)?,
            config.node_uuid,
            handler,
        )
        .map_err(|error| error.to_string())?,
        PlaneTransport::Plaintext => ReplicaPeerServer::plaintext(config.node_uuid, handler),
        PlaneTransport::PlaintextOnAnyInterface => {
            ReplicaPeerServer::plaintext_on_any_interface(config.node_uuid, handler)
        }
    }
    // Dialers are held to the level this node read (#634).
    .with_cluster_level(crate::version_report::cluster_level_for(config.node_uuid))
    // At most this many connections at once (#732, R7).
    .with_max_connections(config.max_replica_connections))
}

/// The replica listener's refusals over its cap, on the node's metrics
/// (#732), beside whichever replica server this role built.
fn register_replica_limit(observability: &NodeObservability, server: &ReplicaPeerServer) {
    observability.watch_connection_limit(server.connection_limit());
}

/// A replica-status client dialing the replica plane the way this node
/// serves it (#294): one plane, one transport.
fn replica_status_client(
    config: &DataNodeConfig,
) -> Result<vtop_broker::replication::ReplicaStatusClient, String> {
    let client = if config.replica_transport.is_tls() {
        vtop_broker::replication::ReplicaStatusClient::new(tls::replica_material(
            config.replica_tls_paths()?,
        )?)
        .map_err(|error| error.to_string())?
    } else {
        vtop_broker::replication::ReplicaStatusClient::plaintext()
    };
    // A promotion's fence is held to the level this node read (#634).
    Ok(client.with_version_policy(crate::version_report::version_policy(config.node_uuid)))
}

/// The leader's replica set, dialing followers the way the plane is served
/// (#294).
fn start_replica_set(
    config: &DataNodeConfig,
    follower_configs: Vec<NetworkFollowerConfig>,
) -> Result<NetworkedReplicaSet, String> {
    let handle = tokio::runtime::Handle::current();
    // Followers are held to the level this node read (#634).
    let flow = FlowControlConfig {
        version: crate::version_report::version_policy(config.node_uuid),
        ..FlowControlConfig::default()
    };
    if config.replica_transport.is_tls() {
        NetworkedReplicaSet::start_on_handle_with_memory(
            handle,
            follower_configs,
            tls::replica_material(config.replica_tls_paths()?)?,
            flow,
            None,
        )
    } else {
        NetworkedReplicaSet::start_plaintext_on_handle(handle, follower_configs, flow, None)
    }
    .map_err(|error| error.to_string())
}

/// The native plane's TLS material, resolved EARLY (review): a leader
/// reads it before it spawns the lease agent, so a missing or unreadable
/// certificate is a startup error and never a holder that acquired a lease
/// it cannot serve. `None` for a plaintext plane.
fn native_material(
    config: &DataNodeConfig,
    role: &str,
) -> Result<Option<vtop_broker::ServerTlsMaterial>, String> {
    if config.native_transport.is_tls() {
        Ok(Some(tls::server_material(config.native_tls_paths(role)?)?))
    } else {
        Ok(None)
    }
}

/// The native plane's server for this node's transport (#294), over one
/// broker, from material [`native_material`] resolved earlier.
fn native_server(
    config: &DataNodeConfig,
    material: Option<vtop_broker::ServerTlsMaterial>,
    broker: Arc<LocalBroker>,
    principal: Uuid,
    server_config: ServerConfig,
) -> Result<NativeServer, String> {
    let authorizer = Arc::new(PrincipalAuthorizer::new(config.node_uuid, principal));
    match config.native_transport {
        PlaneTransport::Tls => NativeServer::new(
            broker,
            material.ok_or_else(|| {
                "native_transport is tls but its material was not resolved".to_owned()
            })?,
            authorizer,
            server_config,
        ),
        PlaneTransport::Plaintext => NativeServer::plaintext(broker, authorizer, server_config),
        PlaneTransport::PlaintextOnAnyInterface => {
            NativeServer::plaintext_on_any_interface(broker, authorizer, server_config)
        }
    }
    .map_err(|error| error.to_string())
}

/// [`native_server`] over a broker slot, for a candidate whose broker is
/// rebuilt at each role transition.
fn native_server_over_slot(
    config: &DataNodeConfig,
    material: Option<vtop_broker::ServerTlsMaterial>,
    slot: Arc<vtop_broker::BrokerSlot>,
    principal: Uuid,
    server_config: ServerConfig,
) -> Result<NativeServer, String> {
    let authorizer = Arc::new(PrincipalAuthorizer::new(config.node_uuid, principal));
    match config.native_transport {
        PlaneTransport::Tls => NativeServer::over_slot(
            slot,
            material.ok_or_else(|| {
                "native_transport is tls but its material was not resolved".to_owned()
            })?,
            authorizer,
            server_config,
        ),
        PlaneTransport::Plaintext => {
            NativeServer::over_slot_plaintext(slot, authorizer, server_config)
        }
        PlaneTransport::PlaintextOnAnyInterface => {
            NativeServer::over_slot_plaintext_on_any_interface(slot, authorizer, server_config)
        }
    }
    .map_err(|error| error.to_string())
}

/// Run a data node that owns its own observability endpoint.
pub async fn run(
    mut config: DataNodeConfig,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    let observability = NodeObservability::new(
        match config.role {
            DataRole::Follower => "data-follower",
            DataRole::Leader => "data-leader",
            DataRole::Standalone => "data-standalone",
            // Set ONCE, like every identity label; the live role verdict is
            // carried by the lease gauges, not by a mutating label.
            DataRole::Candidate => "data-candidate",
        },
        &config.node_uuid.to_string(),
    )?;
    // A role this config can never serve is refused before a single port
    // is bound (lab): judged only on the leader path, the refusal came
    // after the observability bind, and a port already taken — the live
    // leader's, in a lab that stands a leased twin next to it — spoke
    // first and hid the real verdict.
    refuse_plaintext_promotion(
        config.role,
        config.lease.is_some(),
        !config.followers.is_empty(),
        config.replica_transport,
    )?;
    refuse_kafka_gateway_misuse(config.role, config.kafka.as_ref())?;
    refuse_group_commit_misuse(
        config.role,
        &config.range.identity(),
        config.group_commit.as_ref(),
    )?;
    // Before the observability listener, not after it (review): `serve`
    // validates too, for callers that enter there, but by then this function
    // has spawned a detached accept loop and returning an error would leave
    // the metrics port held — and a port already taken would speak first and
    // hide this verdict, the way the promotion refusal once did.
    if let Some(kafka) = config.kafka.as_ref() {
        crate::config::kafka_partitions(kafka)?;
        crate::config::kafka_topics(kafka)?;
        crate::config::kafka_brokers(kafka, config.role, config.node_uuid, &config.peers)?;
    }
    let endpoint = config.observability.take().unwrap_or_default();
    let metrics_addr = observability.serve(&endpoint).await?;
    serve(config, &observability, metrics_addr, shutdown).await
}

/// Adapt the process-wide shutdown flag to the oneshot a server takes (#280).
/// A dropped sender never fires: only a real signal drains the listeners.
fn oneshot_on_shutdown(
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> tokio::sync::oneshot::Receiver<()> {
    let (mut sender, receiver) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        while !*shutdown.borrow() {
            if shutdown.changed().await.is_err() {
                // The watch closed without ever publishing `true`. Dropping
                // the oneshot sender here would CANCEL the receiver, and the
                // serve loops read a canceled receiver as a completed signal
                // — an embedder that merely dropped a sender it no longer
                // needed would drain a healthy node (#408). So the sender is
                // held — but only as long as anyone is LISTENING (review):
                // parking unconditionally left this task pending forever
                // after the server itself exited, and an embedder that
                // restarts nodes would accumulate detached tasks. `closed()`
                // keeps a live server's receiver pending and lets the
                // adapter die with its server.
                sender.closed().await;
                return;
            }
        }
        let _ = sender.send(());
    });
    receiver
}

/// Run a data node against a caller-owned observability surface (#215).
///
/// Its directory is locked before anything in it is read. A data node has one range
/// and one directory.
pub async fn serve(
    config: DataNodeConfig,
    observability: &NodeObservability,
    metrics_addr: Option<std::net::SocketAddr>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    // A topology that points a client at the wrong broker is worse than none
    // (#457 slice 3): judged HERE, where every entry point passes — the
    // colocated role calls this directly and would otherwise bind and
    // advertise an invalid one (review).
    refuse_kafka_gateway_misuse(config.role, config.kafka.as_ref())?;
    if let Some(kafka) = config.kafka.as_ref() {
        crate::config::kafka_partitions(kafka)?;
        crate::config::kafka_topics(kafka)?;
        crate::config::kafka_brokers(kafka, config.role, config.node_uuid, &config.peers)?;
    }
    // And the group commit section (#752), for the same reason: a caller
    // that enters here skips `run`'s refusal.
    refuse_group_commit_misuse(
        config.role,
        &config.range.identity(),
        config.group_commit.as_ref(),
    )?;
    std::fs::create_dir_all(&config.data_dir)
        .map_err(|error| format!("create {}: {error}", config.data_dir.display()))?;
    // Never given back, also not when the role ends or is dropped. It waits only so
    // long for a write that hangs in the disk, and that one can still land later,
    // beside a successor. The kernel ends the lock with the process, and then nothing
    // of it writes any more.
    let lock = directory_lock::RANGE.take(&config.data_dir).await?;
    let led_grant = lock.is_some().then(|| {
        let boot = crate::lease_agent::boot_id();
        crate::lease_agent::LedGrant::in_locked(&Env::real(), &config.data_dir, boot)
    });
    std::mem::forget(lock);
    let range = config.range.identity();
    let (set, recovery) = open_range(
        &config.data_dir,
        config.segment_id,
        &range,
        SegmentRoll {
            max_bytes: config.max_segment_bytes,
            max_records: config.max_segment_records,
            max_group_bytes: config.max_group_bytes,
            max_record_bytes: config.max_record_bytes,
        },
        RangeCreation::from_config(&config),
    )?;
    let epochs = ProducerEpochJournal::open(config.data_dir.join("epochs"))
        .map_err(|error| error.to_string())?;
    // With a lease configured, authority to serve comes from the metadata
    // plane, not from static configuration — so the view starts INACTIVE and
    // the broker fails closed until the agent's first successful acquisition
    // or renewal publishes a grant. Without one, the configured epoch is
    // simply asserted, which is the pre-#223 behaviour every existing config
    // still gets.
    let meta = if config.lease.is_some() {
        MetaFencingEpoch::new_inactive(config.fencing_epoch)
    } else {
        MetaFencingEpoch::new(config.fencing_epoch)
    };

    observability.register(Box::new(SegmentRecoveryCollector::new(recovery.as_ref())?))?;

    if let Some(retention) = &config.retention {
        // Zero is ambiguous between "reclaim everything eligible" (the
        // storage API's reading) and "disabled" (the broker's atomic
        // sentinel). Refusing it at startup keeps an operator who typed 0
        // from silently getting the unbounded growth this config exists to
        // prevent (#290).
        if retention.max_total_bytes == 0 {
            return Err(
                "retention.max_total_bytes must be greater than zero; omit the retention \
                 block to disable retention"
                    .to_owned(),
            );
        }
    }

    // Tell metadata what this node runs, and read back the level the cluster
    // finalized for the replica plane to hold peers to (#634). Only where
    // metadata is configured: a static range has nobody to tell, and its
    // replica plane refuses no peer. Spawned after the last startup refusal
    // and held by a guard, so it never outlives the node - not even when
    // `serve` is dropped at an await (review).
    //
    // The level is read ONCE before any listener opens (review): a session
    // accepted before the first read would be judged against level 0 and
    // refuse nobody. Bounded by one renewal interval, and not a startup
    // condition: a node that cannot reach metadata yet keeps 0 until it
    // can, and until then it cannot do anything a level guards - a lease
    // follower refuses appends until it knows its epoch, and a fence or a
    // promotion needs a grant from that same metadata.
    let _version_task = match config.lease.as_ref() {
        Some(lease) => {
            let interval = Duration::from_millis(lease.renew_interval_ms.max(100));
            // A round's RPC budget is the lease duration, as the lease
            // watcher's reads have, not the cadence (review): a cadence
            // under the admin client's per-candidate allowance would cancel
            // every round before it could pass a stalled endpoint.
            let budget = Duration::from_millis(lease.lease_duration_ms).max(interval);
            let level = crate::version_report::cluster_level_for(config.node_uuid);
            let admin = lease_admin_client(lease)?;
            // The startup read stays within one interval: it is best effort,
            // and the loop's first round has the full budget.
            crate::version_report::read_level(&admin, &level, interval).await;
            Some(Aborting(tokio::spawn(crate::version_report::run(
                admin,
                config.node_uuid,
                level,
                interval,
                budget,
                shutdown.clone(),
            ))))
        }
        None => None,
    };

    // Whether the configured replica set is the recorded one, in every role
    // (#727).
    let _replica_set_task = match config.lease.as_ref() {
        Some(lease) => {
            let agreement = Arc::<crate::replica_set_watch::ReplicaSetAgreement>::default();
            observability.register(Box::new(crate::observe::ReplicaSetCollector::new(
                Arc::clone(&agreement),
                &range,
            )?))?;
            let watch = crate::replica_set_watch::ReplicaSetWatch {
                admin: lease_admin_client(lease)?,
                node_uuid: config.node_uuid,
                topic_uuid: lease.topic_uuid,
                range_uuid: range.range_id,
                configured: crate::replica_set_watch::ConfiguredSet::of(&config),
                agreement,
                request_timeout: Duration::from_millis(lease.lease_duration_ms),
            };
            Some(Aborting(tokio::spawn(watch.run(shutdown.clone()))))
        }
        None => None,
    };

    if config.replica_transport.is_tls() {
        if let Some(problem) = config
            .replica_tls
            .as_ref()
            .and_then(|paths| foreign_replica_certificate(paths, config.node_uuid))
        {
            tracing::warn!("{problem}");
        }
    }

    let served = match config.role {
        DataRole::Follower => {
            run_follower(
                config,
                range,
                set,
                epochs,
                meta,
                observability,
                metrics_addr,
                shutdown,
            )
            .await
        }
        DataRole::Leader => {
            run_leader(
                config,
                range,
                set,
                epochs,
                meta,
                true,
                led_grant,
                observability,
                metrics_addr,
                shutdown,
            )
            .await
        }
        DataRole::Candidate => {
            run_candidate(
                config,
                range,
                set,
                epochs,
                meta,
                led_grant,
                observability,
                metrics_addr,
                shutdown,
            )
            .await
        }
        DataRole::Standalone => {
            run_leader(
                config,
                range,
                set,
                epochs,
                meta,
                false,
                led_grant,
                observability,
                metrics_addr,
                shutdown,
            )
            .await
        }
    };
    served
}

/// What a follower without a `lease` block says at its start. It cannot know
/// whether the leader has one, and a range where nobody has is allowed.
fn keeps_to_its_configured_epoch(config: &DataNodeConfig) -> Option<String> {
    config.lease.is_none().then(|| {
        format!(
            "this follower has no `lease` block, so it accepts only the `fencing_epoch` of its \
             config, {}. That is right if the range's leader has no `lease` block either. If the \
             leader has one, each of its leases has a new epoch and this node refuses it: add a \
             `lease` block here too, with `fencing_epoch: 0`, and restart this node",
            config.fencing_epoch
        )
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_follower(
    config: DataNodeConfig,
    range: RangeIdentity,
    set: SegmentSet,
    epochs: ProducerEpochJournal,
    meta: MetaFencingEpoch,
    observability: &NodeObservability,
    metrics_addr: Option<std::net::SocketAddr>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    note_group_commit_ignored(&config);
    let told_to_stop = shutdown;
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let listen = config
        .replica_listen
        .as_ref()
        .ok_or("follower requires replica_listen")?;
    check_plaintext_exposure(
        config.replica_transport,
        listen,
        "replica",
        "replica_transport",
    )?;
    // Captured before the range moves into the follower; the watcher needs the
    // same range id the follower was constructed for, not a second reading of
    // the config.
    let watched_range_id = range.range_id;
    let follower = build_follower(&config, &range, &meta, set, epochs)?;
    observability.register(Box::new(FollowerCollector::new(Arc::clone(&follower))?))?;
    // Writes refused because the sender does not hold the lease (R8).
    observability.register(Box::new(crate::observe::ReplicaWriteRefusalCollector::new(
        follower.meta_fencing_epoch().clone(),
        follower.range(),
    )?))?;

    // With a lease configured, this follower learns its epoch from metadata
    // instead of from its config file (#239). Without one it keeps asserting
    // the configured epoch, which is what every pre-#239 config still gets.
    let mut watcher_task = None;
    if let Some(line) = keeps_to_its_configured_epoch(&config) {
        tracing::info!("{line}");
    }
    if let Some(lease) = config.lease.as_ref() {
        // Readiness becomes a conjunction: the replica listener is bound AND
        // the watcher has read metadata once. A follower that does not yet
        // know its epoch refuses every append, so reporting ready before that
        // first read advertises a replica that cannot participate — which is
        // how a freshly started follower sat at offset 0 while its leader
        // moved on without it. ADDED to the marks already owed, not declared
        // as a total: under colocated::run the gate is shared with the meta
        // role's own mark, and a stated total of two would let any two of
        // the three components open /readyz (review).
        observability.gate.add_required_marks(1);
        let watcher = crate::lease_watcher::LeaseWatcher::new(
            lease_admin_client(lease)?,
            lease.topic_uuid,
            watched_range_id,
            crate::lease_watcher::LeaseWatcherConfig {
                poll_interval: Duration::from_millis(lease.poll_interval_ms),
                // The lease duration bounds how long a read may take before it
                // is worth abandoning: a read outstanding longer than the lease
                // itself can only return an epoch that has already turned over.
                request_timeout: Duration::from_millis(lease.lease_duration_ms),
            },
            Arc::new(crate::lease_watcher::FollowerLeasePublisher::new(
                Arc::clone(&follower),
            )),
            Some(observability.gate.clone()),
        )?
        .with_own_epochs(own_epochs(
            &config,
            Arc::clone(&follower) as Arc<dyn crate::lease_agent::CandidateLocalView>,
            observability,
            follower.range(),
        )?);
        watcher_task = Some(Aborting(tokio::spawn(watcher.run(shutdown.clone()))));
    }

    let server = replica_server(
        &config,
        Arc::clone(&follower) as Arc<dyn ReplicaPeerHandler>,
    )
    .map_err(|error| error.to_string())?;
    register_replica_limit(observability, &server);
    let listener = TcpListener::bind(listen)
        .await
        .map_err(|error| format!("bind {listen}: {error}"))?;
    check_plaintext_bound(
        config.replica_transport,
        listener.local_addr().map_err(|error| error.to_string())?,
        "replica",
        "replica_transport",
    )?;
    observability.gate.mark_ready();
    vtop_meta::stdout_line!(
        "data_node_ready role=follower node={} replica={listen}{}",
        config.node_uuid,
        metrics_addr
            .map(|addr| format!(" metrics={addr}"))
            .unwrap_or_default()
    );
    use std::io::Write;
    std::io::stdout().flush().ok();
    // Without its watcher this follower learns of no other leader: it would
    // refuse the next one, and go on taking what the last one sends.
    let watcher_ends = async {
        let ended = end_of(watcher_task.as_mut().map(|task| &mut task.0)).await;
        format!("lease watcher {}", why_it_ended(ended.map(Ok::<_, String>)))
    };
    let connections = server.connection_limit();
    let Stopped { fatal, .. } = serve_until_stopped(
        &config,
        observability,
        told_to_stop,
        &stop,
        (
            "replica server",
            server.serve(listener, oneshot_on_shutdown(shutdown)),
            || connections.open() as u64,
        ),
        watcher_ends,
    )
    .await;
    // Orderly stop (#280): the listener is closed and in-flight connections
    // drained; stop the watcher, then write the final commit boundary so the
    // next open finds no torn tail to truncate.
    vtop_meta::stdout_line!("data_node_stopping role=follower node={}", config.node_uuid);
    if let Some(mut task) = watcher_task.filter(|task| !task.0.is_finished()) {
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), &mut task.0).await;
    }
    let committed = last_commit(LAST_COMMIT_LIMIT, async {}, move || follower.quiesce()).await;
    say_what_was_committed("follower", config.node_uuid, committed);
    match fatal {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Argument list mirrors what `serve` has already unpacked; grouping it into a
/// struct would move the same list one indirection from its only caller.
#[allow(clippy::too_many_arguments)]
async fn run_leader(
    config: DataNodeConfig,
    range: RangeIdentity,
    set: SegmentSet,
    epochs: ProducerEpochJournal,
    meta: MetaFencingEpoch,
    replicated: bool,
    led_grant: Option<crate::lease_agent::LedGrant>,
    observability: &NodeObservability,
    metrics_addr: Option<std::net::SocketAddr>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    let told_to_stop = shutdown;
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let listen = config
        .native_listen
        .as_ref()
        .ok_or("leader/standalone requires native_listen")?;
    check_plaintext_exposure(
        config.native_transport,
        listen,
        "native",
        "native_transport",
    )?;
    // A leased leader with followers promotes over the replica plane the
    // way a candidate does (review), and cannot do so in plaintext.
    refuse_plaintext_promotion(
        config.role,
        config.lease.is_some(),
        !config.followers.is_empty(),
        config.replica_transport,
    )?;
    // The native listener BOUND and judged here, before the lease agent
    // exists (review): a hostname that resolves off loopback is refused
    // before this node could acquire a lease it would never serve.
    let listener = TcpListener::bind(listen)
        .await
        .map_err(|error| format!("bind {listen}: {error}"))?;
    check_plaintext_bound(
        config.native_transport,
        listener.local_addr().map_err(|error| error.to_string())?,
        "native",
        "native_transport",
    )?;
    let native_material = native_material(&config, "leader/standalone")?;
    // Judged HERE, not by the bind (review): the status listener below
    // serves from a detached task, and a refusal there would be a warning
    // after readiness was announced.
    // Bound and judged HERE as well (review), before the lease agent exists:
    // a status listener whose hostname resolves off loopback must refuse
    // startup before this node could acquire a lease it would never serve —
    // the same reason the native listener above is bound early.
    let status_listener = match config.replica_listen.as_ref() {
        Some(status_listen) => {
            check_plaintext_exposure(
                config.replica_transport,
                status_listen,
                "replica",
                "replica_transport",
            )?;
            let listener = TcpListener::bind(status_listen)
                .await
                .map_err(|error| format!("bind {status_listen}: {error}"))?;
            check_plaintext_bound(
                config.replica_transport,
                listener.local_addr().map_err(|error| error.to_string())?,
                "replica",
                "replica_transport",
            )?;
            Some(listener)
        }
        None => None,
    };
    // The Kafka gateway's listener (#225), bound here for the same reason:
    // a port that cannot be bound must refuse startup before this node could
    // hold a lease it would never serve. The gateway itself is built once
    // the broker exists, below.
    let kafka_listener = match config.kafka.as_ref() {
        Some(kafka) => Some(bind_kafka_listener(kafka).await?),
        None => None,
    };
    let principal = config
        .principal_id
        .ok_or("leader/standalone requires principal_id")?;
    // The gateway's identity judged HERE (review), before the lease agent
    // exists: a refusal is a startup error with nothing acquired yet, never
    // an exit that leaves a lease for its deadline to reclaim.
    let kafka_producer = match config.kafka.as_ref() {
        Some(kafka) => Some(kafka_producer_id(principal, kafka)?),
        None => None,
    };

    // Kept beside the broker: the collector needs the concrete replica set for
    // per-follower lag, which the `dyn ReplicaSet` the broker holds does not
    // expose.
    let mut observed_replicas = None;
    let mut follower_ids = Vec::new();

    let broker = if replicated {
        let follower_configs = config
            .followers
            .iter()
            .map(|follower| {
                Ok(NetworkFollowerConfig {
                    node_id: follower.node_uuid,
                    addr: first_address_of(&follower.addr)?,
                    host: name_source(&follower.addr),
                    server_name: follower.server_name.clone(),
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        if follower_configs.is_empty() {
            return Err("leader requires at least one follower".into());
        }
        follower_ids = follower_configs
            .iter()
            .map(|f| f.node_id)
            .collect::<Vec<Uuid>>();
        let peer_addrs = describe_peers(&follower_configs);
        let replica_set = Arc::new(start_replica_set(&config, follower_configs)?);
        // A write quorum of streams, not every stream (#750); see
        // `wait_for_write_quorum`.
        let wait = wait_for_write_quorum(&follower_ids, STREAM_WAIT_DEADLINE, |node| {
            replica_set.follower_connected(node) == Some(true)
        })
        .await;
        report_stream_wait(
            config.range.range_id,
            config.fencing_epoch,
            &wait,
            &peer_addrs,
        );
        observed_replicas = Some(Arc::clone(&replica_set));
        LocalBroker::with_replication(
            set,
            epochs,
            range,
            config.fencing_epoch,
            meta,
            config.node_uuid,
            Some(leader_cluster_cell(&config.data_dir)?),
            Some(replica_set as Arc<dyn ReplicaSet>),
        )
        .map_err(|error| error.to_string())?
    } else {
        // The shared handle, not `LocalBroker::new` (which builds its own
        // always-active view): a lease-configured standalone leader must also
        // start fenced until the agent publishes a grant.
        LocalBroker::with_meta_fencing_epoch(set, epochs, range, config.fencing_epoch, meta)
            .map_err(|error| error.to_string())?
    };

    let broker = Arc::new(with_configured_group_commit(broker, &config)?);
    // The status server BUILT here (review), before the lease agent exists:
    // its constructor resolves the replica plane's TLS material, and a
    // certificate that plane cannot read must fail the process before this
    // node could acquire a lease it would never serve — the listener was
    // already bound early for the same reason; now the server is too.
    let status_server = match status_listener {
        Some(listener) => Some((
            listener,
            replica_server(
                &config,
                Arc::new(LeaderStatusReplica {
                    broker: Arc::clone(&broker),
                    node_id: config.node_uuid,
                    transfer: LeaderSegmentTransferHandler::new(Arc::clone(&broker)),
                    transfer_allowed: config
                        .followers
                        .iter()
                        .map(|follower| follower.node_uuid)
                        .chain(config.transfer_peers.iter().copied())
                        .collect(),
                    peer_verified: config.replica_transport.is_tls(),
                }) as Arc<dyn ReplicaPeerHandler>,
            )
            .map_err(|error| error.to_string())?,
        )),
        None => None,
    };
    if let Some((_, server)) = &status_server {
        register_replica_limit(observability, server);
    }
    // Same epoch history a follower keeps (#240). A leader needs its own: the
    // range's history is the union of what each replica recorded, and a leader
    // that could not say which epoch wrote its tail is exactly the replica a
    // future promotion cannot reconcile against.
    broker.set_fencing_epoch_journal(
        vtop_broker::fencing_epochs::FencingEpochJournal::open(
            config.data_dir.join("fencing-epochs"),
        )
        .map_err(|error| error.to_string())?,
    );
    if replicated {
        broker.set_committed_floor(committed_floor(&Env::real(), &config.data_dir)?);
    }
    if let Some(retention) = &config.retention {
        broker.set_retention(Some(vtop_log::RetentionPolicy {
            max_total_bytes: retention.max_total_bytes,
        }));
    }
    tend_configured_leader(&config, &broker);
    // Every follower session opens reconciled against this leader's history
    // (#641), so a deposed leader that missed the election discards what it
    // wrote under its old epoch before it acks anything. After the journal:
    // the history is what the session fence carries.
    if let Some(replicas) = &observed_replicas {
        replicas
            .reconcile_followers_against(Arc::downgrade(&broker)
                as std::sync::Weak<dyn vtop_broker::replication::LeaderLineage>);
    }
    // Verified promotion probes each follower's DISK over the replication
    // plane rather than reading this leader's own replication counters, which
    // on a fresh promotion have never been advanced and would report every
    // follower at offset zero. `None` for a standalone range: there is no
    // replica set to establish a boundary against.
    let promotion_probe: Option<Arc<dyn crate::lease_agent::QuorumProbe>> = if replicated {
        let endpoints = config
            .followers
            .iter()
            .map(|follower| {
                Ok(crate::lease_agent::FollowerEndpoint {
                    node_uuid: follower.node_uuid,
                    addr: first_address_of(&follower.addr)?,
                    host: name_source(&follower.addr),
                    server_name: follower.server_name.clone(),
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        Some(Arc::new(crate::lease_agent::ReplicaPlaneProbe::new(
            Arc::clone(&broker) as Arc<dyn crate::lease_agent::CandidateLocalView>,
            config.node_uuid,
            replica_status_client(&config)?,
            endpoints,
            broker.range().clone(),
        )))
    } else {
        None
    };
    // Range leadership from the metadata plane (#223). Without this the
    // configured `fencing_epoch` is simply asserted and never revisited, which
    // is the pre-#223 behaviour every existing config still gets.
    // The agent's exit trigger is NOT the process signal: releasing the
    // lease while the native server still executes an admitted produce would
    // let metadata authorize a successor at a higher epoch under a broker
    // still acking at the old one. run_leader fires this only after the
    // server has drained (#280).
    let (release_lease, release_lease_rx) = tokio::sync::watch::channel(false);
    let mut agent = None;
    let mut boundary_driver = None;
    let mut agent_drain = std::time::Duration::from_secs(5);
    if let Some(lease) = config.lease.as_ref() {
        // Followers learn granted epochs on their own now (#239), so a
        // replicated range no longer needs them restarted on every grant —
        // but only if they are actually configured to watch. A follower with
        // no `lease` block still asserts its static epoch and will fence this
        // leader out of its own quorum the moment metadata mints a new one.
        //
        // That is not something this process can check: it cannot see its
        // followers' configs, only reach their replica ports. So the warning
        // is now about the configuration the operator controls rather than a
        // limitation of the code, and it names the fix.
        if replicated {
            tracing::info!(
                range = %config.range.range_id,
                "lease-driven leadership on a replicated range requires every follower to \
                 carry a `lease` block of its own; a follower without one asserts its static \
                 fencing_epoch and will refuse appends at a newly granted epoch"
            );
        }
        let publisher = Arc::new(crate::lease_agent::BrokerLeasePublisher::new(Arc::clone(
            &broker,
        )));
        // Why promotions are refused, by reason (#636).
        let refusals = Arc::new(crate::lease_agent::PromotionRefusals::default());
        observability.register(Box::new(crate::observe::PromotionRefusalCollector::new(
            Arc::clone(&refusals),
            broker.range(),
        )?))?;
        let running = lease_agent(
            &config,
            lease,
            Arc::clone(&publisher) as Arc<dyn crate::lease_agent::LeasePublisher>,
            promotion_probe,
        )?
        // The standalone case has no probe to carry this node's view, and
        // its transition record still wants the sealed prefix (#240 item 5).
        .with_local_view(Arc::clone(&broker) as Arc<dyn crate::lease_agent::CandidateLocalView>)
        .with_own_epochs(own_epochs(
            &config,
            Arc::clone(&broker) as Arc<dyn crate::lease_agent::CandidateLocalView>,
            observability,
            broker.range(),
        )?)
        .with_refusal_counters(refusals)
        .with_early_renewals(broker.meta_fencing_epoch().clone())
        .with_led_grant(led_grant);
        agent = Some((
            lease,
            Arc::clone(&publisher),
            tokio::spawn(running.run(release_lease_rx)),
        ));
        // The boundary is published through this epoch's marker, not by the
        // promotion itself (#240, §5.4.2): the driver appends and proves it,
        // retrying for as long as a majority cannot hold the tail, and lives
        // exactly as long as the agent that pends the epochs it publishes.
        // Only where a marker can exist (review): a standalone or v1 range
        // never pends one, and a driver there would only ever park.
        if publisher.gates_on_marker() {
            boundary_driver = Some(Aborting(tokio::spawn(
                publisher.drive_boundary_marker(shutdown.clone()),
            )));
        }
        // The agent abandons its round the moment the release fires (#408),
        // so the worst remaining chain is the shutdown path's own RPCs: the
        // reconciliation read release() may need when the abandoned round
        // died mid-acquisition, then the release proposal — two bounded
        // deadlines back to back (review), with one more interval as real
        // margin for scheduling between them. A full lease duration here was
        // both too much and, for configurations with the renew interval near
        // the lease duration, too little: an administrative lease has no
        // expiry to fall back on, so dropping the task before
        // ReleaseRangeLease is proposed leaves the stopped node assigned
        // indefinitely.
        agent_drain =
            agent_drain.max(Duration::from_millis(lease.renew_interval_ms).saturating_mul(3));
    }
    observability.register(Box::new(BrokerCollector::new(
        Arc::clone(&broker),
        observed_replicas,
        follower_ids,
    )?))?;
    // Requests refused because the lease was not renewed in time (#727).
    observability.register(Box::new(crate::observe::LeaseDeadlineCollector::new(
        broker.meta_fencing_epoch().clone(),
        broker.range(),
    )?))?;
    // A leaseholder that metadata has fenced must stop advertising itself as
    // ready even though its listener is still bound and its process healthy.
    // That distinction is the whole point of separating /healthz from /readyz:
    // the node is alive and must stay up to be inspected, but it must not be
    // sent produce traffic it is now obliged to refuse.
    //
    // The predicate is the broker's own write-authorization rule, not merely
    // "a lease exists": after a steal the metadata lease is live for the NEW
    // holder, and reporting ready there would keep traffic pointed at the one
    // process guaranteed to reject it.
    //
    // Scope note: with a lease configured, the agent spawned above drives
    // this view from committed metadata — grants on acquisition and renewal,
    // releases on loss. Without one, nothing publishes into it and the probe
    // reports ready for the configured epoch, the pre-#223 behaviour.
    let lease = broker.meta_fencing_epoch().clone();
    let probe_broker = Arc::clone(&broker);
    // Last decided verdict, served under lock contention. Fail-closed start
    // for a lease-driven broker: until the agent's first grant is OBSERVED,
    // contention must not read as ready — an unpromoted broker being hammered
    // with (refused) requests is exactly when the lock is busiest. Without a
    // lease the configured epoch is authoritative and the initial verdict is
    // ready, the pre-#223 behaviour.
    let last_ready = Arc::new(std::sync::atomic::AtomicBool::new(config.lease.is_none()));
    observability.set_readiness_probe(Arc::new(move || {
        // Non-blocking: a produce mid-fsync holds this view, and a readiness
        // probe must never park a runtime worker behind a stalling disk.
        // Contention serves the LAST DECIDED verdict rather than guessing in
        // either direction: a broker mid-append is working, and a broker that
        // was fenced a scrape ago is still fenced.
        if let Some(refused) = past_the_deadline(&probe_broker) {
            return refused;
        }
        // The gate first, and outside the snapshot (review): an atomic read
        // no append can contend, and a leader refusing every fetch is not
        // ready whatever the lease view says — including a cached "ready"
        // from before the marker went pending.
        if probe_broker.boundary_pending() {
            last_ready.store(false, std::sync::atomic::Ordering::Relaxed);
            return vtop_observe::Readiness::not_ready(format!(
                "leading at epoch {}, but the boundary marker is not yet quorum-acknowledged; \
                 fetch is refused until it is",
                probe_broker.held_fencing_epoch()
            ));
        }
        match lease.try_snapshot() {
            None => {
                // The gate again, beside the cached verdict (review): a
                // marker raised between the read above and here would
                // otherwise ride out on a "ready" decided before it.
                if last_ready.load(std::sync::atomic::Ordering::Relaxed)
                    && !probe_broker.boundary_pending()
                {
                    vtop_observe::Readiness::Ready
                } else {
                    vtop_observe::Readiness::not_ready(
                        "lease view contended; last decided state was fenced".to_owned(),
                    )
                }
            }
            Some((epoch, live)) => {
                // Read the held epoch inside the probe: the lease agent can
                // promote this broker onto a new epoch at any time, and a
                // value captured at startup would report a freshly re-elected
                // leader as fenced forever — draining the one process that is
                // actually authorized to serve.
                let held = probe_broker.held_fencing_epoch();
                // And not while the boundary marker is pending (#240): a
                // leader that refuses every fetch is not ready to serve.
                let pending = probe_broker.boundary_pending();
                let ready = live && epoch == held && !pending;
                last_ready.store(ready, std::sync::atomic::Ordering::Relaxed);
                if ready {
                    vtop_observe::Readiness::Ready
                } else if live && epoch == held {
                    vtop_observe::Readiness::not_ready(format!(
                        "leading at epoch {held}, but the boundary marker is not yet \
                         quorum-acknowledged; fetch is refused until it is"
                    ))
                } else if live {
                    vtop_observe::Readiness::not_ready(format!(
                        "metadata lease moved to epoch {epoch}; this leaseholder is fenced at {held}"
                    ))
                } else {
                    vtop_observe::Readiness::not_ready(format!(
                        "metadata lease released; range is fenced at epoch {epoch}"
                    ))
                }
            }
        }
    }));

    let server = native_server(
        &config,
        native_material,
        Arc::clone(&broker),
        principal,
        ServerConfig {
            cluster_id: config.cluster_id,
            node_id: config.node_uuid,
            // The broker derived this from the tail on disk; the server
            // must agree or it refuses every session.
            segment_format: broker.segment_format(),
            max_frame_bytes: MAX_FRAME_BYTES,
            max_records_per_frame: MAX_RECORDS,
            window_bytes: WINDOW_BYTES,
            max_sessions: 8,
            max_inflight_requests: 8,
            handshake_timeout: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(300),
        },
    )?;
    // Taken before `serve`, which consumes the server.
    observability.register(Box::new(ServerCollector::new(Arc::clone(
        server.metrics(),
    ))?))?;

    // A leader that names a `replica_listen` also answers the replica-status
    // RPC, so `vtopctl node status` can measure follower lag against the
    // leader's own boundary rather than against the furthest-ahead follower.
    // Status only: see LeaderStatusReplica.
    let status_addr = match config.replica_listen.as_ref().zip(status_server) {
        Some((status_listen, (status_listener, status_server))) => {
            let status_shutdown = oneshot_on_shutdown(shutdown.clone());
            tokio::spawn(async move {
                if let Err(error) = status_server.serve(status_listener, status_shutdown).await {
                    tracing::warn!(%error, "leader replica-status server exited");
                }
            });
            Some(status_listen.clone())
        }
        None => None,
    };

    // The Kafka gateway (#225): the native bridge over THIS broker, appending
    // as the configured principal at the durability the range can honour,
    // served on the listener bound above and stopped by the node's shutdown.
    let mut kafka_task = None;
    let mut kafka_drain = Duration::from_secs(6);
    let kafka_addr = match config.kafka.as_ref().zip(kafka_listener) {
        Some((kafka, (kafka_listener, bound))) => {
            // An identity of the gateway's own (review), never the
            // principal: the journal keys producer epochs by UUID, and the
            // gateway's minted epoch would fence a native client appending
            // as the principal with ordinary epochs. Judged above, before
            // the lease agent started.
            let kafka_producer = kafka_producer.expect("judged with the config above");
            let served_topic = kafka
                .topic
                .clone()
                .unwrap_or_else(|| config.range.topic.clone());
            let native: Arc<dyn vtop_kafka::Bridge> = Arc::new(
                vtop_kafka::NativeBridge::new(
                    Arc::clone(&broker),
                    kafka_bridge_config(served_topic.clone(), kafka_producer, replicated),
                )
                .map_err(|error| format!("kafka gateway: {error}"))?,
            );
            let gateway_config = kafka_gateway_config(&config, kafka, bound);
            kafka_drain = kafka_drain_budget(&gateway_config);
            let gateway = if kafka.topics.is_empty() {
                (vtop_kafka::Gateway::new(native, gateway_config), Vec::new())
            } else {
                let built = kafka_topic_map(native, &served_topic, kafka)?;
                (
                    vtop_kafka::Gateway::from_topics(built.map, gateway_config),
                    built.cutovers,
                )
            };
            let (gateway, cutovers) = gateway;
            // Committed offsets live on the metadata plane when this node
            // holds its range under a lease (#457 slice 2b): a group's
            // position becomes an unpinned cursor bound to the topic epoch
            // and the range's lineage, read back by whichever node serves the
            // range next. Standalone, there is no plane to keep it, and the
            // gateway refuses commits by name rather than remembering what
            // it would forget. A cutover topic wraps that store so
            // OffsetFetch answers the native offset a previously committed
            // Kafka offset became (#458). A `backend: kafka` catalog name
            // has no range here: OverlayOffsetStore refuses its commits
            // rather than remembering a cursor this process would forget.
            let gateway = match config.lease.as_ref() {
                Some(lease) => gateway
                    .with_lease(Arc::new(BrokerLeaseView(Arc::clone(&broker)))
                        as Arc<dyn vtop_kafka::LeaseView>)
                    .with_offsets(vtop_kafka::CutoverStore::wrapping(
                        vtop_kafka::OverlayOffsetStore::wrapping(
                            Arc::new(
                                vtop_kafka::metadata_offsets::MetadataOffsetStore::new(
                                    Arc::new(lease_admin_client(lease)?)
                                        as Arc<dyn vtop_kafka::metadata_offsets::CursorPlane>,
                                    Arc::new(BrokerLeaseView(Arc::clone(&broker)))
                                        as Arc<dyn vtop_kafka::metadata_offsets::LeaseView>,
                                    vtop_kafka::metadata_offsets::RangeIdentity {
                                        cluster_id: config.cluster_id,
                                        topic: served_topic.clone(),
                                        topic_uuid: lease.topic_uuid,
                                        range_uuid: config.range.range_id,
                                        topic_epoch: config.range.topic_epoch,
                                        holder_node_uuid: config.node_uuid,
                                        partition: kafka.partition,
                                    },
                                )
                                .with_peers(
                                    kafka
                                        .partitions
                                        .iter()
                                        .filter(|peer| peer.partition != kafka.partition)
                                        .filter_map(|peer| {
                                            match (
                                                peer.topic_uuid,
                                                peer.range_uuid,
                                                peer.topic_epoch,
                                            ) {
                                                (
                                                    Some(topic_uuid),
                                                    Some(range_uuid),
                                                    Some(topic_epoch),
                                                ) => Some(
                                                    vtop_kafka::metadata_offsets::PartitionRange {
                                                        topic: served_topic.clone(),
                                                        partition: peer.partition,
                                                        topic_uuid,
                                                        range_uuid,
                                                        topic_epoch,
                                                    },
                                                ),
                                                _ => None,
                                            }
                                        })
                                        .collect(),
                                )
                                .with_topic_aliases(
                                    kafka
                                        .topics
                                        .iter()
                                        .filter(|route| {
                                            matches!(
                                                route.backend.as_str(),
                                                "native" | "dual" | "shadow"
                                            )
                                        })
                                        .map(|route| route.name.clone())
                                        .collect(),
                                ),
                            ) as Arc<dyn vtop_kafka::OffsetStore>,
                            kafka
                                .topics
                                .iter()
                                .filter(|route| route.backend == "kafka")
                                .map(|route| route.name.clone())
                                .collect(),
                            kafka
                                .topics
                                .iter()
                                .filter(|route| {
                                    matches!(route.backend.as_str(), "native" | "dual" | "shadow")
                                })
                                .map(|route| route.name.clone()),
                        ),
                        cutovers,
                    )),
                None => gateway,
            };
            // What the gateway refuses is counted (#596): its log lines
            // repeat only at powers of two.
            observability.register(Box::new(crate::observe::KafkaRefusalCollector::new(
                gateway.refusals(),
            )?))?;
            // Serving while the lease is not gone (#751) and was renewed in
            // time: a leader whose lease moved keeps its listener and only
            // redirects.
            let serving_lease = config.lease.is_some().then(|| Arc::clone(&broker));
            observability.register(Box::new(crate::observe::KafkaGatewayServingCollector::new(
                Arc::new(move || {
                    serving_lease
                        .as_ref()
                        .is_none_or(|broker| gateway_serves(broker_lease(broker)))
                }),
            )?))?;
            let kafka_shutdown = shutdown.clone();
            // Kept, to be joined before the range is handed back (review):
            // `serve` returns only once every session has answered its
            // in-flight request, so the drain below covers Kafka appends
            // the way it covers native ones.
            kafka_task = Some(tokio::spawn(gateway.serve(kafka_listener, kafka_shutdown)));
            vtop_meta::stderr_line!(
                "warning: kafka gateway on {bound} speaks Kafka's protocol, which carries no vtop \
                 identity: every peer that reaches it produces and fetches as producer \
                 {kafka_producer} (derived from principal {principal}), and an idempotent producer as an \
                 identity derived from the range and its own id, the same on every replica (#225, #457)"
            );
            Some(bound)
        }
        None => None,
    };

    let shutdown_rx = oneshot_on_shutdown(shutdown.clone());
    observability.gate.mark_ready();
    vtop_meta::stdout_line!(
        "data_node_ready role={} node={} native={listen}{}{}{}",
        if replicated { "leader" } else { "standalone" },
        config.node_uuid,
        status_addr
            .map(|addr| format!(" replica_status={addr}"))
            .unwrap_or_default(),
        metrics_addr
            .map(|addr| format!(" metrics={addr}"))
            .unwrap_or_default(),
        kafka_addr
            .map(|addr| format!(" kafka={addr}"))
            .unwrap_or_default()
    );
    use std::io::Write;
    std::io::stdout().flush().ok();
    let a_task_ends = async {
        tokio::select! {
            // A leader whose advertised Kafka endpoint is gone must not stay
            // ready (review). A restart brings it back.
            ended = end_of(kafka_task.as_mut()) => {
                format!("kafka gateway {}", why_it_ended(ended))
            }
            ended = end_of(agent.as_mut().map(|(_, _, task)| task)) => {
                // Nobody renews the lease any more, and nobody ends this
                // leadership when it runs out. An append that is under way
                // holds this lock, so nobody waits for it here.
                let view = broker.meta_fencing_epoch().clone();
                tokio::task::spawn_blocking(move || view.suspend(view.get()));
                format!("lease agent {}", why_it_ended(ended.map(Ok::<_, String>)))
            }
        }
    };
    let metrics = Arc::clone(server.metrics());
    let sessions = || -> u64 {
        let roles = vtop_broker::server_metrics::ROLES.into_iter();
        roles.map(|role| metrics.sessions_active(role)).sum()
    };
    let Stopped { since, fatal } = serve_until_stopped(
        &config,
        observability,
        told_to_stop,
        &stop,
        (
            "native server",
            server.serve(listener, shutdown_rx),
            sessions,
        ),
        a_task_ends,
    )
    .await;
    // Orderly stop (#280). The native listener is closed and sessions are
    // drained; the lease agent — racing on the same signal — releases the
    // range so failover need not wait out the lease deadline, and the final
    // commit boundary spares the next open a torn-tail truncation.
    let node = config.node_uuid;
    let role = if replicated { "leader" } else { "standalone" };
    say_beside(move || vtop_meta::stdout_line!("data_node_stopping role={role} node={node}"));
    // The Kafka gateway drains on the same signal (review): its accept loop
    // has stopped, and its `serve` returns once every session has finished
    // the request it was in — joined HERE, before the lease goes back, so
    // no Kafka append can land after the range is released or after the
    // final boundary below is committed.
    if let Some(mut task) = kafka_task.filter(|task| !task.is_finished()) {
        if let Err(limit) = drained(&mut task, kafka_drain, since, agent_drain).await {
            vtop_meta::stderr_line!(
                "kafka gateway did not drain within {limit:?}; releasing anyway"
            );
        }
    }
    // Stop admitting and drain FIRST (the serve above has returned), only
    // then hand the range back — see the channel's comment for why the order
    // is load-bearing.
    let hand_back = async {
        if let Some((lease, publisher, task)) = agent {
            let stand_in = || lease_agent(&config, lease, publisher, None);
            hand_the_lease_back(&release_lease, task, stand_in, agent_drain).await;
        }
    };
    let committed = let_go_of_the_range(&broker, LAST_COMMIT_LIMIT, async {}, hand_back).await;
    // After the agent: its release demotes the broker, which retires any
    // pending marker, so the driver has nothing left to publish.
    drop(boundary_driver);
    let role = if replicated { "leader" } else { "standalone" };
    say_what_was_committed(role, config.node_uuid, committed);
    match fatal {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// How `task` ends, once it does. Without a task, never.
async fn end_of<T>(
    task: Option<&mut tokio::task::JoinHandle<T>>,
) -> Result<T, tokio::task::JoinError> {
    match task {
        Some(task) => task.await,
        None => std::future::pending().await,
    }
}

/// Run the `server` of a leader or a follower until it has drained, and answer
/// why the node stops, if nobody told it to.
///
/// It drains once `stop` says so: when the node is told to stop, or when
/// `a_task_ends` names a task that the node cannot do without. None of these
/// ends before that, so one that does has failed. The node then goes the way of
/// an orderly stop, which hands its lease back, and ends with the error.
///
/// The server ends its sessions at once. One that waits for a disk that hangs
/// cannot end, so the wait for them has a limit. `still_open` counts them.
async fn serve_until_stopped<E: std::fmt::Display>(
    config: &DataNodeConfig,
    observability: &NodeObservability,
    told_to_stop: tokio::sync::watch::Receiver<bool>,
    stop: &tokio::sync::watch::Sender<bool>,
    (name, server, still_open): (
        &str,
        impl std::future::Future<Output = Result<(), E>>,
        impl Fn() -> u64,
    ),
    a_task_ends: impl std::future::Future<Output = String>,
) -> Stopped {
    let why_it_ends = async {
        let served = server.await;
        (
            served.is_ok(),
            format!("{name} {}", why_it_ended(Ok(served))),
        )
    };
    let mut why_it_ends = std::pin::pin!(why_it_ends);
    let mut has_drained = false;
    let mut fatal = tokio::select! {
        biased;
        () = crate::meta_node::wait_for_shutdown(told_to_stop) => None,
        why = a_task_ends => Some(why),
        (_, why) = &mut why_it_ends => {
            has_drained = true;
            Some(why)
        }
    };
    if let Some(error) = &fatal {
        say_why_the_node_stops(config, error);
        observability.gate.close(error.clone());
    }
    let since = tokio::time::Instant::now();
    let _ = stop.send(true);
    if !has_drained {
        match tokio::time::timeout(SESSIONS_LIMIT, why_it_ends).await {
            Ok((true, _)) => {}
            Ok((false, why)) => {
                if fatal.is_some() {
                    // The node ends with the first error, so this one is said here.
                    vtop_meta::stderr_line!("node {}: {why}", config.node_uuid);
                }
                fatal = fatal.or(Some(why));
            }
            Err(_) => vtop_meta::stderr_line!(
                "warning: the {name} did not end within {SESSIONS_LIMIT:?}, with {} session(s) \
                 still open, and the node stops without them. If the disk is not just very \
                 slow, look for I/O errors in the kernel log",
                still_open()
            ),
        }
    }
    Stopped { since, fatal }
}

/// Since when a node stops, and the error if nobody told it to.
struct Stopped {
    since: tokio::time::Instant,
    fatal: Option<String>,
}

/// Said when it happens and not only at the end: the drain can take a while,
/// and a process that is killed in it would leave no reason behind.
fn say_why_the_node_stops(config: &DataNodeConfig, error: &str) {
    let first = match (&config.lease, config.role) {
        (Some(_), role) if role != DataRole::Follower => {
            ", and hands the lease of its range back first"
        }
        _ => "",
    };
    let node = config.node_uuid;
    let error = error.to_owned();
    say_beside(move || vtop_meta::stderr_line!("node {node} stops on this error{first}: {error}"));
}

/// The candidate supervisor (#284): both planes bind ONCE, and the role
/// behind them follows the lease.
///
/// The agent runs for the life of the process; its verdicts arrive on a
/// watch channel and this loop restructures the node around them — build a
/// leader on `Lead`, rebuild a follower on `Follow` — in #280 order, with
/// the transition window served by refusing placeholders. The two state
/// machines that own storage (`InProcessFollower`, `LocalBroker`) take the
/// `SegmentSet` by value, so every transition quiesces, drops, and re-opens
/// the range from disk: the directory is the handoff, exactly as it is
/// between processes, minus the processes.
#[allow(clippy::too_many_arguments)]
async fn run_candidate(
    config: DataNodeConfig,
    range: RangeIdentity,
    set: SegmentSet,
    epochs: ProducerEpochJournal,
    meta: MetaFencingEpoch,
    led_grant: Option<crate::lease_agent::LedGrant>,
    observability: &NodeObservability,
    metrics_addr: Option<std::net::SocketAddr>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    let lease = config.lease.as_ref().ok_or(
        "candidate requires a lease block: the role follows the lease, and a node that \
                cannot observe the lease has no role to follow",
    )?;
    // The wire mapping follows the bytes on disk, never a constant: a server
    // told v1 over a v2 tail (or the reverse) refuses every session, and the
    // candidate binds its server once, before any role holds the range.
    let on_disk_format = format_of(&set);
    if !config.followers.is_empty() {
        return Err(
            "candidate takes `peers` (the whole symmetric replica set); `followers` is \
                    derived as peers minus self and must not be set"
                .into(),
        );
    }
    if !config
        .peers
        .iter()
        .any(|peer| peer.node_uuid == config.node_uuid)
    {
        return Err(
            "candidate `peers` must include this node: the list is the SYMMETRIC replica \
                    set, identical on every member, and a file that omits its own node is a file \
                    that was edited per node — the exact practice candidate mode retires"
                .into(),
        );
    }
    let peers: Vec<crate::config::FollowerPeerConfig> = config
        .peers
        .iter()
        .filter(|peer| peer.node_uuid != config.node_uuid)
        .cloned()
        .collect();
    if peers.is_empty() {
        return Err(
            "candidate requires at least one peer besides this node; a single-node range \
                    is `standalone`"
                .into(),
        );
    }
    {
        // Distinct members, verified (review): a duplicated peer would count
        // toward the quorum twice, letting one reachable node satisfy a
        // majority that exists to require different disks.
        let mut seen = std::collections::BTreeSet::new();
        for peer in &config.peers {
            if !seen.insert(peer.node_uuid) {
                return Err(format!(
                    "candidate `peers` lists {} more than once; a quorum over duplicated \
                     members is a quorum in name only",
                    peer.node_uuid
                ));
            }
        }
    }
    let native_listen = config
        .native_listen
        .as_ref()
        .ok_or("candidate requires native_listen: any member may become the leader")?;
    check_plaintext_exposure(
        config.native_transport,
        native_listen,
        "native",
        "native_transport",
    )?;
    let native_material = native_material(&config, "candidate")?;
    let principal = config
        .principal_id
        .ok_or("candidate requires principal_id")?;
    let replica_listen = config
        .replica_listen
        .as_ref()
        .ok_or("candidate requires replica_listen: any member may become a follower")?;
    check_plaintext_exposure(
        config.replica_transport,
        replica_listen,
        "replica",
        "replica_transport",
    )?;
    refuse_plaintext_promotion(
        config.role,
        config.lease.is_some(),
        true,
        config.replica_transport,
    )?;
    let roll = SegmentRoll {
        max_bytes: config.max_segment_bytes,
        max_records: config.max_segment_records,
        max_group_bytes: config.max_group_bytes,
        max_record_bytes: config.max_record_bytes,
    };

    // --- both planes, bound once --------------------------------------------
    let switching = Arc::new(
        SwitchingReplicaHandler::new(config.node_uuid)
            .restricted_to(peers.iter().map(|peer| peer.node_uuid)),
    );
    let replica_server = replica_server(
        &config,
        Arc::clone(&switching) as Arc<dyn ReplicaPeerHandler>,
    )
    .map_err(|error| error.to_string())?;
    register_replica_limit(observability, &replica_server);
    let replica_listener = TcpListener::bind(replica_listen)
        .await
        .map_err(|error| format!("bind {replica_listen}: {error}"))?;
    check_plaintext_bound(
        config.replica_transport,
        replica_listener
            .local_addr()
            .map_err(|error| error.to_string())?,
        "replica",
        "replica_transport",
    )?;
    let replica_shutdown = oneshot_on_shutdown(shutdown.clone());
    // HELD, not detached (review): a listener that dies while this node
    // holds the lease leaves a ready leader with a dead endpoint. The
    // supervisor selects on these handles and treats an early exit as
    // fatal — fail-stop, so the lease lapses and a healthy candidate wins.
    let replica_task = tokio::spawn(replica_server.serve(replica_listener, replica_shutdown));

    let slot = Arc::new(vtop_broker::BrokerSlot::empty());
    let native_server = native_server_over_slot(
        &config,
        native_material,
        Arc::clone(&slot),
        principal,
        ServerConfig {
            cluster_id: config.cluster_id,
            node_id: config.node_uuid,
            segment_format: on_disk_format,
            max_frame_bytes: MAX_FRAME_BYTES,
            max_records_per_frame: MAX_RECORDS,
            window_bytes: WINDOW_BYTES,
            max_sessions: 8,
            max_inflight_requests: 8,
            handshake_timeout: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(300),
        },
    )?;
    observability.register(Box::new(ServerCollector::new(Arc::clone(
        native_server.metrics(),
    ))?))?;
    let native_listener = TcpListener::bind(native_listen)
        .await
        .map_err(|error| format!("bind {native_listen}: {error}"))?;
    check_plaintext_bound(
        config.native_transport,
        native_listener
            .local_addr()
            .map_err(|error| error.to_string())?,
        "native",
        "native_transport",
    )?;
    // The Kafka listener (#751), bound once like the native one: the
    // address never moves, only what serves behind it. Bound and judged
    // here, before the lease agent exists, so a refusal is a startup error
    // with nothing acquired.
    let kafka_listener = match config.kafka.as_ref() {
        Some(kafka) => Some((
            bind_kafka_listener(kafka).await?,
            kafka_producer_id(principal, kafka)?,
        )),
        None => None,
    };
    let native_shutdown = oneshot_on_shutdown(shutdown.clone());
    let native_task = tokio::spawn(native_server.serve(native_listener, native_shutdown));

    // --- the agent, for the life of the process -----------------------------
    let endpoints = peers
        .iter()
        .map(|peer| {
            Ok(crate::lease_agent::FollowerEndpoint {
                node_uuid: peer.node_uuid,
                addr: first_address_of(&peer.addr)?,
                host: name_source(&peer.addr),
                server_name: peer.server_name.clone(),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let view = Arc::new(SwitchingLocalView::empty());
    // The candidate's ONE role collector, registered here for the life of the
    // process and reading through the switching view. Registering a
    // role-specific collector per transition cannot work — the leader's and
    // follower's collectors export the same descriptors, the registry refuses
    // duplicates, and there is no unregister — so without this a candidate
    // exported no range progress at all: `vtop_broker_local_committed_offset`
    // simply did not exist on a candidate pod, which is how the k8s smoke
    // caught it (a replica nobody can measure is one nobody can operate).
    observability.register(Box::new(crate::observe::CandidateCollector::new(
        Arc::clone(&view) as Arc<dyn crate::observe::ReplicaObservation>,
        &range,
    )?))?;
    let probe = crate::lease_agent::ReplicaPlaneProbe::new(
        Arc::clone(&view) as Arc<dyn crate::lease_agent::CandidateLocalView>,
        config.node_uuid,
        replica_status_client(&config)?,
        endpoints,
        range.clone(),
    );
    let (verdict_tx, mut verdict_rx) = tokio::sync::watch::channel(RoleVerdict::Undecided);
    let publisher = Arc::new(CandidateLeasePublisher::new(meta.clone(), verdict_tx));
    let (release_lease, release_lease_rx) = tokio::sync::watch::channel(false);
    // Raised when a granted epoch turns out to be unservable (#367); the
    // agent releases it and sits out the next rounds rather than renewing
    // it. A signal, not a bare flag (review, #410): the raise wakes the
    // agent out of its pacing sleep or in-flight round, so the hand-back
    // starts now rather than up to a renew interval later.
    let stand_down = Arc::new(crate::lease_agent::StandDownSignal::new());
    // Another replica can lead in the place of this one, so a leader that lacks
    // acknowledged records stops, and its lease goes back.
    meta.another_node_can_lead();
    let _gives_way = Aborting(tokio::spawn(
        Arc::clone(&stand_down).raise_when_it_gives_way(meta.clone()),
    ));
    // Why promotions are refused, by reason (#636).
    let refusals = Arc::new(crate::lease_agent::PromotionRefusals::default());
    observability.register(Box::new(crate::observe::PromotionRefusalCollector::new(
        Arc::clone(&refusals),
        &range,
    )?))?;
    // Writes this replica refused because the sender does not hold the lease
    // (R8), over the lease view every role of this candidate shares.
    observability.register(Box::new(crate::observe::ReplicaWriteRefusalCollector::new(
        meta.clone(),
        &range,
    )?))?;
    // Requests refused because the lease was not renewed in time (#727).
    observability.register(Box::new(crate::observe::LeaseDeadlineCollector::new(
        meta.clone(),
        &range,
    )?))?;
    let agent = lease_agent(
        &config,
        lease,
        Arc::clone(&publisher) as Arc<dyn crate::lease_agent::LeasePublisher>,
        Some(Arc::new(probe) as Arc<dyn crate::lease_agent::QuorumProbe>),
    )?
    .with_own_epochs(own_epochs(
        &config,
        Arc::clone(&view) as Arc<dyn crate::lease_agent::CandidateLocalView>,
        observability,
        &range,
    )?)
    .with_refusal_counters(refusals)
    .with_led_grant(led_grant);
    // Who holds the range, read every poll, for the Kafka gateway to name
    // while this node follows (#751).
    let (holder_tx, holder_rx) = tokio::sync::watch::channel(None);
    let agent = if kafka_listener.is_some() {
        agent.with_holder_watch(holder_tx)
    } else {
        agent
    };
    // One MORE mark before /readyz goes green, same shape as the static
    // follower: the binds' own mark plus the agent's first completed
    // metadata exchange (review: a candidate that has never reached
    // metadata reports a follower that refuses every append). Added, not
    // declared as a total, so a colocated meta role's mark stays counted.
    observability.gate.add_required_marks(1);
    let agent = agent
        .with_ready_gate(observability.gate.clone())
        .with_lease_view(meta.clone())
        .with_early_renewals(meta.clone())
        .with_stand_down(Arc::clone(&stand_down));
    // Same derivation as run_leader's (#408): the agent abandons its round on
    // release, so the budget covers the shutdown path's two bounded RPCs —
    // the reconciliation read and the release proposal — plus one interval
    // of scheduling margin (review), not a whole lease.
    let agent_drain = std::time::Duration::from_secs(5)
        .max(std::time::Duration::from_millis(lease.renew_interval_ms).saturating_mul(3));

    // --- the Kafka gateway, built once (#751) -------------------------------
    // Over a bridge slot and an offset slot that are empty while this node
    // follows, a lease view over the broker slot, and the holder the agent
    // reads. A promotion installs this leadership's bridge and store; a
    // demotion clears them and waits for the calls in flight.
    let mut kafka_drain = Duration::ZERO;
    let mut kafka_addr = None;
    let (candidate_kafka, kafka_task) = match config.kafka.as_ref().zip(kafka_listener) {
        Some((kafka, ((kafka_listener, bound), kafka_producer))) => {
            let served_topic = kafka
                .topic
                .clone()
                .unwrap_or_else(|| config.range.topic.clone());
            let gateway_config = kafka_gateway_config(&config, kafka, bound);
            kafka_drain = kafka_drain_budget(&gateway_config);
            let plane = Arc::new(lease_admin_client(lease)?)
                as Arc<dyn vtop_kafka::metadata_offsets::CursorPlane>;
            let identity = vtop_kafka::metadata_offsets::RangeIdentity {
                cluster_id: config.cluster_id,
                topic: served_topic.clone(),
                topic_uuid: lease.topic_uuid,
                range_uuid: config.range.range_id,
                topic_epoch: config.range.topic_epoch,
                holder_node_uuid: config.node_uuid,
                partition: kafka.partition,
            };
            // Committed offsets live on the metadata plane (#457 slice 2b),
            // through a store bound to the leadership that holds the range:
            // built over each promoted broker, never over a past one.
            let store: crate::kafka_candidate::OffsetStoreFactory = Box::new(move |broker| {
                Arc::new(vtop_kafka::metadata_offsets::MetadataOffsetStore::new(
                    Arc::clone(&plane),
                    Arc::new(BrokerLeaseView(Arc::clone(broker)))
                        as Arc<dyn vtop_kafka::metadata_offsets::LeaseView>,
                    identity.clone(),
                )) as Arc<dyn vtop_kafka::OffsetStore>
            });
            let (candidate_kafka, gateway) = crate::kafka_candidate::CandidateKafka::new(
                config.range.range_id,
                gateway_config,
                kafka_bridge_config(served_topic, kafka_producer, true),
                Arc::new(crate::kafka_candidate::SlotLeaseView(Arc::clone(&slot)))
                    as Arc<dyn vtop_kafka::LeaseView>,
                Arc::new(crate::kafka_candidate::WatchedHolder::new(
                    holder_rx,
                    kafka
                        .brokers
                        .iter()
                        .map(|broker| (broker.node_uuid, broker.node_id))
                        .collect(),
                )) as Arc<dyn vtop_kafka::HolderView>,
                Some(store),
            );
            let candidate_kafka = Arc::new(candidate_kafka);
            // What the gateway refuses is counted (#596), and whether it
            // serves is a gauge (#751).
            observability.register(Box::new(crate::observe::KafkaRefusalCollector::new(
                gateway.refusals(),
            )?))?;
            let serving = Arc::clone(&candidate_kafka);
            let serving_lease = crate::kafka_candidate::SlotLeaseView(Arc::clone(&slot));
            observability.register(Box::new(crate::observe::KafkaGatewayServingCollector::new(
                Arc::new(move || {
                    serving.is_serving()
                        && gateway_serves(vtop_kafka::LeaseView::lease(&serving_lease))
                }),
            )?))?;
            vtop_meta::stderr_line!(
                "warning: kafka gateway on {bound} speaks Kafka's protocol, which carries no vtop \
                 identity: every peer that reaches it produces and fetches as producer \
                 {kafka_producer} (derived from principal {principal}) while this node holds the \
                 range, and an idempotent producer as an identity derived from the range and its \
                 own id, the same on every member (#225, #457, #751)"
            );
            kafka_addr = Some(bound);
            (
                Some(candidate_kafka),
                tokio::spawn(gateway.serve(kafka_listener, shutdown.clone())),
            )
        }
        // No gateway: a task that never ends, so the supervisor's arm for
        // it never fires.
        None => (None, tokio::spawn(std::future::pending())),
    };

    // --- readiness ----------------------------------------------------------
    // 0 = following, 1 = leading, 2 = transitioning. A follower is ready the
    // moment its planes are bound — appends are epoch-gated regardless — and
    // a leader is ready only with a live lease view, same as run_leader.
    let role_flag = Arc::new(std::sync::atomic::AtomicU8::new(0));
    let probe_meta = meta.clone();
    let probe_slot = Arc::clone(&slot);
    let probe_flag = Arc::clone(&role_flag);
    // Same contract as run_leader's probe: non-blocking, and contention
    // serves the LAST DECIDED verdict rather than guessing — a produce
    // mid-fsync holds the lease view for its whole critical section, and a
    // probe landing then must not drain a healthy leader (review).
    let probe_last = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let probe_last_probe = Arc::clone(&probe_last);
    observability.set_readiness_probe(Arc::new(move || {
        let role = probe_flag.load(std::sync::atomic::Ordering::Relaxed);
        let leading = (role == 1).then(|| probe_slot.current()).flatten();
        if let Some(refused) = leading.as_deref().and_then(past_the_deadline) {
            return refused;
        }
        match role {
            1 => match leading {
                // The gate first, and outside the snapshot (review): it is
                // an atomic read that no append can contend, and a leader
                // refusing every fetch is not ready whatever the lease view
                // says — including a cached "ready" from before the marker
                // went pending.
                Some(broker) if broker.boundary_pending() => {
                    probe_last_probe.store(false, std::sync::atomic::Ordering::Relaxed);
                    vtop_observe::Readiness::not_ready(format!(
                        "leading at epoch {}, but the boundary marker is not yet \
                         quorum-acknowledged; fetch is refused until it is",
                        broker.held_fencing_epoch()
                    ))
                }
                Some(broker) => match probe_meta.try_snapshot() {
                    Some((epoch, live)) => {
                        let held = broker.held_fencing_epoch();
                        // A leader whose boundary marker is still pending
                        // refuses every fetch (#240): advertising it as
                        // ready would route consumers to the one process
                        // guaranteed to turn them away. The gate is an
                        // atomic, read without contention.
                        let pending = broker.boundary_pending();
                        let ready = live && epoch == held && !pending;
                        probe_last_probe.store(ready, std::sync::atomic::Ordering::Relaxed);
                        if ready {
                            vtop_observe::Readiness::Ready
                        } else if live && epoch == held {
                            vtop_observe::Readiness::not_ready(format!(
                                "leading at epoch {held}, but the boundary marker is not yet \
                                 quorum-acknowledged; fetch is refused until it is"
                            ))
                        } else {
                            vtop_observe::Readiness::not_ready(
                                "leading, but the lease view is not live at the held epoch"
                                    .to_owned(),
                            )
                        }
                    }
                    None => {
                        // The gate again, beside the cached verdict (review).
                        if probe_last_probe.load(std::sync::atomic::Ordering::Relaxed)
                            && !broker.boundary_pending()
                        {
                            vtop_observe::Readiness::Ready
                        } else {
                            vtop_observe::Readiness::not_ready(
                                "lease view contended; last decided state was fenced".to_owned(),
                            )
                        }
                    }
                },
                None => {
                    probe_last_probe.store(false, std::sync::atomic::Ordering::Relaxed);
                    vtop_observe::Readiness::not_ready(
                        "leading, but the broker is absent".to_owned(),
                    )
                }
            },
            2 => vtop_observe::Readiness::not_ready("role transition in progress".to_owned()),
            _ => vtop_observe::Readiness::Ready,
        }
    }));
    observability.gate.mark_ready();
    vtop_meta::stdout_line!(
        "data_node_ready role=candidate node={} native={native_listen} replica={replica_listen}{}{}",
        config.node_uuid,
        metrics_addr
            .map(|addr| format!(" metrics={addr}"))
            .unwrap_or_default(),
        kafka_addr
            .map(|addr| format!(" kafka={addr}"))
            .unwrap_or_default()
    );
    use std::io::Write;
    std::io::stdout().flush().ok();

    // --- phases -------------------------------------------------------------
    let install_follower = |follower: &Arc<InProcessFollower>| {
        switching.install(Arc::clone(follower) as Arc<dyn ReplicaPeerHandler>);
        view.install(Arc::clone(follower) as Arc<dyn CandidateSurface>);
        publisher.set_target(Some(Arc::new(FollowerObservationAdapter {
            inner: crate::lease_watcher::FollowerLeasePublisher::new(Arc::clone(follower)),
        })
            as Arc<dyn crate::lease_agent::LeasePublisher>));
        role_flag.store(0, std::sync::atomic::Ordering::Relaxed);
    };

    let initial = build_follower(&config, &range, &meta, set, epochs)?;
    install_follower(&initial);
    let mut phase = Phase::Following(initial);

    // Only now, with everything open that a start opens: a node that ends
    // before this has never asked for the lease. From here on no error may
    // return past the drain below, which is what hands the lease back.
    let agent_task = tokio::spawn(agent.run(release_lease_rx));
    let mut planes = Planes {
        shutdown,
        shutdown_closed: false,
        native: native_task,
        native_done: false,
        kafka: kafka_task,
        kafka_done: false,
        replica: replica_task,
        agent: agent_task,
        since: None,
    };

    // A fatal plane failure, carried out of the loop instead of returned from
    // inside it.
    //
    // Returning early skipped the drain below — which is where the lease is
    // RELEASED — so a node that fail-stopped kept the range until its deadline
    // and the survivors could not take it for a full lease duration. Worse, a
    // restart inside that window sees itself as the holder and tries to serve
    // again, which is #367's loop reached by a different door. Every exit now
    // leaves through the same drain, so handing the range back is not
    // something a new failure path can forget to do.
    let mut fatal: Option<String> = None;
    // A change of role reads and writes files and waits for locks that others
    // hold while they do. All of that runs `off_the_runtime`, and `planes` is
    // watched meanwhile: on a disk that stopped answering the node still stops
    // when it is told to, and hands the lease back.
    'supervisor: loop {
        tokio::select! {
            why = planes.ended() => {
                fatal = why;
                break;
            }
            changed = verdict_rx.changed() => {
                if changed.is_err() {
                    break;
                }
            }
        }
        let verdict = verdict_rx.borrow().clone();
        // For a role that has ended: the broker it leaves behind, if it led,
        // and what the line about the change adds.
        let (led, note) = match (&phase, verdict) {
            (
                Phase::Following(_),
                RoleVerdict::Lead {
                    fencing_epoch,
                    committed_offset,
                    rivals,
                },
            ) => {
                role_flag.store(2, std::sync::atomic::Ordering::Relaxed);
                switching.transitioning();
                // The cached probe verdict belongs to the role that
                // decided it (review): a fresh promotion must start
                // fail-closed, not inherit the prior leader's green.
                probe_last.store(false, std::sync::atomic::Ordering::Relaxed);
                let Phase::Following(follower) =
                    std::mem::replace(&mut phase, Phase::Transitioning)
                else {
                    unreachable!("matched Following above");
                };
                let give_up = {
                    let (view, publisher) = (Arc::clone(&view), Arc::clone(&publisher));
                    move || {
                        view.clear();
                        publisher.set_target(None);
                        // THE DRAIN, disguised as a suspension (review): a
                        // replication call that took the old delegate before
                        // the handler switched still holds its own Arc, and
                        // dropping our binding does not end it. But every
                        // such call holds the shared meta view's lock from
                        // fence check through write, so this suspend —
                        // which must take that same lock — cannot return
                        // until the last in-flight call has finished, and
                        // every call after it refuses under the guard. Only
                        // then is reopening the directory safe; the retained
                        // object outlives the swap as a refusal machine, not
                        // a writer. The promotion's own set() reactivates
                        // the view at the granted epoch.
                        follower
                            .meta_fencing_epoch()
                            .suspend(follower.meta_fencing_epoch().get());
                        if let Err(error) = follower.quiesce() {
                            vtop_meta::stderr_line!(
                                "pre-promotion commit failed; recovery will handle it: {error}"
                            );
                        }
                        // EVERY Arc dropped before the directory reopens: the
                        // handler and view already point elsewhere, and this
                        // binding was the last.
                        drop(follower);
                    }
                };
                let take_over = async {
                    off_the_runtime("the end of the follower", give_up).await?;
                    // The build can wait up to ten seconds on follower
                    // streams.
                    let built =
                        build_leader_phase(&config, &range, &peers, roll, &meta, fencing_epoch)
                            .await?;
                    // ATOMIC COMPLETION (review P0, round two): a lease lost
                    // during the build must win over the build, and a recheck
                    // separate from publication only narrowed that race.
                    // `complete_promotion` closes it: the publish and the
                    // target install happen under the same lock the demote
                    // path holds, so a demotion either landed first (the
                    // ceiling refuses this completion — nothing was
                    // published) or lands after (it reaches the broker
                    // publisher installed here and fences the live broker).
                    let publisher = Arc::clone(&publisher);
                    off_the_runtime("the promotion", move || {
                        let leader = Arc::new(crate::lease_agent::BrokerLeasePublisher::new(
                            Arc::clone(&built.broker),
                        ));
                        let target = Arc::new(LeadingDemoteAdapter {
                            broker: Arc::clone(&built.broker),
                            inner: Arc::clone(&leader),
                        })
                            as Arc<dyn crate::lease_agent::LeasePublisher>;
                        if publisher.complete_promotion(
                            target,
                            fencing_epoch,
                            committed_offset,
                            &rivals,
                        ) {
                            return Some((built, leader));
                        }
                        if let Err(error) = built.broker.quiesce() {
                            vtop_meta::stderr_line!(
                                "post-abandoned-build commit failed; recovery will handle it: \
                                 {error}"
                            );
                        }
                        None
                    })
                    .await
                };
                // No time to finish for a take-over that is overtaken by the
                // end of the node: it leads nobody yet, nothing has published
                // it, and an orderly stop must not exit as a failed build
                // (review, round five).
                match planes.unless_ended(Duration::ZERO, take_over).await {
                    Err(ended) => {
                        fatal = ended.why;
                        break 'supervisor;
                    }
                    Ok(Ok(Some((built, broker_publisher)))) => {
                        // The promotion is live and every later demotion
                        // reaches the broker publisher; only now does the
                        // broker become observable and reachable. A demote
                        // between the completion and these installs fences
                        // the broker before any session could reach it.
                        switching.install(Arc::clone(&built.status));
                        view.install(Arc::clone(&built.broker) as Arc<dyn CandidateSurface>);
                        slot.install(Arc::clone(&built.broker));
                        let broker = Arc::clone(&built.broker);
                        // The promotion pended this epoch's marker (#240);
                        // the driver publishes it — and every later
                        // re-grant's — for as long as this role stands. A
                        // v1 range pends none, and gets no driver to park.
                        let boundary_driver = Aborting(if broker_publisher.gates_on_marker() {
                            tokio::spawn(
                                Arc::clone(&broker_publisher)
                                    .drive_boundary_marker(planes.shutdown.clone()),
                            )
                        } else {
                            tokio::spawn(async {})
                        });
                        phase = Phase::Leading {
                            broker: built.broker,
                            publisher: broker_publisher,
                            _replicas: built.replicas,
                            _boundary_driver: boundary_driver,
                        };
                        // The gateway serves from here (#751): after the
                        // promotion completed and the broker is installed,
                        // never before, so it never appends through a
                        // broker whose promotion was abandoned. It mints a
                        // producer epoch, which waits for the appends that
                        // the native sessions have begun meanwhile.
                        if let Some(kafka) = candidate_kafka.clone() {
                            let serve =
                                off_the_runtime("the start of the kafka gateway", move || {
                                    kafka.promote(&broker, fencing_epoch)
                                });
                            match planes.unless_ended(agent_drain, serve).await {
                                Ok(Ok(())) => {}
                                Ok(Err(error)) => {
                                    fatal = Some(error);
                                    break 'supervisor;
                                }
                                Err(ended) => {
                                    fatal = ended.why;
                                    break 'supervisor;
                                }
                            }
                        }
                        role_flag.store(1, std::sync::atomic::Ordering::Relaxed);
                        vtop_meta::stdout_line!(
                            "data_node_role_changed role=leader node={} epoch={fencing_epoch}",
                            config.node_uuid
                        );
                        std::io::stdout().flush().ok();
                        continue;
                    }
                    Ok(Ok(None)) => (None, " note=lease-moved-during-promotion"),
                    Ok(Err(error)) => {
                        // STAND DOWN on a failed build (#367), where this
                        // used to fail-stop. The property worth keeping is
                        // that a node never renews a lease over a slot it
                        // cannot serve. Exiting achieved that and then made
                        // things worse: its stated reasoning — "exiting lets
                        // the lease lapse and a healthy candidate win" — is
                        // false under an orchestrator, which restarts the pod
                        // well inside the lease duration. The fresh process
                        // campaigns at once, wins again because nothing marks
                        // it as the node that just failed, and fails
                        // identically. Five grants in ninety seconds, all to
                        // the same replica, none ever served, while the two
                        // healthy ones starve.
                        //
                        // So the node hands the epoch back and sits out the
                        // next rounds instead, and stays up as a follower —
                        // which also leaves something diagnosable behind
                        // rather than a restart count.
                        // The line comes after: a full stderr makes it wait,
                        // and the agent would go on renewing.
                        stand_down.raise();
                        vtop_meta::stderr_line!(
                            "leader build failed at epoch {fencing_epoch}; standing down and \
                             letting another candidate take the range: {error}"
                        );
                        (None, " note=leader-build-failed")
                    }
                }
            }
            (
                Phase::Leading {
                    broker,
                    publisher: leader_publisher,
                    ..
                },
                RoleVerdict::Lead {
                    fencing_epoch,
                    committed_offset,
                    rivals,
                },
            ) => {
                // Re-promotion at a new epoch (a re-grant after a
                // suspension) completes against the standing leader —
                // through the SAME atomic handoff as a fresh build
                // (review): a direct promote here bypassed the
                // demotion lock and ceilings, so a lease lost after
                // this verdict was read could be fenced by its
                // demotion and then reactivated by this stale
                // promotion until the queued Follow was processed.
                // A refusal publishes nothing; the queued verdict
                // decides what happens next.
                let target = Arc::new(LeadingDemoteAdapter {
                    broker: Arc::clone(broker),
                    inner: Arc::clone(leader_publisher),
                }) as Arc<dyn crate::lease_agent::LeasePublisher>;
                let publisher = Arc::clone(&publisher);
                let complete = off_the_runtime("the promotion", move || {
                    publisher.complete_promotion(target, fencing_epoch, committed_offset, &rivals)
                });
                match planes.unless_ended(agent_drain, complete).await {
                    Ok(Ok(_)) => continue,
                    Ok(Err(error)) => fatal = Some(error),
                    Err(ended) => fatal = ended.why,
                }
                break 'supervisor;
            }
            (Phase::Leading { .. }, RoleVerdict::Follow) => {
                role_flag.store(2, std::sync::atomic::Ordering::Relaxed);
                // #280 order: no new sessions, no new appends, then
                // the durable boundary, then the rebuild. The demote
                // that produced this verdict already forwarded to the
                // broker, so in-flight requests are refusing.
                slot.clear();
                switching.transitioning();
                // As before a promotion.
                probe_last.store(false, std::sync::atomic::Ordering::Relaxed);
                let Phase::Leading { broker, .. } =
                    std::mem::replace(&mut phase, Phase::Transitioning)
                else {
                    unreachable!("matched Leading above");
                };
                (Some(broker), "")
            }
            _ => continue,
        };

        // Back to following, from whatever role has ended.
        let follow_again = async {
            if led.is_some() {
                let (view, publisher) = (Arc::clone(&view), Arc::clone(&publisher));
                off_the_runtime("the end of the leader", move || {
                    view.clear();
                    publisher.set_target(None);
                })
                .await?;
                // The gateway in the same order (#751): its bridge
                // and store are cleared, so it refuses and names the
                // holder, and its calls in flight end before the
                // broker is quiesced and dropped below. Nothing it
                // holds outlives this, so the directory has one
                // owner when it is reopened.
                if let Some(kafka) = candidate_kafka.as_ref() {
                    kafka.demote("follower").await;
                }
            }
            let (config, range, meta) = (config.clone(), range.clone(), meta.clone());
            off_the_runtime("the opening of the range", move || {
                if let Some(broker) = led {
                    if let Err(error) = broker.quiesce() {
                        vtop_meta::stderr_line!(
                            "post-demotion commit failed; recovery will handle it: {error}"
                        );
                    }
                }
                open_to_follow(&config, &range, roll, &meta)
            })
            .await?
        };
        // The node may have to end meanwhile. The rest normally takes a moment
        // then, and leaves a clean end of the log behind.
        let (followed, ended) = match planes.unless_ended(agent_drain, follow_again).await {
            Ok(followed) => (Some(followed), None),
            Err(ended) => (ended.done, Some(ended.why)),
        };
        match followed {
            Some(Ok(follower)) => {
                install_follower(&follower);
                phase = Phase::Following(follower);
                vtop_meta::stdout_line!(
                    "data_node_role_changed role=follower node={}{note}",
                    config.node_uuid
                );
                std::io::stdout().flush().ok();
            }
            // The directory has no owner now, so this is fatal. It leaves
            // through the drain like the others: the node may still hold the
            // lease, or hold it again.
            Some(Err(error)) => {
                fatal = Some(format!(
                    "the range could not be opened again to follow, so the node stops: {error}"
                ));
            }
            None => vtop_meta::stderr_line!(
                "warning: the change back to a follower takes longer than {:?}, and the node \
                 stops without waiting for it",
                agent_drain.min(LONGEST_STEP)
            ),
        }
        if let Some(why) = ended {
            if let (Some(_), Some(error)) = (&why, &fatal) {
                // The node ends with the first error, so this one is said here.
                vtop_meta::stderr_line!("node {}: {error}", config.node_uuid);
            }
            fatal = why.or(fatal);
            break;
        }
        if fatal.is_some() {
            break;
        }
    }

    // A FATAL EXIT STOPS THE SURVIVING PLANE FIRST (review).
    //
    // Only one listener fails; the other is still serving, and nobody has told
    // it to stop — the shutdown watch belongs to the caller and this is not a
    // shutdown. The drain below awaits the native listener within
    // `agent_drain`, so a replica failure would have waited that entire
    // window before releasing: exactly the delay this commit exists to
    // remove, reintroduced on the other path.
    //
    // Aborted rather than asked politely, and the trade is deliberate. A
    // fail-stop has already decided this process cannot serve the range, so
    // the choice is between dropping in-flight sessions now and holding the
    // range for fifteen seconds while they finish. In-flight work is
    // crash-equivalent either way — a produce acks only after fsync, so
    // anything an abort interrupts was never acknowledged — while a range
    // nobody can serve is a range nobody else can take.
    if let Some(error) = &fatal {
        say_why_the_node_stops(&config, error);
        // NOT READY BEFORE NOT SERVING (review, #410). A fatal exit while
        // FOLLOWING left the flag at 0, and 0 answers /readyz with Ready
        // unconditionally — so for the whole fatal drain the orchestrator
        // kept routing to a process that had already decided to die. The
        // transition verdict is the honest one: this process is leaving
        // the range, whatever role it held.
        role_flag.store(2, std::sync::atomic::Ordering::Relaxed);
        planes.native.abort();
        planes.replica.abort();
        planes.kafka.abort();
        planes.kafka_done = true;
        // Aborted handles must not be awaited again below.
        planes.native_done = true;
    }

    // --- drain (#280) -------------------------------------------------------
    // The leader's ordering, in-process: stop admission, drain the native
    // sessions, and only THEN release — a release racing an admitted
    // produce would let metadata authorize a successor under a broker
    // still acking at the old epoch (review; run_leader's own invariant).
    let node = config.node_uuid;
    say_beside(move || vtop_meta::stdout_line!("data_node_stopping role=candidate node={node}"));
    if matches!(phase, Phase::Leading { .. }) {
        slot.clear();
    }
    // The native sessions and the Kafka gateway, before the broker's final
    // commit and the release. A leading node's gateway then loses its bridge,
    // and its calls are waited for below.
    planes
        .drain(
            candidate_kafka.is_some().then_some(kafka_drain),
            agent_drain,
        )
        .await;
    let stand_in = || {
        lease_agent(
            &config,
            lease,
            Arc::clone(&publisher) as Arc<dyn crate::lease_agent::LeasePublisher>,
            None,
        )
    };
    let hand_back = hand_the_lease_back(&release_lease, planes.agent, stand_in, agent_drain);
    let committed = match &phase {
        Phase::Leading { broker, .. } => {
            let calls_end = async {
                if let Some(kafka) = candidate_kafka.as_ref() {
                    kafka.demote("shutdown").await;
                }
            };
            let_go_of_the_range(broker, LAST_COMMIT_LIMIT, calls_end, hand_back).await
        }
        Phase::Following(follower) => {
            let follower = Arc::clone(follower);
            let committed =
                last_commit(LAST_COMMIT_LIMIT, async {}, move || follower.quiesce()).await;
            hand_back.await;
            committed
        }
        Phase::Transitioning => {
            hand_back.await;
            None
        }
    };
    say_what_was_committed("candidate", config.node_uuid, committed);
    // THE FAILURE IS REPORTED LAST, after the range has been handed back. The
    // node still exits — a dead plane is not something it can serve through —
    // but it exits having released the lease rather than holding it to its
    // deadline, so a survivor can take the range now instead of in fifteen
    // seconds, and a fast restart cannot find itself still the holder.
    if let Some(error) = fatal {
        return Err(error);
    }
    Ok(())
}

/// Writes a line of a stop on a thread of its own. The range is handed back only
/// later in the stop, and that must not wait for the line, which takes as long as
/// a full stdout or stderr does.
fn say_beside(write: impl FnOnce() + Send + 'static) {
    // Without a thread the line is lost. The error of a stop is written once
    // more when the process ends.
    let _ = std::thread::Builder::new().spawn(write);
}

/// What a candidate cannot go on without: the tasks behind its ports, and the
/// one that keeps its lease. And the word to stop.
struct Planes {
    shutdown: tokio::sync::watch::Receiver<bool>,
    /// The oneshot adapters' rule, applied to the supervisor itself (review):
    /// a watch that CLOSED without ever publishing `true` is "no shutdown will
    /// ever be requested", never "shutdown now". Treating closure as a
    /// shutdown here while the adapters park would send the supervisor into a
    /// drain that waits on servers nobody signalled — and then return with
    /// both listeners still bound. Once closed, it is not polled any more.
    shutdown_closed: bool,
    native: tokio::task::JoinHandle<vtop_broker::BrokerResult<()>>,
    /// Said for the drain, which must not poll a task again that has ended.
    native_done: bool,
    kafka: tokio::task::JoinHandle<std::io::Result<()>>,
    kafka_done: bool,
    replica: tokio::task::JoinHandle<vtop_broker::BrokerResult<()>>,
    /// It lives through every change of role, and ends only once it is told to
    /// hand the lease back, which is after all of this.
    agent: tokio::task::JoinHandle<()>,
    /// When it was first seen that the node has to stop: what it does from then
    /// on counts towards [`STOP_LIMIT`].
    since: Option<tokio::time::Instant>,
}

/// See [`Planes::unless_ended`].
struct Ended<T> {
    why: Option<String>,
    done: Option<T>,
}

impl Planes {
    /// Wait until the node has to stop: `None` when it is told to, and the
    /// error when a plane has died under it. [`Self::since`] says from when on.
    ///
    /// That is fail-stop (review): a ready leader with a dead endpoint pins
    /// metadata to a leader nobody can reach, and readiness reads the slot, not
    /// the task. But the same watch that ends this also stops the servers, and
    /// `select!` does not order its arms — a listener finishing its orderly
    /// shutdown first must read as the shutdown it is, or the node would exit
    /// without releasing its lease (review, round three).
    ///
    /// It can be dropped and called again until it has returned.
    async fn ended(&mut self) -> Option<String> {
        let why = self.why_ended().await;
        self.since.get_or_insert_with(tokio::time::Instant::now);
        why
    }

    async fn why_ended(&mut self) -> Option<String> {
        loop {
            if *self.shutdown.borrow() {
                return None;
            }
            let (what, error) = tokio::select! {
                changed = self.shutdown.changed(), if !self.shutdown_closed => {
                    self.shutdown_closed = changed.is_err();
                    continue;
                }
                result = &mut self.native, if !self.native_done => {
                    self.native_done = true;
                    ("native server", why_it_ended(result))
                }
                // The Kafka listener is a plane like the others (#751): a
                // leader whose advertised Kafka endpoint is gone must not stay
                // ready.
                result = &mut self.kafka, if !self.kafka_done => {
                    self.kafka_done = true;
                    ("kafka gateway", why_it_ended(result))
                }
                result = &mut self.replica => ("replica server", why_it_ended(result)),
                // Nobody renews the lease any more, or follows who holds it.
                result = &mut self.agent => {
                    ("lease agent", why_it_ended(result.map(Ok::<_, String>)))
                }
            };
            if !*self.shutdown.borrow() {
                return Some(format!("candidate {what} {error}"));
            }
            if error != ENDED_EARLY {
                vtop_meta::stderr_line!("error during shutdown: {what} {error}");
            }
            return None;
        }
    }

    /// Let the native server, and the Kafka gateway if `kafka` gives it a time,
    /// end on the stop they were told of, and leave the time that the rest of
    /// the stop needs.
    async fn drain(&mut self, kafka: Option<Duration>, agent_drain: Duration) {
        let since = self.since.unwrap_or_else(tokio::time::Instant::now);
        // Aborted session futures cannot cancel a request already inside
        // `spawn_blocking`, so one can still be running after this (review).
        // The last commit is what waits for it.
        if !self.native_done {
            let limit = agent_drain.min(LONGEST_STEP);
            if drained(&mut self.native, limit, since, agent_drain)
                .await
                .is_err()
            {
                vtop_meta::stderr_line!(
                    "native drain ran out its budget; an admitted request may still \
                     be in flight — quiescing before release to serialize with it"
                );
            }
        }
        // Its `serve` returns once every session has finished the request it
        // was in (#751).
        if let Some(limit) = kafka.filter(|_| !self.kafka_done) {
            if let Err(limit) = drained(&mut self.kafka, limit, since, agent_drain).await {
                vtop_meta::stderr_line!(
                    "kafka gateway did not drain within {limit:?}; waiting a moment longer for \
                     its calls in flight before release"
                );
            }
        }
        // Aborted either way: a gateway that drained is done, one that did not
        // is waited for call by call, and the stand-in for no gateway never
        // ends on its own.
        self.kafka.abort();
    }

    /// What `work` comes to, or `Err` when the node has to stop before it is
    /// done. `work` then still gets `grace`, but no more than [`LONGEST_STEP`],
    /// and is dropped after that. Without any it is not asked again: that could
    /// begin its next step.
    async fn unless_ended<T>(
        &mut self,
        grace: Duration,
        work: impl std::future::Future<Output = T>,
    ) -> Result<T, Ended<T>> {
        let mut work = std::pin::pin!(work);
        let why = tokio::select! {
            biased;
            why = self.ended() => why,
            done = &mut work => return Ok(done),
        };
        let done = if grace.is_zero() {
            None
        } else {
            tokio::time::timeout(grace.min(LONGEST_STEP), work)
                .await
                .ok()
        };
        Err(Ended { why, done })
    }
}

const ENDED_EARLY: &str = "exited early";

fn why_it_ended<E: std::fmt::Display>(
    result: Result<Result<(), E>, tokio::task::JoinError>,
) -> String {
    match result {
        Ok(Ok(())) => ENDED_EARLY.to_owned(),
        Ok(Err(error)) => format!("exited: {error}"),
        Err(join) => format!(
            "task failed: {}",
            vtop_meta::task_ended(join.is_panic(), &join)
        ),
    }
}

/// Run `work` on a thread for blocking work. It reads or writes files, or waits
/// for a lock that somebody holds over that, and may never return: whoever
/// waits here can wait for something else too, and the runtime's other tasks go
/// on.
///
/// Dropped, this no longer waits, and `work` goes on until it returns. A process
/// that exits does not wait for it.
///
/// `what` is what ended, in the error for a panic.
async fn off_the_runtime<T: Send + 'static>(
    what: &str,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    // Where the caller's log lines go. A test captures those of its thread.
    let log = tracing::dispatcher::get_default(|log| log.clone());
    tokio::task::spawn_blocking(move || tracing::dispatcher::with_default(&log, work))
        .await
        .map_err(|error| {
            let why = vtop_meta::task_ended(error.is_panic(), &error);
            format!("{what} stopped unexpectedly: {why}")
        })
}

/// How long a node that stops waits for its last commit, and before it for the
/// calls that hold the broker. A disk that answers needs a moment. What the node
/// acknowledged is on the disk already.
const LAST_COMMIT_LIMIT: Duration = Duration::from_secs(5);

/// How long a leader or a follower that stops waits for its sessions. They are
/// ended and not asked to finish, so only one that waits for the disk takes
/// longer than a moment.
const SESSIONS_LIMIT: Duration = Duration::from_secs(5);

/// What a stop may take in all, less than the 60 seconds after which the chart
/// and the example unit kill the node.
const STOP_LIMIT: Duration = Duration::from_secs(55);

/// The most that one step of a stop gets because the lease agent may take that
/// long, which grows with the renew interval: its value with the default one.
const LONGEST_STEP: Duration = Duration::from_secs(15);

/// How long the servers of a node that stops `since` then may still drain, so
/// that its last commit and the end of its lease agent fit into [`STOP_LIMIT`].
///
/// `agent_drain` is what the agent may take. No more than [`LONGEST_STEP`] of it
/// is kept free: with a long renew interval the drain would get none, and an
/// agent needs it all only if metadata does not answer or an append holds its
/// lock.
fn time_to_drain(since: tokio::time::Instant, agent_drain: Duration) -> Duration {
    let hand_back = agent_drain.min(LONGEST_STEP);
    (STOP_LIMIT - LAST_COMMIT_LIMIT - hand_back).saturating_sub(since.elapsed())
}

/// Wait for the `server` of a node that stops `since` then to end, for `limit`
/// or what [`time_to_drain`] leaves of it, and answer that time if it did not.
async fn drained<T>(
    server: &mut tokio::task::JoinHandle<T>,
    limit: Duration,
    since: tokio::time::Instant,
    agent_drain: Duration,
) -> Result<(), Duration> {
    let limit = limit.min(time_to_drain(since, agent_drain));
    match tokio::time::timeout(limit, server).await {
        Ok(_) => Ok(()),
        Err(_) => Err(limit),
    }
}

/// The last commit of a role, after `calls_end`, or `None` if both are not done
/// within `limit`: an append on a disk that hangs is such a call, and holds the
/// lock that the commit needs.
async fn last_commit(
    limit: Duration,
    calls_end: impl std::future::Future<Output = ()>,
    commit: impl FnOnce() -> vtop_broker::BrokerResult<u64> + Send + 'static,
) -> Option<Result<u64, String>> {
    let commit = async {
        calls_end.await;
        off_the_runtime("the last commit", commit).await
    };
    match tokio::time::timeout(limit, commit).await {
        Ok(committed) => {
            Some(committed.and_then(|committed| committed.map_err(|error| error.to_string())))
        }
        Err(_) => {
            vtop_meta::stderr_line!(
                "warning: the calls in flight and the last commit did not end within {limit:?}, \
                 so the node stops without them. No acknowledged record depends on that. If the \
                 disk is not just very slow, look for I/O errors in the kernel log"
            );
            None
        }
    }
}

/// The end of a leadership: wait for the calls in flight, commit, acknowledge
/// nothing more, and only then `hand_back` the lease.
///
/// The commit waits for the appends that are under way, since each holds the
/// lock of the broker's state over its fsync. If one is stuck there, the lease
/// goes back all the same, or no replica could lead until this process ends.
/// That append is refused should its fsync still return, so the next leader need
/// not have its record.
async fn let_go_of_the_range(
    broker: &Arc<LocalBroker>,
    limit: Duration,
    calls_end: impl std::future::Future<Output = ()>,
    hand_back: impl std::future::Future<Output = ()>,
) -> Option<Result<u64, String>> {
    let last = Arc::clone(broker);
    let committed = last_commit(limit, calls_end, move || last.quiesce()).await;
    broker.stop_acknowledging();
    hand_back.await;
    committed
}

fn say_what_was_committed(role: &str, node: Uuid, committed: Option<Result<u64, String>>) {
    match committed {
        Some(Ok(committed)) => {
            vtop_meta::stdout_line!(
                "data_node_stopped role={role} node={node} committed={committed}"
            )
        }
        Some(Err(error)) => {
            vtop_meta::stderr_line!("final commit failed; recovery will handle it: {error}")
        }
        None => {}
    }
}

/// Tell the lease agent to hand the lease back and end, and wait for that until
/// `limit`.
///
/// The agent limits each of its calls to metadata, so with metadata that does
/// not answer it gives up by itself, normally before `limit`. The limit is for
/// an agent that does not get that far: one that waits for a lock, say, which
/// an append holds over its fsync on a disk that stopped answering.
///
/// An agent that has ended before it was told to handed nothing back.
/// `stand_in` does it then: a new agent that is told to stop before it begins
/// asks metadata what this node holds, hands that back, and does nothing else.
async fn hand_the_lease_back(
    release: &tokio::sync::watch::Sender<bool>,
    agent: tokio::task::JoinHandle<()>,
    stand_in: impl FnOnce() -> Result<crate::lease_agent::LeaseAgent, String>,
    limit: Duration,
) {
    const RUNS_OUT: &str = "If the lease was not handed back, it runs out on its deadline";
    // Asked once. An agent that ends unexpectedly after this, while it hands the
    // lease back, gets no stand-in: a warning says so, and the lease runs out.
    let has_ended = agent.is_finished();
    // `send` changes nothing when nobody listens any more.
    release.send_replace(true);
    let agent = if has_ended {
        match stand_in() {
            Ok(agent) => tokio::spawn(agent.run(release.subscribe())),
            Err(error) => {
                vtop_meta::stderr_line!(
                    "warning: the lease agent had ended, and none could take its place: \
                     {error}. {RUNS_OUT}"
                );
                return;
            }
        }
    } else {
        agent
    };
    match tokio::time::timeout(limit, agent).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => vtop_meta::stderr_line!(
            "warning: the lease agent ended unexpectedly: {error}. {RUNS_OUT}"
        ),
        Err(_) => vtop_meta::stderr_line!(
            "warning: the lease agent did not end within {limit:?}, so the node stops without \
             it. {RUNS_OUT}"
        ),
    }
}

/// The configured value, when it is a NAME worth looking up again.
///
/// A literal `host:port` is already as current as it will ever be, so keeping
/// it as a name-source buys nothing and costs a resolver query on every
/// reconnect for a peer that is simply down (review). `None` for those, which
/// every re-resolving path already treats as "nothing to look up".
fn name_source(configured: &str) -> Option<String> {
    if configured.parse::<std::net::SocketAddr>().is_ok() {
        return None;
    }
    Some(configured.to_owned())
}

/// The reason `configured` can never be a peer address, if there is one.
///
/// MALFORMED IS NOT ABSENT (review). A name with no port, an unbracketed IPv6
/// literal — whose last colon belongs to the address rather than to a port —
/// or a host with characters no resolver will ever accept, is not a peer that
/// has yet to appear; it is a peer that never will, and no amount of
/// re-resolution fixes it. Tolerating those would start the node and spend the
/// rest of its life looking up something unlookuppable, which is exactly the
/// quiet misconfiguration the placeholder is meant to keep DISTINGUISHABLE
/// from a startup race.
pub(crate) fn malformed_endpoint(configured: &str) -> Option<String> {
    let Some((host, port)) = configured.rsplit_once(':') else {
        return Some("it has no port; a peer address is host:port".to_owned());
    };
    if port.parse::<u16>().is_err() {
        return Some(format!(
            "{port:?} is not a port; a peer address is host:port"
        ));
    }
    if host.is_empty() {
        return Some("it has no host; a peer address is host:port".to_owned());
    }
    // A bracketed host is an IPv6 literal and nothing else, so it is checked as
    // one. `[]` and `[peer]` both reached the resolver before, because the
    // bracket rule only ran when the host already contained a colon (review).
    if let Some(inner) = host.strip_prefix('[') {
        let Some(inner) = inner.strip_suffix(']') else {
            return Some(format!("{host:?} opens a bracket it never closes"));
        };
        // A zone id is part of the syntax and not part of the address, so it
        // is set aside before parsing — and then checked, because
        // `ToSocketAddrs` accepts only NUMERIC scopes. `%eth0` never resolves
        // on any platform this runs on, so accepting it — as an earlier
        // revision of this did, in its own test — waves through an address
        // that is permanently unusable, which is the exact class this
        // function exists to separate from a peer that is merely absent
        // (review).
        let (addr, scope) = match inner.split_once('%') {
            Some((addr, scope)) => (addr, Some(scope)),
            None => (inner, None),
        };
        if addr.parse::<std::net::Ipv6Addr>().is_err() {
            return Some(format!(
                "{host:?} is bracketed, which means an IPv6 literal, and {addr:?} is not one"
            ));
        }
        if let Some(scope) = scope {
            if scope.is_empty() || scope.parse::<u32>().is_err() {
                return Some(format!(
                    "{host:?} carries the scope {scope:?}, and only a numeric scope resolves \
                     — use the interface index, as in [{addr}%3]"
                ));
            }
        }
        return None;
    }
    if host.ends_with(']') {
        return Some(format!("{host:?} closes a bracket it never opened"));
    }
    if host.contains(':') {
        return Some(format!(
            "{host:?} looks like an unbracketed IPv6 address, so the last colon is part \
             of the address and not a port separator; write it as [{host}]:{port}"
        ));
    }
    // Everything a resolver could accept is a hostname or an IPv4 literal, and
    // both are drawn from this set. A character outside it — a slash, a space,
    // an @ — is a configuration mistake dressed as a transient one (review).
    if let Some(bad) = host
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || *c == '.' || *c == '-' || *c == '_'))
    {
        return Some(format!(
            "{host:?} contains {bad:?}, which no hostname or address may hold"
        ));
    }
    // A SINGLE TRAILING DOT IS THE DNS ROOT LABEL, not an empty one (review).
    // An absolute name is what an operator writes to stop the resolver
    // appending search domains — exactly the right thing to write in a
    // cluster — and rejecting it would refuse startup over correct config.
    // Everything else empty is still a mistake: a leading dot, or two in a row.
    let labels = host.strip_suffix('.').unwrap_or(host);
    // DNS bounds the whole name as well as each label, and a name can breach
    // the total while every label is legal — four labels of 63, 63, 63 and 62
    // clear the per-label rule and cannot be encoded (review). 253 is the
    // textual limit; the root dot, already stripped above, does not count
    // toward it.
    if labels.len() > 253 {
        return Some(format!(
            "the name is {} bytes, and DNS cannot encode one over 253",
            labels.len()
        ));
    }
    // DNS cannot encode a label over 63 bytes, so one that is longer is a name
    // that can never resolve rather than one that has not yet (review).
    if let Some(long) = labels.split('.').find(|label| label.len() > 63) {
        return Some(format!(
            "the label {:?} is {} bytes, and DNS cannot encode one over 63",
            &long[..63.min(long.len())],
            long.len()
        ));
    }
    if labels.is_empty() || labels.split('.').any(|label| label.is_empty()) {
        return Some(format!(
            "{host:?} has an empty label; a name is dot-separated, and only a single \
             trailing dot is meaningful (it is the root)"
        ));
    }
    None
}

/// The address a peer's name holds right now, or a placeholder when it holds
/// none yet (#367).
///
/// A name that does not resolve at startup is not a configuration error. In a
/// replica set whose members are created together every member is in that
/// position for some of its neighbours, and refusing to start over it turns an
/// ordinary startup race into a crash loop — which is what the pod events
/// showed, read as a broken node rather than a name that had not been
/// published yet.
///
/// Both users of this address look the name up again before they use it: the
/// replication driver on every connect, the promotion probe on every probe.
/// So the placeholder's only job is to be a `SocketAddr`-shaped nothing in the
/// meantime, and `0.0.0.0:0` is the one that fails a connect immediately
/// instead of waiting out a timeout against something real.
///
/// It is announced rather than swallowed. A misspelt peer would otherwise
/// start quietly and fail later as an absent replica, which is a much harder
/// thing to read than a line at startup saying which name did not answer.
fn first_address_of(host: &str) -> Result<std::net::SocketAddr, String> {
    if let Some(why) = malformed_endpoint(host) {
        return Err(format!("peer {host:?} cannot be an address: {why}"));
    }
    match vtop_meta::resolve_endpoint(host) {
        Ok(addr) => Ok(addr),
        Err(error) => {
            vtop_meta::stderr_line!(
                "peer {host} does not resolve yet ({error}); it will be looked up again \
                 before each use, and stays unreachable until it answers"
            );
            Ok(std::net::SocketAddr::from(([0, 0, 0, 0], 0)))
        }
    }
}

/// How long a new leader waits for a write quorum of replica streams before
/// it serves anyway (#750). Unchanged from the wait it replaces: the deadline
/// only matters when no quorum is reachable at all.
const STREAM_WAIT_DEADLINE: Duration = Duration::from_secs(10);

/// What a new leader found when it stopped waiting for its replica streams.
#[derive(Clone, Debug, PartialEq, Eq)]
struct StreamWait {
    /// Streams connected when the wait ended.
    connected: usize,
    /// Peers the leader replicates to.
    peers: usize,
    /// Streams a write quorum needs: a majority of the replica set, less
    /// the leader itself.
    needed: usize,
    /// How long the wait took.
    waited: Duration,
    /// Peers whose stream was not connected when the wait ended.
    missing: Vec<Uuid>,
}

impl StreamWait {
    fn has_quorum(&self) -> bool {
        self.connected >= self.needed
    }
}

/// Wait until a WRITE QUORUM of `peers` has a connected replica stream, or
/// `deadline` passes, whichever comes first (#750).
///
/// It used to wait for EVERY stream, so that the first quorum produce would
/// not race the dials. A produce needs a quorum, not every stream
/// (`NetworkedReplicaSet` stops at [`write_quorum_followers`] acks), and a
/// leader built by a failover is by definition one peer short: the node that
/// just went away. Waiting for its stream cost every failover the whole ten
/// seconds. Nothing else depends on the wait: the promotion's committed
/// boundary was established by the probe before the build, and a stream that
/// connects later opens reconciled against this leader (#641). The streams
/// still missing keep dialling in the background.
///
/// The deadline and the fall-through are kept: a leader may be started
/// against deliberately dead followers, and with no quorum it serves anyway
/// and answers produces "quorum not reached" (retryable). `connected` is a
/// closure, and the clock is tokio's, so the wait is testable on a paused
/// clock without sockets.
///
/// [`write_quorum_followers`]: vtop_broker::replication::write_quorum_followers
async fn wait_for_write_quorum(
    peers: &[Uuid],
    deadline: Duration,
    connected: impl Fn(Uuid) -> bool,
) -> StreamWait {
    let needed = vtop_broker::replication::write_quorum_followers(1 + peers.len());
    let started = tokio::time::Instant::now();
    loop {
        let missing: Vec<Uuid> = peers
            .iter()
            .copied()
            .filter(|node| !connected(*node))
            .collect();
        let up = peers.len() - missing.len();
        let waited = started.elapsed();
        if up >= needed || waited >= deadline {
            return StreamWait {
                connected: up,
                peers: peers.len(),
                needed,
                waited,
                missing,
            };
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// `node <uuid> at <addr>` for each follower, the way the stream-wait
/// messages name a peer: an operator checks reachability by address.
fn describe_peers(followers: &[NetworkFollowerConfig]) -> Vec<(Uuid, String)> {
    followers
        .iter()
        .map(|follower| {
            let addr = follower
                .host
                .clone()
                .unwrap_or_else(|| follower.addr.to_string());
            (
                follower.node_id,
                format!("node {} at {addr}", follower.node_id),
            )
        })
        .collect()
}

/// Say what the stream wait found, when it is anything but "every stream is
/// up" (#750). Silent before: the deadline fell through without a word.
fn report_stream_wait(range: Uuid, epoch: u64, wait: &StreamWait, peers: &[(Uuid, String)]) {
    if wait.connected == wait.peers {
        return;
    }
    let missing = wait
        .missing
        .iter()
        .map(|node| {
            peers
                .iter()
                .find(|(id, _)| id == node)
                .map(|(_, described)| described.clone())
                .unwrap_or_else(|| format!("node {node}"))
        })
        .collect::<Vec<_>>()
        .join(", ");
    let waited_ms = u64::try_from(wait.waited.as_millis()).unwrap_or(u64::MAX);
    if wait.has_quorum() {
        tracing::info!(
            %range,
            epoch,
            connected = wait.connected,
            peers = wait.peers,
            needed = wait.needed,
            waited_ms,
            missing = %missing,
            "range {range} at epoch {epoch}: serving with {} of {} replica streams connected \
             (a write quorum needs {}); the stream to {missing} is down and is retried in the \
             background, so nothing is needed unless it stays down",
            wait.connected,
            wait.peers,
            wait.needed,
        );
    } else {
        tracing::warn!(
            %range,
            epoch,
            connected = wait.connected,
            peers = wait.peers,
            needed = wait.needed,
            waited_ms,
            missing = %missing,
            "range {range} at epoch {epoch}: no write quorum of replica streams after {:.1} s \
             ({} of {} needed). This node leads the range and is serving, so produces are \
             answered 'quorum not reached' (retryable) until a follower connects. Check that \
             the replica ports of {missing} are reachable from this node",
            wait.waited.as_secs_f64(),
            wait.connected,
            wait.needed,
        );
    }
}

/// A candidate's current shape (#284).
enum Phase {
    Following(Arc<InProcessFollower>),
    Leading {
        broker: Arc<LocalBroker>,
        publisher: Arc<crate::lease_agent::BrokerLeasePublisher>,
        /// Held so the follower drivers live exactly as long as the role.
        _replicas: Arc<NetworkedReplicaSet>,
        /// The boundary-marker driver (#240): publishes each promoted
        /// epoch's high-water mark once its marker is quorum-acked, and is
        /// aborted with the role so it can never run against the next
        /// leader build's publisher.
        _boundary_driver: Aborting,
    },
    Transitioning,
}

/// How often a leader looks after what a range nobody writes to leaves undone.
const TEND_INTERVAL: Duration = Duration::from_secs(1);

/// How often it tries a failed read of its log again, and a producer epoch the
/// disk refused. Longer than [`TEND_INTERVAL`]: each try may write the whole
/// producer epoch journal, or read as much as a consumer asked for, and the
/// range waits meanwhile. After each try that fails the pause doubles, up to
/// [`LOG_RECHECK_LONGEST`]: a damaged disk can take many seconds to say so.
const LOG_RECHECK_INTERVAL: Duration = Duration::from_secs(10);
const LOG_RECHECK_LONGEST: Duration = Duration::from_secs(300);

/// [`tend_leader`] for a leader of `config`, which also stores its committed
/// mark at each round if it has a lease: a killed one is a follower next.
fn tend_configured_leader(config: &DataNodeConfig, broker: &Arc<LocalBroker>) {
    tend_leader(broker);
    if config.lease.is_none() {
        return;
    }
    let broker = Arc::downgrade(broker);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(TEND_INTERVAL).await;
            let Some(broker) = broker.upgrade() else {
                return;
            };
            let _ = tokio::task::spawn_blocking(move || broker.store_mark_now()).await;
        }
    });
}

/// How often a replica looks whether its producer epoch journal should be
/// shortened. Nearly always the answer is no, after one look at a few numbers.
const SHORTEN_INTERVAL: Duration = Duration::from_secs(10);

/// Let `shorten` look after the producer epoch journal of `replica` for as long
/// as that lives (#727). A task of its own: a pass over a full journal takes
/// seconds, and nothing else may wait for it.
fn shorten_the_producer_journal<R: Send + Sync + 'static>(
    replica: &Arc<R>,
    shorten: fn(&std::sync::Weak<R>) -> u64,
) {
    let replica = Arc::downgrade(replica);
    tokio::spawn(async move {
        while replica.strong_count() > 0 {
            let of = replica.clone();
            let ended = tokio::task::spawn_blocking(move || shorten(&of)).await;
            if let Err(problem) = ended {
                if problem.is_panic() {
                    tracing::error!(
                        problem = %vtop_meta::task_ended(true, &problem),
                        "shortening a producer epoch journal ended in a defect. The journal is \
                         whole and producers go on, but it may not get shorter until this node \
                         restarts"
                    );
                }
            }
            tokio::time::sleep(SHORTEN_INTERVAL).await;
        }
    });
}

/// Look after what a request would settle, for as long as `broker` lives
/// (#727): an epoch-history write the disk refused, a read of the log that
/// failed, a producer epoch the disk refused, and a boundary a v1 promotion may
/// not show yet. A leader nobody asks would stay refused, with its alert
/// firing, long after there is room again or the other node is back. A few
/// atomic loads and an uncontended lock a second while nothing is owed. It
/// holds the broker only for the try, so it keeps no demoted leader alive.
pub(crate) fn tend_leader(broker: &Arc<LocalBroker>) {
    shorten_the_producer_journal(broker, LocalBroker::shorten_producer_journal);
    let broker = Arc::downgrade(broker);
    tokio::spawn(async move {
        let mut log_rechecked: Option<std::time::Instant> = None;
        let mut log_pause = LOG_RECHECK_INTERVAL;
        loop {
            tokio::time::sleep(TEND_INTERVAL).await;
            let Some(broker) = broker.upgrade() else {
                return;
            };
            let waits = broker.inherited_unproven();
            if broker.epoch_history_write_pending() {
                let owed = Arc::clone(&broker);
                let retry = tokio::task::spawn_blocking(move || owed.retry_epoch_history_write());
                // Still waiting, or the runtime is going down: either way the
                // next round, if there is one, finds out.
                let _ = retry.await;
            }
            let recheck_owed = || {
                let failing = broker.log_failing();
                failing.read == Some(true) || failing.producer_epoch
            };
            if !recheck_owed() {
                log_pause = LOG_RECHECK_INTERVAL;
            } else if log_rechecked.is_none_or(|at| at.elapsed() >= log_pause) {
                let owed = Arc::clone(&broker);
                // As above: the next round finds out.
                let _ = tokio::task::spawn_blocking(move || owed.recheck_log()).await;
                log_rechecked = Some(std::time::Instant::now());
                log_pause = (log_pause * 2).min(LOG_RECHECK_LONGEST);
            }
            let range = broker.range().clone();
            let tend = move || broker.tend_inherited(std::time::Instant::now());
            // While a boundary waits this takes the lease view, which an
            // append holds through its fsync: off the runtime then.
            let news = if waits {
                tokio::task::spawn_blocking(tend).await.ok().flatten()
            } else {
                tend()
            };
            if let Some(news) = news {
                report_inherited(&range, news);
            }
        }
    });
}

fn report_inherited(range: &RangeIdentity, news: InheritedNews) {
    match news {
        InheritedNews::Settled {
            fencing_epoch,
            mark,
        } => tracing::info!(
            range = %range.range_id,
            topic = %range.topic,
            fencing_epoch,
            mark,
            "the records this leader inherited are committed; reads go on to the end of the log \
             again"
        ),
        InheritedNews::Waiting(wait) => {
            let inherited_epoch = named_or_unknown(wait.inherited_epoch);
            let rival_epoch = named_or_unknown(wait.rival.map(|rival| rival.epoch));
            let rival_node = named_or_unknown(wait.rival.and_then(|rival| rival.holder));
            tracing::warn!(
                range = %range.range_id,
                topic = %range.topic,
                fencing_epoch = wait.fencing_epoch,
                mark = wait.mark,
                offset = wait.offset,
                reads_wait = wait.reads_wait,
                %inherited_epoch,
                %rival_epoch,
                %rival_node,
                "records an older epoch wrote are on a quorum, but another leader may have \
                 written others at the same offsets, so they are not acknowledged yet, and not \
                 shown if reads_wait is true. No record is lost. Any new record on this range \
                 ends the wait. {} If nobody writes to the topic, produce one record to it \
                 (runbook: Promotion boundary stuck)",
                what_a_return_does(&wait)
            );
        }
    }
}

/// What the operator may expect from starting `rival_node` again.
fn what_a_return_does(wait: &InheritedWait) -> &'static str {
    if wait.a_return_can_end_it {
        "So does the return of rival_node, if it wrote nothing there, unless this line then \
         names another node."
    } else {
        "Nothing else does, the return of a node included."
    }
}

fn named_or_unknown<T: std::fmt::Display>(value: Option<T>) -> String {
    value.map_or_else(|| "unknown".to_owned(), |value| value.to_string())
}

/// A task that must not outlive its owner: aborted on drop, so a driver
/// spawned for one leader build can never touch the next.
struct Aborting(tokio::task::JoinHandle<()>);

impl Drop for Aborting {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A leader BUILT but not yet serving: nothing in it is installed,
/// promoted, or reachable until the supervisor rechecks the verdict — a
/// lease lost during this build must win over the build (review P0).
struct BuiltLeader {
    broker: Arc<LocalBroker>,
    status: Arc<dyn ReplicaPeerHandler>,
    replicas: Arc<NetworkedReplicaSet>,
}

/// Say, at INFO, that a follower ignores a `group_commit:` section (#752). A
/// disabled section is accepted on a follower so one config can be shared
/// across roles; an enabled one never reaches here, it was refused at startup.
fn note_group_commit_ignored(config: &DataNodeConfig) {
    if config.group_commit.is_some() {
        tracing::info!(
            range = %config.range.range_id,
            "this follower ignores its `group_commit` section: a follower never takes a \
             produce request, so group commit applies only on the node that leads range {}. \
             Nothing is needed; the section is kept so one config can be shared across roles",
            config.range.range_id
        );
    }
}

/// Attach the group commit the node's `group_commit:` section asks for to a
/// leader's broker (#752), and say so at INFO: whether concurrent produce
/// requests share a barrier changes what an operator sees in latency and in
/// the `vtop_broker_group_commit_*` series. Called by every place a leader's
/// broker is built (`run_leader`, both branches, and a candidate's
/// `build_leader_phase`), so a promoted candidate batches exactly as a
/// configured leader does. A section the config refused never reaches here
/// (`refuse_group_commit_misuse` runs before a port is bound); a refusal from
/// the broker anyway is a startup error, not a node that serves without it.
fn with_configured_group_commit(
    broker: LocalBroker,
    config: &DataNodeConfig,
) -> Result<LocalBroker, String> {
    let Some(settings) = crate::config::group_commit_in_force(config.group_commit.as_ref()) else {
        // Off (`enabled: false`, or the default if it were off): the only
        // thing worth saying is a section that was tuned and then left off,
        // which would otherwise read as a node that ignores its config.
        if config.group_commit.as_ref().is_some_and(|section| {
            *section
                != crate::config::GroupCommitSection {
                    enabled: false,
                    ..Default::default()
                }
        }) {
            tracing::warn!(
                range = %config.range.range_id,
                "group commit is off for range {} although `group_commit` sets other values: \
                 `group_commit.enabled` is false, so every produce request keeps its own fsync \
                 and replication round and those values are not used. Set \
                 `group_commit.enabled: true` to use them, or remove them",
                config.range.range_id
            );
        }
        return Ok(broker);
    };
    let broker = broker
        .with_group_commit(settings.clone())
        .map_err(|error| format!("group_commit: {error}. The node did not start"))?;
    tracing::info!(
        range = %config.range.range_id,
        max_delay_ms = settings.max_delay.as_millis() as u64,
        max_records = settings.max_records,
        max_bytes = settings.max_bytes,
        max_pending_requests = settings.max_pending_requests,
        "group commit on for range {}: window {} ms, up to {} records or {} bytes per group, \
         at most {} queued. Concurrent produce requests share one fsync and one replication \
         round; each is still acknowledged only after both. Set `group_commit.enabled: false` \
         to return to one barrier per request",
        config.range.range_id,
        settings.max_delay.as_millis(),
        settings.max_records,
        settings.max_bytes,
        settings.max_pending_requests,
    );
    Ok(broker)
}

/// Open the range of a candidate that follows again.
fn open_to_follow(
    config: &DataNodeConfig,
    range: &RangeIdentity,
    roll: SegmentRoll,
    meta: &MetaFencingEpoch,
) -> Result<Arc<InProcessFollower>, String> {
    let creation = RangeCreation::from_config(config);
    let (set, _) = open_range(&config.data_dir, config.segment_id, range, roll, creation)?;
    let epochs = ProducerEpochJournal::open(config.data_dir.join("epochs"))
        .map_err(|error| error.to_string())?;
    build_follower(config, range, meta, set, epochs)
}

/// A follower over an open range: a node that only follows, or the follower
/// half of a candidate.
fn build_follower(
    config: &DataNodeConfig,
    range: &RangeIdentity,
    meta: &MetaFencingEpoch,
    set: SegmentSet,
    epochs: ProducerEpochJournal,
) -> Result<Arc<InProcessFollower>, String> {
    // The truncation guard's durable floor (#240): the highest cluster HWM
    // this replica observed, clamped to its own durability when it was
    // observed. Read BEFORE the follower is built so the guard is armed from
    // the first fence after a restart — the in-memory cell alone re-arms
    // only after the lease watcher adopts the current epoch and the next HWM
    // frame lands, which is precisely the window a new leader's
    // fence-and-reconcile arrives in.
    //
    // Reopened on every role flip, deliberately: the leading phase's
    // broker holds its own committed cell, and stored it here when it
    // was quiesced (#727), so this file is the only continuity the
    // truncation guard has across a demotion. Reopening is one read
    // of a 104-byte file.
    let committed_floor = committed_floor(&Env::real(), &config.data_dir)?;
    let follower = Arc::new(
        InProcessFollower::new(
            config.node_uuid,
            set,
            epochs,
            range.clone(),
            config.fencing_epoch,
            meta.clone(),
            ClusterCommittedOffset::new(committed_floor.floor()),
        )
        .map_err(|error| error.to_string())?,
    );
    // Epoch history on real disk (#240): which fencing epoch wrote each
    // stretch of this replica's log. Promotion cannot compare two replicas'
    // offsets without it — a bare offset says where a replica is, not whose
    // writes put it there.
    follower.set_fencing_epoch_journal(
        vtop_broker::fencing_epochs::FencingEpochJournal::open(
            config.data_dir.join("fencing-epochs"),
        )
        .map_err(|error| error.to_string())?,
    );
    keep_the_floor(&follower, committed_floor, config.range.range_id);
    if let Some(retention) = &config.retention {
        // Followers reclaim by their own policy exactly as they roll at
        // their own bound: the leader replicates offsets, not files (#290).
        follower.set_retention(Some(vtop_log::RetentionPolicy {
            max_total_bytes: retention.max_total_bytes,
        }));
    }
    shorten_the_producer_journal(&follower, InProcessFollower::shorten_producer_journal);
    Ok(follower)
}

/// The range of a candidate that takes over, open, and the streams to its
/// followers, started.
struct OpenedToLead {
    set: SegmentSet,
    epochs: ProducerEpochJournal,
    follower_ids: Vec<Uuid>,
    peer_addrs: Vec<(Uuid, String)>,
    replicas: Arc<NetworkedReplicaSet>,
}

fn open_to_lead(
    config: &DataNodeConfig,
    range: &RangeIdentity,
    peers: &[crate::config::FollowerPeerConfig],
    roll: SegmentRoll,
) -> Result<OpenedToLead, String> {
    let creation = RangeCreation::from_config(config);
    let (set, _) = open_range(&config.data_dir, config.segment_id, range, roll, creation)?;
    let epochs = ProducerEpochJournal::open(config.data_dir.join("epochs"))
        .map_err(|error| error.to_string())?;
    let follower_configs = peers
        .iter()
        .map(|peer| {
            Ok(NetworkFollowerConfig {
                node_id: peer.node_uuid,
                addr: first_address_of(&peer.addr)?,
                host: name_source(&peer.addr),
                server_name: peer.server_name.clone(),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(OpenedToLead {
        set,
        epochs,
        follower_ids: follower_configs.iter().map(|f| f.node_id).collect(),
        peer_addrs: describe_peers(&follower_configs),
        replicas: Arc::new(start_replica_set(config, follower_configs)?),
    })
}

/// Build the leader half of a candidate: replica set from peers minus
/// self, broker over the reopened range, transfer surface. PURE
/// CONSTRUCTION — the promotion completes in the supervisor, after it has
/// confirmed the verdict that ordered this build still stands.
async fn build_leader_phase(
    config: &DataNodeConfig,
    range: &RangeIdentity,
    peers: &[crate::config::FollowerPeerConfig],
    roll: SegmentRoll,
    meta: &MetaFencingEpoch,
    fencing_epoch: u64,
) -> Result<BuiltLeader, String> {
    // Both halves read files, so each runs off the runtime, with copies of
    // what it needs: whoever waits here may stop waiting.
    let opened = {
        let (config, range, peers) = (config.clone(), range.clone(), peers.to_vec());
        off_the_runtime("the opening of the range", move || {
            open_to_lead(&config, &range, &peers, roll)
        })
        .await??
    };
    // A write quorum of streams, not every stream (#750): after a failover
    // one peer is the node that just went away. This runs in the
    // SUPERVISOR, not the agent loop, so renewals continue underneath it.
    let wait = wait_for_write_quorum(&opened.follower_ids, STREAM_WAIT_DEADLINE, |node| {
        opened.replicas.follower_connected(node) == Some(true)
    })
    .await;
    report_stream_wait(range.range_id, fencing_epoch, &wait, &opened.peer_addrs);
    let (config, range, peers) = (config.clone(), range.clone(), peers.to_vec());
    let meta = meta.clone();
    off_the_runtime("the build of the leader", move || {
        finish_leader(opened, &config, &range, &peers, &meta)
    })
    .await?
}

/// The second half of [`build_leader_phase`], once the streams stand.
fn finish_leader(
    opened: OpenedToLead,
    config: &DataNodeConfig,
    range: &RangeIdentity,
    peers: &[crate::config::FollowerPeerConfig],
    meta: &MetaFencingEpoch,
) -> Result<BuiltLeader, String> {
    let OpenedToLead {
        set,
        epochs,
        replicas,
        ..
    } = opened;
    let broker = LocalBroker::with_replication(
        set,
        epochs,
        range.clone(),
        config.fencing_epoch,
        meta.clone(),
        config.node_uuid,
        Some(leader_cluster_cell(&config.data_dir)?),
        Some(Arc::clone(&replicas) as Arc<dyn ReplicaSet>),
    )
    .map_err(|error| error.to_string())?;
    let broker = Arc::new(with_configured_group_commit(broker, config)?);
    broker.set_fencing_epoch_journal(
        vtop_broker::fencing_epochs::FencingEpochJournal::open(
            config.data_dir.join("fencing-epochs"),
        )
        .map_err(|error| error.to_string())?,
    );
    broker.set_committed_floor(committed_floor(&Env::real(), &config.data_dir)?);
    if let Some(retention) = &config.retention {
        broker.set_retention(Some(vtop_log::RetentionPolicy {
            max_total_bytes: retention.max_total_bytes,
        }));
    }
    tend_configured_leader(config, &broker);
    // As in `run_leader` (#641): sessions open reconciled against this
    // leader. Until the supervisor adopts the granted epoch the broker holds
    // none, and its sessions wait for it rather than fence at nothing.
    replicas.reconcile_followers_against(
        Arc::downgrade(&broker) as std::sync::Weak<dyn vtop_broker::replication::LeaderLineage>
    );
    // The transfer surface a leader owes the repair plane, gated on the
    // symmetric allowlist: peers minus self, plus any named repair
    // destinations. BUILT here, INSTALLED by the supervisor — nothing this
    // function does may take effect before the verdict recheck.
    let status = Arc::new(LeaderStatusReplica {
        broker: Arc::clone(&broker),
        node_id: config.node_uuid,
        transfer: LeaderSegmentTransferHandler::new(Arc::clone(&broker)),
        transfer_allowed: peers
            .iter()
            .map(|peer| peer.node_uuid)
            .chain(config.transfer_peers.iter().copied())
            .collect(),
        peer_verified: config.replica_transport.is_tls(),
    }) as Arc<dyn ReplicaPeerHandler>;
    Ok(BuiltLeader {
        broker,
        status,
        replicas,
    })
}

// ---------------------------------------------------------------------------
// Candidate mode (#284): the role follows the lease.
// ---------------------------------------------------------------------------

/// The replica-plane handler behind a candidate's listener, which outlives
/// any one role (#284). The socket binds once; the delegate swaps at role
/// transitions — `InProcessFollower` while following, `LeaderStatusReplica`
/// while leading, and the trait's refusing defaults mid-transition — so no
/// address ever moves, which is the property a Kubernetes pod needs and the
/// live-chaos harness's port-takeover choreography exists to work around.
struct SwitchingReplicaHandler {
    node_uuid: Uuid,
    delegate: std::sync::RwLock<Arc<dyn ReplicaPeerHandler>>,
    /// The nodes allowed to append to, fence or send a high-water mark to
    /// this candidate: the rest of the range's replica set. `None` allows any
    /// peer the transport admitted. A certificate from the plane's CA is not
    /// membership of the set, and a deployment may use one CA for client
    /// certificates too.
    writers: Option<std::collections::HashSet<Uuid>>,
}

/// The delegate installed mid-transition: every method inherits the trait's
/// refusing defaults, so a request that races a role change is refused
/// rather than served by a half-built role.
struct TransitioningHandler {
    node_uuid: Uuid,
}

impl ReplicaPeerHandler for TransitioningHandler {
    fn node_id(&self) -> Uuid {
        self.node_uuid
    }

    fn apply_append(
        &self,
        _peer: Option<Uuid>,
        _request: &vtop_protocol::ReplicaAppendRequest,
    ) -> Result<vtop_protocol::ReplicaAppendResponse, (vtop_protocol::ErrorCode, String)> {
        Err((
            vtop_protocol::ErrorCode::InvalidRequest,
            "this candidate is mid role-transition; retry".to_owned(),
        ))
    }

    fn apply_append_batch(
        &self,
        _peer: Option<Uuid>,
        _requests: &[vtop_protocol::ReplicaAppendRequest],
    ) -> Result<vtop_protocol::ReplicaAppendResponse, (vtop_protocol::ErrorCode, String)> {
        Err((
            vtop_protocol::ErrorCode::InvalidRequest,
            "this candidate is mid role-transition; retry".to_owned(),
        ))
    }

    fn observe_hwm(
        &self,
        _peer: Option<Uuid>,
        _update: &vtop_protocol::CommittedHwmUpdate,
    ) -> Result<(), (vtop_protocol::ErrorCode, String)> {
        Err((
            vtop_protocol::ErrorCode::InvalidRequest,
            "this candidate is mid role-transition; retry".to_owned(),
        ))
    }

    fn status(
        &self,
        _range: &vtop_protocol::RangeIdentity,
    ) -> Result<vtop_protocol::ReplicaStatusResponse, (vtop_protocol::ErrorCode, String)> {
        Err((
            vtop_protocol::ErrorCode::InvalidRequest,
            "this candidate is mid role-transition; retry".to_owned(),
        ))
    }
}

impl SwitchingReplicaHandler {
    fn new(node_uuid: Uuid) -> Self {
        Self {
            node_uuid,
            delegate: std::sync::RwLock::new(Arc::new(TransitioningHandler { node_uuid })),
            writers: None,
        }
    }

    /// Admit writes only from `writers`, the rest of the replica set.
    fn restricted_to(mut self, writers: impl IntoIterator<Item = Uuid>) -> Self {
        self.writers = Some(writers.into_iter().collect());
        self
    }

    fn install(&self, delegate: Arc<dyn ReplicaPeerHandler>) {
        *self
            .delegate
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = delegate;
    }

    fn transitioning(&self) {
        self.install(Arc::new(TransitioningHandler {
            node_uuid: self.node_uuid,
        }));
    }

    fn current(&self) -> Arc<dyn ReplicaPeerHandler> {
        Arc::clone(
            &self
                .delegate
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        )
    }
}

impl ReplicaPeerHandler for SwitchingReplicaHandler {
    fn node_id(&self) -> Uuid {
        self.node_uuid
    }

    // The peer goes on to the installed role, which judges it against the
    // lease holder (R8).
    fn apply_append(
        &self,
        peer: Option<Uuid>,
        request: &vtop_protocol::ReplicaAppendRequest,
    ) -> Result<vtop_protocol::ReplicaAppendResponse, (vtop_protocol::ErrorCode, String)> {
        self.current().apply_append(peer, request)
    }

    fn apply_append_batch(
        &self,
        peer: Option<Uuid>,
        requests: &[vtop_protocol::ReplicaAppendRequest],
    ) -> Result<vtop_protocol::ReplicaAppendResponse, (vtop_protocol::ErrorCode, String)> {
        self.current().apply_append_batch(peer, requests)
    }

    fn observe_hwm(
        &self,
        peer: Option<Uuid>,
        update: &vtop_protocol::CommittedHwmUpdate,
    ) -> Result<(), (vtop_protocol::ErrorCode, String)> {
        self.current().observe_hwm(peer, update)
    }

    fn fence(
        &self,
        peer: Option<Uuid>,
        range: &vtop_protocol::RangeIdentity,
        fencing_epoch: u64,
        leader_epoch_starts: &[vtop_broker::fencing_epochs::EpochStart],
    ) -> Result<vtop_protocol::ReplicaFenceResponse, (vtop_protocol::ErrorCode, String)> {
        self.current()
            .fence(peer, range, fencing_epoch, leader_epoch_starts)
    }

    fn authorize_writer(
        &self,
        peer: Option<Uuid>,
    ) -> Result<(), (vtop_protocol::ErrorCode, String)> {
        // No set, or no identity to judge (a plaintext plane, which the
        // transport knob documents as unauthenticated): the plane's own rules.
        let (Some(writers), Some(peer)) = (&self.writers, peer) else {
            return Ok(());
        };
        if writers.contains(&peer) {
            return Ok(());
        }
        Err((
            vtop_protocol::ErrorCode::InvalidRequest,
            format!(
                "{peer} is not a member of this range's replica set (`peers`), so it may not \
                 append to, fence or advance this replica; a certificate from the replica CA \
                 proves a trusted peer, not a member"
            ),
        ))
    }

    fn status(
        &self,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<vtop_protocol::ReplicaStatusResponse, (vtop_protocol::ErrorCode, String)> {
        self.current().status(range)
    }

    fn session_status(
        &self,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<vtop_broker::replication::SessionStatus, (vtop_protocol::ErrorCode, String)> {
        self.current().session_status(range)
    }

    fn compare(
        &self,
        peer: Option<Uuid>,
        requests: &[vtop_protocol::ReplicaAppendRequest],
    ) -> Result<vtop_protocol::ReplicaAppendResponse, (vtop_protocol::ErrorCode, String)> {
        self.current().compare(peer, requests)
    }

    fn epoch_history(
        &self,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<Vec<vtop_protocol::ReplicaEpochStart>, (vtop_protocol::ErrorCode, String)> {
        self.current().epoch_history(range)
    }

    fn known_epochs(
        &self,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<vtop_broker::replication::ReplicaEpochs, (vtop_protocol::ErrorCode, String)> {
        self.current().known_epochs(range)
    }

    fn list_sealed_segments(
        &self,
        peer: Uuid,
        range: &vtop_protocol::RangeIdentity,
        fencing_epoch: u64,
    ) -> Result<Vec<vtop_protocol::SealedSegmentEntry>, (vtop_protocol::ErrorCode, String)> {
        self.current()
            .list_sealed_segments(peer, range, fencing_epoch)
    }

    fn fetch_segment_chunk(
        &self,
        peer: Uuid,
        request: &vtop_protocol::FetchSegmentChunkRequest,
    ) -> Result<vtop_protocol::FetchSegmentChunkResponse, (vtop_protocol::ErrorCode, String)> {
        self.current().fetch_segment_chunk(peer, request)
    }

    fn seal_tail(
        &self,
        peer: Uuid,
        range: &vtop_protocol::RangeIdentity,
        fencing_epoch: u64,
    ) -> Result<vtop_protocol::SealTailResponse, (vtop_protocol::ErrorCode, String)> {
        self.current().seal_tail(peer, range, fencing_epoch)
    }
}

/// The candidate's own view for the promotion probe, switching with the
/// role (#284).
/// The two surfaces a candidate's range is read through, in one object.
///
/// The probe needs the TRUE offset and blocks for it; the metrics scrape
/// must never block and takes a stale gauge instead. One installed role
/// answers both, so the switching view carries both traits rather than
/// keeping two containers that could disagree about which role is current
/// mid-transition.
trait CandidateSurface:
    crate::lease_agent::CandidateLocalView + crate::observe::ReplicaObservation
{
}

impl<T> CandidateSurface for T where
    T: crate::lease_agent::CandidateLocalView + crate::observe::ReplicaObservation
{
}

struct SwitchingLocalView {
    delegate: std::sync::RwLock<Option<Arc<dyn CandidateSurface>>>,
}

impl SwitchingLocalView {
    fn empty() -> Self {
        Self {
            delegate: std::sync::RwLock::new(None),
        }
    }

    fn install(&self, view: Arc<dyn CandidateSurface>) {
        *self
            .delegate
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(view);
    }

    /// Release the current delegate. Called BEFORE a transition drops its
    /// role object (review): this view's Arc would otherwise keep the old
    /// storage owner alive across the reopen, and the handoff contract is
    /// that the directory has exactly one owner at a time.
    fn clear(&self) {
        *self
            .delegate
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }
}

impl crate::lease_agent::CandidateLocalView for SwitchingLocalView {
    fn local_committed_offset(&self) -> u64 {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map_or(0, |view| view.local_committed_offset())
    }

    fn epoch_starts(&self) -> Vec<vtop_broker::fencing_epochs::EpochStart> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map_or_else(Vec::new, |view| view.epoch_starts())
    }

    fn highest_epoch(&self) -> Option<u64> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|view| view.highest_epoch())
    }

    fn drop_refused_lineage(&self, fencing_epoch: u64) -> Result<bool, String> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map_or(
                Err("no role is installed that could write to the epoch history".to_owned()),
                |view| view.drop_refused_lineage(fencing_epoch),
            )
    }

    fn sealed_prefix_end(&self) -> Option<u64> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|view| view.sealed_prefix_end())
    }

    fn local_next_offset(&self) -> Option<u64> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|view| view.local_next_offset())
    }

    fn seen_mark(&self) -> Option<u64> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|view| view.seen_mark())
    }

    fn waits_for_missing_records(
        &self,
    ) -> Option<(
        vtop_broker::missing_records::MissingRecords,
        std::time::Duration,
    )> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|view| view.waits_for_missing_records())
    }

    fn positions_to_report(
        &self,
        fencing_epoch: u64,
    ) -> Option<vtop_broker::confirmed_positions::PositionsReport> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|view| view.positions_to_report(fencing_epoch))
    }

    fn positions_reported(
        &self,
        fencing_epoch: u64,
        report: Option<&vtop_broker::confirmed_positions::PositionsReport>,
    ) {
        let delegate = self
            .delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(view) = delegate.as_ref() {
            view.positions_reported(fencing_epoch, report);
        }
    }

    fn adopt_attested_history(&self, fencing_epoch: u64) -> Result<bool, String> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map_or(
                Err("no role is installed to write the attested history to".to_owned()),
                |view| view.adopt_attested_history(fencing_epoch),
            )
    }

    fn fence_for_probe(&self, fencing_epoch: u64) -> Result<u64, String> {
        // NO DELEGATE IS NO VOTE (review, #439). An empty slot is not an
        // empty log: the supervisor clears the old role before installing
        // the next one, so a probe landing in that window would read zero
        // over a directory that holds real records — and "nothing can
        // append right now" does not make zero the committed offset. The
        // refusal makes the probe abstain; the window is one role flip
        // wide, and the next round re-probes an installed view.
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map_or(
                Err(
                    "no role is installed to fence; a vote here would be a zero read \
                     over a log mid-handoff"
                        .to_owned(),
                ),
                |view| view.fence_for_probe(fencing_epoch),
            )
    }
}

impl crate::observe::ReplicaObservation for SwitchingLocalView {
    fn try_local_offsets(&self) -> Option<(u64, u64)> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|view| view.try_local_offsets())
    }

    fn cluster_committed_offset(&self) -> Option<u64> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|view| view.cluster_committed_offset())
    }

    fn try_meta_fencing_epoch(&self) -> Option<(u64, bool)> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|view| view.try_meta_fencing_epoch())
    }

    fn held_fencing_epoch(&self) -> u64 {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map_or(0, |view| view.held_fencing_epoch())
    }

    fn is_leading(&self) -> bool {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .is_some_and(|view| view.is_leading())
    }

    fn boundary_pending(&self) -> bool {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .is_some_and(|view| view.boundary_pending())
    }

    fn retention(&self) -> Option<vtop_broker::retention_stats::RetentionSnapshot> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|view| view.retention())
    }

    fn log_start(&self) -> crate::observe::LogStart {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map_or(crate::observe::LogStart::NoRole, |view| view.log_start())
    }

    fn epoch_history_broken(&self) -> Option<bool> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|view| view.epoch_history_broken())
    }

    fn epoch_history_write_pending(&self) -> Option<bool> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|view| view.epoch_history_write_pending())
    }

    fn log_failing(&self) -> Option<vtop_broker::log_health::LogFailing> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|view| view.log_failing())
    }

    fn journal_fill(&self) -> Option<vtop_broker::journal_fill::JournalFill> {
        self.delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|view| view.journal_fill())
    }

    /// ONE acquisition for the whole reading, which is the point of it
    /// (review). Asked question by question, `clear()` could land between "is
    /// a role installed?" and the answers, and the scrape would publish this
    /// view's empty answers — held epoch 0, leading false — as though a role
    /// had given them, rewinding a monotonic gauge and leaving the departed
    /// leader's `lease_active` of 1 standing beside it. Holding the read lock
    /// across all four makes that interleaving unrepresentable.
    ///
    /// Safe to hold it across them because every call under this guard is an
    /// atomic load or a `try_` read: the guard cannot park a transition behind
    /// a scrape, which is the direction that would actually hurt.
    fn role_reading(&self) -> Option<crate::observe::RoleReading> {
        let delegate = self
            .delegate
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let view = delegate.as_ref()?;
        Some(crate::observe::RoleReading {
            meta: view.try_meta_fencing_epoch(),
            held: view.held_fencing_epoch(),
            leading: view.is_leading(),
            // Under the SAME lock as the rest (review): the collector pairs
            // this with `leading`, and a transition between two separate
            // reads could hand it one role's leading and another's pending.
            boundary_pending: view.boundary_pending(),
            followers: view.follower_links(),
        })
    }
}

/// The watcher's semantics for an agent-driven follower (#284).
///
/// A LeaseWatcher translates an OBSERVED grant into `promote(epoch, None)` —
/// "serve this epoch" — because that is what a granted epoch means to a
/// follower. The lease agent speaks the holder's dialect: a rival's grant
/// arrives as `demote(rival_epoch)`. For a FOLLOWING candidate every demote
/// is exactly that observation (a non-holder has no renewal to lose), so
/// this adapter translates it back — without it, a following candidate
/// clears its lease view on every poll and refuses every append from the
/// leader it is supposed to follow, which is how scenario 14's first quorum
/// produce found three healthy replicas and zero acks.
struct FollowerObservationAdapter {
    inner: crate::lease_watcher::FollowerLeasePublisher,
}

impl crate::lease_agent::LeasePublisher for FollowerObservationAdapter {
    fn promote(&self, fencing_epoch: u64, committed_offset: Option<u64>, rivals: &[Rival]) {
        self.inner.promote(fencing_epoch, committed_offset, rivals);
    }

    fn demote(&self, fencing_epoch: u64) {
        // A rival holds the range at this epoch: to a follower, that IS the
        // grant to serve under. It can also be this node's own last epoch,
        // given back after a leader build that failed. The view knows its
        // holder too, so nobody may write under it (R8).
        self.inner.promote(fencing_epoch, None, &[]);
    }

    fn suspend(&self, fencing_epoch: u64) {
        self.inner.suspend(fencing_epoch);
    }

    fn observe_term(&self, fencing_epoch: u64, term: LeaseTerm) {
        self.inner.observe_term(fencing_epoch, term);
    }
}

/// What the lease agent decided, as the supervisor consumes it (#284).
#[derive(Clone, Debug, PartialEq, Eq)]
enum RoleVerdict {
    /// Startup: no verdict yet; the candidate begins as a follower.
    Undecided,
    /// The agent holds the range; the supervisor must build (or keep) the
    /// leader and then complete the promotion by publishing this boundary.
    Lead {
        fencing_epoch: u64,
        committed_offset: Option<u64>,
        rivals: Vec<Rival>,
    },
    /// The agent does not hold the range.
    Follow,
}

/// The LEADING candidate's demotion dialect (#284): fence what THIS node
/// held, not the epoch the rival was granted. run_leader's static broker
/// clears through the rival's epoch, and that is correct THERE — the
/// process never follows, so poisoning reactivation at the rival's epoch
/// costs nothing. A candidate becomes the rival's follower NEXT:
/// `clear_lease` records its epoch in the shared view's `released_through`,
/// and recording the RIVAL's would leave the successor's own grant
/// unactivatable — a deposed but otherwise healthy candidate refusing
/// every append for the successor's entire epoch (review). Clearing the
/// broker's own held epoch fences it just as surely, and leaves the
/// successor's epoch free to activate the rebuilt follower.
struct LeadingDemoteAdapter {
    broker: Arc<LocalBroker>,
    inner: Arc<crate::lease_agent::BrokerLeasePublisher>,
}

impl crate::lease_agent::LeasePublisher for LeadingDemoteAdapter {
    fn promote(&self, fencing_epoch: u64, committed_offset: Option<u64>, rivals: &[Rival]) {
        crate::lease_agent::LeasePublisher::promote(
            self.inner.as_ref(),
            fencing_epoch,
            committed_offset,
            rivals,
        );
    }

    fn demote(&self, _rival_epoch: u64) {
        crate::lease_agent::LeasePublisher::demote(
            self.inner.as_ref(),
            self.broker.held_fencing_epoch(),
        );
    }

    fn suspend(&self, fencing_epoch: u64) {
        crate::lease_agent::LeasePublisher::suspend(self.inner.as_ref(), fencing_epoch);
    }

    fn observe_term(&self, fencing_epoch: u64, term: LeaseTerm) {
        crate::lease_agent::LeasePublisher::observe_term(self.inner.as_ref(), fencing_epoch, term);
    }
}

/// The candidate's lease publisher: a VERDICT RECORDER, not a role toggle
/// (#284). Promotion cannot take effect here — the leader it promotes does
/// not exist until the supervisor builds it — so `promote` only records,
/// and the supervisor completes it by calling the real
/// [`crate::lease_agent::BrokerLeasePublisher`] once the broker stands.
/// Demotion and suspension CANNOT wait for the supervisor: fail-closed has
/// no build step, so they forward to the current role object immediately
/// and record second.
struct CandidateLeasePublisher {
    /// The lease view every role of this candidate serves under. The holder
    /// of each epoch goes straight into it (R8), whatever role is installed.
    view: MetaFencingEpoch,
    /// The holder last put there, so that a leader's agent does not take the
    /// view's lock on every renewal: an append holds it through its fsync.
    holder: std::sync::Mutex<Option<(u64, Uuid)>>,
    target: std::sync::RwLock<Option<Arc<dyn crate::lease_agent::LeasePublisher>>>,
    verdicts: tokio::sync::watch::Sender<RoleVerdict>,
    /// The highest epoch ever demoted through this publisher. A recorded
    /// promotion is completed only while its epoch is above this ceiling,
    /// and the check happens under the SAME lock the demotion path holds —
    /// so a demote racing a completion either lands first and refuses it,
    /// or lands second and reaches the just-installed broker publisher.
    /// There is no third interleaving (review: a check separate from the
    /// publication only narrowed the window; this closes it).
    finished_through: std::sync::atomic::AtomicU64,
    /// The highest epoch ever RECORDED as a promotion. A completion below
    /// this watermark is superseded — the agent has since verified a newer
    /// grant — and installing it would publish a boundary metadata has
    /// moved past (review: reachable via suspend-then-regrant, which never
    /// raises the finished ceiling). The refusal is safe because the newer
    /// verdict is already queued: the supervisor's next iteration builds
    /// for the grant that superseded this one.
    recorded_through: std::sync::atomic::AtomicU64,
    /// The highest epoch suspended since the last recorded promotion, 0 for none. A
    /// leader that is still being built is no target yet, so nothing else would tell
    /// its completion that the agent has stopped serving this epoch meanwhile. Written
    /// under the lock of `target`, as the two above.
    suspended_through: std::sync::atomic::AtomicU64,
}

impl CandidateLeasePublisher {
    fn new(view: MetaFencingEpoch, verdicts: tokio::sync::watch::Sender<RoleVerdict>) -> Self {
        Self {
            view,
            holder: std::sync::Mutex::new(None),
            target: std::sync::RwLock::new(None),
            verdicts,
            finished_through: std::sync::atomic::AtomicU64::new(0),
            recorded_through: std::sync::atomic::AtomicU64::new(0),
            suspended_through: std::sync::atomic::AtomicU64::new(0),
        }
    }

    fn set_target(&self, target: Option<Arc<dyn crate::lease_agent::LeasePublisher>>) {
        *self
            .target
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = target;
    }

    /// Complete a recorded promotion: publish the boundary through the
    /// real broker publisher and make it the demotion target, atomically
    /// against the demote path. Returns false — publishing NOTHING — if a
    /// demotion at or above this epoch already happened, which is exactly
    /// the lease-moved-during-build case; the caller must stand the node
    /// back up as a follower. So it does if the epoch was suspended since it was
    /// recorded: the agent serves it no longer, and may never again. If it does, it
    /// records the promotion anew, and the next one is complete.
    ///
    /// Observed rival epochs (recorded while following) cannot refuse a
    /// legitimate completion: metadata mints epochs monotonically, so a
    /// grant issued to this node is strictly above every epoch it ever
    /// watched a rival hold.
    fn complete_promotion(
        &self,
        target: Arc<dyn crate::lease_agent::LeasePublisher>,
        fencing_epoch: u64,
        committed_offset: Option<u64>,
        rivals: &[Rival],
    ) -> bool {
        let mut guard = self
            .target
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self
            .finished_through
            .load(std::sync::atomic::Ordering::SeqCst)
            >= fencing_epoch
            || self
                .recorded_through
                .load(std::sync::atomic::Ordering::SeqCst)
                > fencing_epoch
            || self
                .suspended_through
                .load(std::sync::atomic::Ordering::SeqCst)
                >= fencing_epoch
        {
            return false;
        }
        target.promote(fencing_epoch, committed_offset, rivals);
        *guard = Some(target);
        true
    }
}

impl crate::lease_agent::LeasePublisher for CandidateLeasePublisher {
    fn promote(&self, fencing_epoch: u64, committed_offset: Option<u64>, rivals: &[Rival]) {
        // Under the SAME lock `complete_promotion` holds (review): recorded
        // outside it, a newer grant's watermark could land between an older
        // completion's check and its install, and the stale build would
        // publish anyway. Inside it, the two linearize — the completion
        // either sees this record and refuses, or finishes first and the
        // queued verdict re-promotes the standing leader at this epoch.
        //
        // Beside the runtime, here and in the three below: this waits for a
        // completion, which writes the epoch to disk, and those also wait for
        // the view's lock, which an append holds over its fsync. The agent
        // that calls them on every poll is a task among others.
        beside_the_runtime(|| {
            let _guard = self
                .target
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.recorded_through
                .fetch_max(fencing_epoch, std::sync::atomic::Ordering::SeqCst);
            self.suspended_through
                .store(0, std::sync::atomic::Ordering::SeqCst);
        });
        let _ = self.verdicts.send(RoleVerdict::Lead {
            fencing_epoch,
            committed_offset,
            rivals: rivals.to_vec(),
        });
    }

    fn demote(&self, fencing_epoch: u64) {
        // The WRITE lock, not a read: demotion must be exclusive with
        // `complete_promotion`, and the ceiling must rise inside the same
        // critical section that forwards — otherwise a completion could
        // slip between the two and serve at an epoch already finished.
        beside_the_runtime(|| {
            let guard = self
                .target
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.finished_through
                .fetch_max(fencing_epoch, std::sync::atomic::Ordering::SeqCst);
            if let Some(target) = guard.as_ref() {
                target.demote(fencing_epoch);
            }
        });
        let _ = self.verdicts.send(RoleVerdict::Follow);
    }

    fn observe_holder(&self, fencing_epoch: u64, holder: Uuid) {
        // Not through the installed role: this node's own grants are read
        // while it leads or changes roles, and the follower that comes next
        // must know that nobody else may write at them (R8).
        let mut last = self
            .holder
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *last != Some((fencing_epoch, holder)) {
            beside_the_runtime(|| self.view.observe_holder(fencing_epoch, holder));
            *last = Some((fencing_epoch, holder));
        }
    }

    fn observe_term(&self, fencing_epoch: u64, term: LeaseTerm) {
        // Not through the installed role either. The leader this is for is
        // built after the grant, and on a slow disk after some renewals.
        self.view.observe_term(fencing_epoch, term);
    }

    fn suspend(&self, fencing_epoch: u64) {
        beside_the_runtime(|| {
            let guard = self
                .target
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.suspended_through
                .fetch_max(fencing_epoch, std::sync::atomic::Ordering::SeqCst);
            if let Some(target) = guard.as_ref() {
                target.suspend(fencing_epoch);
            }
        });
        // Suspension is not a role change and does not raise the finished
        // ceiling: the epoch is still this node's live grant and the agent
        // will retry. The broker is already refusing (the forward above);
        // rebuilding as a follower here would turn every transient quorum
        // miss into a full teardown. One that races a completion counts in
        // either order: landing after suspends the live broker, landing before
        // refuses the completion, until the agent promotes again. It may not:
        // an agent that found metadata older than the replicas takes no lease.
    }
}

mod open_report;

#[cfg(test)]
mod candidate_drain_tests;
#[cfg(test)]
mod certificate_tests;
#[cfg(test)]
mod early_floor_tests;
#[cfg(test)]
mod inherited_report_tests;
#[cfg(test)]
mod known_epochs_tests;
#[cfg(test)]
mod lease_deadline_tests;
#[cfg(test)]
mod lease_holder_tests;
#[cfg(test)]
mod range_open_sweep;
#[cfg(test)]
mod replica_set_tests;
#[cfg(test)]
mod shorten_tests;

#[cfg(test)]
mod tests {
    /// A candidate's replica plane takes writes from the rest of its replica
    /// set only; one with no set, and a peer with no identity, are unchanged.
    #[test]
    fn a_candidate_takes_replica_writes_only_from_its_replica_set() {
        let me = Uuid::from_u128(1);
        let member = Uuid::from_u128(2);
        let outsider = Uuid::from_u128(3);
        let restricted = SwitchingReplicaHandler::new(me).restricted_to([member]);
        assert!(restricted.authorize_writer(Some(member)).is_ok());
        assert!(restricted.authorize_writer(Some(outsider)).is_err());
        assert!(restricted.authorize_writer(Some(me)).is_err());
        assert!(
            restricted.authorize_writer(None).is_ok(),
            "a plaintext plane presents no identity; its own rules apply"
        );
        let open = SwitchingReplicaHandler::new(me);
        assert!(open.authorize_writer(Some(outsider)).is_ok());
    }

    /// A follower without a `lease` block is told at its start what it lacks if
    /// its leader has one. With the block there is nothing to say.
    #[test]
    fn a_follower_without_a_lease_block_says_so_at_its_start() {
        let config = |lease: &str| -> DataNodeConfig {
            serde_yaml::from_str(&format!(
                "role: follower\n\
                 node_uuid: aaaaaaaa-0000-0000-0000-0000000000f1\n\
                 cluster_id: aaaaaaaa-0000-0000-0000-0000000000c0\n\
                 data_dir: /data/r\n\
                 fencing_epoch: 1\n\
                 range: {{ topic: events.v1, topic_epoch: 1, range_id: {}, range_generation: 0 }}\n\
                 segment_id: aaaaaaaa-0000-0000-0000-0000000000e0\n\
                 replica_transport: plaintext\n\
                 native_transport: plaintext\n\
                 {lease}",
                Uuid::from_u128(0xC1),
            ))
            .unwrap()
        };
        let line = keeps_to_its_configured_epoch(&config("")).expect("it says so");
        for part in [
            "this follower has no `lease` block",
            "the `fencing_epoch` of its config, 1.",
            "add a `lease` block here too, with `fencing_epoch: 0`",
        ] {
            assert!(line.contains(part), "{part:?} is missing: {line}");
        }
        let lease = "lease: { admin_endpoint: \"127.0.0.1:1\", server_name: localhost, \
                     transport: plaintext, topic_uuid: aaaaaaaa-0000-0000-0000-0000000000a0 }";
        assert_eq!(keeps_to_its_configured_epoch(&config(lease)), None);
    }

    /// R8 through a following candidate, end to end below the socket: the
    /// lease agent's publisher hands the holder it read to the installed
    /// follower before the rival's grant, and the switching handler carries
    /// the replica-plane peer to it. A member of the replica set (so
    /// `authorize_writer` admits it) that does not hold the lease is refused
    /// even when its frame names the holder; the holder is served.
    #[test]
    fn a_following_candidate_takes_replica_writes_from_the_lease_holder_only() {
        use crate::lease_agent::LeasePublisher as _;
        let me = Uuid::from_u128(1);
        let holder = Uuid::from_u128(2);
        let member = Uuid::from_u128(3);
        let dir = tempfile::tempdir().unwrap();
        let range = test_range();
        let (set, _) = open_range(
            dir.path(),
            Uuid::from_u128(0xD6),
            &range,
            test_roll(),
            test_creation(),
        )
        .unwrap();
        let meta = MetaFencingEpoch::new_inactive(3);
        let follower = Arc::new(
            InProcessFollower::new(
                me,
                set,
                ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
                range.clone(),
                3,
                meta.clone(),
                ClusterCommittedOffset::new(0),
            )
            .unwrap(),
        );
        // The candidate's publisher, following: the agent sees a rival's live
        // lease at epoch 4 and calls observe_holder, then demote.
        let (verdicts, _verdict_rx) = tokio::sync::watch::channel(RoleVerdict::Undecided);
        let publisher = CandidateLeasePublisher::new(meta.clone(), verdicts);
        publisher.set_target(Some(Arc::new(FollowerObservationAdapter {
            inner: crate::lease_watcher::FollowerLeasePublisher::new(Arc::clone(&follower)),
        })
            as Arc<dyn crate::lease_agent::LeasePublisher>));
        publisher.observe_holder(4, holder);
        publisher.demote(4);
        assert_eq!(meta.holder(), Some((4, holder)));

        let handler = SwitchingReplicaHandler::new(me).restricted_to([holder, member]);
        handler.install(Arc::clone(&follower) as Arc<dyn ReplicaPeerHandler>);
        let append = vtop_protocol::ReplicaAppendRequest {
            range: range.clone(),
            fencing_epoch: 4,
            leader_node_id: holder,
            expected_base_offset: 0,
            producer_id: Uuid::from_u128(0xB1),
            producer_epoch: 1,
            first_sequence: 0,
            records: vec![vtop_protocol::ProduceRecord {
                timestamp_millis: 1_000,
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            }],
        };
        assert!(handler.authorize_writer(Some(member)).is_ok());
        let refused = handler
            .apply_append(Some(member), &append)
            .expect_err("a member without the lease is refused");
        assert_eq!(refused.0, vtop_protocol::ErrorCode::Fenced, "{refused:?}");
        // The other verbs, each through the switching handler: one that lost
        // the sender on the way would be let through.
        let second = vtop_protocol::ReplicaAppendRequest {
            expected_base_offset: 1,
            first_sequence: 1,
            ..append.clone()
        };
        let group = [append.clone(), second];
        let mark = vtop_protocol::CommittedHwmUpdate {
            range: range.clone(),
            fencing_epoch: 4,
            committed_high_watermark: 1,
        };
        let peer = Some(member);
        let mut answers = vec![
            ("group", handler.apply_append_batch(peer, &group).err()),
            ("mark", handler.observe_hwm(peer, &mark).err()),
            ("fence", handler.fence(peer, &range, 4, &[]).err()),
        ];
        answers
            .retain(|(_, refusal)| !matches!(refusal, Some((vtop_protocol::ErrorCode::Fenced, _))));
        assert!(answers.is_empty(), "not refused: {answers:?}");
        assert_eq!(meta.writes_refused_not_holder(), 4);
        assert_eq!(follower.next_offset(), 0, "nothing was written");
        handler
            .apply_append(Some(holder), &append)
            .expect("the lease holder writes");
        assert_eq!(follower.next_offset(), 1);
    }

    /// The production roll thresholds, so these tests exercise the same
    /// rolling behaviour a real node has rather than a size chosen to make
    /// them pass.
    pub(super) fn test_roll() -> SegmentRoll {
        SegmentRoll {
            max_bytes: crate::config::default_max_segment_bytes(),
            max_records: crate::config::default_max_segment_records(),
            max_group_bytes: crate::config::default_max_group_bytes(),
            max_record_bytes: crate::config::default_max_record_bytes(),
        }
    }

    fn test_creation() -> RangeCreation {
        creation_in(crate::config::SegmentFormatConfig::V1)
    }

    pub(super) fn creation_in(format: crate::config::SegmentFormatConfig) -> RangeCreation {
        RangeCreation {
            format,
            node_uuid: Uuid::from_u128(0xA1),
            fencing_epoch: 3,
        }
    }

    /// A leader build starts at the floor this replica observed as a
    /// follower (#240, #402), never at zero while a floor is on disk: the
    /// promotion publishes nothing until its marker is proven, and what is
    /// served in the meantime must be a mark a quorum once proved.
    #[test]
    fn a_leader_build_starts_at_the_floor_it_observed_as_a_follower() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            leader_cluster_cell(dir.path()).unwrap().get(),
            0,
            "no floor on disk: nothing was ever observed, and nothing is invented"
        );
        vtop_broker::committed_floor::CommittedFloorFile::open(dir.path().join("committed-floor"))
            .unwrap()
            .save(301)
            .unwrap();
        assert_eq!(
            leader_cluster_cell(dir.path()).unwrap().get(),
            301,
            "the floor the follower persisted is where the leader starts"
        );
    }

    /// The format knob applies at CREATION only (#240): a range asked for
    /// in v2 is created v2 with the node as its recorded creator, reopens
    /// v2 whatever the config says next, and a v1 range reopened under a
    /// v2 config stays v1 — the bytes on disk decide, as with the roll
    /// thresholds.
    #[test]
    fn the_segment_format_is_decided_at_creation_and_kept_on_reopen() {
        use crate::config::SegmentFormatConfig;
        let range = test_range();

        let v2 = tempfile::tempdir().unwrap();
        let (set, recovery) = open_range(
            v2.path(),
            Uuid::from_u128(0xD5),
            &range,
            test_roll(),
            creation_in(SegmentFormatConfig::V2),
        )
        .unwrap();
        assert!(recovery.is_none(), "a fresh range has nothing to recover");
        assert_eq!(format_of(&set), vtop_broker::SegmentFormat::V2);
        let descriptor = set
            .active()
            .descriptor_v2()
            .expect("a v2 tail carries a v2 descriptor");
        assert_eq!(descriptor.creation_node_id, Uuid::from_u128(0xA1));
        assert_eq!(descriptor.creation_fencing_epoch, 3);
        assert_eq!(descriptor.lineage.range_id, range.range_id);
        drop(set);
        let (reopened, recovery) = open_range(
            v2.path(),
            Uuid::from_u128(0xD5),
            &range,
            test_roll(),
            creation_in(SegmentFormatConfig::V1),
        )
        .unwrap();
        assert!(recovery.is_some(), "an existing range reports its recovery");
        assert_eq!(
            format_of(&reopened),
            vtop_broker::SegmentFormat::V2,
            "the config says v1 now; the bytes on disk say v2, and they win"
        );

        let v1 = tempfile::tempdir().unwrap();
        let (set, _) = open_range(
            v1.path(),
            Uuid::from_u128(0xD6),
            &range,
            test_roll(),
            creation_in(SegmentFormatConfig::V1),
        )
        .unwrap();
        assert_eq!(format_of(&set), vtop_broker::SegmentFormat::V1);
        drop(set);
        let (reopened, _) = open_range(
            v1.path(),
            Uuid::from_u128(0xD6),
            &range,
            test_roll(),
            creation_in(SegmentFormatConfig::V2),
        )
        .unwrap();
        assert_eq!(
            format_of(&reopened),
            vtop_broker::SegmentFormat::V1,
            "asking for v2 over an existing v1 range changes nothing"
        );
    }

    use super::*;
    use vtop_log::{Durability, LogRecord};

    pub(super) fn test_range() -> RangeIdentity {
        RangeIdentity {
            topic: "events.v1".to_owned(),
            topic_epoch: 1,
            range_id: Uuid::from_u128(0xC1),
            range_generation: 0,
        }
    }

    fn record(sequence: u64) -> LogRecord {
        LogRecord {
            producer_id: Uuid::from_u128(0xB1),
            producer_epoch: 0,
            sequence,
            timestamp_millis: 1_700_000_000_000,
            attributes: 0,
            key: b"key".to_vec(),
            value: format!("value-{sequence}").into_bytes(),
        }
    }

    /// A scrape racing a role transition never sees half a role.
    ///
    /// The switching view answers every authorization question under one lock
    /// acquisition, so a reading either comes wholly from an installed role or
    /// is `None`. Asked question by question it could straddle a `clear()`, and
    /// the collector would publish this view's empty answers — held epoch 0,
    /// leading false — as though a role had given them (review).
    ///
    /// The race is real but rare, so this hammers it: 5000 transitions against
    /// 5000 readings. A regression that split the reading back into separate
    /// lock acquisitions fails here intermittently rather than never.
    /// A peer address that cannot become valid by waiting is refused now
    /// (#367).
    ///
    /// The placeholder exists so a name that has not been published yet does
    /// not crash-loop a node that boots alongside its neighbours. Letting a
    /// MALFORMED address take the same path spends that tolerance on a
    /// misconfiguration, and the node then spends its life looking up
    /// something unlookuppable while presenting as a startup race.
    #[test]
    fn an_address_that_waiting_cannot_fix_is_refused_and_one_that_it_can_is_not() {
        for good in [
            "vtop-1.vtop-headless.ns.svc.cluster.local:9300",
            "127.0.0.1:9300",
            "[::1]:9300",
            // Numeric scope: the only kind the resolver can use.
            "[fe80::1%3]:9300",
            "vtop_1.svc:9300",
            // Absolute name — the trailing dot is the root label, and writing
            // it is how an operator stops search-domain expansion.
            "vtop-1.vtop-headless.ns.svc.cluster.local.:9300",
        ] {
            assert!(
                malformed_endpoint(good).is_none(),
                "{good} is a well-formed peer address and must be allowed to be absent"
            );
        }

        let too_long = format!("{}:9300", "a".repeat(64));
        // Every label legal, the whole name not: 63 + 1 + 63 + 1 + 63 + 1 + 62.
        let too_long_total = format!(
            "{}.{}.{}.{}:9300",
            "a".repeat(63),
            "b".repeat(63),
            "c".repeat(63),
            "d".repeat(62)
        );
        for (bad, expected) in [
            (too_long.as_str(), "cannot encode one over 63"),
            (too_long_total.as_str(), "cannot encode one over 253"),
            ("vtop-1.vtop-headless", "no port"),
            ("vtop-1.vtop-headless:", "not a port"),
            ("vtop-1:not-a-number", "not a port"),
            (":9300", "no host"),
            // The last colon here belongs to the address, so the "port" it
            // seems to carry is a fiction the split invented.
            ("::1:9300", "unbracketed IPv6"),
            ("fe80::1:9300", "unbracketed IPv6"),
            // Bracketed, and therefore claiming to be an IPv6 literal, which
            // is a claim that can be checked — and these do not survive it.
            ("[]:9300", "not one"),
            ("[peer]:9300", "not one"),
            ("[::1:9300", "never closes"),
            ("::1]:9300", "never opened"),
            // Characters no resolver will ever accept: the mistake is
            // permanent, so it must not be waited on.
            ("peer/name:9300", "which no hostname"),
            ("peer name:9300", "which no hostname"),
            ("peer@host:9300", "which no hostname"),
            ("peer..host:9300", "empty label"),
            (".peer.host:9300", "empty label"),
            ("peer.host..:9300", "empty label"),
            // Symbolic scopes never resolve, so they are permanent mistakes.
            ("[fe80::1%eth0]:9300", "numeric scope"),
            ("[fe80::1%]:9300", "numeric scope"),
        ] {
            let why = malformed_endpoint(bad)
                .unwrap_or_else(|| panic!("{bad} must be refused; waiting cannot fix it"));
            assert!(
                why.contains(expected),
                "the refusal for {bad} must name the cause ({expected}), not just refuse: {why}"
            );
        }
    }

    #[test]
    fn a_scrape_racing_a_transition_never_sees_half_a_role() {
        use crate::observe::ReplicaObservation as _;

        struct Leading;
        impl crate::lease_agent::CandidateLocalView for Leading {
            fn local_committed_offset(&self) -> u64 {
                12
            }
            fn epoch_starts(&self) -> Vec<vtop_broker::fencing_epochs::EpochStart> {
                Vec::new()
            }
            fn highest_epoch(&self) -> Option<u64> {
                Some(5)
            }
            fn drop_refused_lineage(&self, _: u64) -> Result<bool, String> {
                Ok(false)
            }
        }
        impl crate::observe::ReplicaObservation for Leading {
            fn try_local_offsets(&self) -> Option<(u64, u64)> {
                Some((12, 13))
            }
            fn cluster_committed_offset(&self) -> Option<u64> {
                Some(12)
            }
            fn try_meta_fencing_epoch(&self) -> Option<(u64, bool)> {
                Some((5, true))
            }
            fn held_fencing_epoch(&self) -> u64 {
                5
            }
            fn is_leading(&self) -> bool {
                true
            }
        }

        let view = Arc::new(SwitchingLocalView::empty());
        view.install(Arc::new(Leading));
        let churn = {
            let view = Arc::clone(&view);
            std::thread::spawn(move || {
                for _ in 0..5_000 {
                    view.clear();
                    view.install(Arc::new(Leading));
                }
            })
        };
        for _ in 0..5_000 {
            // `None` is the honest mid-transition answer and is allowed. What
            // must never happen is a reading that MIXES the two: an installed
            // role's presence with the empty view's values.
            if let Some(reading) = view.role_reading() {
                assert_eq!(
                    reading.held, 5,
                    "a reading taken from an installed role must carry that \
                     role's epoch, never the empty view's zero"
                );
                assert!(
                    reading.leading,
                    "the installed role leads; only the empty view answers false"
                );
                assert_eq!(reading.meta, Some((5, true)));
            }
        }
        churn.join().unwrap();
    }

    /// A fresh directory creates the range's first segment under the
    /// offset-based stem — the naming rolling itself produces — so a new
    /// node's layout and a rolled node's layout follow one contract.
    #[test]
    fn a_fresh_directory_creates_the_first_segment_under_the_offset_stem() {
        let dir = tempfile::tempdir().unwrap();
        let range = test_range();
        let (set, recovery) = open_range(
            dir.path(),
            Uuid::from_u128(0xD1),
            &range,
            test_roll(),
            test_creation(),
        )
        .unwrap();
        assert!(recovery.is_none(), "nothing existed to recover");
        assert_eq!(set.next_offset(), 0);
        assert!(
            dir.path()
                .join("range-00000000000000000000.active")
                .exists(),
            "the first segment must take the stem its base offset names"
        );
    }

    /// A first start that died while creating the range's first segment held
    /// no record, so the next start finishes the job instead of refusing until
    /// someone clears the directory (#727).
    #[test]
    fn a_first_start_interrupted_while_creating_the_segment_starts_again() {
        use crate::config::SegmentFormatConfig;
        for format in [SegmentFormatConfig::V1, SegmentFormatConfig::V2] {
            let start = |directory: &Path| {
                open_range(
                    directory,
                    Uuid::from_u128(0xD7),
                    &test_range(),
                    test_roll(),
                    creation_in(format),
                )
            };
            let whole = tempfile::tempdir().unwrap();
            drop(start(whole.path()).unwrap());
            let name = "range-00000000000000000000.active";
            let header = std::fs::read(whole.path().join(name)).unwrap();

            for cut in [0, 1, header.len() / 2, header.len() - 1, header.len()] {
                let dir = tempfile::tempdir().unwrap();
                std::fs::write(dir.path().join(name), &header[..cut]).unwrap();
                let (mut set, _) = start(dir.path()).unwrap_or_else(|error| {
                    panic!(
                        "a first segment cut at byte {cut} of {} must not keep the node down: \
                         {error}",
                        header.len()
                    )
                });
                assert_eq!(set.next_offset(), 0);
                set.append_group_minting(&[record(0)], Durability::Fsync)
                    .unwrap();
                drop(set);
                let (reopened, _) = start(dir.path()).unwrap();
                assert_eq!(reopened.next_offset(), 1, "cut at byte {cut}");
            }
        }
    }

    /// A file only an opened range writes says records may have been here, so
    /// a first segment without its commit boundary is then a loss, refused and
    /// left as found, not a creation to finish. The refusal names the file.
    #[test]
    fn an_unfinished_first_segment_in_a_range_that_was_served_stays_refused() {
        use crate::config::SegmentFormatConfig;
        for format in [SegmentFormatConfig::V1, SegmentFormatConfig::V2] {
            let start = |directory: &Path| {
                open_range(
                    directory,
                    Uuid::from_u128(0xD8),
                    &test_range(),
                    test_roll(),
                    creation_in(format),
                )
            };
            let whole = tempfile::tempdir().unwrap();
            drop(start(whole.path()).unwrap());
            let name = "range-00000000000000000000.active";
            let header = std::fs::read(whole.path().join(name)).unwrap();

            for sidecar in OPENED_RANGE_FILES {
                for cut in [0, header.len() / 2, header.len()] {
                    let dir = tempfile::tempdir().unwrap();
                    let segment = dir.path().join(name);
                    let evidence = dir.path().join(sidecar);
                    std::fs::write(&segment, &header[..cut]).unwrap();
                    std::fs::write(&evidence, b"").unwrap();
                    let Err(problem) = start(dir.path()) else {
                        panic!("opened a header cut at byte {cut} beside {sidecar}");
                    };
                    let reason = format!(
                        "{} has no commit boundary, but {} shows",
                        segment.display(),
                        evidence.display()
                    );
                    assert!(problem.contains(&reason), "{problem}");
                    assert_eq!(std::fs::read(&segment).unwrap(), &header[..cut]);
                    assert!(!segment.with_extension("commit").exists());
                }
            }
        }
    }

    /// Files only an opened range writes, with no segment file left: records
    /// are missing, and an empty range in their place would vote as if this
    /// replica had never held any (#727). Each file alone is enough.
    #[test]
    fn a_range_whose_segment_files_are_gone_is_refused_not_created_empty() {
        use crate::config::SegmentFormatConfig;
        let mut created_beside = Vec::new();
        for format in [SegmentFormatConfig::V1, SegmentFormatConfig::V2] {
            let start = |directory: &Path| {
                open_range(
                    directory,
                    Uuid::from_u128(0xDA),
                    &test_range(),
                    test_roll(),
                    creation_in(format),
                )
            };
            for file in OPENED_RANGE_FILES {
                let dir = tempfile::tempdir().unwrap();
                let evidence = dir.path().join(file);
                std::fs::write(&evidence, b"").unwrap();
                let Err(problem) = start(dir.path()) else {
                    created_beside.push((format, file));
                    continue;
                };
                for expected in [
                    evidence.to_str().unwrap(),
                    "holds no segment files",
                    "vtopctl node repair",
                    "--seal-tail",
                ] {
                    assert!(problem.contains(expected), "{expected}: {problem}");
                }
                let left: Vec<_> = std::fs::read_dir(dir.path())
                    .unwrap()
                    .map(|entry| entry.unwrap().file_name())
                    .collect();
                assert_eq!(left, [file], "the refusal changed the directory");
            }

            // A directory no range was ever opened in is a new replica's.
            let dir = tempfile::tempdir().unwrap();
            std::fs::create_dir(dir.path().join("lost+found")).unwrap();
            let (set, _) = start(dir.path()).unwrap();
            assert_eq!(set.next_offset(), 0);
        }
        assert!(
            created_beside.is_empty(),
            "an empty range was created beside each of these: {created_beside:?}"
        );
    }

    /// Only the four files prove that a range was opened here. A file this
    /// release does not know may have been written before the first segment,
    /// so it proves nothing, whether creation never began or was cut short.
    #[test]
    fn a_file_this_node_does_not_know_is_not_proof_of_lost_records() {
        use crate::config::SegmentFormatConfig;
        for format in [SegmentFormatConfig::V1, SegmentFormatConfig::V2] {
            let start = |directory: &Path| {
                open_range(
                    directory,
                    Uuid::from_u128(0xDC),
                    &test_range(),
                    test_roll(),
                    creation_in(format),
                )
            };
            let whole = tempfile::tempdir().unwrap();
            drop(start(whole.path()).unwrap());
            let name = "range-00000000000000000000.active";
            let header = std::fs::read(whole.path().join(name)).unwrap();

            for unknown in ["storage-identity", "storage-identity.json", "epochs.old"] {
                for left in [None, Some(0), Some(header.len() / 2), Some(header.len())] {
                    let dir = tempfile::tempdir().unwrap();
                    let extra = dir.path().join(unknown);
                    std::fs::write(&extra, b"not ours").unwrap();
                    if let Some(cut) = left {
                        std::fs::write(dir.path().join(name), &header[..cut]).unwrap();
                    }
                    let (set, _) = start(dir.path()).unwrap_or_else(|error| {
                        panic!("refused beside {unknown}, segment cut at {left:?}: {error}")
                    });
                    assert_eq!(set.next_offset(), 0);
                    assert_eq!(std::fs::read(&extra).unwrap(), b"not ours");
                }
            }
        }
    }

    /// A repair that failed before it copied a segment leaves only its own
    /// files. A node started there would create an empty range, which votes,
    /// and which the next repair would take for a finished one (#727).
    #[test]
    fn a_directory_where_a_repair_copied_nothing_is_refused_and_left_as_it_is() {
        use crate::config::SegmentFormatConfig;
        for format in [SegmentFormatConfig::V1, SegmentFormatConfig::V2] {
            let start = |directory: &Path| {
                open_range(
                    directory,
                    Uuid::from_u128(0xDD),
                    &test_range(),
                    test_roll(),
                    creation_in(format),
                )
            };
            let whole = tempfile::tempdir().unwrap();
            drop(start(whole.path()).unwrap());
            let name = "range-00000000000000000000.active";
            let header = std::fs::read(whole.path().join(name)).unwrap();

            for left in [vtop_log::REPAIR_OWNER_MARKER, vtop_log::REPAIR_LOCK_FILE] {
                // Alone, and beside a creation that an earlier release began
                // there and did not finish.
                for creation in [None, Some(header.len() / 2), Some(header.len())] {
                    let dir = tempfile::tempdir().unwrap();
                    std::fs::write(dir.path().join(left), b"").unwrap();
                    if let Some(cut) = creation {
                        std::fs::write(dir.path().join(name), &header[..cut]).unwrap();
                    }
                    let Err(problem) = start(dir.path()) else {
                        panic!("{format:?}: an empty replica beside {left}, {creation:?}");
                    };
                    for expected in [left, "Run the same repair again", "--seal-tail"] {
                        assert!(problem.contains(expected), "{expected}: {problem}");
                    }
                    let files = std::fs::read_dir(dir.path()).unwrap().count();
                    assert_eq!(files, 1 + usize::from(creation.is_some()), "{problem}");
                }
                // Beside a finished segment, the same file says nothing.
                std::fs::write(whole.path().join(left), b"").unwrap();
                drop(start(whole.path()).unwrap());
            }
        }
    }

    /// Not being able to look is not the same as finding nothing (#727).
    #[cfg(unix)]
    #[test]
    fn a_file_that_cannot_be_looked_up_keeps_an_empty_range_from_being_created() {
        for file in OPENED_RANGE_FILES {
            let dir = tempfile::tempdir().unwrap();
            let looping = dir.path().join(file);
            std::os::unix::fs::symlink(&looping, &looping).unwrap();
            let started = open_range(
                dir.path(),
                Uuid::from_u128(0xDE),
                &test_range(),
                test_roll(),
                creation_in(crate::config::SegmentFormatConfig::V1),
            );
            let Err(problem) = started else {
                panic!("an empty range was created although {file} could not be read");
            };
            assert!(problem.contains(looping.to_str().unwrap()), "{problem}");
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
        }
    }

    /// Deleting only the large `.segment` files leaves their sidecars. The
    /// start is refused, and must say what that means before the operator
    /// tidies them away: without them the loss looks like retention.
    #[test]
    fn segments_deleted_without_their_sidecars_are_refused_with_the_way_out() {
        use crate::config::SegmentFormatConfig;
        for format in [SegmentFormatConfig::V1, SegmentFormatConfig::V2] {
            let dir = tempfile::tempdir().unwrap();
            let start = || {
                open_range(
                    dir.path(),
                    Uuid::from_u128(0xDF),
                    &test_range(),
                    test_roll(),
                    creation_in(format),
                )
            };
            let (mut set, _) = start().unwrap();
            for sequence in 0..3 {
                set.append_group_minting(&[record(sequence)], Durability::Fsync)
                    .unwrap();
                set.roll(Uuid::from_u128(0xE00 + u128::from(sequence)))
                    .unwrap();
            }
            drop(set);
            for base_offset in [0, 1] {
                let stem = vtop_log::segment_stem(base_offset);
                std::fs::remove_file(dir.path().join(format!("{stem}.segment"))).unwrap();
            }
            let Err(problem) = start() else {
                panic!("{format:?}: started without its oldest segments");
            };
            for expected in [
                "quarantined",
                "If segment files were deleted here",
                "--seal-tail",
            ] {
                assert!(problem.contains(expected), "{expected}: {problem}");
            }
        }
    }

    /// The committed floor is at or below what this replica held on disk when
    /// it was written, and no cut goes below it, so a log that ends under it
    /// has lost acknowledged records (#727).
    #[test]
    fn a_log_that_ends_below_its_committed_floor_is_refused() {
        use crate::config::SegmentFormatConfig;
        for format in [SegmentFormatConfig::V1, SegmentFormatConfig::V2] {
            let dir = tempfile::tempdir().unwrap();
            let start = || {
                open_range(
                    dir.path(),
                    Uuid::from_u128(0xDB),
                    &test_range(),
                    test_roll(),
                    creation_in(format),
                )
            };
            let (mut set, _) = start().unwrap();
            set.append_group_minting(&[record(0), record(1), record(2)], Durability::Fsync)
                .unwrap();
            drop(set);
            let path = dir.path().join("committed-floor");
            let mut floor = vtop_broker::committed_floor::CommittedFloorFile::open(&path).unwrap();
            for held in [2, 3] {
                floor.save(held).unwrap();
                let (set, _) = start().unwrap();
                assert_eq!(set.next_offset(), 3);
            }
            floor.save(4).unwrap();
            let Err(problem) = start() else {
                panic!("a log ending at 3 was opened under a floor of 4");
            };
            for expected in [
                path.to_str().unwrap(),
                "ends at offset 3",
                "up to offset 4",
                "vtopctl node repair",
            ] {
                assert!(problem.contains(expected), "{expected}: {problem}");
            }
        }
    }

    /// The settings a first start used are in the header it wrote. Under other
    /// settings its remains cannot be recognised, so the node stays down, says
    /// which settings to look at, and starts once they are back.
    #[test]
    fn a_first_start_interrupted_under_other_settings_says_to_restore_them() {
        use crate::config::SegmentFormatConfig;
        for format in [SegmentFormatConfig::V1, SegmentFormatConfig::V2] {
            let start = |directory: &Path, roll: SegmentRoll| {
                open_range(
                    directory,
                    Uuid::from_u128(0xD9),
                    &test_range(),
                    roll,
                    creation_in(format),
                )
            };
            let whole = tempfile::tempdir().unwrap();
            drop(start(whole.path(), test_roll()).unwrap());
            let name = "range-00000000000000000000.active";
            let header = std::fs::read(whole.path().join(name)).unwrap();

            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join(name), &header).unwrap();
            let mut edited = test_roll();
            edited.max_records -= 1;
            let Err(problem) = start(dir.path(), edited) else {
                panic!("a header this configuration does not write was taken for its own");
            };
            assert!(
                problem.contains("restore them and start again"),
                "{problem}"
            );
            assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), header);

            let (set, _) = start(dir.path(), test_roll()).unwrap();
            assert_eq!(set.next_offset(), 0);
        }
    }

    /// A data directory from before the broker opened through the catalog —
    /// one legacy `range.active`, nothing else — opens as a set of one with
    /// its records intact. This is the compatibility contract: no migration
    /// step, because discovery keys segments by their contents, not their
    /// stems.
    #[test]
    fn a_legacy_single_file_directory_opens_as_a_set_of_one() {
        let dir = tempfile::tempdir().unwrap();
        let range = test_range();
        let descriptor = SegmentDescriptor {
            segment_id: Uuid::from_u128(0xD2),
            topic: range.topic.clone(),
            topic_epoch: range.topic_epoch,
            lineage: RangeLineage {
                range_id: range.range_id,
                generation: range.range_generation,
                key_range: KeyRange::full(),
                parents: Vec::new(),
            },
            base_offset: 0,
        };
        {
            let mut segment = ActiveSegment::create(
                dir.path().join("range.active"),
                descriptor,
                SegmentConfig::default(),
            )
            .unwrap();
            for sequence in 0..3 {
                segment
                    .append_group(&[record(sequence)], Durability::Fsync)
                    .unwrap();
            }
        }

        let (set, recovery) = open_range(
            dir.path(),
            Uuid::from_u128(0xD3),
            &range,
            test_roll(),
            test_creation(),
        )
        .unwrap();
        assert!(recovery.is_some(), "the legacy segment was recovered");
        assert_eq!(set.next_offset(), 3);
        assert!(set.sealed().is_empty(), "a legacy layout is a set of one");
    }

    /// It writes to the directory, so it is refused beside a node that has it.
    #[tokio::test(start_paused = true)]
    async fn seal_active_is_refused_beside_a_data_node() {
        let dir = tempfile::tempdir().unwrap();
        let _node = directory_lock::RANGE.take(dir.path()).await.unwrap();
        let tail = dir.path().join("00000000000000000000.active");
        let refused = seal_active(&tail).await.expect_err("a node has it");
        assert!(refused.contains("another process holds"), "{refused}");
    }

    /// A caller that enters at `serve`, and not at `run`, gets the same refusal of
    /// a gateway setting, before anything is made or bound.
    #[tokio::test]
    async fn serve_refuses_a_gateway_setting_that_run_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let config = format!(
            "role: standalone\nnode_uuid: aaaaaaaa-0000-0000-0000-0000000000a1\n\
             cluster_id: aaaaaaaa-0000-0000-0000-0000000000c0\n\
             data_dir: \"{}\"\nfencing_epoch: 1\n\
             range: {{ topic: telemetry, topic_epoch: 1, \
             range_id: aaaaaaaa-0000-0000-0000-0000000000b1, range_generation: 0 }}\n\
             segment_id: aaaaaaaa-0000-0000-0000-0000000000d1\n\
             native_listen: \"127.0.0.1:0\"\nnative_transport: plaintext\n\
             principal_id: aaaaaaaa-0000-0000-0000-0000000000a1\n\
             kafka: {{ listen: \"127.0.0.1:0\", topic: telemetry, max_in_flight_produce: 6 }}\n",
            data.display()
        );
        let config = serde_yaml::from_str(&config).unwrap();
        let observability = NodeObservability::new("data", "a1").unwrap();
        let (_told, stop) = tokio::sync::watch::channel(true);
        let refused = serve(config, &observability, None, stop).await;
        let refused = refused.expect_err("6 is more than a producer sends ahead");
        assert!(refused.contains("max_in_flight_produce: 6"), "{refused}");
        assert!(!data.exists(), "refused before its directory is made");
    }

    /// The role is told to stop and ends, or is dropped. The process goes on, and what
    /// hangs in the disk could still be written, so nobody else gets the directory.
    #[tokio::test]
    async fn the_directory_stays_locked_after_the_role_has_ended() {
        for told in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let config = format!(
                "role: standalone\nnode_uuid: aaaaaaaa-0000-0000-0000-0000000000a1\n\
             cluster_id: aaaaaaaa-0000-0000-0000-0000000000c0\n\
             data_dir: \"{}\"\nfencing_epoch: 1\n\
             range: {{ topic: telemetry, topic_epoch: 1, \
             range_id: aaaaaaaa-0000-0000-0000-0000000000b1, range_generation: 0 }}\n\
             segment_id: aaaaaaaa-0000-0000-0000-0000000000d1\n\
             native_listen: \"127.0.0.1:0\"\nnative_transport: plaintext\n\
             principal_id: aaaaaaaa-0000-0000-0000-0000000000a1\n",
                dir.path().display()
            );
            let config = serde_yaml::from_str(&config).unwrap();
            let observability = NodeObservability::new("data", "a1").unwrap();
            let (_told, stop) = tokio::sync::watch::channel(told);
            let limit = std::time::Duration::from_secs(if told { 60 } else { 1 });
            let role = serve(config, &observability, None, stop);
            let ended = tokio::time::timeout(limit, role).await;
            assert_eq!(ended.ok(), told.then_some(Ok(())));

            tokio::time::pause();
            let refused = directory_lock::RANGE.take(dir.path()).await;
            let refused = refused.expect_err("the process still has the directory");
            assert!(refused.contains("another process holds"), "{refused}");
            tokio::time::resume();
        }
    }

    /// The offline seal used by `vtopctl segment verify` and the chaos
    /// harness works on a rolled range: it seals the TAIL, and the segments
    /// the range sealed while running are already the artifacts verification
    /// consumes. Recovery of the tail seeds its inherited producer frontier
    /// from the `.producers` sidecar, which is what makes a mid-range tail
    /// recoverable in isolation at all.
    #[tokio::test]
    async fn seal_active_seals_the_tail_of_a_rolled_range() {
        let dir = tempfile::tempdir().unwrap();
        let range = test_range();
        let descriptor = SegmentDescriptor {
            segment_id: Uuid::from_u128(0xD5),
            topic: range.topic.clone(),
            topic_epoch: range.topic_epoch,
            lineage: RangeLineage {
                range_id: range.range_id,
                generation: range.range_generation,
                key_range: KeyRange::full(),
                parents: Vec::new(),
            },
            base_offset: 0,
        };
        let sealed_while_running = {
            let mut set = SegmentSet::create_in(
                &Env::real(),
                dir.path(),
                descriptor,
                SegmentConfig {
                    // Small enough that 40 records roll several times.
                    max_record_bytes: 256,
                    max_group_bytes: 512,
                    max_segment_bytes: 512,
                    max_segment_records: 100,
                    index_stride: 2,
                },
            )
            .unwrap();
            for sequence in 0..40 {
                set.append_group_minting(&[record(sequence)], Durability::Fsync)
                    .unwrap();
            }
            assert!(!set.sealed().is_empty(), "the range must have rolled");
            set.sealed().len()
        };

        let tails: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "active"))
            .collect();
        assert_eq!(tails.len(), 1, "a quiesced range has exactly one tail");

        seal_active(&tails[0]).await.unwrap();
        assert!(
            tails[0].with_extension("segment").exists(),
            "sealing must publish the tail as a sealed segment"
        );
        let sealed_now = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "segment"))
            .count();
        assert_eq!(
            sealed_now,
            sealed_while_running + 1,
            "the segments sealed while running are untouched; only the tail was added"
        );
    }

    /// A quarantined bundle refuses startup with the reason in the error —
    /// never a node silently serving whichever subset still looks healthy.
    #[test]
    fn a_quarantined_bundle_refuses_startup_naming_the_reason() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("stray.active"), b"not a segment").unwrap();

        let Err(problem) = open_range(
            dir.path(),
            Uuid::from_u128(0xD4),
            &test_range(),
            test_roll(),
            test_creation(),
        ) else {
            panic!("a quarantined bundle must refuse startup");
        };
        assert!(
            problem.contains("InvalidArtifact") && problem.contains("stray.active"),
            "the refusal must name the reason and the path: {problem}"
        );
    }

    /// An empty view slot abstains from the promotion probe rather than
    /// voting zero (review, #439): the supervisor clears the old role
    /// before installing the next one, and a probe landing in that window
    /// would count an empty slot as an empty log over a directory that
    /// holds real records.
    #[test]
    fn a_cleared_view_slot_abstains_from_the_probe_instead_of_voting_zero() {
        use crate::lease_agent::CandidateLocalView;
        let view = SwitchingLocalView::empty();
        assert_eq!(view.highest_epoch(), None, "nor does it know no epoch");
        assert!(
            view.fence_for_probe(5).is_err(),
            "a probe across a role flip must abstain; a zero vote from a cleared slot \
             can drag the established boundary below records the directory holds"
        );
    }

    /// The candidate publisher records a promotion rather than acting on
    /// it — the leader it would promote does not exist until the supervisor
    /// builds one — while demotion forwards immediately, because
    /// fail-closed has no build step to wait for.
    #[test]
    fn candidate_publisher_records_promotions_and_forwards_demotions() {
        use crate::lease_agent::LeasePublisher;
        #[derive(Default)]
        struct Target {
            demoted: std::sync::Mutex<Vec<u64>>,
            promoted: std::sync::Mutex<Vec<u64>>,
        }
        impl LeasePublisher for Target {
            fn promote(&self, fencing_epoch: u64, _: Option<u64>, _: &[Rival]) {
                self.promoted.lock().unwrap().push(fencing_epoch);
            }
            fn demote(&self, fencing_epoch: u64) {
                self.demoted.lock().unwrap().push(fencing_epoch);
            }
            fn suspend(&self, _fencing_epoch: u64) {}
            fn observe_term(&self, _: u64, _: LeaseTerm) {}
        }
        let (verdict_tx, verdict_rx) = tokio::sync::watch::channel(RoleVerdict::Undecided);
        let publisher = CandidateLeasePublisher::new(MetaFencingEpoch::new_inactive(0), verdict_tx);
        let target = std::sync::Arc::new(Target::default());
        publisher.set_target(Some(
            std::sync::Arc::clone(&target) as std::sync::Arc<dyn LeasePublisher>
        ));

        let rival = Rival {
            epoch: 5,
            holder: Some(Uuid::from_u128(2)),
            history_rules_out: true,
        };
        publisher.promote(7, Some(41), &[rival]);
        assert_eq!(
            *verdict_rx.borrow(),
            RoleVerdict::Lead {
                fencing_epoch: 7,
                committed_offset: Some(41),
                rivals: vec![rival],
            },
            "a promotion is recorded for the supervisor to complete"
        );
        assert!(
            target.promoted.lock().unwrap().is_empty(),
            "a promotion must NOT reach the role object from the publisher: the broker it \
             authorizes does not exist yet"
        );

        publisher.demote(7);
        assert_eq!(
            *target.demoted.lock().unwrap(),
            vec![7],
            "a demotion forwards immediately — fail-closed cannot wait for the supervisor"
        );
        assert_eq!(*verdict_rx.borrow(), RoleVerdict::Follow);

        // The lease-moved-during-build race, replayed in miniature: the
        // demotion at epoch 7 already happened, so completing the recorded
        // promotion at 7 must publish NOTHING — the broker built for that
        // grant would serve at an epoch metadata moved past.
        let stale = std::sync::Arc::new(Target::default());
        assert!(
            !publisher.complete_promotion(
                std::sync::Arc::clone(&stale) as std::sync::Arc<dyn LeasePublisher>,
                7,
                Some(41),
                &[]
            ),
            "a completion at or below the demoted ceiling must be refused"
        );
        assert!(
            stale.promoted.lock().unwrap().is_empty(),
            "a refused completion publishes nothing"
        );

        // A fresh grant sits strictly above every finished epoch, so its
        // completion publishes the boundary and becomes the demote target.
        let fresh = std::sync::Arc::new(Target::default());
        assert!(
            publisher.complete_promotion(
                std::sync::Arc::clone(&fresh) as std::sync::Arc<dyn LeasePublisher>,
                8,
                Some(41),
                &[]
            ),
            "a grant above the ceiling completes"
        );
        assert_eq!(
            *fresh.promoted.lock().unwrap(),
            vec![8],
            "completion publishes through the real publisher"
        );
        publisher.demote(8);
        assert_eq!(
            *fresh.demoted.lock().unwrap(),
            vec![8],
            "a demotion after completion reaches the broker it authorized"
        );

        // Suspend-then-regrant never raises the finished ceiling, so the
        // recorded watermark must refuse a build for a superseded grant:
        // epoch 10 was recorded while the build for 9 was still in flight.
        publisher.promote(9, Some(41), &[]);
        publisher.promote(10, Some(41), &[]);
        let superseded = std::sync::Arc::new(Target::default());
        assert!(
            !publisher.complete_promotion(
                std::sync::Arc::clone(&superseded) as std::sync::Arc<dyn LeasePublisher>,
                9,
                Some(41),
                &[]
            ),
            "a completion below the recorded watermark is superseded and must be refused"
        );
        assert!(
            superseded.promoted.lock().unwrap().is_empty(),
            "a superseded completion publishes nothing"
        );
        let latest = std::sync::Arc::new(Target::default());
        assert!(
            publisher.complete_promotion(
                std::sync::Arc::clone(&latest) as std::sync::Arc<dyn LeasePublisher>,
                10,
                Some(41),
                &[]
            ),
            "the latest recorded grant completes"
        );
    }

    /// A deposed leading candidate must remain able to FOLLOW its successor.
    /// The leading demotion dialect fences the epoch this node held, never
    /// the rival's: `clear_lease` records its argument in the shared view's
    /// `released_through`, and recording the rival's epoch would leave the
    /// successor's own grant unactivatable — a healthy replica refusing
    /// every append for the successor's entire epoch.
    #[test]
    fn a_deposed_leader_fences_its_own_epoch_so_the_successors_grant_activates() {
        use crate::lease_agent::LeasePublisher;
        let dir = tempfile::tempdir().unwrap();
        let range = test_range();
        let (set, _) = open_range(
            dir.path(),
            Uuid::from_u128(0xD9),
            &range,
            test_roll(),
            test_creation(),
        )
        .unwrap();
        let epochs = ProducerEpochJournal::open(dir.path().join("epochs")).unwrap();
        let meta = MetaFencingEpoch::new_inactive(0);
        let broker = Arc::new(
            LocalBroker::with_meta_fencing_epoch(set, epochs, range, 0, meta.clone()).unwrap(),
        );
        let adapter = LeadingDemoteAdapter {
            broker: Arc::clone(&broker),
            inner: Arc::new(crate::lease_agent::BrokerLeasePublisher::new(Arc::clone(
                &broker,
            ))),
        };
        adapter.promote(1, None, &[]);
        assert_eq!(
            meta.try_snapshot(),
            Some((1, true)),
            "the grant at epoch 1 activates the shared view"
        );
        adapter.demote(2);
        assert_eq!(
            meta.try_snapshot(),
            Some((1, false)),
            "the deposed broker is fenced — its own epoch is no longer live"
        );
        meta.set(2);
        assert_eq!(
            meta.try_snapshot(),
            Some((2, true)),
            "the successor's grant must still activate the shared view: fencing the \
             rival's epoch instead of our own would pin this replica out of the range \
             for the successor's entire reign"
        );
    }

    /// The switching handler serves whatever is installed and refuses
    /// mid-transition, so a request racing a role change is refused rather
    /// than served by a half-built role.
    #[test]
    fn switching_handler_refuses_mid_transition() {
        let node = Uuid::from_u128(9);
        let handler = SwitchingReplicaHandler::new(node);
        let range = vtop_protocol::RangeIdentity {
            topic: "t".into(),
            topic_epoch: 1,
            range_id: Uuid::from_u128(1),
            range_generation: 0,
        };
        let (code, message) = handler.status(&range).unwrap_err();
        assert_eq!(code, vtop_protocol::ErrorCode::InvalidRequest);
        assert!(
            message.contains("transition"),
            "the refusal must say WHY, so a peer retries instead of diagnosing: {message}"
        );
        assert_eq!(handler.node_id(), node);
    }
}

/// A candidate serves once a write QUORUM of replica streams is up, not once
/// every stream is (#750).
///
/// System model: crash-recovery processes, a partially synchronous network,
/// honest nodes. Every property here is LIVENESS: the build returns, and how
/// soon. Safety is untouched by the wait either way: a produce still needs
/// a quorum of durable acks, and a stream that connects late opens
/// reconciled against the leader (#641).
#[cfg(test)]
pub(crate) mod stream_wait_tests {
    use super::*;
    use std::time::Instant;

    pub(super) const EPOCH: u64 = 3;
    pub(super) const SELF: Uuid = Uuid::from_u128(0x5E1F);
    pub(super) const LIVE_PEER: Uuid = Uuid::from_u128(0xA11E);
    pub(super) const DEAD_PEER: Uuid = Uuid::from_u128(0xDEAD);
    const OTHER_DEAD_PEER: Uuid = Uuid::from_u128(0xDEAE);

    pub(super) fn range() -> RangeIdentity {
        RangeIdentity {
            topic: "events.v1".to_owned(),
            topic_epoch: 1,
            range_id: Uuid::from_u128(0xC1),
            range_generation: 0,
        }
    }

    pub(super) fn roll() -> SegmentRoll {
        SegmentRoll {
            max_bytes: crate::config::default_max_segment_bytes(),
            max_records: crate::config::default_max_segment_records(),
            max_group_bytes: crate::config::default_max_group_bytes(),
            max_record_bytes: crate::config::default_max_record_bytes(),
        }
    }

    pub(super) fn creation(node: Uuid) -> RangeCreation {
        RangeCreation {
            format: crate::config::SegmentFormatConfig::V1,
            node_uuid: node,
            fencing_epoch: EPOCH,
        }
    }

    /// A plaintext candidate over `dir`: the plane the build dials on is the
    /// only part of the config the wait reads.
    fn candidate_config(dir: &Path) -> DataNodeConfig {
        candidate_config_with(dir, "")
    }

    /// The same candidate with extra top-level YAML (a `group_commit:` section).
    pub(super) fn candidate_config_with(dir: &Path, extra: &str) -> DataNodeConfig {
        serde_yaml::from_str(&format!(
            "role: candidate\n\
             node_uuid: {SELF}\n\
             cluster_id: aaaaaaaa-0000-0000-0000-0000000000c0\n\
             data_dir: {}\n\
             fencing_epoch: {EPOCH}\n\
             range: {{ topic: events.v1, topic_epoch: 1, range_id: {}, range_generation: 0 }}\n\
             segment_id: aaaaaaaa-0000-0000-0000-0000000000e0\n\
             replica_transport: plaintext\n\
             native_transport: plaintext\n\
             {extra}",
            dir.display(),
            Uuid::from_u128(0xC1),
        ))
        .expect("the test's candidate config parses")
    }

    pub(super) fn peer(
        node: Uuid,
        addr: std::net::SocketAddr,
    ) -> crate::config::FollowerPeerConfig {
        crate::config::FollowerPeerConfig {
            node_uuid: node,
            addr: addr.to_string(),
            server_name: "localhost".to_owned(),
        }
    }

    /// An address nothing listens on, held for as long as the value lives.
    /// On Linux a dial to it is refused at once: a peer that is down, not one
    /// that is slow. On macOS the dial gets no answer and runs into its
    /// timeout. A test that needs the refusal dials port 1 instead.
    ///
    /// The port is BOUND but never listened on, and the socket is kept, not
    /// dropped. Releasing it (as this helper used to) let another test in
    /// the same binary bind the same ephemeral port for its own replica or
    /// native server a few milliseconds later; on a plaintext plane, with no
    /// lineage attached yet, the leader's driver then completed a version
    /// hello with that server and counted the "dead" peer as connected. The
    /// v0.12.0-rc.2 release run (48431704686) failed that way: the build with
    /// both peers "down" found a quorum after 159 ms. A port held by a socket
    /// without `SO_REUSEADDR` is skipped by every `bind(0)`, refused to a
    /// listener that asks for it (tokio's sets `SO_REUSEADDR`, which only
    /// shares a port when both sockets set it), and never chosen as a dial's
    /// source port, so nothing can answer on it while the test runs.
    pub(super) struct ClosedPort {
        _held: tokio::net::TcpSocket,
        pub(super) addr: std::net::SocketAddr,
    }

    pub(super) fn closed_port() -> ClosedPort {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket
            .bind(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
            .unwrap();
        let addr = socket.local_addr().unwrap();
        ClosedPort {
            _held: socket,
            addr,
        }
    }

    /// A real follower on the replica plane: the stream to it connects the
    /// way a surviving peer's does after a failover.
    pub(super) async fn live_follower(
        dir: &Path,
    ) -> (std::net::SocketAddr, tokio::sync::oneshot::Sender<()>) {
        let (addr, stop, _) = live_follower_with_log(dir).await;
        (addr, stop)
    }

    /// The follower [`live_follower`] serves, which took the epoch `held` from
    /// its last leader.
    pub(super) fn follower_of_the_live_peer(dir: &Path, held: u64) -> Arc<InProcessFollower> {
        let (set, _) = open_range(
            dir,
            Uuid::from_u128(0xE1),
            &range(),
            roll(),
            creation(LIVE_PEER),
        )
        .unwrap();
        let epochs = ProducerEpochJournal::open(dir.join("epochs")).unwrap();
        Arc::new(
            InProcessFollower::new(
                LIVE_PEER,
                set,
                epochs,
                range(),
                held,
                MetaFencingEpoch::new(EPOCH),
                ClusterCommittedOffset::new(0),
            )
            .unwrap(),
        )
    }

    /// [`live_follower`], and the follower itself, for a test that reads
    /// what reached its log.
    async fn live_follower_with_log(
        dir: &Path,
    ) -> (
        std::net::SocketAddr,
        tokio::sync::oneshot::Sender<()>,
        Arc<InProcessFollower>,
    ) {
        let follower = follower_of_the_live_peer(dir, EPOCH);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = ReplicaPeerServer::plaintext(
            LIVE_PEER,
            Arc::clone(&follower) as Arc<dyn ReplicaPeerHandler>,
        );
        tokio::spawn(async move {
            let _ = server.serve(listener, stopped).await;
        });
        (addr, stop, follower)
    }

    /// Safety: a candidate that follows answers a comparison as its follower
    /// does. Answered as a plain status, it would count for a majority with
    /// records that nobody compared.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_candidate_passes_a_comparison_on_to_its_follower() {
        let dir = tempfile::tempdir().unwrap();
        let (_addr, _stop, follower) = live_follower_with_log(dir.path()).await;
        let handler = SwitchingReplicaHandler::new(LIVE_PEER);
        handler.install(Arc::clone(&follower) as Arc<dyn ReplicaPeerHandler>);
        let append = |offset: u64, value: &str| vtop_protocol::ReplicaAppendRequest {
            range: range(),
            fencing_epoch: EPOCH,
            leader_node_id: SELF,
            expected_base_offset: offset,
            producer_id: Uuid::from_u128(0xB1),
            producer_epoch: 1,
            first_sequence: offset,
            records: vec![vtop_protocol::ProduceRecord {
                timestamp_millis: 1_000,
                key: b"k".to_vec(),
                value: value.as_bytes().to_vec(),
            }],
        };
        for (offset, value) in [(0, "a"), (1, "b")] {
            handler.apply_append(None, &append(offset, value)).unwrap();
        }
        let status = handler.status(&range()).unwrap();
        assert_eq!((status.local_committed_offset, status.next_offset), (2, 2));
        let status = handler.session_status(&range()).unwrap();
        assert_eq!((status.compare_from, status.durable), (0, 2));

        let answer = handler.compare(None, &[append(0, "a"), append(1, "other")]);
        assert_eq!(answer.unwrap().local_committed_offset, 1);
        assert_eq!(follower.next_offset(), 1, "it kept the one that differs");
    }

    /// Test 1 (#750): one peer up and one down is a write quorum of three,
    /// so the build returns as soon as the live stream connects. On `main`
    /// it waited the full ten seconds for the dead peer's stream, which is
    /// what every failover paid.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_candidate_with_one_peer_down_serves_within_the_quorum_wait() {
        let leader_dir = tempfile::tempdir().unwrap();
        let follower_dir = tempfile::tempdir().unwrap();
        let (live, _stop) = live_follower(follower_dir.path()).await;
        let config = candidate_config(leader_dir.path());
        let dead = closed_port();
        let peers = vec![peer(LIVE_PEER, live), peer(DEAD_PEER, dead.addr)];

        let started = Instant::now();
        let built = build_leader_phase(
            &config,
            &range(),
            &peers,
            roll(),
            &MetaFencingEpoch::new(EPOCH),
            EPOCH,
        )
        .await
        .expect("the build succeeds with a quorum of streams");
        let took = started.elapsed();

        assert!(
            took < Duration::from_secs(3),
            "a candidate with 1 of 2 peers up holds a write quorum and must serve within 3 s; \
             the build took {took:?} (on main it waited ~10 s for the dead peer's stream)"
        );
        assert_eq!(
            built.replicas.follower_connected(DEAD_PEER),
            Some(false),
            "the dead peer cannot be connected; the build did not wait for it"
        );
    }

    /// Whether the epoch history is marked broken cannot be read: the leader
    /// is not built, and the candidate stands down. It would have no history
    /// to compare its followers against.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_leader_is_not_built_without_reading_the_mark_of_a_broken_history() {
        let leader_dir = tempfile::tempdir().unwrap();
        let follower_dir = tempfile::tempdir().unwrap();
        let (live, _stop) = live_follower(follower_dir.path()).await;
        let config = candidate_config(leader_dir.path());
        let peers = vec![peer(LIVE_PEER, live)];
        let meta = MetaFencingEpoch::new(EPOCH);
        let range = range();
        let build = || build_leader_phase(&config, &range, &peers, roll(), &meta, EPOCH);

        // The range exists already: a directory without one is refused for that.
        drop(build().await.expect("the first build creates the range"));

        // A read of a directory fails, as one of a bad sector does.
        let mark = leader_dir.path().join("fencing-epochs.broken");
        std::fs::create_dir(&mark).unwrap();
        let refused = build().await.err().expect("built with the mark unread");
        assert!(refused.contains("fencing-epochs.broken"), "{refused}");
        assert!(!refused.contains("holds no segment files"), "{refused}");

        std::fs::remove_dir(&mark).unwrap();
        let built = build()
            .await
            .expect("the mark can be read, and is not there");
        assert!(!mark.exists(), "a failed read was kept as a reason");
        assert!(!built.broker.epoch_history_broken());
    }

    /// A leading candidate reports its replica streams under the names a
    /// rendered leader uses, and only while it leads (#727). Every HA range
    /// is served by candidates, which exported no follower series at all: the
    /// lab's "Follower disconnected" alert could not fire on one, and a range
    /// ran a replica short for six hours with nothing on `/metrics` naming it.
    ///
    /// Acquire, lose, re-acquire, through the view and the collector the node
    /// registers. A series left at 0 or 1 by a node that stopped leading
    /// would report a stream that no longer exists, so it must be gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_candidate_exports_its_followers_while_it_leads_and_only_then() {
        use prometheus::Encoder as _;

        let leader_dir = tempfile::tempdir().unwrap();
        let peer_dir = tempfile::tempdir().unwrap();
        let follower_dir = tempfile::tempdir().unwrap();
        let (live, _stop) = live_follower(peer_dir.path()).await;
        let (_addr, _stop_follower, follower) = live_follower_with_log(follower_dir.path()).await;
        let config = candidate_config(leader_dir.path());
        let dead = closed_port();
        let peers = vec![peer(LIVE_PEER, live), peer(DEAD_PEER, dead.addr)];
        let built = build_leader_phase(
            &config,
            &range(),
            &peers,
            roll(),
            &MetaFencingEpoch::new(EPOCH),
            EPOCH,
        )
        .await
        .expect("the build succeeds with a quorum of streams");

        let view = Arc::new(SwitchingLocalView::empty());
        let registry = vtop_surface::Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                crate::observe::CandidateCollector::new(
                    Arc::clone(&view) as Arc<dyn crate::observe::ReplicaObservation>,
                    &range(),
                )
                .unwrap(),
            ))
            .unwrap();
        let scrape = || {
            let mut buf = Vec::new();
            prometheus::TextEncoder::new()
                .encode(&registry.gather(), &mut buf)
                .unwrap();
            String::from_utf8(buf).unwrap()
        };
        let connected = |text: &str, node: Uuid| {
            text.lines()
                .find_map(|line| {
                    line.strip_prefix(&format!(
                        "vtop_broker_follower_connected{{follower=\"{node}\"}} "
                    ))
                })
                .map(str::to_owned)
        };
        let follower_series = |text: &str| -> Vec<String> {
            text.lines()
                .filter(|line| line.contains("{follower=\""))
                .map(str::to_owned)
                .collect()
        };
        // What the installed role answers about its own log, by operation.
        let log_failing = |text: &str| -> Vec<String> {
            text.lines()
                .filter_map(|line| line.strip_prefix("vtop_broker_log_failing{operation=\""))
                .filter_map(|line| line.split('"').next())
                .map(str::to_owned)
                .collect()
        };

        assert_eq!(
            follower_series(&scrape()),
            Vec::<String>::new(),
            "no role installed: there are no streams to report"
        );

        for tenure in ["acquired", "re-acquired"] {
            view.install(Arc::clone(&built.broker) as Arc<dyn CandidateSurface>);
            // The build returned on the live peer's stream, but a session may
            // still end and reopen; wait for the settled answer.
            let deadline = Instant::now() + Duration::from_secs(10);
            let text = loop {
                let text = scrape();
                if connected(&text, LIVE_PEER).as_deref() == Some("1") || Instant::now() > deadline
                {
                    break text;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            assert_eq!(
                connected(&text, LIVE_PEER).as_deref(),
                Some("1"),
                "{tenure}: the live peer's stream is up:\n{text}"
            );
            assert_eq!(
                connected(&text, DEAD_PEER).as_deref(),
                Some("0"),
                "{tenure}: the dead peer is reported disconnected, not left out:\n{text}"
            );
            for family in [
                "vtop_broker_follower_durable_offset",
                "vtop_broker_follower_lag_records",
                "vtop_broker_follower_below_catch_up_horizon",
                "vtop_broker_follower_behind_confirmed",
            ] {
                assert!(
                    text.lines()
                        .any(|line| line.starts_with(&format!("{family}{{follower=\""))),
                    "{tenure}: {family} is exported as a rendered leader exports it:\n{text}"
                );
            }
            assert_eq!(
                log_failing(&text),
                ["append", "leader_history", "producer_epoch", "read"],
                "{tenure}: a leading candidate says whether its log works:\n{text}"
            );

            // Between roles, and then following another holder.
            view.clear();
            assert_eq!(
                follower_series(&scrape()),
                Vec::<String>::new(),
                "{tenure}, then lost: a node between roles has no followers"
            );
            view.install(Arc::clone(&follower) as Arc<dyn CandidateSurface>);
            assert_eq!(
                follower_series(&scrape()),
                Vec::<String>::new(),
                "{tenure}, then lost: a following candidate has no followers"
            );
            assert_eq!(
                log_failing(&scrape()),
                ["append", "leader_history", "producer_epoch"],
                "{tenure}, then lost: a following candidate serves no reads"
            );
            view.clear();
        }
    }

    fn observability(file: &str) -> serde_yaml::Value {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../observability");
        serde_yaml::from_str(&std::fs::read_to_string(root.join(file)).unwrap()).unwrap()
    }

    /// One of the lab's Grafana alerts.
    fn lab_alert(uid: &str) -> serde_yaml::Value {
        let alerts = observability("grafana/provisioning/alerting/vtop-alerts.yaml");
        let mut rules = alerts["groups"][0]["rules"].as_sequence().unwrap().iter();
        let rule = rules.find(|rule| rule["uid"] == uid);
        rule.expect("the lab ships the alert").clone()
    }

    /// An expression laid out over several lines is compared by its words.
    fn words(expr: &serde_yaml::Value) -> String {
        let expr = expr.as_str().unwrap();
        expr.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    /// How often vtop-rules.test.yaml evaluates `expr`.
    fn evaluated(expr: &str) -> usize {
        let cases = observability("prometheus/tests/vtop-rules.test.yaml");
        let cases = cases["tests"].as_sequence().unwrap().iter();
        cases
            .filter_map(|case| case["promql_expr_test"].as_sequence())
            .flatten()
            .filter(|check| words(&check["expr"]) == expr)
            .count()
    }

    /// The lab's two alerts about consumer groups and retention are evaluated by
    /// vtop-rules.test.yaml as they are shipped, with their thresholds.
    #[test]
    fn the_retention_alerts_for_consumer_groups_are_tested_as_shipped() {
        for (uid, compares, threshold) in [
            ("vtop-group-cursor-evicted", "gt", 0),
            ("vtop-group-cursor-eviction-near", "lt", 3600),
        ] {
            let rule = lab_alert(uid);
            let evaluator = &rule["data"][1]["model"]["conditions"][0]["evaluator"];
            assert_eq!(evaluator["type"], compares, "{uid}");
            assert_eq!(evaluator["params"][0], threshold, "{uid}");
            let expr = words(&rule["data"][0]["model"]["expr"]);
            let expr = match compares {
                "gt" => format!("{expr} > {threshold}"),
                _ => format!("({expr}) < bool {threshold}"),
            };
            assert!(evaluated(&expr) >= 3, "{uid} is not evaluated: {expr}");
        }
    }

    /// The lab's "Follower disconnected" alert asks for a series a candidate
    /// exports (the test above), and vtop-rules.test.yaml evaluates that same
    /// expression over a candidate's series. This keeps the copies equal.
    #[test]
    fn the_follower_disconnected_alert_reads_the_series_a_candidate_exports() {
        let rule = lab_alert("vtop-follower-disconnected");
        let expr = words(&rule["data"][0]["model"]["expr"]);
        assert!(expr.starts_with("min by (namespace, follower) ("), "{expr}");
        assert!(expr.contains("vtop_broker_follower_connected"), "{expr}");
        let threshold = &rule["data"][1]["model"]["conditions"][0]["evaluator"];
        assert_eq!(threshold["type"], "lt");
        assert_eq!(threshold["params"][0], 1);
        assert!(
            evaluated(&format!("{expr} < 1")) >= 3,
            "vtop-rules.test.yaml no longer evaluates the alert's expression: {expr}"
        );
        // The Prometheus rule set asks the same question for as long.
        let rules = observability("prometheus/vtop-rules.yaml");
        let shipped = rules["groups"][0]["rules"]
            .as_sequence()
            .unwrap()
            .iter()
            .find(|rule| rule["alert"] == "VtopFollowerDisconnected")
            .expect("the Prometheus rules ship the alert");
        assert_eq!(words(&shipped["expr"]), format!("{expr} < 1"));
        assert_eq!(shipped["for"], rule["for"]);
    }

    /// `capture_logs` gets a line that a thread without a subscriber reached
    /// first.
    #[test]
    fn a_line_first_reached_by_another_thread_is_captured() {
        fn line() {
            tracing::warn!("reached by two threads");
        }
        let ((), logs) = capture_logs(|| {
            std::thread::spawn(line).join().unwrap();
            line();
        });
        assert_eq!(logs.matches("reached by two threads").count(), 1, "{logs}");
    }

    /// Logs written while `run` executes on this thread, as JSON lines at
    /// INFO and above: the format and filter the binary ships.
    pub(crate) fn capture_logs<T>(run: impl FnOnce() -> T) -> (T, String) {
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
            "info",
            None,
            true,
            false,
            captured.clone(),
        );
        crate::test_logs::keep_every_line_capturable();
        let out = {
            let _guard =
                tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));
            run()
        };
        let text = String::from_utf8_lossy(&captured.0.lock().unwrap()).into_owned();
        (out, text)
    }

    /// Test 2 (#750): with BOTH peers down there is no quorum to wait for.
    /// The build still waits out its deadline and then proceeds (a scenario
    /// may start a leader against deliberately dead followers), but it says
    /// so in a WARN with `connected=0`, and the leader it built refuses a
    /// quorum write as "quorum not reached" (retryable) rather than
    /// acknowledging one. On `main` the deadline passed silently.
    #[test]
    fn a_candidate_with_both_peers_down_waits_the_deadline_then_refuses_quorum_writes() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let leader_dir = tempfile::tempdir().unwrap();
        let config = candidate_config(leader_dir.path());
        // Held to the end of the test: the streams keep dialling after the
        // build returns, and the quorum write below must find them down too.
        let (dead, other_dead) = (closed_port(), closed_port());
        let ((built, took), logs) = capture_logs(|| {
            runtime.block_on(async {
                let peers = vec![
                    peer(DEAD_PEER, dead.addr),
                    peer(OTHER_DEAD_PEER, other_dead.addr),
                ];
                let started = Instant::now();
                let built = build_leader_phase(
                    &config,
                    &range(),
                    &peers,
                    roll(),
                    &MetaFencingEpoch::new(EPOCH),
                    EPOCH,
                )
                .await
                .expect("the build falls through after its deadline");
                (built, started.elapsed())
            })
        });
        assert!(
            took >= Duration::from_secs(10),
            "with no quorum possible the build must still wait its whole deadline before \
             giving up on the streams; it returned after {took:?}"
        );
        let warn = logs
            .lines()
            .find(|line| line.contains("no write quorum of replica streams"))
            .unwrap_or_else(|| {
                panic!("the deadline passing with no quorum must be a WARN; logs were:\n{logs}")
            });
        assert!(warn.contains("\"level\":\"WARN\""), "{warn}");
        assert!(warn.contains("\"connected\":0"), "{warn}");
        assert!(warn.contains("\"needed\":1"), "{warn}");
        assert!(warn.contains(&format!("\"epoch\":{EPOCH}")), "{warn}");

        // The node is serving, and a quorum write is refused, retryably.
        let broker = Arc::clone(&built.broker);
        let response = runtime
            .block_on(async move {
                tokio::task::spawn_blocking(move || {
                    broker.handle(
                        vtop_protocol::Role::Producer,
                        vtop_protocol::WireFrame {
                            request_id: 1,
                            stream_id: 1,
                            message: vtop_protocol::Message::ProduceRequest(
                                vtop_protocol::ProduceRequest {
                                    range: range(),
                                    fencing_epoch: EPOCH,
                                    producer_id: Uuid::from_u128(0xB1),
                                    producer_epoch: 1,
                                    first_sequence: 0,
                                    durability: vtop_protocol::Durability::Quorum,
                                    records: vec![vtop_protocol::ProduceRecord {
                                        timestamp_millis: 1_000,
                                        key: b"k".to_vec(),
                                        value: b"v".to_vec(),
                                    }],
                                },
                            ),
                        },
                    )
                })
                .await
            })
            .unwrap();
        match response.message {
            vtop_protocol::Message::Error(error) => {
                assert_eq!(
                    error.code,
                    vtop_protocol::ErrorCode::Overloaded,
                    "{error:?}"
                );
                assert!(error.retryable, "{error:?}");
                assert!(error.message.contains("quorum not reached"), "{error:?}");
            }
            other => panic!("a quorum write with no follower connected was not refused: {other:?}"),
        }
        drop(built);
        runtime.shutdown_timeout(Duration::from_secs(5));
    }

    /// When each fake peer's stream comes up, measured from the start of the
    /// wait on tokio's clock; `None` never comes up.
    fn streams_up_at(plan: &[(Uuid, Option<Duration>)]) -> impl Fn(Uuid) -> bool + '_ {
        let start = tokio::time::Instant::now();
        move |node| {
            plan.iter()
                .find(|(id, _)| *id == node)
                .and_then(|(_, at)| *at)
                .is_some_and(|at| start.elapsed() >= at)
        }
    }

    /// Test 3 (#750), on a paused clock: the wait returns the moment the
    /// needed count is connected and not before, and a peer that would
    /// connect later does not extend it.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn the_wait_ends_when_a_quorum_connects_and_a_late_peer_does_not_extend_it() {
        let quorum_at = Duration::from_millis(1_200);
        let plan = [
            (LIVE_PEER, Some(quorum_at)),
            (DEAD_PEER, Some(Duration::from_millis(4_000))),
        ];
        let wait = wait_for_write_quorum(
            &[LIVE_PEER, DEAD_PEER],
            STREAM_WAIT_DEADLINE,
            streams_up_at(&plan),
        )
        .await;
        assert!(
            wait.waited >= quorum_at,
            "returned at {:?}, before the first stream connected at {quorum_at:?}",
            wait.waited
        );
        assert!(
            wait.waited < quorum_at + Duration::from_millis(100),
            "the quorum was there at {quorum_at:?} and the wait went on to {:?}: it waited for \
             the peer due at 4 s",
            wait.waited
        );
        assert_eq!(
            wait,
            StreamWait {
                connected: 1,
                peers: 2,
                needed: 1,
                waited: wait.waited,
                missing: vec![DEAD_PEER],
            }
        );
        assert!(wait.has_quorum());
    }

    /// Five replicas need two follower streams: one is not enough, and the
    /// wait ends at the second.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn five_replicas_wait_for_two_streams_not_one_and_not_four() {
        let peers = [
            Uuid::from_u128(1),
            Uuid::from_u128(2),
            Uuid::from_u128(3),
            Uuid::from_u128(4),
        ];
        let plan = [
            (peers[0], Some(Duration::from_millis(300))),
            (peers[1], Some(Duration::from_millis(2_000))),
            (peers[2], None),
            (peers[3], None),
        ];
        let wait = wait_for_write_quorum(&peers, STREAM_WAIT_DEADLINE, streams_up_at(&plan)).await;
        assert_eq!((wait.connected, wait.needed), (2, 2), "{wait:?}");
        assert!(
            wait.waited >= Duration::from_millis(2_000)
                && wait.waited < Duration::from_millis(2_100),
            "{wait:?}"
        );
    }

    /// With no quorum reachable the wait lasts exactly its deadline, and
    /// says how many were up.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn with_no_quorum_the_wait_ends_at_its_deadline() {
        let plan = [(LIVE_PEER, None), (DEAD_PEER, None)];
        let wait = wait_for_write_quorum(
            &[LIVE_PEER, DEAD_PEER],
            STREAM_WAIT_DEADLINE,
            streams_up_at(&plan),
        )
        .await;
        assert!(!wait.has_quorum());
        assert_eq!(wait.connected, 0);
        assert_eq!(wait.missing, vec![LIVE_PEER, DEAD_PEER]);
        assert!(
            wait.waited >= STREAM_WAIT_DEADLINE
                && wait.waited < STREAM_WAIT_DEADLINE + Duration::from_millis(100),
            "{wait:?}"
        );
    }

    /// Test 4 (#750): both messages, their three parts and their fields.
    /// Every stream up says nothing: the role change already does.
    #[test]
    fn the_stream_wait_messages_carry_their_fields() {
        let range = Uuid::from_u128(0xC1);
        let peers = vec![
            (LIVE_PEER, format!("node {LIVE_PEER} at 10.0.0.2:9300")),
            (DEAD_PEER, format!("node {DEAD_PEER} at 10.0.0.3:9300")),
        ];
        let ((), logs) = capture_logs(|| {
            report_stream_wait(
                range,
                7,
                &StreamWait {
                    connected: 2,
                    peers: 2,
                    needed: 1,
                    waited: Duration::from_millis(40),
                    missing: vec![],
                },
                &peers,
            )
        });
        assert_eq!(
            logs, "",
            "every stream up is the ordinary case and logs nothing"
        );

        let ((), logs) = capture_logs(|| {
            report_stream_wait(
                range,
                7,
                &StreamWait {
                    connected: 1,
                    peers: 2,
                    needed: 1,
                    waited: Duration::from_millis(230),
                    missing: vec![DEAD_PEER],
                },
                &peers,
            )
        });
        let info = logs.lines().next().unwrap_or_default();
        assert!(info.contains("\"level\":\"INFO\""), "{logs}");
        for part in [
            "serving with 1 of 2 replica streams connected (a write quorum needs 1)",
            &format!("the stream to node {DEAD_PEER} at 10.0.0.3:9300 is down"),
            "nothing is needed unless it stays down",
            "\"connected\":1",
            "\"peers\":2",
            "\"needed\":1",
            "\"waited_ms\":230",
            "\"epoch\":7",
            &format!("\"range\":\"{range}\""),
        ] {
            assert!(info.contains(part), "missing {part:?} in {info}");
        }

        let ((), logs) = capture_logs(|| {
            report_stream_wait(
                range,
                7,
                &StreamWait {
                    connected: 0,
                    peers: 2,
                    needed: 1,
                    waited: Duration::from_millis(10_020),
                    missing: vec![LIVE_PEER, DEAD_PEER],
                },
                &peers,
            )
        });
        let warn = logs.lines().next().unwrap_or_default();
        assert!(warn.contains("\"level\":\"WARN\""), "{logs}");
        for part in [
            "no write quorum of replica streams after 10.0 s (0 of 1 needed)",
            "produces are answered 'quorum not reached' (retryable)",
            &format!("Check that the replica ports of node {LIVE_PEER} at 10.0.0.2:9300, node {DEAD_PEER} at 10.0.0.3:9300 are reachable"),
            "\"connected\":0",
            "\"waited_ms\":10020",
        ] {
            assert!(warn.contains(part), "missing {part:?} in {warn}");
        }
    }

    /// The Kafka gateway on a candidate (#751), over the real leader build:
    /// a broker built by `build_leader_phase`, a live follower on the replica
    /// plane, and the gateway a candidate builds once at startup.
    pub(super) mod candidate_kafka {
        use super::*;
        use crate::kafka_candidate::{CandidateKafka, SlotLeaseView, WatchedHolder};
        use crate::lease_agent::ObservedHolder;
        use std::io::{Read, Write};
        use vtop_kafka::{Bridge, Decoder, Encoder};

        const NOT_LEADER: i16 = 6;
        const TOPIC: &str = "events.v1";

        /// One request on a fresh connection, the reply's body after its
        /// correlation id.
        pub(in crate::data_node) fn call(
            addr: std::net::SocketAddr,
            key: i16,
            version: i16,
            body: &[u8],
        ) -> Vec<u8> {
            let mut socket = std::net::TcpStream::connect(addr).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(30)))
                .unwrap();
            let mut e = Encoder::new();
            e.i16(key);
            e.i16(version);
            e.i32(7);
            e.nullable_string(Some("candidate-node-test"));
            e.raw(body);
            let mut framed = (e.as_slice().len() as i32).to_be_bytes().to_vec();
            framed.extend_from_slice(e.as_slice());
            socket.write_all(&framed).unwrap();
            let mut len = [0_u8; 4];
            socket.read_exact(&mut len).unwrap();
            let mut reply = vec![0_u8; i32::from_be_bytes(len) as usize];
            socket.read_exact(&mut reply).unwrap();
            reply[4..].to_vec()
        }

        /// Produce v3 of one record at `acks=all`: `(error, base offset)`.
        fn produce(addr: std::net::SocketAddr, value: &str) -> (i16, i64) {
            let batch = vtop_kafka::RecordBatch::encode(
                0,
                -1,
                -1,
                -1,
                &[vtop_kafka::Record {
                    offset: 0,
                    timestamp_millis: 1_700_000_000_000,
                    key: None,
                    value: Some(value.as_bytes().to_vec()),
                    headers: Vec::new(),
                }],
            );
            let mut e = Encoder::new();
            e.nullable_string(None);
            e.i16(-1);
            e.i32(30_000);
            e.array_len(1);
            e.string(TOPIC);
            e.array_len(1);
            e.i32(0);
            e.nullable_bytes(Some(&batch));
            let reply = call(addr, 0, 3, e.as_slice());
            let mut d = Decoder::new(&reply);
            d.array_len("topics").unwrap();
            d.string("topic").unwrap();
            d.array_len("partitions").unwrap();
            d.i32("index").unwrap();
            (d.i16("error").unwrap(), d.i64("base").unwrap())
        }

        /// FindCoordinator v1 for a group: `(error, node id)`.
        pub(in crate::data_node) fn find_coordinator(addr: std::net::SocketAddr) -> (i16, i32) {
            let mut e = Encoder::new();
            e.string("g");
            e.i8(0);
            let reply = call(addr, 10, 1, e.as_slice());
            let mut d = Decoder::new(&reply);
            d.i32("throttle").unwrap();
            let error = d.i16("error").unwrap();
            d.nullable_string("message").unwrap();
            (error, d.i32("node").unwrap())
        }

        async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
            tokio::task::spawn_blocking(work).await.unwrap()
        }

        /// A bridge whose first produce parks until released, so a test can
        /// hold a call in flight across a demotion.
        struct Gated {
            inner: Arc<dyn Bridge>,
            entered: std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>,
            release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
            finished: Arc<std::sync::atomic::AtomicBool>,
        }

        impl Bridge for Gated {
            fn topics(&self) -> Vec<String> {
                self.inner.topics()
            }
            fn produce(
                &self,
                topic: &str,
                batches: &[vtop_kafka::RecordBatch],
                sequenced: Option<vtop_kafka::Sequenced>,
            ) -> Result<vtop_kafka::Appended, vtop_kafka::ErrorCode> {
                if let Some(entered) = self.entered.lock().unwrap().take() {
                    entered.send(()).unwrap();
                    self.release.lock().unwrap().recv().unwrap();
                }
                let appended = self.inner.produce(topic, batches, sequenced);
                self.finished
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                appended
            }
            fn fetch(
                &self,
                topic: &str,
                offset: i64,
                max_bytes: usize,
            ) -> Result<vtop_kafka::Fetched, vtop_kafka::ErrorCode> {
                self.inner.fetch(topic, offset, max_bytes)
            }
            fn bounds(&self, topic: &str) -> Result<(i64, i64), vtop_kafka::ErrorCode> {
                self.inner.bounds(topic)
            }
        }

        /// A candidate that is promoted serves a Produce through its gateway
        /// and acknowledges it at a quorum: the record is on the live
        /// follower's disk when the client hears success. On demotion the
        /// gateway refuses at once, a call in flight ends before the
        /// demotion returns, the gateway names the new holder, and once the
        /// node drops its own handles nothing owns the broker: a `Weak` to
        /// it fails to upgrade, so the directory has one owner when the
        /// follower reopens it.
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn a_promoted_candidate_serves_at_a_quorum_and_its_demotion_leaves_the_broker_unowned(
        ) {
            let leader_dir = tempfile::tempdir().unwrap();
            let follower_dir = tempfile::tempdir().unwrap();
            let (live, _stop, follower) = live_follower_with_log(follower_dir.path()).await;
            let config = candidate_config(leader_dir.path());
            let dead = closed_port();
            let peers = vec![peer(LIVE_PEER, live), peer(DEAD_PEER, dead.addr)];

            // The gateway a candidate builds at startup, before any role.
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let broker_slot = Arc::new(vtop_broker::BrokerSlot::empty());
            let (holder_tx, holder_rx) = tokio::sync::watch::channel(None);
            let (kafka, gateway) = CandidateKafka::new(
                range().range_id,
                vtop_kafka::GatewayConfig {
                    advertised_host: addr.ip().to_string(),
                    advertised_port: i32::from(addr.port()),
                    node_id: 1,
                    brokers: vec![
                        vtop_kafka::KafkaBroker {
                            node_id: 1,
                            host: addr.ip().to_string(),
                            port: i32::from(addr.port()),
                        },
                        vtop_kafka::KafkaBroker {
                            node_id: 2,
                            host: "127.0.0.1".to_owned(),
                            port: 1,
                        },
                    ],
                    max_produce_wait: Duration::from_secs(20),
                    drain_timeout: Duration::from_secs(1),
                    ..vtop_kafka::GatewayConfig::default()
                },
                kafka_bridge_config(TOPIC.to_owned(), Uuid::from_u128(0x6A7E), true),
                Arc::new(SlotLeaseView(Arc::clone(&broker_slot))),
                Arc::new(WatchedHolder::new(
                    holder_rx,
                    vec![(SELF, 1), (LIVE_PEER, 2)],
                )),
                None,
            );
            let (stop_gateway, gateway_shutdown) = tokio::sync::watch::channel(false);
            let served = tokio::spawn(gateway.serve(listener, gateway_shutdown));

            // Following: refused by name, never an empty success.
            assert_eq!(blocking(move || produce(addr, "early")).await.0, NOT_LEADER);
            assert!(!kafka.is_serving());

            // Promoted: the build, the install, then the gateway.
            let built = build_leader_phase(
                &config,
                &range(),
                &peers,
                roll(),
                &MetaFencingEpoch::new(EPOCH),
                EPOCH,
            )
            .await
            .expect("the build succeeds with a quorum of streams");
            let witness = Arc::downgrade(&built.broker);
            broker_slot.install(Arc::clone(&built.broker));
            kafka.promote(&built.broker, EPOCH);
            holder_tx.send_replace(Some(ObservedHolder {
                node_uuid: SELF,
                fencing_epoch: EPOCH,
            }));
            assert!(kafka.is_serving());
            assert_eq!(blocking(move || produce(addr, "first")).await, (0, 0));
            assert!(
                follower.local_committed_offset() >= 1,
                "acks=all is a quorum: the live follower holds the record when the client hears \
                 success"
            );
            assert_eq!(blocking(move || find_coordinator(addr)).await, (0, 1));

            // Demoted with nothing in flight, in the supervisor's order: the
            // broker slot first, then the gateway. Refused at once.
            broker_slot.clear();
            let quiesced = kafka.demote("follower").await;
            assert_eq!(quiesced.in_flight, 0);
            assert!(!kafka.is_serving());
            assert_eq!(
                blocking(move || produce(addr, "refused")).await.0,
                NOT_LEADER
            );

            // Promoted again, and demoted with a produce in flight. The
            // bridge is the native one over this broker, held open at its
            // first produce.
            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let native = Arc::new(
                vtop_kafka::NativeBridge::new(
                    Arc::clone(&built.broker),
                    kafka_bridge_config(TOPIC.to_owned(), Uuid::from_u128(0x6A7E), true),
                )
                .unwrap(),
            );
            broker_slot.install(Arc::clone(&built.broker));
            kafka.install(
                Arc::new(Gated {
                    inner: native,
                    entered: std::sync::Mutex::new(Some(entered_tx)),
                    release: std::sync::Mutex::new(release_rx),
                    finished: Arc::clone(&finished),
                }),
                None,
                EPOCH,
            );
            let in_flight = std::thread::spawn(move || produce(addr, "in flight"));
            blocking(move || entered_rx.recv().unwrap()).await;

            let kafka = Arc::new(kafka);
            broker_slot.clear();
            let demotion = {
                let kafka = Arc::clone(&kafka);
                tokio::spawn(async move { kafka.demote("follower").await })
            };
            // The range moved; the demoted node names the new holder.
            holder_tx.send_replace(Some(ObservedHolder {
                node_uuid: LIVE_PEER,
                fencing_epoch: EPOCH + 1,
            }));
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(
                !demotion.is_finished(),
                "the demotion waits for the call in flight"
            );
            assert_eq!(
                blocking(move || produce(addr, "after")).await.0,
                NOT_LEADER,
                "a call that starts after the demotion began is refused while the old one runs"
            );
            assert_eq!(
                blocking(move || find_coordinator(addr)).await,
                (0, 2),
                "the coordinator moved with the lease"
            );

            release_tx.send(()).unwrap();
            let quiesced = demotion.await.unwrap();
            assert!(
                finished.load(std::sync::atomic::Ordering::SeqCst),
                "the call in flight ended before the demotion returned"
            );
            assert_eq!(quiesced.in_flight, 1);
            assert_eq!(
                in_flight.join().unwrap(),
                (0, 1),
                "the call finished on the bridge it began on"
            );

            // The node's own handle goes, as the supervisor drops it, and
            // nothing else holds the broker.
            drop(built);
            assert!(
                witness.upgrade().is_none(),
                "no Arc<LocalBroker> outlives the demotion"
            );

            stop_gateway.send(true).unwrap();
            let _ = tokio::time::timeout(Duration::from_secs(10), served).await;
        }
    }
}

/// Group commit, wired into the leader a node builds (#752). The coordinator
/// itself is tested in `vtop-broker`; these tests prove the NODE builds the
/// leader with it, in the way and with the settings its config names, and
/// that a produce through the promoted leader's broker is shared and
/// counted.
#[cfg(test)]
mod group_commit_wiring_tests {
    use super::stream_wait_tests::{
        candidate_config_with, capture_logs, live_follower, peer, range, roll, EPOCH, LIVE_PEER,
    };
    use super::*;
    use prometheus::{Encoder, Registry, TextEncoder};
    use vtop_protocol::{Durability as WireDurability, Message, ProduceRecord, ProduceRequest};

    const ON: &str = "group_commit: { enabled: true, max_delay_ms: 40, max_records: 512, \
                      max_bytes: 262144, max_pending_requests: 32 }\n";

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    }

    async fn build(config: &DataNodeConfig, live: std::net::SocketAddr) -> BuiltLeader {
        build_leader_phase(
            config,
            &range(),
            &[peer(LIVE_PEER, live)],
            roll(),
            &MetaFencingEpoch::new(EPOCH),
            EPOCH,
        )
        .await
        .expect("the leader builds against one live peer")
    }

    fn produce(
        broker: &LocalBroker,
        producer: u128,
        durability: WireDurability,
    ) -> vtop_protocol::WireFrame {
        broker.handle(
            vtop_protocol::Role::Producer,
            vtop_protocol::WireFrame {
                request_id: producer as u64,
                stream_id: producer as u64,
                message: Message::ProduceRequest(ProduceRequest {
                    range: range(),
                    fencing_epoch: EPOCH,
                    producer_id: Uuid::from_u128(producer),
                    producer_epoch: 1,
                    first_sequence: 0,
                    durability,
                    records: vec![ProduceRecord {
                        timestamp_millis: 1_000,
                        key: format!("k{producer}").into_bytes(),
                        value: format!("v{producer}").into_bytes(),
                    }],
                }),
            },
        )
    }

    /// A leader with a lease that is killed comes back as a follower, and the
    /// next leader compares what it holds above its stored mark. So it stores
    /// the mark while it leads, and not only when it stops. One with a
    /// configured epoch comes back as the leader, and does not.
    #[test]
    fn a_leader_with_a_lease_stores_its_mark_while_it_leads() {
        const LEASE: &str = "lease: { admin_endpoint: \"127.0.0.1:9\", server_name: meta, \
             topic_uuid: aaaaaaaa-0000-0000-0000-0000000000d0, transport: plaintext }\n";
        for (extra, stored) in [(LEASE, 1), ("", 0)] {
            let runtime = runtime();
            let follower_dir = tempfile::tempdir().unwrap();
            let (live, _stop) = runtime.block_on(live_follower(follower_dir.path()));
            let dir = tempfile::tempdir().unwrap();
            let config = candidate_config_with(dir.path(), extra);
            let built = runtime.block_on(build(&config, live));
            built.broker.adopt_fencing_epoch(EPOCH);
            let deadline = std::time::Instant::now() + Duration::from_secs(20);
            loop {
                let answer = produce(&built.broker, 1, WireDurability::Quorum).message;
                if matches!(answer, Message::ProduceResponse(_)) {
                    break;
                }
                assert!(std::time::Instant::now() < deadline, "{answer:?}");
                std::thread::sleep(Duration::from_millis(50));
            }
            let mark = || leader_cluster_cell(dir.path()).unwrap().get();
            let deadline = std::time::Instant::now() + TEND_INTERVAL * 5;
            while mark() == 0 && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(50));
            }
            assert_eq!(mark(), stored, "{extra}");
        }
    }

    /// Red on main: a leader built from a config with the section had no
    /// coordinator, whatever the config said (`broker.group_commit()` was
    /// always `None` in a running node).
    #[test]
    fn the_broker_a_leader_builds_has_a_coordinator() {
        let runtime = runtime();
        let follower_dir = tempfile::tempdir().unwrap();
        let (live, _stop) = runtime.block_on(live_follower(follower_dir.path()));

        let on_dir = tempfile::tempdir().unwrap();
        let on_config = candidate_config_with(on_dir.path(), ON);
        let (built, logs) = capture_logs(|| runtime.block_on(build(&on_config, live)));
        let coordinator = built
            .broker
            .group_commit()
            .expect("a leader built from `group_commit: {enabled: true}` has a coordinator");
        assert_eq!(
            coordinator.config().max_delay,
            Duration::from_millis(40),
            "the section's window reaches the coordinator"
        );
        assert_eq!(coordinator.config().max_records, 512);
        assert_eq!(coordinator.config().max_bytes, 262_144);
        assert_eq!(coordinator.config().max_pending_requests, 32);
        // The startup line says what is on and how to turn it off (#752 section 7).
        let info = logs
            .lines()
            .find(|line| line.contains("group commit on for range"))
            .unwrap_or_else(|| panic!("a leader with group commit on says so at INFO:\n{logs}"));
        for part in [
            "\"level\":\"INFO\"",
            "window 40 ms, up to 512 records or 262144 bytes per group, at most 32 queued",
            "each is still acknowledged only after both",
            "group_commit.enabled: false",
            "\"max_delay_ms\":40",
        ] {
            assert!(info.contains(part), "missing {part:?} in {info}");
        }
        drop(built);

        // No section: the default decides (on since #752's gates held), with
        // the coordinator's own bounds and a window of zero.
        let default_dir = tempfile::tempdir().unwrap();
        let default_config = candidate_config_with(default_dir.path(), "");
        let (built, logs) = capture_logs(|| runtime.block_on(build(&default_config, live)));
        assert_eq!(
            built.broker.group_commit().is_some(),
            crate::config::GROUP_COMMIT_ON_BY_DEFAULT,
            "a config without the section follows the default"
        );
        if let Some(coordinator) = built.broker.group_commit() {
            assert_eq!(coordinator.config().max_delay, Duration::ZERO);
        }
        assert_eq!(
            logs.contains("group commit on for range"),
            crate::config::GROUP_COMMIT_ON_BY_DEFAULT,
            "a node announces group commit exactly when it is on:\n{logs}"
        );
        drop(built);

        // `enabled: false` turns it off whatever the default.
        let off_dir = tempfile::tempdir().unwrap();
        let off_config =
            candidate_config_with(off_dir.path(), "group_commit: { enabled: false }\n");
        let (built, logs) = capture_logs(|| runtime.block_on(build(&off_config, live)));
        assert!(
            built.broker.group_commit().is_none(),
            "`group_commit.enabled: false` is off"
        );
        assert!(
            !logs.contains("group commit on for range"),
            "an off node does not announce group commit:\n{logs}"
        );
        drop(built);
        runtime.shutdown_timeout(Duration::from_secs(5));
    }

    /// A follower given a (disabled) section says it ignores it, so the
    /// operator sees the section was read and is not in use.
    #[test]
    fn a_follower_says_it_ignores_a_disabled_group_commit_section() {
        let dir = tempfile::tempdir().unwrap();
        let config = candidate_config_with(dir.path(), "group_commit: { enabled: false }\n");
        let ((), logs) = capture_logs(|| note_group_commit_ignored(&config));
        let info = logs
            .lines()
            .find(|line| line.contains("ignores its `group_commit` section"))
            .unwrap_or_else(|| panic!("a follower with the section says so at INFO:\n{logs}"));
        for part in [
            "\"level\":\"INFO\"",
            "a follower never takes a produce request",
            "Nothing is needed",
        ] {
            assert!(info.contains(part), "missing {part:?} in {info}");
        }
        let bare = candidate_config_with(dir.path(), "");
        let ((), logs) = capture_logs(|| note_group_commit_ignored(&bare));
        assert!(logs.is_empty(), "no section, nothing said:\n{logs}");
    }

    /// A section tuned and then left off is a node that looks as if it
    /// ignores its config; it says so (three parts) and runs without.
    #[test]
    fn a_tuned_section_left_off_warns_and_runs_without_group_commit() {
        let runtime = runtime();
        let follower_dir = tempfile::tempdir().unwrap();
        let (live, _stop) = runtime.block_on(live_follower(follower_dir.path()));
        let dir = tempfile::tempdir().unwrap();
        let config = candidate_config_with(
            dir.path(),
            "group_commit: { enabled: false, max_delay_ms: 5 }\n",
        );
        let (built, logs) = capture_logs(|| runtime.block_on(build(&config, live)));
        assert!(built.broker.group_commit().is_none());
        let warn = logs
            .lines()
            .find(|line| line.contains("group commit is off for range"))
            .unwrap_or_else(|| panic!("a tuned but disabled section warns:\n{logs}"));
        for part in [
            "\"level\":\"WARN\"",
            "`group_commit.enabled` is false",
            "every produce request keeps its own fsync and replication round",
            "Set `group_commit.enabled: true`",
        ] {
            assert!(warn.contains(part), "missing {part:?} in {warn}");
        }
        drop(built);
        runtime.shutdown_timeout(Duration::from_secs(5));
    }

    /// Red on main: `vtop_broker_group_commits_total` was never emitted by a
    /// node. Here eight producers write through the promoted leader at once
    /// over a real replica stream; the window holds the first group open long
    /// enough for the others to join it, every one is acknowledged, they
    /// share barriers (fewer groups than requests), and the node's own
    /// collector exports the counters.
    #[test]
    fn concurrent_quorum_produces_through_a_node_share_barriers_and_are_exported() {
        const PRODUCERS: u128 = 8;
        let runtime = runtime();
        let follower_dir = tempfile::tempdir().unwrap();
        let (live, _stop) = runtime.block_on(live_follower(follower_dir.path()));
        let dir = tempfile::tempdir().unwrap();
        let config = candidate_config_with(dir.path(), ON);
        let built = runtime.block_on(build(&config, live));
        let broker = Arc::clone(&built.broker);

        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(
                BrokerCollector::new(
                    Arc::clone(&broker),
                    Some(Arc::clone(&built.replicas)),
                    vec![LIVE_PEER],
                )
                .unwrap(),
            ))
            .unwrap();
        let scrape = |registry: &Registry| {
            let mut buf = Vec::new();
            TextEncoder::new()
                .encode(&registry.gather(), &mut buf)
                .unwrap();
            String::from_utf8(buf).unwrap()
        };
        let sample = |text: &str, series: &str| -> Option<f64> {
            text.lines()
                .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
                .map(|value| value.parse().unwrap())
        };
        // Wait for the replica stream to come up: until it does a quorum
        // write is refused "quorum not reached" and is not a fair subject.
        let warmed = runtime.block_on(async {
            let broker = Arc::clone(&broker);
            tokio::task::spawn_blocking(move || produce(&broker, 0xF00, WireDurability::Quorum))
                .await
                .unwrap()
        });
        assert!(
            matches!(warmed.message, Message::ProduceResponse(_)),
            "the warm-up quorum produce was not acknowledged: {warmed:?}"
        );
        let before = scrape(&registry);
        let requests_before = sample(&before, "vtop_broker_group_commit_requests_total")
            .expect("the group-commit series exist once it is on");
        let commits_before = sample(&before, "vtop_broker_group_commits_total").unwrap();
        assert_eq!(
            sample(&before, "vtop_broker_group_commit_enabled"),
            Some(1.0),
            "{before}"
        );

        let barrier = Arc::new(std::sync::Barrier::new(PRODUCERS as usize));
        let threads: Vec<_> = (1..=PRODUCERS)
            .map(|producer| {
                let broker = Arc::clone(&broker);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    produce(&broker, producer, WireDurability::Quorum)
                })
            })
            .collect();
        for thread in threads {
            let frame = thread.join().unwrap();
            assert!(
                matches!(frame.message, Message::ProduceResponse(_)),
                "every concurrent produce is acknowledged: {frame:?}"
            );
        }

        let after = scrape(&registry);
        let requests =
            sample(&after, "vtop_broker_group_commit_requests_total").unwrap() - requests_before;
        let commits = sample(&after, "vtop_broker_group_commits_total").unwrap() - commits_before;
        assert_eq!(requests, PRODUCERS as f64, "{after}");
        assert!(
            commits >= 1.0 && commits < requests,
            "{PRODUCERS} concurrent requests must share barriers: {requests} requests in \
             {commits} groups\n{after}"
        );
        for series in [
            "vtop_broker_group_commit_overloaded_total",
            "vtop_broker_group_commit_split_groups_total",
        ] {
            assert_eq!(
                sample(&after, series),
                Some(0.0),
                "{series} is exported from the first scrape, at zero when nothing overflowed \
                 or split:\n{after}"
            );
        }
        // Exported whenever group commit is on (#752, E3). Its value depends
        // on how the concurrent requests happened to meet, so only its
        // presence is checked.
        assert!(
            sample(&after, "vtop_broker_group_commit_overlapped_total").is_some(),
            "the overlap counter is exported while group commit is on:\n{after}"
        );
        // The replicate phase ran: the group was a quorum write, not a local one.
        assert!(
            sample(
                &after,
                "vtop_broker_produce_phase_seconds_total{phase=\"replicate\"}"
            )
            .unwrap()
                > 0.0,
            "{after}"
        );
        drop(built);
        runtime.shutdown_timeout(Duration::from_secs(5));
    }
}

/// Who may pull a range's sealed segments from its leader (threat R2, #730).
///
/// System model: crash-recovery processes, honest nodes, a replica plane
/// under mutual TLS whose trust roots accept every node's certificate. The
/// property is SAFETY: a peer whose verified identity is neither one of the
/// leader's followers nor named in `transfer_peers` is refused every transfer
/// verb (listing, seal, chunk), however valid its certificate. A transfer
/// hands over a whole range's bytes, so the allowlist is the control, not the
/// certificate.
#[cfg(test)]
mod transfer_authorization_tests {
    use super::stream_wait_tests::{creation, range, roll, EPOCH};
    use super::*;
    use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    use vtop_broker::replication::{ReplicaTlsMaterial, SegmentTransferClient};

    const LEADER: Uuid = Uuid::from_u128(0x1EAD);
    const FOLLOWER: Uuid = Uuid::from_u128(0xF011);
    const REPAIR_DESTINATION: Uuid = Uuid::from_u128(0x2E9A);
    const OUTSIDER: Uuid = Uuid::from_u128(0x0D15);

    /// A node's self-signed certificate, Common Name its UUID, as the
    /// replica plane reads identities.
    struct Identity {
        cert: CertificateDer<'static>,
        key: Vec<u8>,
    }

    fn identity(node: Uuid) -> Identity {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params.distinguished_name = DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::CommonName, node.to_string());
        let cert = params.self_signed(&key).unwrap();
        Identity {
            cert: cert.der().clone(),
            key: key.serialize_der(),
        }
    }

    fn material(own: &Identity, trusted: &[&Identity]) -> ReplicaTlsMaterial {
        let mut trust_roots = rustls::RootCertStore::empty();
        for peer in trusted {
            trust_roots.add(peer.cert.clone()).unwrap();
        }
        ReplicaTlsMaterial {
            certificate_chain: vec![own.cert.clone()],
            private_key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(own.key.clone())),
            trust_roots,
        }
    }

    /// The listing a transfer starts with, over the TLS replica plane, as
    /// `who`: how many sealed segments, or the refusal's text.
    async fn listing(
        who: &Identity,
        leader: &Identity,
        addr: std::net::SocketAddr,
    ) -> Result<usize, String> {
        SegmentTransferClient::new(material(who, &[leader]))
            .unwrap()
            .list_sealed_segments(addr, "localhost", LEADER, &range(), EPOCH)
            .await
            .map(|segments| segments.len())
            .map_err(|error| error.to_string())
    }

    /// One sealed-segment chunk request over the TLS replica plane, as
    /// `who`, written as a raw frame after the session's version exchange
    /// (the transfer client only fetches chunks a listing named, and the
    /// outsider's listing is refused): the leader's reply.
    async fn chunk_over_the_wire(
        who: &Identity,
        leader: &Identity,
        addr: std::net::SocketAddr,
    ) -> vtop_protocol::Message {
        let limits = vtop_protocol::ProtocolLimits {
            max_frame_bytes: vtop_protocol::DEFAULT_MAX_FRAME_BYTES,
            max_records: vtop_protocol::DEFAULT_MAX_RECORDS,
        };
        let mut roots = rustls::RootCertStore::empty();
        roots.add(leader.cert.clone()).unwrap();
        let config = rustls::ClientConfig::builder_with_provider(
            vtop_meta::transport::tls::crypto_provider(),
        )
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_client_auth_cert(
            vec![who.cert.clone()],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(who.key.clone())),
        )
        .unwrap();
        let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut stream = tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(
                rustls::pki_types::ServerName::try_from("localhost").unwrap(),
                tcp,
            )
            .await
            .unwrap();
        vtop_broker::replication::version::open_session(
            &mut stream,
            &vtop_broker::replication::ReplicaVersionPolicy::default(),
        )
        .await
        .unwrap();
        vtop_protocol::write_frame(
            &mut stream,
            &vtop_protocol::WireFrame {
                request_id: 1,
                stream_id: 0,
                message: vtop_protocol::Message::FetchSegmentChunkRequest(
                    vtop_protocol::FetchSegmentChunkRequest {
                        range: range(),
                        fencing_epoch: EPOCH,
                        segment_id: Uuid::from_u128(0xE1),
                        artifact: vtop_protocol::SegmentArtifact::Segment,
                        offset: 0,
                        length: 1,
                    },
                ),
            },
            limits,
        )
        .await
        .unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            vtop_protocol::read_frame(&mut stream, limits),
        )
        .await
        .expect("the leader answers a chunk request within 5 s")
        .unwrap()
        .expect("the leader answers a chunk request rather than closing")
        .message
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tls_peer_outside_the_followers_and_transfer_peers_is_refused_a_transfer() {
        let dir = tempfile::tempdir().unwrap();
        let (set, _) = open_range(
            dir.path(),
            Uuid::from_u128(0xE1),
            &range(),
            roll(),
            creation(LEADER),
        )
        .unwrap();
        let epochs = ProducerEpochJournal::open(dir.path().join("epochs")).unwrap();
        let broker = Arc::new(LocalBroker::new(set, epochs, range(), EPOCH).unwrap());
        // The allowlist as both leader builds compose it: the followers'
        // UUIDs, then `transfer_peers`.
        let leader = Arc::new(LeaderStatusReplica {
            broker: Arc::clone(&broker),
            node_id: LEADER,
            transfer: LeaderSegmentTransferHandler::new(Arc::clone(&broker)),
            transfer_allowed: [FOLLOWER].into_iter().chain([REPAIR_DESTINATION]).collect(),
            peer_verified: true,
        });

        let leader_id = identity(LEADER);
        let follower_id = identity(FOLLOWER);
        let repair_id = identity(REPAIR_DESTINATION);
        let outsider_id = identity(OUTSIDER);
        // The leader's plane trusts all three: the outsider's certificate is
        // as good as the follower's, so only the allowlist can refuse it.
        let server = ReplicaPeerServer::new(
            material(&leader_id, &[&follower_id, &repair_id, &outsider_id]),
            LEADER,
            Arc::clone(&leader) as Arc<dyn ReplicaPeerHandler>,
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_stop, stopped) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let _ = server.serve(listener, stopped).await;
        });

        // The allowed side, so a refusal below is the allowlist and not a
        // plane that serves no one.
        for (who, name) in [
            (&follower_id, "a follower"),
            (&repair_id, "a transfer peer"),
        ] {
            let listed = listing(who, &leader_id, addr).await;
            assert!(
                listed.is_ok(),
                "{name} is allowed to list the leader's sealed segments: {listed:?}"
            );
        }

        // The outsider, over the wire: the listing and the seal are refused,
        // naming the UUID its certificate carries.
        let refused = listing(&outsider_id, &leader_id, addr).await;
        match &refused {
            Err(message)
                if message.contains("not authorized to pull sealed segments")
                    && message.contains(&OUTSIDER.to_string()) => {}
            other => panic!(
                "a certificate-holding node outside the followers and transfer_peers must be \
                 refused the listing, by its verified UUID {OUTSIDER}; got {other:?}"
            ),
        }
        let sealed = SegmentTransferClient::new(material(&outsider_id, &[&leader_id]))
            .unwrap()
            .seal_tail(addr, "localhost", LEADER, &range(), EPOCH)
            .await
            .map_err(|error| error.to_string());
        assert!(
            matches!(&sealed, Err(message) if message.contains("not authorized to pull sealed segments")),
            "the outsider must be refused a seal of the leader's tail: {sealed:?}"
        );
        // A chunk is a separate request on a connection that may be reused,
        // so it is checked on its own: sent over the wire as the outsider,
        // after the session's version exchange, it is refused whatever
        // segment it names.
        let chunk = chunk_over_the_wire(&outsider_id, &leader_id, addr).await;
        match &chunk {
            vtop_protocol::Message::Error(error)
                if error.code == vtop_protocol::ErrorCode::InvalidRequest
                    && error
                        .message
                        .contains("not authorized to pull sealed segments")
                    && error.message.contains(&OUTSIDER.to_string()) => {}
            other => panic!("the outsider must be refused a segment chunk: {other:?}"),
        }
    }
}
