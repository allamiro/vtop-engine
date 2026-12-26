//! Live-cluster metadata node assembly (#215).
//!
//! Everything here existed as library pieces — durable store, TLS Raft
//! network, peer/admin transports — but only tests ever wired them together,
//! always in-process and on simulated disk. This module is the one sanctioned
//! place that assembles a *real* node: real fsync'd disk via
//! [`vtop_log::env::Env::real`], real mTLS TCP between processes, live runtime
//! election timers. `vtop-node` (the live-chaos harness binary) calls this so
//! openraft types stay confined to `crates/vtop-meta/src/raft/`.

use super::consensus::OpenraftConsensus;
use super::log_store::MetaRaftLogStore;
use super::network::{PeerDirectory, RaftPeerHandler, TlsRaftNetworkFactory};
use super::state_machine::MetaRaftStateMachine;
use super::store::MetaRaftStore;
use crate::storage::MetaStorageConfig;
use crate::transport::tls::TlsMaterial;
use openraft::{Config, Raft};
use std::path::Path;
use std::sync::Arc;
use uuid::Uuid;
use vtop_log::env::Env;

/// Raft timers for a live node. The runtime implements these with monotonic
/// deadlines; realtime clock skew must not affect elections.
#[derive(Clone, Copy, Debug)]
pub struct MetaNodeTimers {
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub heartbeat_interval_ms: u64,
}

impl Default for MetaNodeTimers {
    fn default() -> Self {
        Self {
            election_timeout_min_ms: 300,
            election_timeout_max_ms: 600,
            heartbeat_interval_ms: 60,
        }
    }
}

/// Handles a live node process needs; openraft stays behind them.
pub struct MetaNode {
    /// Serve this through [`crate::transport::admin::AdminServer`] and use it
    /// for proposals; it also answers init/add-learner/change-membership.
    pub consensus: Arc<OpenraftConsensus>,
    /// Serve this through [`crate::transport::peer::PeerServer`].
    pub peer_handler: Arc<RaftPeerHandler>,
}

/// Open (or recover) the durable store at `data_dir` and start a Raft node
/// that reaches peers through `directory` over mTLS.
///
/// The directory, which must exist, is locked before anything in it is read,
/// and stays so for as long as the store is held: see `directory_lock`.
///
/// The node starts idle: a fresh cluster is formed once via the admin
/// `init` RPC on exactly one node, after which membership is Raft state.
pub async fn start_meta_node(
    env: &Env,
    data_dir: impl AsRef<Path>,
    cluster_id: Uuid,
    node_id: u64,
    directory: PeerDirectory,
    material: Option<TlsMaterial>,
    timers: MetaNodeTimers,
) -> Result<MetaNode, String> {
    let data_dir = data_dir.as_ref();
    let directory_lock = super::directory_lock::take(data_dir).await?;
    let store = MetaRaftStore::open(env, data_dir, cluster_id, MetaStorageConfig::default())
        .map_err(|error| format!("open meta store: {error}"))?;
    store.lock()._directory_lock = directory_lock;
    let log_store = MetaRaftLogStore::new(store.clone());
    let read_store = store.clone();
    let state_machine = MetaRaftStateMachine::new(store).with_node_id(node_id);
    // Applied audit records a crash or a refusing sink left undelivered are
    // delivered before Raft starts (#706): the sink is already installed by
    // the node process, and nothing can apply in between.
    read_store.deliver_pending(super::audit_delivery::ReplayReason::Restart);
    // And again on a timer, for a sink that refused them while running.
    // It holds the store WEAKLY and ends once the node drops it: a task
    // outliving its node could otherwise write the audit frontier of a data
    // directory a restarted node in the same process has reopened.
    let retry_store = read_store.downgrade();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(crate::audit::AUDIT_RETRY_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;
        loop {
            interval.tick().await;
            let Some(store) = retry_store.upgrade() else {
                return;
            };
            // Off the async workers: a recovering sink fsyncs per record
            // (review of #767).
            let _ = tokio::task::spawn_blocking(move || {
                store.deliver_pending(super::audit_delivery::ReplayReason::Retry)
            })
            .await;
        }
    });
    // A peer that could not be reached is tried again a heartbeat later, not
    // after openraft's 500 ms default, which with the failed exchange and the
    // next tick silenced a follower past its election timeout (see
    // `DEFAULT_UNREACHABLE_BACKOFF`).
    let network = TlsRaftNetworkFactory::new(node_id, directory, material)
        .with_unreachable_backoff(std::time::Duration::from_millis(
            timers.heartbeat_interval_ms,
        ));
    // Asked before a raise to a level every member must implement (#706).
    let member_probe = network.member_probe();
    let config = Arc::new(
        Config {
            cluster_name: "vtop-meta-raft".into(),
            election_timeout_min: timers.election_timeout_min_ms,
            election_timeout_max: timers.election_timeout_max_ms,
            heartbeat_interval: timers.heartbeat_interval_ms,
            ..Config::default()
        }
        .validate()
        .map_err(|error| format!("raft config: {error}"))?,
    );
    let raft = Raft::new(node_id, config, network, log_store, state_machine)
        .await
        .map_err(|error| format!("start raft node {node_id}: {error}"))?;
    // The store is attached so this node can serve linearizable lease
    // reads (#223); the Raft handle alone cannot see applied state.
    let consensus = Arc::new(
        OpenraftConsensus::new(raft.clone())
            .with_store(read_store)
            .with_member_probe(member_probe),
    );
    // openraft 0.9 draws the election timeout once per process; this draws a
    // fresh delay for every campaign, so two members that campaigned together
    // once do not keep doing it (see `election_jitter`).
    super::election_jitter::spawn_election_jitter(&consensus, timers, jitter_seed(node_id));
    Ok(MetaNode {
        consensus,
        peer_handler: Arc::new(RaftPeerHandler::new(raft)),
    })
}

/// A seed for the election jitter, fresh in every process: members that drew
/// the same delays would stay in step exactly as they do without it.
fn jitter_seed(node_id: u64) -> u64 {
    let (high, low) = Uuid::new_v4().as_u64_pair();
    high ^ low ^ node_id
}
