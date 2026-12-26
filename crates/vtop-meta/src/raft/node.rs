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
use super::network::{
    PeerDirectory, RaftPeerHandler, TlsRaftNetworkFactory, SNAPSHOT_INSTALL_TIMEOUT,
};
use super::state_machine::MetaRaftStateMachine;
use super::store::MetaRaftStore;
use crate::directory_lock;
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
/// and stays so for as long as the store is held: see [`directory_lock`].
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
    let directory_lock = directory_lock::take_and_mark(data_dir).await?;
    // Without the lock another process may be writing one of these. So may a
    // release that takes no lock and was left running by mistake: its build
    // then fails, and its Raft engine stops.
    if directory_lock.is_some() {
        let left = crate::storage::snapshot::remove_unfinished(env, data_dir);
        if !left.is_empty() {
            let left: Vec<_> = left.iter().map(ToString::to_string).collect();
            crate::transport::warn_rate_limited(
                "unfinished-snapshots",
                &format!(
                    "could not delete every unfinished snapshot that a killed process left ({}); \
                     they are not used, and take room until a later start deletes them",
                    left.join("; ")
                ),
            );
        }
    }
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
    let network = TlsRaftNetworkFactory::new(node_id, directory, material, &read_store)
        .with_unreachable_backoff(std::time::Duration::from_millis(
            timers.heartbeat_interval_ms,
        ));
    // Asked before a raise to a level every member must implement (#706).
    let member_probe = network.member_probe();
    let config = raft_config(&timers)?;
    let raft = Raft::new(node_id, Arc::new(config), network, log_store, state_machine)
        .await
        .map_err(|error| format!("start raft node {node_id}: {error}"))?;
    let peer_handler = Arc::new(RaftPeerHandler::new(node_id, raft.clone(), &read_store));
    // The store is attached so this node can serve linearizable lease
    // reads (#223); the Raft handle alone cannot see applied state.
    let consensus = Arc::new(
        OpenraftConsensus::new(raft)
            .with_store(read_store)
            .with_member_probe(member_probe),
    );
    // openraft 0.9 draws the election timeout once per process; this draws a
    // fresh delay for every campaign, so two members that campaigned together
    // once do not keep doing it (see `election_jitter`).
    super::election_jitter::spawn_election_jitter(&consensus, timers, jitter_seed(node_id));
    Ok(MetaNode {
        consensus,
        peer_handler,
    })
}

/// openraft's settings for a live node.
fn raft_config(timers: &MetaNodeTimers) -> Result<Config, String> {
    Config {
        cluster_name: "vtop-meta-raft".into(),
        election_timeout_min: timers.election_timeout_min_ms,
        election_timeout_max: timers.election_timeout_max_ms,
        heartbeat_interval: timers.heartbeat_interval_ms,
        install_snapshot_timeout: SNAPSHOT_INSTALL_TIMEOUT.as_millis() as u64,
        ..Config::default()
    }
    .validate()
    .map_err(|error| format!("raft config: {error}"))
}

/// A seed for the election jitter, fresh in every process: members that drew
/// the same delays would stay in step exactly as they do without it.
fn jitter_seed(node_id: u64) -> u64 {
    let (high, low) = Uuid::new_v4().as_u64_pair();
    high ^ low ^ node_id
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::{CommandEnvelope, MetadataCommand};
    use crate::keys::{MetaNodeId, MAX_TOPIC_NAME_BYTES};
    use crate::raft::network::PeerEndpoint;
    use crate::raft::type_config::MetaRaftTypeConfig;
    use crate::transport::peer::{PeerRpcHandler, PeerServer};
    use crate::transport::wire::{
        PeerAppendRequest, PeerAppendResponse, PeerInstallRequest, PeerInstallResponse,
        PeerVoteRequest, PeerVoteResponse, TransportResult,
    };
    use openraft::EmptyNode;
    use std::collections::{BTreeSet, HashSet};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    /// A real member behind a slow link, or with a slow disk.
    struct SlowMember {
        member: Arc<RaftPeerHandler>,
        /// What the link adds to each piece of a snapshot.
        per_piece: Duration,
        /// What the install of a snapshot takes longer.
        per_install: Duration,
        installed: Mutex<HashSet<String>>,
        /// Pieces after the first one of a snapshot.
        later_pieces: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl PeerRpcHandler for SlowMember {
        async fn handle_vote(&self, request: PeerVoteRequest) -> TransportResult<PeerVoteResponse> {
            self.member.handle_vote(request).await
        }
        async fn handle_append(
            &self,
            request: PeerAppendRequest,
        ) -> TransportResult<PeerAppendResponse> {
            self.member.handle_append(request).await
        }
        async fn handle_install(
            &self,
            request: PeerInstallRequest,
        ) -> TransportResult<PeerInstallResponse> {
            tokio::time::sleep(self.per_piece).await;
            if request.offset > 0 {
                self.later_pieces.fetch_add(1, Ordering::SeqCst);
            }
            // A snapshot that is installed already is answered at once.
            let installs = request.done
                && self
                    .installed
                    .lock()
                    .unwrap()
                    .insert(request.snapshot_id.clone());
            let answer = self.member.handle_install(request).await;
            if installs {
                tokio::time::sleep(self.per_install).await;
            }
            answer
        }
    }

    async fn create_topic(raft: &Raft<MetaRaftTypeConfig>, number: u128) {
        raft.client_write(MetadataCommand::CreateTopic {
            env: CommandEnvelope {
                request_id: Uuid::from_u128(number),
                issued_at_ms: 1_750_000_000_000,
            },
            name: format!("{number:0>width$}", width = MAX_TOPIC_NAME_BYTES),
            topic_uuid: Uuid::from_u128((1 << 64) | number),
            root_range_uuid: Uuid::from_u128((2 << 64) | number),
        })
        .await
        .unwrap();
    }

    /// Whether a member that needs a snapshot catches up with a live leader.
    ///
    /// `takes_newer`: until the member has acknowledged a snapshot, the leader
    /// takes a new one all the time and drops the log before it, as one with
    /// much to write does every 5,000 entries. The first snapshot is then not
    /// enough, because the log after it is gone.
    async fn a_member_catches_up(
        per_piece: Duration,
        per_install: Duration,
        takes_newer: bool,
    ) -> bool {
        let env = Env::real();
        let dirs = tempfile::tempdir().unwrap();
        for data in ["1", "2"] {
            std::fs::create_dir(dirs.path().join(data)).unwrap();
        }
        let cluster = Uuid::from_u128(7);
        let timers = MetaNodeTimers::default();

        let member = start_meta_node(
            &env,
            dirs.path().join("2"),
            cluster,
            2,
            PeerDirectory::new(),
            None,
            timers,
        )
        .await
        .unwrap();
        let slow = Arc::new(SlowMember {
            member: member.peer_handler.clone(),
            per_piece,
            per_install,
            installed: Mutex::default(),
            later_pieces: AtomicUsize::new(0),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let directory = PeerDirectory::new();
        directory.insert(
            2,
            PeerEndpoint {
                addr: listener.local_addr().unwrap(),
                server_name: "localhost".to_owned(),
            },
        );
        let server = PeerServer::plaintext(MetaNodeId(2), slow.clone());
        let serving = tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });

        // The leader, with the settings of a live node. Only the pieces are
        // smaller, so that a small state makes several.
        let store = MetaRaftStore::open_in(&env, dirs.path().join("1"), cluster).unwrap();
        let config = Config {
            snapshot_max_chunk_size: 16 * 1024,
            ..raft_config(&timers).unwrap()
        };
        let leader = Raft::new(
            1,
            Arc::new(config),
            TlsRaftNetworkFactory::new(1, directory, None, &store)
                .with_unreachable_backoff(Duration::from_millis(timers.heartbeat_interval_ms)),
            MetaRaftLogStore::new(store.clone()),
            MetaRaftStateMachine::new(store).with_node_id(1),
        )
        .await
        .unwrap();
        leader.initialize(BTreeSet::from([1])).await.unwrap();
        let long = Some(Duration::from_secs(20));
        leader
            .wait(long)
            .metrics(|m| m.current_leader == Some(1), "the only voter leads")
            .await
            .unwrap();
        let mut topics = 0;
        while topics < 100 {
            topics += 1;
            create_topic(&leader, topics).await;
        }

        // The log up to the snapshot goes, so the member has to have the snapshot.
        leader.trigger().snapshot().await.unwrap();
        let taken = leader
            .wait(long)
            .metrics(|m| m.snapshot.is_some(), "a snapshot")
            .await
            .unwrap()
            .snapshot
            .unwrap();
        leader.trigger().purge_log(taken.index).await.unwrap();
        leader
            .wait(long)
            .metrics(move |m| m.purged >= Some(taken), "the log is purged")
            .await
            .unwrap();
        // This entry comes after the snapshot. With the leader's membership of the
        // moment in it, openraft's assertion stopped the member in a debug build.
        leader.add_learner(2, EmptyNode {}, false).await.unwrap();

        let matched = || {
            leader
                .metrics()
                .borrow()
                .replication
                .as_ref()
                .and_then(|members| members.get(&2).copied().flatten())
        };
        let acknowledged = tokio::time::timeout(Duration::from_secs(20), async {
            while matched() < Some(taken) {
                if takes_newer {
                    topics += 1;
                    create_topic(&leader, topics).await;
                    leader.trigger().snapshot().await.unwrap();
                    let newest = leader.metrics().borrow().snapshot.unwrap();
                    leader.trigger().purge_log(newest.index).await.unwrap();
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .is_ok();
        if acknowledged {
            assert!(
                slow.later_pieces.load(Ordering::SeqCst) > 0,
                "a snapshot of several pieces"
            );
            // The leader writes no more, and the member gets the rest.
            let last = leader.metrics().borrow().last_log_index;
            tokio::time::timeout(Duration::from_secs(20), async {
                while matched().map(|log_id| log_id.index) < last {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("the member gets what the leader wrote after the snapshot");
            let installed = slow.installed.lock().unwrap().len();
            assert_eq!(installed > 1, takes_newer, "{installed} snapshots");
        }
        serving.abort();
        leader.shutdown().await.unwrap();
        member.consensus.raft().shutdown().await.unwrap();
        acknowledged
    }

    /// The line of a panic leaves its text out, so the reason points at that
    /// line and does not promise the text.
    #[tokio::test]
    async fn a_raft_core_that_panics_is_a_reason_that_points_at_the_line_of_the_panic() {
        let dir = tempfile::tempdir().unwrap();
        let node = start_meta_node(
            &Env::real(),
            dir.path(),
            Uuid::from_u128(7),
            1,
            PeerDirectory::new(),
            None,
            MetaNodeTimers::default(),
        )
        .await
        .unwrap();
        node.consensus
            .raft()
            .external_request(|_| panic!("the text of this panic"));
        let why = tokio::time::timeout(Duration::from_secs(20), node.consensus.stopped())
            .await
            .expect("the end of the core is noticed");
        assert_eq!(
            why,
            "the Raft task ended without giving a reason; if it panicked, the log line with \
             the target vtop::panic says where"
        );
    }

    /// Each piece takes 300 ms. With openraft's 200 ms the leader never sent the
    /// second one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_member_behind_a_slow_link_gets_its_snapshot() {
        assert!(
            a_member_catches_up(Duration::from_millis(300), Duration::ZERO, false).await,
            "the member never got its snapshot"
        );
    }

    /// Each install takes half a second, and by then the leader has a newer
    /// snapshot. With openraft's 200 ms it sent that one next, and so on.
    ///
    /// Not covered: a leader that goes on writing at that pace. The member then
    /// needs one snapshot after the other and does not catch up.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_member_that_installs_slowly_catches_up() {
        assert!(
            a_member_catches_up(Duration::ZERO, Duration::from_millis(500), true).await,
            "the leader sent one snapshot after the other"
        );
    }
}
