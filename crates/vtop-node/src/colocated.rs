//! One process hosting both a metadata voter and a data-plane replica (#215).
//!
//! Until now a live cluster meant six processes for three machines: a `meta`
//! and a `data` invocation each, with separate configs, separate ready markers,
//! and separate `/metrics` endpoints. That is not how anyone deploys this, and
//! the gap mattered for more than tidiness — it meant the harness never
//! exercised the two planes sharing a process, a runtime, and a fate.
//!
//! # What co-location actually changes
//!
//! **One observability surface.** An operator scraping a host finds one target,
//! not two, and does not have to know which roles happen to share it. Both
//! roles register their collectors into the same registry, and readiness is the
//! conjunction: the process is ready when both roles are.
//!
//! **Shared fate, made explicit.** If either role stops, the process stops. A
//! metadata voter that has died inside a process still serving data is worse
//! than a dead process: the cluster keeps counting it toward quorum while it
//! answers nothing. Exiting makes the failure legible to whatever supervises
//! the node.
//!
//! # What it does not change
//!
//! The two roles remain independent at the protocol level. The data plane
//! reaches metadata through the admin endpoint exactly as it would across a
//! network, including when that endpoint is this same process — there is no
//! in-memory shortcut. A shortcut would make the co-located path diverge from
//! the distributed one precisely where the harness is meant to prove they
//! agree.

use crate::config::{DataNodeConfig, MetaNodeConfig, ObservabilityConfig};
use crate::observe::NodeObservability;
use crate::{data_node, meta_node};
use serde::Deserialize;
use std::sync::Arc;
use vtop_observe::ReadinessGate;

/// A node that is both a metadata voter and a data-plane replica.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColocatedNodeConfig {
    pub meta: MetaNodeConfig,
    pub data: DataNodeConfig,
    /// The single endpoint for the whole process.
    ///
    /// Deliberately here rather than on either role: two roles in one process
    /// that each bound their own port would be two targets for one host, which
    /// is the confusion co-location exists to remove. Per-role `observability`
    /// blocks are rejected below rather than silently ignored.
    #[serde(default)]
    pub observability: ObservabilityConfig,
}

impl ColocatedNodeConfig {
    fn validate(&self) -> Result<(), String> {
        // A data role this config can never serve is refused before either
        // role binds a port (review): the standalone entry judges it in
        // `data_node::run`, and co-location enters `serve` directly.
        crate::config::refuse_plaintext_promotion(
            self.data.role,
            self.data.lease.is_some(),
            !self.data.followers.is_empty(),
            self.data.replica_transport,
        )?;
        crate::config::refuse_kafka_gateway_misuse(self.data.role, self.data.kafka.as_ref())?;
        crate::config::refuse_group_commit_misuse(
            self.data.role,
            &self.data.range.identity(),
            self.data.group_commit.as_ref(),
        )?;
        // And the partition topology, before either role binds (review). This
        // check lives in `data_node::run` for the standalone entry and in
        // `serve` for direct callers, but `run` below binds the shared
        // observability endpoint BEFORE `serve` is ever polled: without it, a
        // co-located node with an unroutable topology fails late and leaves
        // the metrics port held.
        if let Some(kafka) = self.data.kafka.as_ref() {
            crate::config::kafka_partitions(kafka)?;
            crate::config::kafka_topics(kafka)?;
            crate::config::kafka_brokers(
                kafka,
                self.data.role,
                self.data.node_uuid,
                &self.data.peers,
            )?;
        }
        // Fail loudly rather than picking a winner. A config that names three
        // listen addresses and gets one is a config whose author has a wrong
        // model of the process. PRESENCE of the block is what is rejected —
        // even an empty `observability: {}` — because an author who wrote the
        // key at all believed the role owns an endpoint, and silently ignoring
        // that belief hides the wrong model instead of correcting it.
        if self.meta.observability.is_some() || self.data.observability.is_some() {
            return Err(
                "a co-located node exposes ONE observability endpoint: set it at the top \
                 level, not under `meta` or `data`"
                    .to_owned(),
            );
        }
        // Before either role binds: what the paths alone show.
        self.meta.backup_dir()?;
        Ok(())
    }
}

pub async fn run(
    mut config: ColocatedNodeConfig,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    config.meta.data_role_dir = Some(config.data.data_dir.clone());
    config.validate()?;
    let ColocatedNodeConfig {
        meta,
        data,
        observability: endpoint,
    } = config;

    // One registry, one gate, one endpoint. `node_info` carries the combined
    // role so a dashboard can tell a co-located node from a dedicated one
    // without inferring it from which metrics happen to be present.
    let observability = Arc::new(NodeObservability::new(
        "colocated",
        &format!("meta-{}/data-{}", meta.node_id, data.node_uuid),
    )?);
    // Readiness is the CONJUNCTION of the roles: each role flips the shared
    // gate once its listeners are bound, and the gate opens only on the
    // second flip. Without this, whichever role won startup would advertise
    // the whole process as ready while the other still had no listener —
    // routing traffic at a half-started node.
    observability.gate.require_marks(2);
    let metrics_addr = observability.serve(&endpoint).await?;

    vtop_meta::stdout_line!(
        "colocated_node_starting meta={} data={}",
        meta.node_id,
        data.node_uuid
    );
    use std::io::Write;
    std::io::stdout().flush().ok();

    // Shared fate: whichever role exits first ends the process, carrying its
    // error. A half-alive node is the one failure mode co-location must not
    // introduce — a metadata voter that has died inside a process still serving
    // data keeps being counted toward quorum while answering nothing.
    //
    // Shutdown is SEQUENCED, not shared (#280). The data role's drain ends by
    // proposing ReleaseRangeLease — through the local admin endpoint, in the
    // supported single-endpoint configuration. Handing the raw signal to both
    // roles would race that proposal against the admin listener closing, and
    // the release would commonly lose: the lease would lapse on its deadline,
    // defeating the orderly handoff. So the metadata role's shutdown fires
    // only after the data role has fully drained, and the drain waits are
    // bounded by the lease duration rather than a constant, so a slow release
    // round trip is not abandoned inside the chart's grace budget.
    let (meta_shutdown, meta_shutdown_rx) = tokio::sync::watch::channel(false);
    let lease_bound = data
        .lease
        .as_ref()
        .map(|lease| std::time::Duration::from_millis(lease.lease_duration_ms))
        .unwrap_or_default();
    let drain = std::time::Duration::from_secs(10).max(lease_bound);
    let (data_shutdown, data_shutdown_rx) = tokio::sync::watch::channel(false);
    let meta_role = in_its_own_task(observability.gate.clone(), {
        let observability = Arc::clone(&observability);
        async move { meta_node::serve(meta, &observability, metrics_addr, meta_shutdown_rx).await }
    });
    let data_role = data_node::serve(data, &observability, metrics_addr, data_shutdown_rx);
    share_fate(
        meta_role,
        data_role,
        shutdown,
        data_shutdown,
        meta_shutdown,
        drain,
    )
    .await
}

/// The metadata role, in a task of its own. Its accept loops run in the task
/// that polls it, and the data role reads its whole range in the task that
/// polls that: in one task the voter answered nobody meanwhile. With one of
/// three nodes down the other two then had no quorum to renew a lease with, so
/// the node that had just taken a range over lost it while it opened it.
/// Started here and not at the first poll, which the data role can get first.
/// Dropped, it stops, as a future does.
fn in_its_own_task(
    gate: ReadinessGate,
    role: impl std::future::Future<Output = Result<(), String>> + Send + 'static,
) -> impl std::future::Future<Output = Result<(), String>> {
    let mut task = tokio::task::JoinSet::new();
    task.spawn(role);
    async move {
        match task.join_next().await {
            Some(Ok(ended)) => ended,
            // A panic. The data role still drains: no traffic meanwhile.
            Some(Err(error)) => {
                let failed = format!(
                    "its task failed: {}",
                    vtop_meta::task_ended(error.is_panic(), &error)
                );
                gate.close(format!("metadata role: {failed}"));
                Err(failed)
            }
            None => unreachable!("one task was started"),
        }
    }
}

/// Run both roles until one stops, then stop the other in order and end with
/// the first one's result.
///
/// `shutdown` is the process's own stop signal. It reaches the data role as
/// `data_shutdown`; `meta_shutdown` follows once the data role has drained,
/// for at most `drain`.
async fn share_fate(
    meta_role: impl std::future::Future<Output = Result<(), String>>,
    data_role: impl std::future::Future<Output = Result<(), String>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
    data_shutdown: tokio::sync::watch::Sender<bool>,
    meta_shutdown: tokio::sync::watch::Sender<bool>,
    drain: std::time::Duration,
) -> Result<(), String> {
    let mut meta_role = std::pin::pin!(meta_role);
    let mut data_role = std::pin::pin!(data_role);
    let mut pass_on = std::pin::pin!(async {
        meta_node::wait_for_shutdown(shutdown).await;
        let _ = data_shutdown.send(true);
        std::future::pending::<()>().await
    });
    tokio::select! {
        result = &mut meta_role => {
            // The metadata role can only exit on a fault now — its shutdown
            // channel has not fired — so this is the shared-fate arm.
            //
            // The data role is stopped in order rather than dropped (#727):
            // it hands its leases back through the metadata peers it is
            // configured with, so the ranges move without waiting for a
            // deadline. Where it cannot — no `admin_peers`, or the voters
            // are still electing the leader this node was — the leases lapse
            // as they do after a kill. Nothing here may keep the process up:
            // the wait is bounded and its outcome is only reported.
            let _ = data_shutdown.send(true);
            match tokio::time::timeout(drain, data_role).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    vtop_meta::stderr_line!("the data role did not stop cleanly with the metadata role: {error}");
                }
                Err(_) => vtop_meta::stderr_line!(
                    "the data role did not stop within {drain:?} of the metadata role; its leases \
                     lapse on their deadline"
                ),
            }
            result.map_err(|error| format!("metadata role exited: {error}"))?;
            Err("metadata role exited unexpectedly without an error".to_owned())
        }
        result = &mut data_role => {
            result.map_err(|error| format!("data role exited: {error}"))?;
            // The data role drained (lease released, boundary committed);
            // only now may the local admin plane go down.
            let _ = meta_shutdown.send(true);
            tokio::time::timeout(drain, meta_role)
                .await
                .map_err(|_| "metadata role did not finish draining".to_owned())?
                .map_err(|error| format!("metadata role exited: {error}"))
        }
        () = &mut pass_on => unreachable!("the shutdown forwarder never finishes"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    use tokio::sync::watch;

    const DRAIN: Duration = Duration::from_secs(10);

    /// #727: when the metadata role ends on a fault, the data role is told to
    /// stop and drains (it hands its leases back) before the process ends
    /// with the metadata role's error. It used to be dropped where it stood.
    #[tokio::test(start_paused = true)]
    async fn a_metadata_role_that_ends_stops_the_data_role_in_order() {
        let (_process, shutdown) = watch::channel(false);
        let (data_stop, mut data_stopping) = watch::channel(false);
        let (meta_stop, _meta_stopping) = watch::channel(false);
        let drained = AtomicBool::new(false);
        let ended = share_fate(
            async { Err("its Raft core stopped".to_owned()) },
            async {
                let _ = data_stopping.wait_for(|stop| *stop).await;
                tokio::time::sleep(Duration::from_secs(1)).await;
                drained.store(true, Ordering::SeqCst);
                Ok(())
            },
            shutdown,
            data_stop,
            meta_stop,
            DRAIN,
        )
        .await;
        assert!(
            drained.load(Ordering::SeqCst),
            "the data role must drain before the process ends"
        );
        let error = ended.unwrap_err();
        assert!(error.contains("its Raft core stopped"), "{error}");
    }

    /// And a data role that cannot drain does not keep the process up.
    #[tokio::test(start_paused = true)]
    async fn a_data_role_that_does_not_drain_cannot_outlive_the_metadata_role_for_long() {
        let (_process, shutdown) = watch::channel(false);
        let (data_stop, _data_stopping) = watch::channel(false);
        let (meta_stop, _meta_stopping) = watch::channel(false);
        let began = tokio::time::Instant::now();
        let ended = share_fate(
            async { Err("its Raft core stopped".to_owned()) },
            std::future::pending(),
            shutdown,
            data_stop,
            meta_stop,
            DRAIN,
        )
        .await;
        assert!(began.elapsed() <= DRAIN, "{:?}", began.elapsed());
        let error = ended.unwrap_err();
        assert!(error.contains("its Raft core stopped"), "{error}");
    }

    /// An orderly stop still drains the data role first, while the metadata
    /// role answers it, and ends without an error (#280).
    #[tokio::test(start_paused = true)]
    async fn an_orderly_stop_drains_the_data_role_and_then_the_metadata_role() {
        let (process, shutdown) = watch::channel(false);
        let (data_stop, mut data_stopping) = watch::channel(false);
        let (meta_stop, mut meta_stopping) = watch::channel(false);
        let meta_stopped = AtomicBool::new(false);
        process.send(true).unwrap();
        share_fate(
            async {
                let _ = meta_stopping.wait_for(|stop| *stop).await;
                meta_stopped.store(true, Ordering::SeqCst);
                Ok(())
            },
            async {
                let _ = data_stopping.wait_for(|stop| *stop).await;
                tokio::time::sleep(Duration::from_secs(1)).await;
                assert!(
                    !meta_stopped.load(Ordering::SeqCst),
                    "the metadata role must outlive the data role's drain"
                );
                Ok(())
            },
            shutdown,
            data_stop,
            meta_stop,
            DRAIN,
        )
        .await
        .unwrap();
        assert!(meta_stopped.load(Ordering::SeqCst));
    }

    /// The metadata role answers while the data role opens a large range, on
    /// a node with one worker thread too, and also when the data role is the
    /// first to be polled. It used to answer nobody until the range was open.
    #[test]
    fn the_metadata_role_answers_while_the_data_role_opens_its_range() {
        const OPENING: Duration = Duration::from_secs(3);
        for workers in [1, 4] {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(workers)
                .enable_all()
                .build()
                .unwrap();
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let opening = Arc::new(std::sync::Barrier::new(2));
            let client = std::thread::spawn({
                let opening = Arc::clone(&opening);
                move || {
                    use std::io::Read;
                    opening.wait();
                    let asked = std::time::Instant::now();
                    let mut stream = std::net::TcpStream::connect(addr).unwrap();
                    stream.set_read_timeout(Some(OPENING * 4)).unwrap();
                    stream.read_exact(&mut [0]).unwrap();
                    asked.elapsed()
                }
            });
            let (_process, shutdown) = watch::channel(false);
            let (data_stop, _data_stopping) = watch::channel(false);
            let (meta_stop, mut meta_stopping) = watch::channel(false);
            let ended = runtime.block_on(async {
                let meta_role = in_its_own_task(ReadinessGate::ready(), async move {
                    listener.set_nonblocking(true).unwrap();
                    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                    loop {
                        tokio::select! {
                            Ok((mut stream, _)) = listener.accept() => {
                                use tokio::io::AsyncWriteExt;
                                stream.write_all(b"x").await.unwrap();
                            }
                            _ = async { meta_stopping.wait_for(|stop| *stop).await.map(drop) } => {
                                return Ok(())
                            }
                        }
                    }
                });
                let data_role = async {
                    opening.wait();
                    std::thread::sleep(OPENING);
                    Ok(())
                };
                share_fate(meta_role, data_role, shutdown, data_stop, meta_stop, DRAIN).await
            });
            ended.unwrap();
            let waited = client.join().unwrap();
            assert!(
                waited < OPENING / 2,
                "{workers} workers: answered after {waited:?}"
            );
        }
    }

    /// A metadata role that panics ends the node like one that fails, and
    /// closes the gate: the data role drains before the process is gone.
    #[tokio::test]
    async fn a_metadata_role_that_panics_is_an_error_and_not_ready() {
        async fn role() -> Result<(), String> {
            panic!("a bug")
        }
        let gate = ReadinessGate::ready();
        let error = in_its_own_task(gate.clone(), role()).await.unwrap_err();
        assert!(error.contains("its task failed: it panicked"), "{error}");
        assert!(!error.contains("a bug"), "{error}");
        assert!(!gate.is_ready());
    }

    /// Dropped, the metadata role stops: nothing goes on serving a port that
    /// the process has given up.
    #[tokio::test]
    async fn a_metadata_role_that_is_dropped_stops() {
        let held = Arc::new(());
        let inside = Arc::clone(&held);
        let role = in_its_own_task(ReadinessGate::ready(), async move {
            let _inside = inside;
            std::future::pending().await
        });
        assert!(tokio::time::timeout(Duration::from_millis(50), role)
            .await
            .is_err());
        while Arc::strong_count(&held) > 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Two roles in one process that each bound their own port would be two
    /// scrape targets for one host — the confusion co-location exists to
    /// remove. Rejecting is better than picking a winner: a config naming
    /// three listen addresses and getting one belongs to an author with a
    /// wrong model of the process.
    #[test]
    fn a_per_role_observability_block_is_rejected_not_ignored() {
        let yaml = r#"
meta:
  node_id: 1
  cluster_id: 00000000-0000-0000-0000-0000000000c0
  data_dir: /tmp/meta
  peer_listen: "127.0.0.1:9101"
  admin_listen: "127.0.0.1:9201"
  tls: { ca: ca.pem, cert: c.pem, key: k.pem }
  observability: { listen: "127.0.0.1:9501" }
data:
  role: standalone
  node_uuid: 00000000-0000-0000-0000-0000000000a1
  cluster_id: 00000000-0000-0000-0000-0000000000c0
  data_dir: /tmp/data
  fencing_epoch: 1
  range: { topic: t, topic_epoch: 1, range_id: 00000000-0000-0000-0000-0000000000c1, range_generation: 0 }
  segment_id: 00000000-0000-0000-0000-0000000000d1
  native_listen: "127.0.0.1:9400"
  replica_tls: { ca: ca.pem, cert: c.pem, key: k.pem }
  native_tls: { ca: ca.pem, cert: c.pem, key: k.pem }
  principal_id: 00000000-0000-0000-0000-0000000000e1
observability:
  listen: "127.0.0.1:9500"
"#;
        let config: ColocatedNodeConfig = serde_yaml::from_str(yaml).unwrap();
        let error = config.validate().unwrap_err();
        assert!(
            error.contains("ONE observability endpoint"),
            "the error must say what to do instead: {error}"
        );
    }

    /// A topology no client could route is refused by the co-located entry
    /// too. `run` binds the shared observability endpoint before `serve` is
    /// polled, so a check that lived only in `serve` would fail late and
    /// leave the metrics port held.
    #[test]
    fn a_bad_partition_topology_is_refused_before_either_role_binds() {
        let yaml = r#"
meta:
  node_id: 1
  cluster_id: 00000000-0000-0000-0000-0000000000c0
  data_dir: /tmp/meta
  peer_listen: "127.0.0.1:9101"
  admin_listen: "127.0.0.1:9201"
  tls: { ca: ca.pem, cert: c.pem, key: k.pem }
data:
  role: standalone
  node_uuid: 00000000-0000-0000-0000-0000000000a1
  cluster_id: 00000000-0000-0000-0000-0000000000c0
  data_dir: /tmp/data
  fencing_epoch: 1
  range: { topic: t, topic_epoch: 1, range_id: 00000000-0000-0000-0000-0000000000c1, range_generation: 0 }
  segment_id: 00000000-0000-0000-0000-0000000000d1
  native_listen: "127.0.0.1:9400"
  replica_tls: { ca: ca.pem, cert: c.pem, key: k.pem }
  native_tls: { ca: ca.pem, cert: c.pem, key: k.pem }
  principal_id: 00000000-0000-0000-0000-0000000000e1
  kafka:
    listen: "127.0.0.1:9092"
    node_id: 1
    partition: 0
    partitions:
      - { partition: 0, node_id: 1, host: a, port: 9092 }
      - { partition: 1, node_id: 1, host: a, port: 9092 }
observability:
  listen: "127.0.0.1:9500"
"#;
        let config: ColocatedNodeConfig = serde_yaml::from_str(yaml).unwrap();
        let error = config.validate().unwrap_err();
        assert!(
            error.contains("one gateway serves one range"),
            "the co-located entry must judge the topology too: {error}"
        );
    }

    /// A co-located candidate's `kafka.brokers` is judged before either role
    /// binds too (#751): `run` binds the shared observability endpoint before
    /// `serve` is polled.
    #[test]
    fn a_candidates_kafka_brokers_are_judged_before_either_role_binds() {
        let yaml = |brokers: &str| {
            format!(
                r#"
meta:
  node_id: 1
  cluster_id: 00000000-0000-0000-0000-0000000000c0
  data_dir: /tmp/meta
  peer_listen: "127.0.0.1:9101"
  admin_listen: "127.0.0.1:9201"
  tls: {{ ca: ca.pem, cert: c.pem, key: k.pem }}
data:
  role: candidate
  node_uuid: 00000000-0000-0000-0000-0000000000a1
  cluster_id: 00000000-0000-0000-0000-0000000000c0
  data_dir: /tmp/data
  fencing_epoch: 1
  range: {{ topic: t, topic_epoch: 1, range_id: 00000000-0000-0000-0000-0000000000c1, range_generation: 0 }}
  segment_id: 00000000-0000-0000-0000-0000000000d1
  native_listen: "127.0.0.1:9400"
  replica_listen: "127.0.0.1:9300"
  peers:
    - {{ node_uuid: 00000000-0000-0000-0000-0000000000a1, addr: "10.0.0.1:9300", server_name: a1 }}
    - {{ node_uuid: 00000000-0000-0000-0000-0000000000a2, addr: "10.0.0.2:9300", server_name: a2 }}
  replica_tls: {{ ca: ca.pem, cert: c.pem, key: k.pem }}
  native_tls: {{ ca: ca.pem, cert: c.pem, key: k.pem }}
  principal_id: 00000000-0000-0000-0000-0000000000e1
  kafka:
    listen: "127.0.0.1:9092"
    node_id: 1
    brokers:
{brokers}
observability:
  listen: "127.0.0.1:9500"
"#
            )
        };
        let both = "      - { node_uuid: 00000000-0000-0000-0000-0000000000a1, node_id: 1, host: a1.example, port: 9092 }\n      - { node_uuid: 00000000-0000-0000-0000-0000000000a2, node_id: 2, host: a2.example, port: 9092 }";
        let config: ColocatedNodeConfig = serde_yaml::from_str(&yaml(both)).unwrap();
        config.validate().unwrap();
        let other_only = "      - { node_uuid: 00000000-0000-0000-0000-0000000000a2, node_id: 2, host: a2.example, port: 9092 }";
        let config: ColocatedNodeConfig = serde_yaml::from_str(&yaml(other_only)).unwrap();
        let error = config.validate().unwrap_err();
        assert!(
            error.contains("no entry for") && error.contains("The node did not start."),
            "the co-located entry must judge `kafka.brokers` too: {error}"
        );
    }

    /// PRESENCE is the error, not just a bound address: an author who wrote
    /// `observability: {}` under a role believed that role owns an endpoint,
    /// and silently ignoring the block would hide the wrong model instead of
    /// correcting it.
    #[test]
    fn an_empty_per_role_observability_block_is_still_rejected() {
        let yaml = r#"
meta:
  node_id: 1
  cluster_id: 00000000-0000-0000-0000-0000000000c0
  data_dir: /tmp/meta
  peer_listen: "127.0.0.1:9101"
  admin_listen: "127.0.0.1:9201"
  tls: { ca: ca.pem, cert: c.pem, key: k.pem }
data:
  role: standalone
  node_uuid: 00000000-0000-0000-0000-0000000000a1
  cluster_id: 00000000-0000-0000-0000-0000000000c0
  data_dir: /tmp/data
  fencing_epoch: 1
  range: { topic: t, topic_epoch: 1, range_id: 00000000-0000-0000-0000-0000000000c1, range_generation: 0 }
  segment_id: 00000000-0000-0000-0000-0000000000d1
  native_listen: "127.0.0.1:9400"
  replica_tls: { ca: ca.pem, cert: c.pem, key: k.pem }
  native_tls: { ca: ca.pem, cert: c.pem, key: k.pem }
  principal_id: 00000000-0000-0000-0000-0000000000e1
  observability: {}
observability:
  listen: "127.0.0.1:9500"
"#;
        let config: ColocatedNodeConfig = serde_yaml::from_str(yaml).unwrap();
        let error = config.validate().unwrap_err();
        assert!(
            error.contains("ONE observability endpoint"),
            "an empty block is still a per-role block: {error}"
        );
    }

    #[test]
    fn one_top_level_endpoint_is_accepted() {
        let yaml = r#"
meta:
  node_id: 1
  cluster_id: 00000000-0000-0000-0000-0000000000c0
  data_dir: /tmp/meta
  peer_listen: "127.0.0.1:9101"
  admin_listen: "127.0.0.1:9201"
  tls: { ca: ca.pem, cert: c.pem, key: k.pem }
data:
  role: standalone
  node_uuid: 00000000-0000-0000-0000-0000000000a1
  cluster_id: 00000000-0000-0000-0000-0000000000c0
  data_dir: /tmp/data
  fencing_epoch: 1
  range: { topic: t, topic_epoch: 1, range_id: 00000000-0000-0000-0000-0000000000c1, range_generation: 0 }
  segment_id: 00000000-0000-0000-0000-0000000000d1
  native_listen: "127.0.0.1:9400"
  replica_tls: { ca: ca.pem, cert: c.pem, key: k.pem }
  native_tls: { ca: ca.pem, cert: c.pem, key: k.pem }
  principal_id: 00000000-0000-0000-0000-0000000000e1
observability:
  listen: "127.0.0.1:9500"
"#;
        let config: ColocatedNodeConfig = serde_yaml::from_str(yaml).unwrap();
        config.validate().unwrap();
    }
}

/// The config corpus of `vtop-node` (#743): every node config the repository
/// commits, and every node config fragment its documentation shows, parses
/// under this build. The engine's and `vtopctl`'s corpus is
/// `vtop-cli`'s `config_corpus`; the node's types live in this binary, so its
/// files are read here.
#[cfg(test)]
mod config_corpus {
    use super::*;
    use crate::config::{DataNodeConfig, LeaseConfig, MetaNodeConfig, ObservabilityConfig};
    use serde_yaml::Value;
    use std::path::{Path, PathBuf};

    fn root() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
    }

    fn top_level_keys(value: &Value) -> Vec<String> {
        match value {
            Value::Mapping(map) => map
                .keys()
                .filter_map(|key| key.as_str().map(str::to_owned))
                .collect(),
            _ => Vec::new(),
        }
    }

    /// A node config file, by its shape: a co-located node has `meta` and
    /// `data`, a data node a `role`, a metadata node a `node_id`.
    fn check_node_config(name: &str, text: &str) {
        let value: Value = serde_yaml::from_str(text)
            .unwrap_or_else(|error| panic!("{name} is not YAML: {error}"));
        let keys = top_level_keys(&value);
        let has = |key: &str| keys.iter().any(|k| k == key);
        if has("meta") && has("data") {
            let config: ColocatedNodeConfig = serde_yaml::from_str(text)
                .unwrap_or_else(|error| panic!("{name} is not a co-located node config: {error}"));
            config
                .validate()
                .unwrap_or_else(|error| panic!("{name} does not validate: {error}"));
        } else if has("role") {
            serde_yaml::from_str::<DataNodeConfig>(text)
                .unwrap_or_else(|error| panic!("{name} is not a data node config: {error}"));
        } else if has("node_id") {
            serde_yaml::from_str::<MetaNodeConfig>(text)
                .unwrap_or_else(|error| panic!("{name} is not a metadata node config: {error}"));
        } else {
            panic!("{name} is a YAML file of no node config shape (keys {keys:?})");
        }
    }

    #[test]
    fn the_committed_node_configs_parse() {
        let dir = root().join("benchmarks/kafka_compare/vtop");
        let mut checked = 0;
        for entry in std::fs::read_dir(&dir).expect("benchmark node configs") {
            let path = entry.expect("entry").path();
            if path.extension().and_then(|e| e.to_str()) != Some("yaml") {
                continue;
            }
            let text = std::fs::read_to_string(&path).expect("read");
            check_node_config(&path.display().to_string(), &text);
            checked += 1;
        }
        assert!(checked >= 6, "only {checked} node configs were found");
    }

    /// What stands under `key` in each YAML block of a page that has only that key.
    fn snippets_of(page: &str, key: &str) -> Vec<Value> {
        let text = std::fs::read_to_string(root().join(page)).expect(page);
        let mut found = Vec::new();
        let mut body: Option<Vec<&str>> = None;
        for line in text.lines() {
            let trimmed = line.trim_start();
            match &mut body {
                None if trimmed == "```yaml" => body = Some(Vec::new()),
                Some(lines) if trimmed == "```" => {
                    let snippet = lines.join("\n");
                    let value: Value = serde_yaml::from_str(&snippet)
                        .unwrap_or_else(|error| panic!("{page}: no YAML: {error}\n{snippet}"));
                    if top_level_keys(&value) == [key] {
                        found.extend(value.get(key).cloned());
                    }
                    body = None;
                }
                Some(lines) => lines.push(line),
                None => {}
            }
        }
        found
    }

    /// The `observability:` blocks the node docs show are what the node accepts.
    #[test]
    fn the_node_observability_snippets_parse() {
        let snippets = snippets_of("docs/NODE_OBSERVABILITY.md", "observability");
        assert!(
            snippets.len() >= 2,
            "only {} observability snippets were found",
            snippets.len()
        );
        for snippet in snippets {
            serde_yaml::from_value::<ObservabilityConfig>(snippet.clone()).unwrap_or_else(
                |error| panic!("an observability snippet does not parse: {error}\n{snippet:?}"),
            );
        }
    }

    /// The `lease:` block of the troubleshooting page shows the addresses alone. With
    /// the other two required keys it is what a data node accepts, and it lists each
    /// voter once, the one in `admin_endpoint` too, as the page says.
    #[test]
    fn the_lease_snippet_parses_and_lists_every_voter() {
        let snippets = snippets_of("docs/operate/troubleshooting.md", "lease");
        assert!(!snippets.is_empty(), "no lease snippet was found");
        for mut snippet in snippets {
            for (key, value) in [
                ("server_name", "meta"),
                ("topic_uuid", "aaaaaaaa-0000-0000-0000-0000000000f1"),
            ] {
                let known = snippet.as_mapping_mut().expect("a mapping");
                known.entry(key.into()).or_insert_with(|| value.into());
            }
            let lease: LeaseConfig = serde_yaml::from_value(snippet.clone())
                .unwrap_or_else(|error| panic!("a lease snippet: {error}\n{snippet:?}"));
            let peers = &lease.admin_peers;
            let ids: std::collections::BTreeSet<_> = peers.iter().map(|p| p.node_id).collect();
            assert!(ids.len() == peers.len() && ids.len() >= 3, "{peers:?}");
            assert!(
                peers.iter().any(|p| p.endpoint == lease.admin_endpoint),
                "{} is not in {peers:?}",
                lease.admin_endpoint
            );
        }
    }
}
