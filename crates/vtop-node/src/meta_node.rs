//! Run one live metadata Raft node: durable store on real disk, Raft peer
//! RPCs and the admin endpoint over mTLS TCP.

use crate::config::MetaNodeConfig;
use crate::config::{check_plaintext_bound, check_plaintext_exposure, PlaneTransport};
use crate::observe::{MetaRaftCollector, NodeObservability};
use crate::tls;
use std::sync::Arc;
use tokio::net::TcpListener;
use vtop_log::env::Env;
use vtop_meta::transport::AdminAuthorizer;
use vtop_meta::{
    start_meta_node, AdminHandler, AdminServer, MetaNodeId, MetaNodeTimers, PeerDirectory,
    PeerRpcHandler, PeerServer,
};
use vtop_observe::certificates::Plane;

/// Run a metadata node that owns its own observability endpoint.
pub async fn run(
    mut config: MetaNodeConfig,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    let observability = NodeObservability::new("meta", &config.node_id.to_string())?;
    let endpoint = config.observability.take().unwrap_or_default();
    let metrics_addr = observability.serve(&endpoint).await?;
    serve(config, &observability, metrics_addr, shutdown).await
}

/// Run a metadata node against an observability surface someone else owns.
///
/// Split out so a co-located process (#215) can expose ONE endpoint covering
/// both of its roles. An operator scraping a host should find one target, not
/// have to know which roles happen to share it.
pub async fn serve(
    config: MetaNodeConfig,
    observability: &NodeObservability,
    metrics_addr: Option<std::net::SocketAddr>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    serve_on(&Env::real(), config, observability, metrics_addr, shutdown).await
}

/// [`serve`] with the metadata store on `env`'s storage, so a test can give
/// one voter a disk that fills up (#727).
pub(crate) async fn serve_on(
    env: &Env,
    config: MetaNodeConfig,
    observability: &NodeObservability,
    metrics_addr: Option<std::net::SocketAddr>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<(), String> {
    std::fs::create_dir_all(&config.data_dir)
        .map_err(|error| format!("create {}: {error}", config.data_dir.display()))?;
    // The metadata plane's audit records (#694) are written by this node.
    crate::audit::install_meta(config.node_id);

    // PEERS GO IN BY NAME, NOT BY THE ADDRESS THE NAME HAPPENS TO HOLD NOW
    // (#367). This used to resolve each peer once, here, and store the
    // resulting `SocketAddr` for the life of the process. Two things follow
    // from that, and both were observed in CI.
    //
    // A member whose pod is replaced comes back at a new address, and every
    // surviving member keeps dialling the old one — forever. The break is
    // ONE-WAY, which is what made it so hard to see: the returning member
    // resolved its neighbours at its own start, so it can reach them, and
    // they cannot reach it. It is never replicated to, never learns the
    // current term, and campaigns for the rest of its life — burning a term
    // per election timeout, which the consensus layer's own notes explain is
    // not free.
    //
    // And a member whose neighbours do not exist yet could not start at all:
    // resolution failure was fatal, so in a group that boots together
    // (podManagementPolicy: Parallel) whichever member won the race crash-
    // looped until the others had addresses. A peer that is not there yet is
    // not a configuration error.
    let directory = PeerDirectory::new();
    for peer in &config.peers {
        if peer.id == config.node_id {
            continue;
        }
        // Malformed refuses; merely absent does not (review). `resolve_endpoint`
        // used to reject both and the tolerance added here covered both, so a
        // peer written without a port started the node and was retried for the
        // life of it.
        if let Some(why) = crate::data_node::malformed_endpoint(&peer.addr) {
            return Err(format!(
                "metadata peer {} at {:?} cannot be an address: {why}",
                peer.id, peer.addr
            ));
        }
        directory
            .insert_by_name(peer.id, peer.addr.clone(), peer.server_name.clone())
            .await;
        // ANNOUNCED, so a typo and a startup race are distinguishable. Both
        // present as an unreachable member; only one of them will ever fix
        // itself, and an operator reading a node that came up "fine" has
        // nothing to go on otherwise (review).
        if directory.get(peer.id).is_none() {
            vtop_meta::stderr_line!(
                "metadata peer {} at {:?} does not resolve yet; it will be looked up \
                 again on every failed exchange and stays unreachable until it answers",
                peer.id,
                peer.addr
            );
        }
    }

    // Both planes' exposure judged before Raft starts (#294, review): a
    // refusal is a startup error, never a warning behind a consensus node
    // that has already sent its first peer RPC — or behind an announced
    // readiness. The bound addresses are judged again after the binds.
    check_plaintext_exposure(
        config.peer_transport,
        &config.peer_listen,
        "peer",
        "peer_transport",
    )?;
    check_plaintext_exposure(
        config.admin_transport,
        &config.admin_listen,
        "admin",
        "admin_transport",
    )?;

    // EVERY tls plane's material before Raft starts (review): a certificate
    // the admin plane cannot read must fail the process before it campaigns,
    // not after it has sent peer RPCs it can never expose an admin endpoint
    // for.
    let peer_material = match config.peer_transport {
        PlaneTransport::Tls => Some(tls::meta_material(
            Plane::MetaPeer,
            config.tls_for("peer")?,
        )?),
        PlaneTransport::Plaintext | PlaneTransport::PlaintextOnAnyInterface => None,
    };
    let admin_material = match config.admin_transport {
        PlaneTransport::Tls => Some(tls::meta_material(
            Plane::MetaAdmin,
            config.tls_for("admin")?,
        )?),
        PlaneTransport::Plaintext | PlaneTransport::PlaintextOnAnyInterface => None,
    };
    // And a policy the admin plane could never enforce (review): refused
    // from the config, here, rather than by the server after Raft is up.
    crate::config::refuse_unenforceable_admin_policy(
        config.admin_transport,
        config.admin_authorization.is_some(),
    )?;
    crate::config::check_connection_cap("max_peer_connections", config.max_peer_connections)?;
    crate::config::check_connection_cap("max_admin_connections", config.max_admin_connections)?;
    let backups = crate::backup_dir::judge(&config).await?;
    let node = start_meta_node(
        env,
        &config.data_dir,
        config.cluster_id,
        config.node_id,
        directory,
        // The peer plane's material, or none for a plaintext plane (#294):
        // the Raft network dials every peer the way this node listens.
        peer_material,
        MetaNodeTimers {
            election_timeout_min_ms: config.timers.election_timeout_min_ms,
            election_timeout_max_ms: config.timers.election_timeout_max_ms,
            heartbeat_interval_ms: config.timers.heartbeat_interval_ms,
        },
    )
    .await?;
    // The transition-statement key (#240 item 5), resolved once the store is
    // open and refused loudly if configured and absent — a node that quietly
    // served unsigned statements would look exactly like one that was never
    // asked to sign.
    if let Some(name) = config.transition_mac_key_env.as_deref() {
        let name = name.trim();
        if name.is_empty() {
            return Err("transition_mac_key_env must name a non-empty environment variable".into());
        }
        let value = std::env::var(name).map_err(|_| {
            format!(
                "transition MAC key environment variable {name} is missing or not valid Unicode"
            )
        })?;
        node.consensus
            .set_transition_mac_key(parse_mac_key(value.trim())?);
        tracing::info!("leadership-transition statements are signed (key from {name})");
    }
    if let Some(backups) = backups {
        backups.hand_to(&node.consensus);
    }

    let peer_listener = TcpListener::bind(&config.peer_listen)
        .await
        .map_err(|error| format!("bind {}: {error}", config.peer_listen))?;
    let admin_listener = TcpListener::bind(&config.admin_listen)
        .await
        .map_err(|error| format!("bind {}: {error}", config.admin_listen))?;
    // The addresses actually bound, judged before either plane serves: a
    // hostname resolved here where the literal check could not see it.
    check_plaintext_bound(
        config.peer_transport,
        peer_listener
            .local_addr()
            .map_err(|error| error.to_string())?,
        "peer",
        "peer_transport",
    )?;
    check_plaintext_bound(
        config.admin_transport,
        admin_listener
            .local_addr()
            .map_err(|error| error.to_string())?,
        "admin",
        "admin_transport",
    )?;

    let peer_handler = Arc::clone(&node.peer_handler) as Arc<dyn PeerRpcHandler>;
    let peer_server = match config.peer_transport {
        PlaneTransport::Tls => PeerServer::new(
            tls::meta_material(Plane::MetaPeer, config.tls_for("peer")?)?,
            MetaNodeId(config.node_id),
            peer_handler,
        )
        .map_err(|error| error.to_string())?,
        PlaneTransport::Plaintext => {
            PeerServer::plaintext(MetaNodeId(config.node_id), peer_handler)
        }
        PlaneTransport::PlaintextOnAnyInterface => {
            PeerServer::plaintext_on_any_interface(MetaNodeId(config.node_id), peer_handler)
        }
    }
    .with_max_connections(config.max_peer_connections);
    // An absent policy keeps the pre-#238 behaviour — any CA-signed client may
    // do anything — so it warns rather than passing silently. The warning names
    // the concrete exposure, not just the missing key: an operator who reads
    // "unauthorized" without knowing what it permits has no reason to act.
    let authorizer = match &config.admin_authorization {
        Some(policy) => policy.authorizer(),
        None => {
            match config.admin_transport {
                PlaneTransport::Tls => vtop_meta::stderr_line!(
                    "warning: admin endpoint {} is authenticated but NOT authorized: any client \
                     holding a certificate signed by this CA — including every data node — may \
                     change cluster membership and grant range leases. Set `admin_authorization` \
                     to restrict cluster-scoped commands to named operator CNs.",
                    config.admin_listen
                ),
                // Not "authenticated but": nothing here is authenticated, and
                // the warning must say who that admits (review).
                PlaneTransport::Plaintext | PlaneTransport::PlaintextOnAnyInterface => {
                    vtop_meta::stderr_line!(
                    "warning: admin endpoint {} is PLAINTEXT and UNAUTHENTICATED: it carries no \
                     certificate, so anything that can reach it may run `meta init`, change \
                     cluster membership and grant range leases, and `admin_authorization` cannot \
                     apply (there is no CN to match). Keep it on loopback or a segment you trust.",
                    config.admin_listen
                )
                }
            }
            AdminAuthorizer::permissive()
        }
    };
    let admin_handler = Arc::clone(&node.consensus) as Arc<dyn AdminHandler>;
    // A plaintext admin plane refuses an enforcing policy at construction:
    // there is no CN to match, and the library says so in its own words.
    let admin_server = match config.admin_transport {
        PlaneTransport::Tls => AdminServer::with_authorization(
            admin_material.ok_or_else(|| {
                "admin_transport is tls but its material was not resolved".to_owned()
            })?,
            admin_handler,
            authorizer,
        ),
        PlaneTransport::Plaintext => AdminServer::plaintext(admin_handler, authorizer),
        PlaneTransport::PlaintextOnAnyInterface => {
            AdminServer::plaintext_on_any_interface(admin_handler, authorizer)
        }
    }
    .map_err(|error| error.to_string())?
    .with_max_connections(config.max_admin_connections);

    // The operational surface comes up before the ready marker so a scraper or
    // health gate can observe the node from the same instant a script can.
    observability.register(Box::new(MetaRaftCollector::new(Arc::clone(
        &node.consensus,
    ))?))?;
    observability.register(Box::new(crate::observe::MetaAuditCollector::new(
        Arc::clone(&node.consensus),
    )?))?;
    observability.watch_connection_limit(peer_server.connection_limit());
    observability.watch_connection_limit(admin_server.connection_limit());
    let admin_requests = admin_server.requests();
    observability.register(Box::new(crate::observe::MetaGroupCursorCollector::new(
        Arc::clone(&node.consensus) as Arc<dyn crate::observe::GroupCursorSource>,
    )?))?;
    observability.register(Box::new(crate::observe::MetaStateCollector::new(
        Arc::clone(&node.consensus) as Arc<dyn crate::observe::MetaStateSizeSource>,
    )?))?;

    // Readiness for a metadata node is "both listeners are bound", NOT "the
    // cluster has a leader". A fresh cluster has no leader until the admin
    // `init` RPC lands, and that RPC arrives over the very endpoint being
    // gated — requiring leadership here would deadlock bringup. Leadership is
    // published as `vtop_meta_raft_state{state="leader"}` instead, where it is
    // alertable without being a startup precondition.
    observability.gate.mark_ready();

    // Scripts wait for this marker before issuing admin RPCs.
    vtop_meta::stdout_line!(
        "meta_node_ready id={} peer={} admin={}{}",
        config.node_id,
        config.peer_listen,
        config.admin_listen,
        metrics_addr
            .map(|addr| format!(" metrics={addr}"))
            .unwrap_or_default()
    );
    use std::io::Write;
    std::io::stdout().flush().ok();

    tokio::select! {
        result = peer_server.serve(peer_listener) => {
            Err(format!("peer server exited: {result:?}"))
        }
        result = admin_server.serve(admin_listener) => {
            Err(format!("admin server exited: {result:?}"))
        }
        // A voter whose Raft core has stopped can do nothing until it is
        // started again, and must not stay up (#727): it answered every read
        // with an error that names no other node, and a client that was
        // asking it kept asking it. A closed port makes that client move on.
        cause = node.consensus.stopped() => {
            let stopped = raft_stopped(config.node_id, &config.data_dir, &cause);
            // For as long as a co-located data role takes to drain, and also
            // when that role is still starting and has marks to give.
            observability.gate.close(stopped.clone());
            Err(stopped)
        }
        () = wait_for_shutdown(shutdown) => {
            // An orderly stop (#280). Raft state is durable on every apply, so
            // there is nothing to flush: the listeners are closed, and the
            // survivors elect around the departure. What is waited for are the
            // admin requests that have begun: their entries can commit without
            // this node, but only it can record who asked (#694).
            vtop_meta::stdout_line!("meta_node_stopping");
            if let Err(unanswered) = admin_requests.finish(ADMIN_STOP).await {
                vtop_meta::stderr_line!(
                    "warning: metadata node {} stops with {unanswered} admin request(s) \
                     unanswered after {ADMIN_STOP:?}. If one of them was a change, whether it \
                     took effect is not known here, and this node has no audit record of who \
                     asked; the records of vtopctl and of the other metadata nodes say more",
                    config.node_id
                );
            }
            Ok(())
        }
    }
}

/// How long a metadata node that is told to stop waits for the admin requests
/// it has begun. An entry commits in milliseconds while there is a quorum.
const ADMIN_STOP: std::time::Duration = std::time::Duration::from_secs(5);

/// What a metadata node says when it ends because its Raft core stopped: the
/// cause, and what to do about it.
fn raft_stopped(node_id: u64, data_dir: &std::path::Path, cause: &str) -> String {
    format!(
        "metadata node {node_id} stops: its Raft core ended on an error it cannot continue from \
         ({cause}). The other voters go on without it while they have a quorum. If the disk of {} \
         is full, free space; the supervisor restarts the node, and without one, start it by hand. \
         For any other cause, and when it stops again after a restart, follow the runbook of the \
         alert VtopMetaRaftStopped",
        data_dir.display()
    )
}

/// Resolve only when the process-wide shutdown flag flips (#280); a dropped
/// sender parks forever rather than reading as an implicit shutdown.
pub(crate) async fn wait_for_shutdown(mut shutdown: tokio::sync::watch::Receiver<bool>) {
    while !*shutdown.borrow() {
        if shutdown.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Decode a 32-byte key from its 64-character hex form, refusing anything
/// else by length or content — the same contract the manifest MAC key has.
fn parse_mac_key(value: &str) -> Result<[u8; 32], String> {
    if value.len() != 64 {
        return Err("transition MAC key must be exactly 32 bytes (64 hex characters)".into());
    }
    let mut key = [0_u8; 32];
    for (index, pair) in value.as_bytes().chunks(2).enumerate() {
        let text = std::str::from_utf8(pair).map_err(|_| "transition MAC key is not hex")?;
        key[index] = u8::from_str_radix(text, 16)
            .map_err(|_| "transition MAC key must be exactly 32 bytes (64 hex characters)")?;
    }
    Ok(key)
}

#[cfg(test)]
mod mac_key_tests {
    use super::parse_mac_key;

    #[test]
    fn the_key_is_exactly_sixty_four_hex_characters() {
        let hex = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";
        let key = parse_mac_key(hex).unwrap();
        assert_eq!(&key[..4], &[0x00, 0x11, 0x22, 0x33]);
        assert!(parse_mac_key(&hex[..62]).is_err(), "too short");
        assert!(parse_mac_key(&format!("{hex}00")).is_err(), "too long");
        assert!(parse_mac_key(&hex.replace('a', "z")).is_err(), "not hex");
    }
}
