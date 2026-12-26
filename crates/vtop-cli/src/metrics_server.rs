//! The archive engine's binding of the shared observability endpoint (#224).
//!
//! The server itself — routing, the connection cap, the per-connection deadline
//! (#78) — now lives in `vtop-observe` so the cluster nodes expose exactly the
//! same surface. What stays here is the part that is specific to `vtopctl run`:
//! the engine's metrics live in a process-global `OnceLock` registry
//! ([`vtop_core::telemetry`]) rather than an owned one, and its readiness
//! question is "did that registry initialize".
//!
//! Opt-in: nothing listens unless `VTOP_METRICS_ADDR` is set (e.g.
//! `0.0.0.0:9090`). The engine is often run as a single binary in a lab, and it
//! should not open a port nobody asked for. Failure to start is logged, never
//! fatal — telemetry must never be able to take down the data path.

use std::net::SocketAddr;
use std::sync::Arc;
use vtop_core::telemetry;
use vtop_observe::{MetricsError, MetricsSource, Readiness};

pub use vtop_observe::{ADDR_ENV, CONNECTION_DEADLINE, MAX_CONNECTIONS};

/// Reads the process-global engine registry at scrape time.
///
/// Deliberately not a captured `&'static Metrics`: the endpoint can be started
/// before the engine has initialized telemetry, and the correct answer in that
/// window is a 503 the scraper retries, not a snapshot of a registry that did
/// not exist yet.
struct EngineMetrics;

impl MetricsSource for EngineMetrics {
    fn encode(&self) -> Result<Vec<u8>, MetricsError> {
        match telemetry::metrics() {
            Some(m) => m
                .encode()
                .map(String::into_bytes)
                .map_err(|e| MetricsError::Encode(e.to_string())),
            None => Err(MetricsError::Uninitialized),
        }
    }

    fn readiness(&self) -> Readiness {
        match telemetry::metrics() {
            Some(_) => Readiness::Ready,
            None => Readiness::not_ready("metrics registry not initialized"),
        }
    }
}

/// Start the endpoint if `VTOP_METRICS_ADDR` is set. Returns the bound address,
/// or `None` when disabled or unusable.
pub async fn maybe_start() -> Option<SocketAddr> {
    // Validate the address BEFORE initializing the registry. With the endpoint
    // disabled or misconfigured there is nothing to serve, and building a
    // registry nobody can read would leave the engine paying for guarded
    // counter work on the hot path with no way to observe it — the behavior
    // an unusable `VTOP_METRICS_ADDR` is supposed to switch off entirely.
    //
    // Shared with the starter rather than re-parsed here, so the accepted
    // formats and the error message cannot drift between the two checks.
    let addr = vtop_observe::addr_from_env()?;
    // And the TLS half (review): a misconfigured pair disables the endpoint,
    // which must be known before the registry exists for the same reason.
    let tls = vtop_observe::tls_from_env_or_disabled()?;
    if let Err(e) = init_registry() {
        tracing::error!(error = %e, "metrics registry failed to initialize; endpoint disabled");
        return None;
    }
    let has_certificate = tls.is_some();
    let bound = vtop_observe::start_lenient(addr, Arc::new(EngineMetrics), tls).await?;
    if has_certificate {
        // The endpoint's certificate, said again every day near its end, and
        // taken over when it is renewed. Without the endpoint nobody shows it.
        tokio::spawn(vtop_observe::certificates::remind_daily());
        tokio::spawn(vtop_observe::renewal::watch_files());
    }
    Some(bound)
}

/// The engine's registry with everything it serves registered in it. The
/// scrape endpoint and the OTLP metrics export both start here, and so does
/// the surface snapshot (#719), so what one serves the others see.
pub fn init_registry() -> Result<&'static telemetry::Metrics, String> {
    let m = telemetry::init().map_err(|e| e.to_string())?;
    // The audit trail's counters (#694) count from here on.
    crate::audit::bind_counters(m);
    // The OpenTelemetry exporter's counters (#683) are served too, so a
    // broken collector shows on the scrape; they read 0 with export off.
    if let Err(e) = vtop_observe::otel::register_registry(&m.registry) {
        tracing::warn!(error = %e, "OpenTelemetry counters could not be registered");
    }
    // What each TLS handshake negotiated (vtop_tls_*). The families carry no
    // series until a connection records one. `telemetry::init` hands back
    // the one process-wide registry every time, and this function runs once
    // for the scrape endpoint and again for the OTLP export, so the counters
    // are registered once: vtop_tls refuses a second registration, because
    // it cannot tell its own set from another one under the same name.
    static TLS_COUNTERS: std::sync::Once = std::sync::Once::new();
    TLS_COUNTERS.call_once(|| {
        if let Err(e) = vtop_tls::metrics::register(&m.registry) {
            tracing::warn!(
                error = %e,
                "the TLS key-exchange counters could not be registered; they will be missing \
                 from /metrics, and batches are unaffected"
            );
        }
        let endpoint = vtop_observe::certificates::register(&m.registry)
            .and_then(|()| vtop_observe::certificates::register_reloads(&m.registry))
            .and_then(|()| vtop_observe::server::register_failures(&m.registry));
        if let Err(e) = endpoint {
            tracing::warn!(
                error = %e,
                "the metrics of the metrics endpoint itself could not be registered; they \
                 will be missing from /metrics, and batches are unaffected"
            );
        }
    });
    Ok(m)
}
