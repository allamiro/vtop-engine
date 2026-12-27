//! Shared operational surface for every long-running VTOP process (#224).
//!
//! Why this is a crate and not a module: the archive engine (`vtopctl run`) had
//! a perfectly good Prometheus endpoint, and the cluster nodes (`vtop-node`,
//! #215) had nothing but stdout ready-markers. Two processes with two answers to
//! "is it up, and what is it doing" is how an operator ends up grepping logs
//! during an incident. The endpoint, the probes, and the log format now come
//! from one place, so a node and the engine are scraped, alerted on, and gated
//! the same way.
//!
//! What lives here:
//!
//! * [`server`] — `/metrics`, `/healthz`, `/readyz` over HTTP, with the
//!   connection cap and per-connection deadline the engine's endpoint already
//!   carried (#78).
//! * [`readiness`] — a shared gate a process flips once it can actually serve,
//!   so `/readyz` reports startup progress instead of merely "the binary is
//!   running". This is what replaces log-grep readiness in the chaos harness.
//! * [`logging`] — one definition of `VTOP_LOG_FORMAT=json`, so node logs and
//!   engine logs land in Loki with the same shape.
//! * [`panics`] — a panic as one line in the format of the log.
//! * [`audit`] — the audit trail (#694): one versioned record of every
//!   command that changes state, on the `vtop::audit` target and an optional
//!   append-only file.
//! * [`certificates`] — when the TLS certificates a process has loaded end:
//!   the gauge and the daily warning (#727).
//! * [`renewal`] — a renewed certificate is taken over without a restart (#727).
//! * [`one_line`] — text from outside in a line of text output.
//! * [`otel`] — OpenTelemetry export (traces and metrics over OTLP/HTTP, log
//!   correlation), compiled in and idle until an OTLP endpoint is set (#683).
//!
//! What deliberately does NOT live here: metric *definitions*. Each process
//! registers its own metrics against its own registry and hands this crate a
//! [`server::MetricsSource`]. Keeping the catalogue out of the shared crate is
//! what stops it from growing a dependency on every crate in the workspace.

pub mod audit;
pub mod certificates;
pub mod logging;
pub mod one_line;
pub mod otel;
pub mod panics;
pub mod readiness;
pub mod renewal;
pub mod server;
pub mod tls;

pub use readiness::{Readiness, ReadinessGate};
pub use server::{
    addr_from_env, maybe_start_from_env, start, start_lenient, start_tls, tls_from_env,
    tls_from_env_or_disabled, MetricsError, MetricsSource, RegistrySource, TlsSettings, ADDR_ENV,
    CONNECTION_DEADLINE, MAX_CONNECTIONS, TLS_CERT_ENV, TLS_CLIENT_CA_ENV, TLS_KEY_ENV,
};

#[cfg(test)]
pub(crate) mod test_support {
    /// `tracing::subscriber::set_default`, for a test that reads back what
    /// its own subscriber received through a callsite other tests also hit
    /// (the audit record's `emit_log` is one).
    ///
    /// tracing-core 0.1.36 caches each callsite's interest when the callsite
    /// is first hit. While exactly one dispatcher is registered in the
    /// process it asks only the default of the thread doing that first hit
    /// (`Rebuilder::JustOne`, tokio-rs/tracing#3611, open). So a test thread
    /// with no subscriber that reaches the audit callsite first, while this
    /// test's scoped dispatcher is the only one registered, caches `never`
    /// for it, and this test's event never reaches its subscriber:
    /// `a_record_carries_the_trace_id_of_the_active_span` failed that way on
    /// the macOS nightly with an empty log. Two dispatchers that stay
    /// registered for the life of the process keep the registry above one,
    /// so interest is always taken over every registered dispatcher, under
    /// the registry's lock, this one included. They subscribe to nothing.
    pub(crate) fn set_default<S>(subscriber: S) -> tracing::subscriber::DefaultGuard
    where
        S: tracing::Subscriber + Send + Sync + 'static,
    {
        static KEEP_REGISTERED: std::sync::OnceLock<[tracing::Dispatch; 2]> =
            std::sync::OnceLock::new();
        KEEP_REGISTERED.get_or_init(|| {
            let spare = || tracing::Dispatch::new(tracing::subscriber::NoSubscriber::new());
            [spare(), spare()]
        });
        tracing::subscriber::set_default(subscriber)
    }
}
