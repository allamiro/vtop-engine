//! OpenTelemetry export: traces and metrics over OTLP/HTTP (#683).
//!
//! Compiled into every binary and idle until configured. With no OTLP
//! endpoint in the environment, [`init`] installs exactly the subscriber
//! [`crate::logging::init`] installs, logs one INFO line saying export is
//! disabled and which variable turns it on, and builds nothing else: no
//! exporter, no thread, no task. The engine's spans sit at DEBUG, so the
//! default log filter turns them away at the callsite and they cost nothing.
//!
//! With an endpoint set:
//!
//! * **Traces.** The engine's own spans (targets `vtop_*`; never a library's,
//!   never a log event) go through a bounded queue ([`ExportQueue`]) to the
//!   OTLP exporter. `OTEL_TRACES_SAMPLER` / `_ARG` choose the sampler
//!   (default `parentbased_always_on`).
//! * **Metrics.** The process's Prometheus registry is sent as OTLP every
//!   `OTEL_METRIC_EXPORT_INTERVAL` (see [`metrics`]); `/metrics` is
//!   unchanged. `OTEL_METRICS_EXPORTER=none` turns this off alone.
//! * **Log correlation.** JSON log lines written inside a span carry its
//!   `trace_id` and `span_id`.
//! * **Self-observability.** [`stats`] counts what was exported, dropped and
//!   failed, and the queue's length, on `/metrics` too.
//!
//! The transport is OTLP over HTTP with protobuf bodies. The gRPC exporter
//! brings tonic and its stack; this one needs only an HTTP client, and that
//! is the hyper + rustls client already in the binary ([`http`]).
//!
//! A setting that cannot be honoured is an error at startup naming the
//! variable and what it accepts. Everything after startup is never fatal and
//! never blocks the data path: a collector that is down or slow costs spans
//! and data points, counted and warned about at most once a minute.

mod http;
pub mod metrics;
mod queue;
mod redact;
pub mod settings;
pub mod stats;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::{Protocol, SpanExporter, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing::{Metadata, Subscriber};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::Layer;

pub use queue::{ExportQueue, FlushReport, QueueProbe};
pub use redact::{redact, redact_key_ids};
pub use settings::{
    endpoint_display, settings_from, ConfigError, Export, QueueSettings, Sampler, Settings, Signal,
    ENDPOINT_ENV, METRICS_ENDPOINT_ENV, PROTOCOL, SERVICE_NAME_ENV, TRACES_ENDPOINT_ENV,
};

/// The longest a stop waits for the last spans and data points to reach the
/// collector. Kept well inside the shortest common termination grace
/// (`docker stop`'s 10 s), which the process's own shutdown draws on first:
/// losing the last spans to an unreachable collector costs a gap in a trace,
/// and a process that outlives its grace is killed mid-way through its work.
pub const SHUTDOWN_FLUSH_DEADLINE: Duration = Duration::from_secs(5);

/// The longest the final flush waits for exported spans that are still open
/// (#798). A span is exported when its last handle drops, and that is not
/// always on the thread that finished the work: a library's worker thread
/// can hold a clone for the few microseconds after it has answered. Flushing
/// without waiting would miss exactly the span of the last piece of work.
/// Normally nothing is open and the wait is nil; a span that a bug leaves open
/// costs a stop this long, once, and is named in a warning.
pub const OPEN_SPAN_GRACE: Duration = Duration::from_secs(1);

/// Who is exporting, for the resource attributes.
#[derive(Debug, Clone, Copy)]
pub struct Process<'a> {
    /// `service.name` unless `OTEL_SERVICE_NAME` says otherwise.
    pub service: &'a str,
    /// `service.instance.id` (the engine's name). The host name when `None`.
    pub instance: Option<&'a str>,
    /// Whether the process opens spans. `vtop-node` does not yet, so it builds
    /// no trace pipeline and says so.
    pub traces: bool,
}

/// What is running, for [`shutdown`].
struct Running {
    traces: Option<SdkTracerProvider>,
    metrics: Option<metrics::Pusher>,
    open: OpenSpans,
}

static RUNNING: Mutex<Option<Running>> = Mutex::new(None);

/// Read the settings from the process environment.
pub fn settings_from_env(default_service: &str) -> Result<Settings, ConfigError> {
    settings_from(|name| std::env::var(name).ok(), default_service)
}

/// Install logging, with OpenTelemetry export beside it when the environment
/// asks for it. Must run inside a Tokio runtime when export is on.
///
/// `Err` is a setting that cannot be honoured; logging is installed anyway
/// (without export) so the caller can report it, and the caller should stop.
pub fn init(level: &str, json: bool, process: Process<'_>) -> Result<(), ConfigError> {
    let export = match settings_from_env(process.service) {
        Err(e) => {
            crate::logging::init(level, json);
            return Err(e);
        }
        Ok(Settings::Off(reason)) => {
            crate::logging::init(level, json);
            tracing::info!("OpenTelemetry export disabled ({reason})");
            return Ok(());
        }
        Ok(Settings::On(mut export)) => {
            if !process.traces {
                export.traces = None;
            }
            if export.traces.is_none() && export.metrics.is_none() {
                crate::logging::init(level, json);
                tracing::info!(
                    "OpenTelemetry export disabled ({} opens no spans and {} is none)",
                    process.service,
                    settings::METRICS_EXPORTER_ENV
                );
                return Ok(());
            }
            export
        }
    };
    let runtime = match tokio::runtime::Handle::try_current() {
        Ok(runtime) => runtime,
        Err(_) => {
            crate::logging::init(level, json);
            tracing::error!("OpenTelemetry export needs an async runtime; continuing without it");
            return Ok(());
        }
    };
    let resource = resource_attributes(&export, process);
    let traces = match &export.traces {
        None => None,
        Some(signal) => match build_tracer_provider(signal, &export, &resource, &runtime) {
            Ok(provider) => Some(provider),
            Err(why) => {
                crate::logging::init(level, json);
                return Err(ConfigError {
                    variable: settings::ENDPOINT_ENV,
                    message: format!("the trace exporter could not be built: {}", redact(&why)),
                });
            }
        },
    };
    let open = OpenSpans::default();
    let layer = traces
        .as_ref()
        .map(|provider| counted_layer(provider, &open));
    if !crate::logging::init_with_layer(level, json, layer, traces.is_some()) {
        // A subscriber was already in place: nothing would reach the layer.
        if let Some(provider) = traces {
            let _ = provider.shutdown_with_timeout(SHUTDOWN_FLUSH_DEADLINE);
        }
        return Ok(());
    }
    let metrics = match &export.metrics {
        None => None,
        Some(signal) => match http::OnRuntime::new(signal.timeout, runtime) {
            Ok(client) => Some(metrics::Pusher::start(
                signal.clone(),
                export.metric_interval,
                client,
                resource.clone(),
                SystemTime::now(),
            )),
            Err(why) => {
                tracing::error!(
                    error = %redact(&why),
                    "OpenTelemetry metrics export could not start; continuing without it"
                );
                None
            }
        },
    };
    *RUNNING.lock().unwrap_or_else(|e| e.into_inner()) = Some(Running {
        traces,
        metrics,
        open,
    });
    tracing::info!("{}", export.describe());
    Ok(())
}

/// The resource attributes both signals carry: `service.name`,
/// `service.version` (this release), `service.instance.id`, `host.name`, then
/// `OTEL_RESOURCE_ATTRIBUTES`, which may override all but the version and
/// the name (`OTEL_SERVICE_NAME` and the process default decide that).
pub fn resource_attributes(export: &Export, process: Process<'_>) -> Vec<(String, String)> {
    let host = host_name();
    let mut attributes = vec![
        ("service.name".to_owned(), export.service_name.clone()),
        (
            "service.version".to_owned(),
            env!("CARGO_PKG_VERSION").to_owned(),
        ),
        (
            "service.instance.id".to_owned(),
            process.instance.map_or_else(|| host.clone(), str::to_owned),
        ),
        ("host.name".to_owned(), host),
    ];
    for (key, value) in &export.resource_attributes {
        if key == "service.name" || key == "service.version" {
            continue;
        }
        match attributes.iter_mut().find(|(k, _)| k == key) {
            Some(slot) => slot.1 = value.clone(),
            None => attributes.push((key.clone(), value.clone())),
        }
    }
    attributes
}

fn host_name() -> String {
    rustix::system::uname()
        .nodename()
        .to_string_lossy()
        .into_owned()
}

/// The trace pipeline `init` installs for `export`, without installing it:
/// for the tests, which drive the real exporter against a local collector.
/// Must run inside a Tokio runtime.
pub fn build_tracer_provider_for(
    export: &Export,
    process: Process<'_>,
) -> Result<SdkTracerProvider, String> {
    let signal = export
        .traces
        .as_ref()
        .ok_or_else(|| "trace export is off".to_owned())?;
    let runtime = tokio::runtime::Handle::try_current().map_err(|e| e.to_string())?;
    build_tracer_provider(
        signal,
        export,
        &resource_attributes(export, process),
        &runtime,
    )
}

fn build_tracer_provider(
    signal: &Signal,
    export: &Export,
    resource: &[(String, String)],
    runtime: &tokio::runtime::Handle,
) -> Result<SdkTracerProvider, String> {
    let client = http::OnRuntime::new(signal.timeout, runtime.clone())?;
    let headers = signal.headers.iter().cloned().collect();
    let exporter = SpanExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary)
        .with_endpoint(signal.endpoint.clone())
        .with_timeout(signal.timeout)
        .with_headers(headers)
        .with_http_client(client)
        .build()
        .map_err(|e| e.to_string())?;
    Ok(tracer_provider(
        ExportQueue::new(exporter, export.queue),
        export.sampler,
        resource,
    ))
}

/// A provider over `queue`, with the sampler and resource the binary uses.
/// The tests build theirs here too.
pub fn tracer_provider(
    queue: ExportQueue,
    sampler: Sampler,
    resource: &[(String, String)],
) -> SdkTracerProvider {
    let resource = opentelemetry_sdk::Resource::builder_empty()
        .with_attributes(
            resource
                .iter()
                .map(|(k, v)| opentelemetry::KeyValue::new(k.clone(), v.clone())),
        )
        .build();
    SdkTracerProvider::builder()
        .with_span_processor(queue)
        .with_sampler(sampler.to_sdk())
        .with_resource(resource)
        .build()
}

/// Which spans are exported: the processes' own (targets `vtop_*`), and
/// nothing else. A library's spans are not ours to vouch for (an HTTP
/// client's can carry a request URL with its query string), and log events
/// are not exported at all.
pub fn exported(meta: &Metadata<'_>) -> bool {
    meta.is_span() && meta.target().starts_with("vtop_")
}

/// The tracing layer that hands the exported spans to `provider`. The
/// binaries and the tests build it here, so the tests exercise the filter
/// and the attribute choices the binaries ship. Stop the provider explicitly:
/// dropping it does not.
pub fn layer<S>(provider: &SdkTracerProvider) -> impl Layer<S> + Send + Sync
where
    S: Subscriber + for<'a> LookupSpan<'a> + Send + Sync,
{
    counted_layer(provider, &OpenSpans::default())
}

/// [`layer`], with the spans it exports counted into `open` while they are
/// open, so that the final flush can wait for them (#798).
fn counted_layer<S>(provider: &SdkTracerProvider, open: &OpenSpans) -> impl Layer<S> + Send + Sync
where
    S: Subscriber + for<'a> LookupSpan<'a> + Send + Sync,
{
    // One handle that is never dropped, so that dropping the subscriber never
    // shuts the provider down: the SDK does that with the last handle, and
    // both it and the queue log as they stop. `tracing` drops a subscriber
    // while it holds the lock of its registry when another thread gives up its
    // own handle during a registration, and the first use of a log line takes
    // that lock again: the thread waits for itself, and every thread that
    // reaches a new callsite waits behind it. Tests install and drop
    // subscribers in parallel and hung there; a binary installs one for the
    // life of the process and stops the provider in `shutdown`.
    std::mem::forget(provider.clone());
    tracing_opentelemetry::layer()
        .with_tracer(provider.tracer("vtop"))
        // Source location, thread and target attributes describe the build,
        // not the work. Spans are entered only across a batch's own polls,
        // so busy/idle time would mislead; it is not recorded either.
        .with_location(false)
        .with_threads(false)
        .with_target(false)
        .with_tracked_inactivity(false)
        .with_filter(ExportedOnly)
        .and_then(SpanLifecycle { open: open.clone() }.with_filter(ExportedOnly))
}

/// How many exported spans are open: created, and not yet closed by the drop
/// of their last handle.
#[derive(Debug, Clone, Default)]
pub struct OpenSpans(Arc<AtomicUsize>);

impl OpenSpans {
    /// Spans open now.
    pub fn count(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }

    fn opened(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }

    fn closed(&self) {
        // Saturating: a close the count never saw open must not wrap it into
        // a number the final flush would wait on until its grace ran out.
        let mut n = self.0.load(Ordering::SeqCst);
        while n > 0 {
            match self
                .0
                .compare_exchange(n, n - 1, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return,
                Err(now) => n = now,
            }
        }
    }

    /// Block until no span is open, or `grace` has passed; the number still
    /// open. For a thread that may block (the flush runs on the blocking pool).
    fn wait_closed(&self, grace: Duration) -> usize {
        let deadline = std::time::Instant::now() + grace;
        loop {
            let open = self.count();
            if open == 0 || std::time::Instant::now() >= deadline {
                return open;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

/// The target of the DEBUG lines that say when an exported root span closed,
/// when the export queue took a span in, and when it began its final flush
/// (#798). They are off at the default log level; a test that has to tell
/// "the span closed after the final flush" from "the span never reached the
/// queue" turns them on with `RUST_LOG`.
pub(crate) const LIFECYCLE_TARGET: &str = "vtop_observe::otel::lifecycle";

/// Counts the exported spans that are open, and logs, at DEBUG, the final
/// close of each root span (a batch, a recovery scan, a scrub check). A span
/// closes when its last handle drops, which is not where the code that
/// finishes the batch ends: a clone that outlives the commit holds the span
/// open, and a span still open when the final flush runs is never exported.
/// Only the close is logged: a line written while a span is being created
/// would run inside the per-layer filter's bookkeeping for that very span.
struct SpanLifecycle {
    open: OpenSpans,
}

impl<S> Layer<S> for SpanLifecycle
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(
        &self,
        _: &tracing::span::Attributes<'_>,
        _: &tracing::span::Id,
        _: tracing_subscriber::layer::Context<'_, S>,
    ) {
        self.open.opened();
    }

    fn on_close(&self, id: tracing::span::Id, ctx: tracing_subscriber::layer::Context<'_, S>) {
        let Some(span) = ctx.span(&id) else { return };
        // The line first, then the count: once the count says nothing is open
        // the final flush may begin, and a test that compares the two lines'
        // order must not find the flush's first (review of #830).
        if span.parent().is_none() {
            tracing::debug!(
                target: LIFECYCLE_TARGET,
                span = span.name(),
                id = id.into_u64(),
                "root span closed"
            );
        }
        self.open.closed();
    }
}

/// [`exported`] as a per-layer filter that decides once per callsite.
///
/// `filter_fn` answers `Interest::sometimes` for every callsite and gives no
/// level hint, so with export on every `trace!` in hyper, rustls or the AWS
/// SDK would be evaluated on every call instead of being switched off once
/// (review of #693). The answer depends only on static metadata, so it is
/// `always` or `never`; the exported spans are all DEBUG or above.
struct ExportedOnly;

impl<S> tracing_subscriber::layer::Filter<S> for ExportedOnly {
    fn enabled(&self, meta: &Metadata<'_>, _: &tracing_subscriber::layer::Context<'_, S>) -> bool {
        exported(meta)
    }

    fn callsite_enabled(&self, meta: &'static Metadata<'static>) -> tracing::subscriber::Interest {
        if exported(meta) {
            tracing::subscriber::Interest::always()
        } else {
            tracing::subscriber::Interest::never()
        }
    }

    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(tracing::level_filters::LevelFilter::DEBUG)
    }
}

/// The trace and span ids of the span the current thread is in, for a log
/// line. The OTLP layer makes a span's context current while it is entered.
pub fn current_ids() -> Option<(String, String)> {
    use opentelemetry::trace::TraceContextExt;
    let cx = opentelemetry::Context::current();
    let span = cx.span();
    let sc = span.span_context();
    // Only a sampled trace reaches the collector; a sampled-out one's id
    // would link a log line to nothing (review of #693).
    (sc.is_valid() && sc.is_sampled())
        .then(|| (sc.trace_id().to_string(), sc.span_id().to_string()))
}

/// Register the exporter's counters into `registry`, and make it the registry
/// the OTLP metrics export reads. Call once the process has its registry.
pub fn register_registry(registry: &vtop_surface::Registry) -> Result<(), prometheus::Error> {
    stats::register(registry)?;
    metrics::set_registry(registry.prometheus());
    Ok(())
}

/// Whether export is running in this process.
pub fn running() -> bool {
    RUNNING.lock().unwrap_or_else(|e| e.into_inner()).is_some()
}

/// Whether metrics export is running, so the binary knows to build its
/// registry even with `/metrics` off.
pub fn metrics_running() -> bool {
    RUNNING
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .is_some_and(|r| r.metrics.is_some())
}

/// Flush and stop export, waiting at most [`SHUTDOWN_FLUSH_DEADLINE`] (and
/// [`OPEN_SPAN_GRACE`] first, only if a span is still open), and not at all
/// once another SIGINT or SIGTERM arrives. A no-op when export is off.
///
/// The extra signal matters after a second one has already abandoned the
/// engine's own flush: that is the operator asking to exit now, and Tokio has
/// replaced the default disposition, so without a listener here a further
/// Ctrl-C would do nothing while a dead collector held the exit for the whole
/// deadline (review of #693).
pub async fn shutdown() {
    let Some(running) = RUNNING.lock().unwrap_or_else(|e| e.into_inner()).take() else {
        return;
    };
    shutdown_unless(
        running.traces,
        running.metrics,
        running.open,
        OPEN_SPAN_GRACE,
        stop_signal(),
    )
    .await;
}

/// [`shutdown`]'s work, ended early by `stop`. Public for the tests.
pub async fn flush_unless(
    provider: SdkTracerProvider,
    stop: impl std::future::Future<Output = ()>,
) {
    shutdown_unless(
        Some(provider),
        None,
        OpenSpans::default(),
        OPEN_SPAN_GRACE,
        stop,
    )
    .await;
}

async fn shutdown_unless(
    traces: Option<SdkTracerProvider>,
    metrics: Option<metrics::Pusher>,
    open: OpenSpans,
    grace: Duration,
    stop: impl std::future::Future<Output = ()>,
) {
    // The SDK's shutdown blocks its caller until the export thread answers,
    // so it runs on the blocking pool: on an async worker it would stall the
    // very runtime the export's HTTP request is spawned on. The outer timeout
    // is a second bound in case the queue's own is ever not honoured; if it
    // fires (or `stop` does), the blocking task is left behind and the process
    // exits without it. The queue logs its own outcome.
    // Started before waiting, and owned by the blocking task: if `stop` wins,
    // nothing here drops the provider (whose drop would itself block for the
    // SDK's shutdown).
    //
    // The same blocking task first waits, at most `grace`, for the spans that
    // are still open to close (#798): a span reaches the queue when its last
    // handle drops, and a library's thread (sqlx's SQLite worker) can still
    // hold one for a moment after it has answered, so a flush that began at
    // once would miss the span of the last piece of work.
    let bound = grace + SHUTDOWN_FLUSH_DEADLINE + Duration::from_secs(1);
    let traces = traces.map(|provider| {
        tokio::task::spawn_blocking(move || {
            let still_open = open.wait_closed(grace);
            if still_open > 0 {
                tracing::warn!(
                    open_spans = still_open,
                    "{still_open} OpenTelemetry span(s) were still open {} ms into the final \
                     flush, so they are not exported; batches are unaffected. A span is being \
                     held past the end of its work: report it",
                    grace.as_millis()
                );
            }
            provider.shutdown_with_timeout(SHUTDOWN_FLUSH_DEADLINE)
        })
    });
    let traces = async {
        if let Some(flush) = traces {
            if tokio::time::timeout(bound, flush).await.is_err() {
                tracing::warn!(
                    "OpenTelemetry trace flush gave up after {}s; exiting without it",
                    bound.as_secs()
                );
            }
        }
    };
    let metrics = async {
        if let Some(pusher) = metrics {
            pusher.finish(SHUTDOWN_FLUSH_DEADLINE).await;
        }
    };
    tokio::select! {
        biased;
        () = stop => tracing::warn!(
            "stop signal during the OpenTelemetry flush; exiting without what is still queued"
        ),
        _ = async { tokio::join!(traces, metrics) } => {}
    }
}

/// Resolves on the next SIGINT or SIGTERM. A listener that cannot be
/// registered never resolves, so it can only fail to cut the flush short,
/// never skip it.
async fn stop_signal() {
    let interrupt = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let terminate = async {
            match signal(SignalKind::terminate()) {
                Ok(mut stream) => {
                    stream.recv().await;
                }
                Err(_) => std::future::pending::<()>().await,
            }
        };
        tokio::select! {
            () = interrupt => {}
            () = terminate => {}
        }
    }
    #[cfg(not(unix))]
    interrupt.await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::layer::SubscriberExt;

    fn ids_inside_a_span(sampler: Sampler) -> Option<(String, String)> {
        let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter)
            .with_sampler(sampler.to_sdk())
            .build();
        let subscriber = tracing_subscriber::registry().with(layer(&provider));
        let _guard = tracing::subscriber::set_default(subscriber);
        tracing::debug_span!(target: "vtop_test", "batch").in_scope(current_ids)
    }

    /// Review of #693: a log line carries a trace id only when that trace is
    /// exported; a sampled-out trace's id would link to nothing in Tempo.
    #[test]
    fn log_lines_carry_ids_of_sampled_traces_only() {
        let (trace_id, span_id) =
            ids_inside_a_span(Sampler::AlwaysOn).expect("a sampled span gives its ids");
        assert_eq!(trace_id.len(), 32);
        assert_eq!(span_id.len(), 16);
        assert_eq!(ids_inside_a_span(Sampler::AlwaysOff), None);
        assert_eq!(current_ids(), None, "no ids outside a span");
    }
    /// What an exporter was handed, by span name.
    #[derive(Debug, Clone, Default)]
    struct Recorder(Arc<Mutex<Vec<String>>>);

    impl opentelemetry_sdk::trace::SpanExporter for Recorder {
        async fn export(
            &self,
            batch: Vec<opentelemetry_sdk::trace::SpanData>,
        ) -> opentelemetry_sdk::error::OTelSdkResult {
            self.0
                .lock()
                .unwrap()
                .extend(batch.iter().map(|s| s.name.to_string()));
            Ok(())
        }
    }

    fn recording_provider() -> (SdkTracerProvider, Recorder) {
        let recorder = Recorder::default();
        let queue = ExportQueue::new(
            recorder.clone(),
            QueueSettings {
                max_queue: 64,
                max_batch: 16,
                schedule_delay: Duration::from_secs(60),
            },
        );
        (tracer_provider(queue, Sampler::AlwaysOn, &[]), recorder)
    }

    /// A batch span with a handle that another thread drops after the work is
    /// done and the final flush has begun, as sqlx's SQLite worker does with
    /// the span current when a command was sent (#798). Returns the thread
    /// and the sender that makes it drop the handle.
    fn span_held_by_another_thread(
        open: &OpenSpans,
        provider: &SdkTracerProvider,
    ) -> (
        tracing::subscriber::DefaultGuard,
        std::thread::JoinHandle<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let subscriber = tracing_subscriber::registry().with(counted_layer(provider, open));
        let guard = tracing::subscriber::set_default(subscriber);
        let span = tracing::debug_span!(target: "vtop_test", "batch");
        let held = span.clone();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let thread = std::thread::spawn(move || {
            // Dropped on this thread once told to, or when the sender goes.
            let _ = released.recv();
            drop(held);
        });
        // The work's own handle: the batch is over on this thread.
        drop(span);
        (guard, thread, release)
    }

    /// #798: a span another thread still holds when the final flush begins is
    /// exported all the same. Before, the flush ran at once, the handle
    /// dropped a moment later, and the span of the last batch was lost.
    #[tokio::test]
    async fn the_final_flush_waits_for_a_span_another_thread_still_holds() {
        let open = OpenSpans::default();
        let (provider, recorder) = recording_provider();
        let (_guard, thread, release) = span_held_by_another_thread(&open, &provider);
        assert_eq!(open.count(), 1, "the span is open: a handle is held");

        let flush = tokio::spawn(shutdown_unless(
            Some(provider),
            None,
            open.clone(),
            Duration::from_secs(30),
            std::future::pending(),
        ));
        // The flush has every reason to have finished by now, if it were not
        // waiting for the span: nothing else is queued.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !flush.is_finished(),
            "the flush ran with a span still open; it exports {:?}",
            recorder.0.lock().unwrap()
        );

        release.send(()).unwrap();
        thread.join().unwrap();
        flush.await.unwrap();
        assert_eq!(*recorder.0.lock().unwrap(), ["batch"]);
        assert_eq!(open.count(), 0);
    }

    /// The wait is bounded: a span nothing ever closes costs the stop its
    /// grace and a warning, never the stop itself.
    #[tokio::test]
    async fn a_span_nothing_closes_costs_the_grace_and_no_more() {
        let open = OpenSpans::default();
        let (provider, recorder) = recording_provider();
        let (_guard, thread, release) = span_held_by_another_thread(&open, &provider);
        let started = std::time::Instant::now();
        shutdown_unless(
            Some(provider),
            None,
            open.clone(),
            Duration::from_millis(200),
            std::future::pending(),
        )
        .await;
        let waited = started.elapsed();
        assert!(
            waited >= Duration::from_millis(200),
            "the flush did not wait for the grace: {waited:?}"
        );
        assert!(
            waited < SHUTDOWN_FLUSH_DEADLINE,
            "the flush waited {waited:?} for a span that never closed"
        );
        assert!(recorder.0.lock().unwrap().is_empty());
        drop(release);
        thread.join().unwrap();
    }

    /// With no span open the flush adds no wait at all.
    #[tokio::test]
    async fn with_nothing_open_the_flush_does_not_wait() {
        let open = OpenSpans::default();
        let (provider, recorder) = recording_provider();
        {
            let subscriber = tracing_subscriber::registry().with(counted_layer(&provider, &open));
            let _guard = tracing::subscriber::set_default(subscriber);
            let span = tracing::debug_span!(target: "vtop_test", "batch");
            drop(span);
        }
        assert_eq!(open.count(), 0);
        let started = std::time::Instant::now();
        shutdown_unless(
            Some(provider),
            None,
            open,
            Duration::from_secs(30),
            std::future::pending(),
        )
        .await;
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(*recorder.0.lock().unwrap(), ["batch"]);
    }

    /// Lets a test act while `tracing` registers another subscriber: once
    /// armed, the next question for its level says so and waits. `tracing`
    /// asks it with the registry locked and a handle on the subscriber held.
    struct AskedDuringRegistration {
        armed: Arc<std::sync::atomic::AtomicBool>,
        asked: std::sync::mpsc::Sender<()>,
        go_on: Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl<S: Subscriber> Layer<S> for AskedDuringRegistration {
        fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
            if self.armed.swap(false, Ordering::SeqCst) {
                self.asked.send(()).unwrap();
                self.go_on.lock().unwrap().recv().unwrap();
            }
            Some(tracing::level_filters::LevelFilter::TRACE)
        }
    }

    /// This thread gives up its subscriber and its provider while another
    /// thread registers one, so the registration drops the last handle.
    fn drop_a_subscriber_during_a_registration() {
        let (provider, _recorder) = recording_provider();
        let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (asked, was_asked) = std::sync::mpsc::channel();
        let (go_on, told) = std::sync::mpsc::channel();
        let guard = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(layer(&provider))
                .with(AskedDuringRegistration {
                    armed: armed.clone(),
                    asked,
                    go_on: Mutex::new(told),
                }),
        );
        armed.store(true, Ordering::SeqCst);
        let registration = std::thread::spawn(|| {
            drop(tracing::Dispatch::new(
                tracing::subscriber::NoSubscriber::new(),
            ));
        });
        was_asked.recv().unwrap();
        drop(guard);
        drop(provider);
        go_on.send(()).unwrap();
        registration.join().unwrap();
    }

    /// A subscriber whose last handle drops inside `tracing`'s own registration
    /// must not log there: the thread would wait for a lock it holds, and every
    /// other test of the process behind it. Run in a process of its own, which
    /// can be ended if it hangs, and where no log line has been used yet.
    #[test]
    fn a_subscriber_dropped_during_a_registration_does_not_hang() {
        const CHILD: &str = "VTOP_TEST_DROP_DURING_REGISTRATION";
        if std::env::var_os(CHILD).is_some() {
            return drop_a_subscriber_during_a_registration();
        }
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "otel::tests::a_subscriber_dropped_during_a_registration_does_not_hang",
            ])
            .env(CHILD, "1")
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while child.try_wait().unwrap().is_none() {
            if std::time::Instant::now() >= deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("the child did not finish in 60 s");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let output = child.wait_with_output().unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{stdout}");
        assert!(
            stdout.contains("1 passed"),
            "the test did not run: {stdout}"
        );
    }

    /// Review of #830: the "root span closed" line is written while the span
    /// still counts as open, so a flush that begins the moment the count
    /// reaches zero logs its start after it, never before.
    #[test]
    fn a_close_is_logged_before_the_count_that_lets_the_flush_begin() {
        struct Probe {
            open: OpenSpans,
            counts: Arc<Mutex<Vec<usize>>>,
        }
        struct Message(bool);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}") == "root span closed";
                }
            }
        }
        impl<S: Subscriber> Layer<S> for Probe {
            fn on_event(
                &self,
                event: &tracing::Event<'_>,
                _: tracing_subscriber::layer::Context<'_, S>,
            ) {
                let mut message = Message(false);
                event.record(&mut message);
                if message.0 {
                    self.counts.lock().unwrap().push(self.open.count());
                }
            }
        }

        let open = OpenSpans::default();
        let counts = Arc::new(Mutex::new(Vec::new()));
        let (provider, _recorder) = recording_provider();
        let subscriber = tracing_subscriber::registry()
            .with(counted_layer(&provider, &open))
            .with(Probe {
                open: open.clone(),
                counts: counts.clone(),
            });
        let _guard = tracing::subscriber::set_default(subscriber);
        drop(tracing::debug_span!(target: "vtop_test", "batch"));
        assert_eq!(
            *counts.lock().unwrap(),
            [1],
            "the close line saw the span already uncounted"
        );
        assert_eq!(open.count(), 0);
    }
}
