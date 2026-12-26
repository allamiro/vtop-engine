//! #683: what an operator sees, for every OpenTelemetry condition, from the
//! real `vtopctl` binary: the message, the exit status, and what reached the
//! collector. Each case runs the binary in its own process with its own
//! environment, so the cases do not race over process-wide state.

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::path::Path;
use std::process::Output;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;

const RECORD: &str = "do-not-export-me";
const HEADER_SECRET: &str = "s3cret-header-value";

/// A request the collector received: request line, headers, body.
#[derive(Debug)]
struct Received {
    line: String,
    head: String,
    body: Vec<u8>,
}

#[derive(Clone, Copy)]
enum Collector {
    Answers,
    Hangs,
}

async fn collector(mode: Collector) -> (String, mpsc::UnboundedReceiver<Received>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 8192];
                loop {
                    let head_end = loop {
                        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break i + 4;
                        }
                        match socket.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                    let length = head
                        .lines()
                        .find_map(|l| {
                            let (name, value) = l.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    while buf.len() < head_end + length {
                        match socket.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    if let Collector::Hangs = mode {
                        std::future::pending::<()>().await;
                    }
                    let _ = tx.send(Received {
                        line: head.lines().next().unwrap_or_default().to_owned(),
                        head: head.to_ascii_lowercase(),
                        body: buf[head_end..head_end + length].to_vec(),
                    });
                    buf.drain(..head_end + length);
                    let reply = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
                    if socket.write_all(reply).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (base, rx)
}

/// batch_id -> trace id (hex) of every `batch` span in the exports.
fn batch_traces(requests: &[&Received]) -> std::collections::HashMap<String, String> {
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::common::v1::any_value::Value;
    use prost::Message;
    let mut traced = std::collections::HashMap::new();
    for r in requests {
        let request = ExportTraceServiceRequest::decode(r.body.as_slice()).unwrap();
        for span in request
            .resource_spans
            .iter()
            .flat_map(|rs| &rs.scope_spans)
            .flat_map(|ss| &ss.spans)
            .filter(|s| s.name == "batch")
        {
            let batch_id = span
                .attributes
                .iter()
                .find(|kv| kv.key == "batch_id")
                .and_then(|kv| match kv.value.as_ref()?.value.as_ref()? {
                    Value::StringValue(s) => Some(s.clone()),
                    _ => None,
                })
                .expect("a batch span without a batch_id");
            let hex: String = span.trace_id.iter().map(|b| format!("{b:02x}")).collect();
            traced.insert(batch_id, hex);
        }
    }
    traced
}

/// Every span in the exports, whatever its name.
fn span_count(requests: &[&Received]) -> usize {
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use prost::Message;
    requests
        .iter()
        .map(|r| {
            ExportTraceServiceRequest::decode(r.body.as_slice())
                .unwrap()
                .resource_spans
                .iter()
                .flat_map(|rs| &rs.scope_spans)
                .map(|ss| ss.spans.len())
                .sum::<usize>()
        })
        .sum()
}

/// The number in the child's `OpenTelemetry trace flush: flushed N spans`.
fn flushed_spans(log: &str) -> Option<usize> {
    log.lines().find_map(|line| {
        let (_, rest) = line.split_once("OpenTelemetry trace flush: flushed ")?;
        rest.split_whitespace().next()?.parse().ok()
    })
}

/// What the child logged, at DEBUG, about its root spans and its export queue
/// (#798). Positions are line numbers in the child's log. The order of the
/// lines is the order of the events; two timestamps a microsecond apart, taken
/// on different threads, cannot promise that.
#[derive(Default)]
struct Timeline {
    /// The `batch` root spans that closed: their last handle dropped.
    closed: Vec<usize>,
    /// The `batch` spans the export queue took in.
    queued: Vec<usize>,
    /// Where the final flush began.
    flush_started: Option<usize>,
    /// Every one of those lines with its timestamp, for the failure message.
    rendered: String,
}

fn timeline(log: &str) -> Timeline {
    let mut t = Timeline::default();
    for (position, line) in log.lines().enumerate() {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        let message = value["fields"]["message"].as_str().unwrap_or_default();
        let span = value["fields"]["span"].as_str().unwrap_or_default();
        let what = match (message, span) {
            ("root span closed", "batch") => {
                t.closed.push(position);
                "batch span CLOSED"
            }
            ("span queued for export", "batch") => {
                t.queued.push(position);
                "batch span queued"
            }
            (m, _) if m.starts_with("OpenTelemetry trace flush starting") => {
                t.flush_started = Some(position);
                "final flush STARTED"
            }
            (m, _) if m.starts_with("OpenTelemetry trace flush: flushed") => "final flush DONE",
            _ => continue,
        };
        t.rendered.push_str(&format!(
            "  line {position:>3} {} {what}\n",
            value["timestamp"].as_str().unwrap_or("?")
        ));
    }
    t
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

/// A config archiving two files to a local directory: two batches, which
/// run through the verify phase together.
fn config(dir: &Path) -> std::path::PathBuf {
    std::fs::create_dir_all(dir.join("in")).unwrap();
    for name in ["app", "other"] {
        std::fs::write(
            dir.join("in").join(format!("{name}.log")),
            format!("{name} {RECORD} 1\n{name} {RECORD} 2\n"),
        )
        .unwrap();
    }
    let path = dir.join("config.yaml");
    std::fs::write(
        &path,
        format!(
            "engine:\n  name: vtop-otel-test\n  tenant: default\n  state_store: \"sqlite://{d}/state.db\"\n  work_dir: {d}/work\n  log_level: INFO\nbatching: {{}}\ncompression: {{}}\nchecksum:\n  algorithm: sha256\nsources:\n  file:\n    enabled: true\n    paths:\n      - {d}/in/app.log\n      - {d}/in/other.log\nupload:\n  backend: localfs\n  local_path: {d}/objects\n  bucket: telemetry\n  prefix: \"\"\n  create_bucket: true\n",
            d = dir.display()
        ),
    )
    .unwrap();
    path
}

/// `vtopctl` with only the given OTel variables set.
fn command(args: &[&str], config: &Path, vars: &[(&str, &str)]) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")));
    command.args(args).arg("--config").arg(config);
    for (name, _) in std::env::vars() {
        if name.starts_with("OTEL_") || name == "RUST_LOG" || name == "VTOP_LOG_FORMAT" {
            command.env_remove(name);
        }
    }
    command.envs(vars.iter().copied());
    command
}

/// Run [`command`].
async fn vtopctl(args: &[&str], config: &Path, vars: &[(&str, &str)]) -> (Output, Duration) {
    let mut command = command(args, config, vars);
    let started = Instant::now();
    let output = tokio::time::timeout(Duration::from_secs(60), command.output())
        .await
        .expect("vtopctl did not exit within 60 s")
        .unwrap();
    (output, started.elapsed())
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

async fn received(requests: &mut mpsc::UnboundedReceiver<Received>) -> Vec<Received> {
    let mut all = Vec::new();
    while let Ok(Some(r)) = tokio::time::timeout(Duration::from_millis(500), requests.recv()).await
    {
        all.push(r);
    }
    all
}

/// A run that can write neither to stdout nor to stderr still sends its last
/// spans, and its exit status is that of an error, not of a panic.
#[tokio::test]
async fn spans_are_sent_when_the_output_cannot_be_written() {
    let (base, mut requests) = collector(Collector::Answers).await;
    let dir = tempfile::tempdir().unwrap();
    let vars = [
        ("OTEL_EXPORTER_OTLP_ENDPOINT", base.as_str()),
        // Nothing before the way out.
        ("OTEL_BSP_SCHEDULE_DELAY", "60000"),
    ];
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let mut run = command(
        &["process-once", "--source", "file"],
        &config(dir.path()),
        &vars,
    );
    run.stdout(writer.try_clone().unwrap()).stderr(writer);
    let status = tokio::time::timeout(Duration::from_secs(60), run.status())
        .await
        .expect("vtopctl did not exit within 60 s")
        .unwrap();
    assert_eq!(status.code(), Some(1));
    let all = received(&mut requests).await;
    let traces: Vec<_> = all
        .iter()
        .filter(|r| r.line == "POST /v1/traces HTTP/1.1")
        .collect();
    assert_eq!(batch_traces(&traces).len(), 2, "{} requests", all.len());
}

#[tokio::test]
async fn with_no_endpoint_one_info_line_says_export_is_off_and_what_to_set() {
    let dir = tempfile::tempdir().unwrap();
    let (out, _) = vtopctl(&["discover"], &config(dir.path()), &[]).await;
    assert!(out.status.success(), "{}", stderr(&out));
    let log = stderr(&out);
    assert_eq!(
        log.matches("OpenTelemetry export disabled (OTEL_EXPORTER_OTLP_ENDPOINT unset)")
            .count(),
        1,
        "{log}"
    );
    assert!(!log.contains("OpenTelemetry export enabled"), "{log}");
}

#[tokio::test]
async fn a_setting_that_cannot_be_honoured_fails_startup_naming_the_variable() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path());
    for (vars, variable, accepted) in [
        (
            vec![
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1"),
                ("OTEL_TRACES_SAMPLER", "sometimes"),
            ],
            "OTEL_TRACES_SAMPLER",
            "parentbased_always_on",
        ),
        (
            vec![(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "collector:4318/?token=s3cret",
            )],
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "http:// or https://",
        ),
    ] {
        for command in [&["process-once", "--source", "file"][..], &["validate"][..]] {
            let (out, _) = vtopctl(command, &config, &vars).await;
            let log = stderr(&out);
            assert!(
                !out.status.success(),
                "{command:?} {vars:?} succeeded: {log}"
            );
            assert!(log.contains(variable), "{command:?}: {log}");
            assert!(log.contains(accepted), "{command:?}: {log}");
            assert!(!log.contains("s3cret"), "{command:?}: {log}");
        }
    }
}

/// Export on, collector answering: the INFO line names host and path only;
/// a batch's spans and the registry's metrics arrive as protobuf with the
/// configured header; the JSON log lines of the batch carry its trace id; the
/// flush says how many spans it sent. No record content and no header value
/// appears in what was sent or logged, beyond the header itself.
#[tokio::test]
async fn export_on_sends_traces_and_metrics_and_says_so() {
    let (base, mut requests) = collector(Collector::Answers).await;
    let dir = tempfile::tempdir().unwrap();
    let header = format!("authorization=Bearer%20{HEADER_SECRET}");
    let (out, _) = vtopctl(
        &["process-once", "--source", "file"],
        &config(dir.path()),
        &[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", base.as_str()),
            ("OTEL_EXPORTER_OTLP_HEADERS", header.as_str()),
            ("VTOP_LOG_FORMAT", "json"),
            // The lifecycle lines of #798: when each root span opened and
            // closed, and when the final flush began.
            ("RUST_LOG", "info,vtop_observe::otel=debug"),
        ],
    )
    .await;
    let log = stderr(&out);
    assert!(out.status.success(), "{log}");
    let host = base.trim_start_matches("http://");
    assert!(
        log.contains(&format!(
            "OpenTelemetry export enabled: traces to {host}/v1/traces, metrics to \
             {host}/v1/metrics, protocol http/protobuf, sampler parentbased_always_on, \
             service.name vtop-engine"
        )),
        "{log}"
    );
    assert!(log.contains("OpenTelemetry trace flush: flushed"), "{log}");
    assert!(
        !log.contains(HEADER_SECRET),
        "a header value was logged: {log}"
    );

    let all = received(&mut requests).await;
    let traces: Vec<_> = all
        .iter()
        .filter(|r| r.line == "POST /v1/traces HTTP/1.1")
        .collect();
    let metrics: Vec<_> = all
        .iter()
        .filter(|r| r.line == "POST /v1/metrics HTTP/1.1")
        .collect();
    assert!(
        !traces.is_empty(),
        "no traces reached the collector: {all:?}"
    );
    assert!(!metrics.is_empty(), "no metrics reached the collector");
    for r in all.iter() {
        assert!(
            r.head.contains("content-type: application/x-protobuf"),
            "{}",
            r.head
        );
        assert!(
            r.head
                .contains(&format!("authorization: bearer {HEADER_SECRET}")),
            "the configured header was not sent: {}",
            r.head
        );
        assert!(
            !contains(&r.body, RECORD.as_bytes()),
            "record content was exported"
        );
    }
    // Three counts, checked in the order the spans travel, so a failure names
    // the stage that lost one (#798): the engine committed two batches; the
    // collector decoded at least what the child's shutdown flush says it
    // sent; and the two batch spans are among them.
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    assert_eq!(
        stdout.matches("committed=true").count(),
        2,
        "the engine did not commit two batches: {stdout}; vtopctl said: {log}"
    );
    // The next stage, from the child's own lifecycle lines: both batch spans
    // must have closed, and been taken in by the export queue, before the
    // final flush began. A span that closes after it is never exported, and
    // this says so, with the timeline, where the collector's count alone
    // only says a span is missing (#798).
    let timeline = timeline(&log);
    let flush_started = timeline
        .flush_started
        .unwrap_or_else(|| panic!("the child never began its final flush; vtopctl said: {log}"));
    assert_eq!(
        timeline.closed.len(),
        2,
        "a batch span was still open when the child exited (its last handle was never dropped):\n\
         {}vtopctl said: {log}",
        timeline.rendered
    );
    assert!(
        timeline.closed.iter().all(|&at| at < flush_started),
        "a batch span closed after the final flush began, so it could not be exported:\n{}\
         vtopctl said: {log}",
        timeline.rendered
    );
    assert_eq!(
        timeline.queued.len(),
        2,
        "a batch span closed but the export queue never took it in:\n{}vtopctl said: {log}",
        timeline.rendered
    );
    // At least, not exactly: the flush line counts only what the shutdown
    // flush sent, and a scheduled export (OTEL_BSP_SCHEDULE_DELAY, 5 s after
    // the first span) on a slow runner sends spans before it that the
    // collector decodes but that line does not count.
    let flushed = flushed_spans(&log);
    let decoded = span_count(&traces);
    assert!(
        flushed.is_some_and(|n| n <= decoded),
        "the child flushed {flushed:?} spans in the shutdown flush, the collector decoded \
         {decoded} in {} trace requests; vtopctl said: {log}",
        traces.len()
    );
    // Each batch's log line carries ITS batch's trace id: the two batches
    // run together, and a line filed under the other's trace would pass a
    // check for "has a trace id" (review of #693).
    let traced = batch_traces(&traces);
    assert_eq!(
        traced.len(),
        2,
        "two batch spans expected: {traced:?} among {decoded} spans in {} trace requests; \
         the child's timeline:\n{}vtopctl said: {log}",
        traces.len(),
        timeline.rendered
    );
    let mut sealed = 0;
    for line in log.lines().filter(|l| l.contains("batch_sealed")) {
        let value: serde_json::Value =
            serde_json::from_str(line).unwrap_or_else(|e| panic!("not a JSON line ({e}): {line}"));
        let batch_id = value["fields"]["batch_id"].as_str().unwrap();
        assert_eq!(
            value["trace_id"].as_str(),
            traced.get(batch_id).map(String::as_str),
            "the log line of {batch_id} carries another trace id: {line}"
        );
        sealed += 1;
    }
    assert_eq!(sealed, 2, "{log}");
    let spans: Vec<u8> = traces.iter().flat_map(|r| r.body.clone()).collect();
    for name in [
        &b"batch"[..],
        b"upload_manifest",
        b"vtop-otel-test",
        b"host.name",
    ] {
        assert!(
            contains(&spans, name),
            "{} not in the traces",
            String::from_utf8_lossy(name)
        );
    }
    let points: Vec<u8> = metrics.iter().flat_map(|r| r.body.clone()).collect();
    assert!(
        contains(&points, b"vtop_commits_total"),
        "the engine's metrics were not sent"
    );
}

/// Export on, nobody listening: the batch commits, a WARN says the export
/// failed and that batches are unaffected, and the flush says what it dropped.
#[tokio::test]
async fn an_unreachable_collector_warns_and_the_batch_still_commits() {
    // A port nothing listens on and nothing in this process can be handed:
    // the tests beside this one start collectors on port 0, which the kernel
    // answers from its ephemeral range, and a port bound and released here
    // can be given to one of them before the child connects. That collector
    // then answers the export this test expects to fail (seen in CI: no
    // warning here, and a request without its header at the other test).
    // Port 1 is below that range and refuses at once.
    let url = "http://127.0.0.1:1".to_string();
    let dir = tempfile::tempdir().unwrap();
    let (out, took) = vtopctl(
        &["process-once", "--source", "file"],
        &config(dir.path()),
        &[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", url.as_str()),
            ("OTEL_EXPORTER_OTLP_TIMEOUT", "2000"),
        ],
    )
    .await;
    let log = stderr(&out);
    assert!(out.status.success(), "{log}");
    assert!(String::from_utf8_lossy(&out.stdout).contains("committed=true"));
    assert!(log.contains("OpenTelemetry trace export failed"), "{log}");
    assert!(log.contains("batches are unaffected"), "{log}");
    assert!(log.contains("dropped"), "{log}");
    assert!(took < Duration::from_secs(20), "took {took:?}");
}

/// Export on, collector hangs: the batch commits and the exit waits for the
/// flush deadline, then says it gave up.
#[tokio::test]
async fn a_hung_collector_holds_the_exit_for_the_flush_deadline_only() {
    let (base, _requests) = collector(Collector::Hangs).await;
    let dir = tempfile::tempdir().unwrap();
    let (out, took) = vtopctl(
        &["process-once", "--source", "file"],
        &config(dir.path()),
        &[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", base.as_str()),
            ("OTEL_EXPORTER_OTLP_TIMEOUT", "60000"),
        ],
    )
    .await;
    let log = stderr(&out);
    assert!(out.status.success(), "{log}");
    assert!(String::from_utf8_lossy(&out.stdout).contains("committed=true"));
    assert!(log.contains("gave up after"), "{log}");
    assert!(took < Duration::from_secs(15), "the exit took {took:?}");
}

/// `validate --print-effective` shows the effective OTel settings: host and
/// path, never the user-info, query string or header values.
#[tokio::test]
async fn validate_prints_the_effective_settings_without_secrets() {
    let dir = tempfile::tempdir().unwrap();
    let header = format!("authorization=Bearer%20{HEADER_SECRET}");
    let (out, _) = vtopctl(
        &["validate", "--print-effective"],
        &config(dir.path()),
        &[
            (
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "https://user:pw@otel.example:4318",
            ),
            (
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                "https://otel.example:4318/v1/traces?token=s3cret",
            ),
            ("OTEL_EXPORTER_OTLP_HEADERS", header.as_str()),
        ],
    )
    .await;
    assert!(out.status.success(), "{}", stderr(&out));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("opentelemetry:\n  export: on\n"),
        "{stdout}"
    );
    assert!(
        stdout.contains("  traces: otel.example:4318/v1/traces\n"),
        "{stdout}"
    );
    assert!(
        stdout.contains("  metrics: otel.example:4318/v1/metrics\n"),
        "{stdout}"
    );
    assert!(
        stdout.contains("  traces_headers: set (values not shown)\n"),
        "{stdout}"
    );
    for secret in ["pw@", "user", "s3cret", HEADER_SECRET] {
        assert!(!stdout.contains(secret), "{secret} in: {stdout}");
    }
}
