//! What tests/s3_tls_observe.rs and tests/s3_tls_build.rs share: a process of
//! their own for each case, a backend for it, and what the case counted and
//! logged.
//!
//! The SDK reads `SSL_CERT_FILE` once per process, and the counters and the
//! first-use log lines are the process's too, so each case runs in a child
//! process with the host's ambient AWS, proxy and trust-store variables
//! removed.

use std::collections::BTreeMap;
use std::future::Future;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prometheus::core::Collector;
use prometheus::TextEncoder;
use vtop_core::config::UploadConfig;
use vtop_core::VtopError;
use vtop_tls::testkit::{Recorded, RecordingServer, TestPki};
use vtop_upload::{UploadBackend, VerificationResult};

const CHILD: &str = "VTOP_S3_TLS_CHILD";

/// Variables of the host that would decide a case instead of the test.
fn is_ambient(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    upper.starts_with("AWS_")
        || upper.starts_with("VTOP_S3_")
        || upper.ends_with("_PROXY")
        || matches!(upper.as_str(), "SSL_CERT_FILE" | "SSL_CERT_DIR")
}

/// Run `case` in a child process, as the test named `test`. There,
/// `SSL_CERT_FILE` names the CA of a server certificate for 127.0.0.1, the
/// SDK makes one attempt per request, and everything logged is captured.
pub fn in_child<F, Fut>(test: &str, case: F)
where
    F: FnOnce(TestPki, Captured) -> Fut,
    Fut: Future<Output = ()>,
{
    if std::env::var_os(CHILD).is_none() {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command.args(["--exact", test, "--nocapture"]);
        for (name, _) in std::env::vars_os() {
            if name.to_str().is_some_and(is_ambient) {
                command.env_remove(name);
            }
        }
        let out = command
            .env(CHILD, "1")
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "test")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_MAX_ATTEMPTS", "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success(),
            "{test} failed ({}).\nchild stderr:\n{}\nchild stdout:\n{stdout}",
            out.status,
            String::from_utf8_lossy(&out.stderr),
        );
        // A name that matches no test would run nothing and succeed.
        assert!(stdout.contains("1 passed"), "{test} did not run:\n{stdout}");
        return;
    }
    let pki = TestPki::new(&["127.0.0.1"]);
    let dir = tempfile::tempdir().unwrap();
    let trust_file = dir.path().join("private-ca.pem");
    std::fs::write(&trust_file, pki.ca_pem()).unwrap();
    // Only this test runs in this process, and no thread has started yet.
    std::env::set_var("SSL_CERT_FILE", &trust_file);
    let captured = Captured::default();
    let writer = captured.clone();
    tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .without_time()
        .with_target(false)
        .init();
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(case(pki, captured));
}

/// What the process logged.
#[derive(Clone, Default)]
pub struct Captured(Arc<Mutex<Vec<u8>>>);

impl Captured {
    /// The lines that hold `needle`, without the padding before the level.
    pub fn lines_with(&self, needle: &str) -> Vec<String> {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .lines()
            .filter(|line| line.contains(needle))
            .map(|line| line.trim().to_owned())
            .collect()
    }
}

impl std::io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The native S3 backend, as `upload` configuration builds it.
pub async fn backend(endpoint: &str) -> Arc<dyn UploadBackend> {
    let mut config: UploadConfig = serde_json::from_value(serde_json::json!({
        "bucket": "b",
        "endpoint_url": endpoint,
        "force_path_style": true,
    }))
    .unwrap();
    config.backend = "s3_native".into();
    vtop_upload::build_backend(&config).await.unwrap()
}

/// One HEAD through the backend.
pub async fn one_request(endpoint: &str) -> Result<VerificationResult, VtopError> {
    backend(endpoint)
        .await
        .verify_object("s3://b/key", 7, None)
        .await
}

/// Every connection `server` has seen, once no more arrive.
pub async fn connections(server: &RecordingServer) -> Vec<Recorded> {
    let mut seen = Vec::new();
    while let Some(recorded) = server.next(Duration::from_secs(2)).await {
        seen.push(recorded);
    }
    seen
}

/// Every series of `vtop_tls_handshakes_total`, as `peer tls_version group`.
pub fn series() -> BTreeMap<String, u64> {
    let families: Vec<_> = vtop_tls::metrics::stats()
        .handshakes
        .collect()
        .into_iter()
        .filter(|family| !family.get_metric().is_empty())
        .collect();
    let text = TextEncoder::new().encode_to_string(&families).unwrap();
    text.lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| {
            let (labels, count) = line.rsplit_once(' ').unwrap();
            let value = |name: &str| {
                let (_, rest) = labels.split_once(&format!("{name}=\"")).unwrap();
                rest.split_once('"').unwrap().0.to_owned()
            };
            let key = [value("peer"), value("tls_version"), value("group")].join(" ");
            (key, count.parse().unwrap())
        })
        .collect()
}
