//! What the engine holds in memory shows at its metrics endpoint, through the
//! real binary: the gauges are what an operator sizes a host by.
#![cfg(unix)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The value of `series` at the endpoint, if it is there.
fn value(endpoint: SocketAddr, series: &str) -> Option<String> {
    let mut stream = TcpStream::connect_timeout(&endpoint, Duration::from_secs(1)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    let request = "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    stream.write_all(request.as_bytes()).ok()?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).ok()?;
    let mut lines = answer.lines();
    lines.find_map(|l| Some(l.strip_prefix(series)?.trim().to_owned()))
}

#[test]
fn what_is_buffered_shows_as_held() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let at = root.display();
    std::fs::write(root.join("a.log"), "twelve bytes\n").unwrap();
    let config = root.join("config.yaml");
    // Its age does not seal the buffer while the test looks.
    std::fs::write(
        &config,
        format!(
            r#"engine:
  name: held-memory
  state_store: 'sqlite://{at}/state.db'
  work_dir: '{at}/work'
batching: {{max_batch_age_seconds: 3600, idle_poll_interval_ms: 100}}
compression: {{type: none}}
checksum: {{algorithm: sha256}}
sources:
  file: {{enabled: true, whole_file: true, paths: ['{at}/*.log']}}
upload:
  backend: localfs
  bucket: telemetry-data
  local_path: '{at}/store'
partitioning: {{}}
"#
        ),
    )
    .unwrap();
    let endpoint = TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_vtopctl"));
    command.arg("run").arg("--config").arg(&config);
    for (name, _) in std::env::vars() {
        if name.starts_with("OTEL_") || name.starts_with("VTOP_") || name == "RUST_LOG" {
            command.env_remove(name);
        }
    }
    let _engine = Running(
        command
            .env("VTOP_METRICS_ADDR", endpoint.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );

    let held = "vtop_source_held_bytes{source_type=\"file\"}";
    let until = Instant::now() + Duration::from_secs(60);
    loop {
        let now = value(endpoint, held);
        if now.as_deref() == Some("13") {
            break;
        }
        assert!(Instant::now() < until, "{held} is {now:?}, not 13");
        std::thread::sleep(Duration::from_millis(100));
    }
    let stopped = "vtop_source_read_held{source_type=\"file\"}";
    assert_eq!(value(endpoint, stopped).as_deref(), Some("0"));
}
