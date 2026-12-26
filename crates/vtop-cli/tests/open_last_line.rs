//! A last line without a newline is not archived, and that has to show.
//!
//! The engine waits for the newline, because the line's writer may not have
//! finished it. An exported file that ends without one waits for ever. Up to
//! v0.12.x no line and no metric said so, and `process-once` printed "no
//! records available" and nothing else. Every source that reads files is tried
//! through the real binary, because what counts is what an operator sees.
#![cfg(unix)]

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const DRAINED: &str = "no records available";
const OPEN: &str = "has no newline";

fn config(root: &Path, kind: &str, extra: &str) -> PathBuf {
    let at = root.display();
    let config = root.join("config.yaml");
    std::fs::write(
        &config,
        format!(
            r#"engine:
  name: open-last-line
  state_store: 'sqlite://{at}/state.db'
  work_dir: '{at}/work'
batching: {{max_batch_age_seconds: 1, idle_poll_interval_ms: 100}}
compression: {{type: none}}
checksum: {{algorithm: sha256}}
sources:
  {kind}:
    enabled: true
{extra}    paths: ['{at}/logs/*']
upload:
  backend: localfs
  bucket: telemetry-data
  local_path: '{at}/store'
partitioning: {{}}
"#
        ),
    )
    .unwrap();
    std::fs::create_dir(root.join("logs")).unwrap();
    config
}

fn vtopctl(config: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")));
    command.args(args).arg("--config").arg(config);
    for (name, _) in std::env::vars() {
        if name.starts_with("OTEL_") || name.starts_with("VTOP_") || name == "RUST_LOG" {
            command.env_remove(name);
        }
    }
    command
}

/// What one `process-once` prints on stdout.
fn once(config: &Path, kind: &str) -> String {
    let source = if kind == "syslog_spool" {
        "syslog"
    } else {
        kind
    };
    let out = vtopctl(config, &["process-once", "--source", source])
        .output()
        .unwrap();
    let text = [out.stdout.as_slice(), &out.stderr].concat();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&text));
    String::from_utf8(out.stdout).unwrap()
}

fn append(path: &Path, text: &str) {
    let mut file = std::fs::OpenOptions::new();
    let mut file = file.create(true).append(true).open(path).unwrap();
    file.write_all(text.as_bytes()).unwrap();
}

/// How many lines each batch of `process-once` holds, as it prints them.
fn records(out: &str) -> Vec<&str> {
    out.lines()
        .filter_map(|line| line.split("  records=").nth(1))
        .collect()
}

fn process_once_names_the_file(kind: &str) {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), kind, "");
    let file = dir.path().join("logs/export.csv");
    append(&file, "one\ntwo");
    append(&dir.path().join("logs/whole.csv"), "one\n");
    let note = format!("{} (3 bytes)", file.display());

    let first = once(&config, kind);
    assert_eq!(records(&first), ["1", "1"], "{first}");
    assert!(first.contains(OPEN) && first.contains(&note), "{first}");
    assert!(!first.contains("whole.csv"), "{first}");

    // A script that drains the source must come to an end.
    let second = once(&config, kind);
    assert!(second.contains(DRAINED), "{second}");
    assert!(second.contains(&note), "{second}");

    append(&file, "\n");
    let third = once(&config, kind);
    assert_eq!(records(&third), ["1"], "{third}");
    assert!(!third.contains(OPEN), "{third}");
    let last = once(&config, kind);
    assert!(last.contains(DRAINED) && !last.contains(OPEN), "{last}");
}

#[test]
fn process_once_names_a_file_with_an_open_last_line() {
    process_once_names_the_file("file");
}

#[test]
fn process_once_names_a_syslog_spool_with_an_open_last_line() {
    process_once_names_the_file("syslog_spool");
}

/// The end of a file belongs to it, with a newline or without.
#[test]
fn a_whole_file_has_no_open_last_line() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), "file", "    whole_file: true\n");
    append(&dir.path().join("logs/export.csv"), "one\ntwo");
    let first = once(&config, "file");
    assert_eq!(records(&first), ["1"], "{first}");
    assert!(!first.contains(OPEN), "{first}");
    let second = once(&config, "file");
    assert!(
        second.contains(DRAINED) && !second.contains(OPEN),
        "{second}"
    );
}

/// `vtopctl run`. Killed when dropped.
struct Engine(Child);

impl Drop for Engine {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The value of `vtop_source_open_lines` for `kind`.
fn gauge(endpoint: &SocketAddr, kind: &str) -> Option<f64> {
    let mut stream = TcpStream::connect_timeout(endpoint, Duration::from_secs(1)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    let request = "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    stream.write_all(request.as_bytes()).ok()?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).ok()?;
    let series = format!("vtop_source_open_lines{{source_type=\"{kind}\"}} ");
    let line = answer.lines().find_map(|l| l.strip_prefix(&series))?;
    line.parse().ok()
}

/// A running engine waits a minute before it speaks of the line, so that a
/// log whose writer is in the middle of one is not named.
fn a_running_engine_says_it(kind: &str) {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path(), kind, "");
    let file = dir.path().join("logs/export.csv");
    append(&file, "one\ntwo");
    let endpoint = TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .unwrap();
    let log = dir.path().join("engine.log");
    let out = std::fs::File::create(&log).unwrap();
    let begun = Instant::now();
    let _engine = Engine(
        vtopctl(&config, &["run"])
            .env("VTOP_METRICS_ADDR", endpoint.to_string())
            .stdin(Stdio::null())
            .stdout(out.try_clone().unwrap())
            .stderr(out)
            .spawn()
            .unwrap(),
    );
    let said = || -> Vec<String> {
        let log = std::fs::read_to_string(&log).unwrap_or_default();
        let lines = log.lines().filter(|l| l.contains(OPEN));
        lines.map(str::to_owned).collect()
    };
    let reads = |wanted: f64| {
        let until = Instant::now() + Duration::from_secs(120);
        while gauge(&endpoint, kind) != Some(wanted) {
            let log = std::fs::read_to_string(&log).unwrap_or_default();
            assert!(Instant::now() < until, "never {wanted}: {log}");
            std::thread::sleep(Duration::from_millis(200));
        }
    };
    reads(0.0);
    assert!(said().is_empty(), "too early: {:?}", said());
    reads(1.0);
    assert!(begun.elapsed() >= Duration::from_secs(60), "too early");
    append(&file, "\n");
    reads(0.0);
    let said = said();
    assert_eq!(said.len(), 1, "once: {said:?}");
    assert!(said[0].contains("WARN"), "{}", said[0]);
    assert!(said[0].contains("export.csv (3 bytes)"), "{}", said[0]);
}

#[test]
fn a_running_engine_names_a_file_with_an_open_last_line() {
    a_running_engine_says_it("file");
}

#[test]
fn a_running_engine_names_a_syslog_spool_with_an_open_last_line() {
    a_running_engine_says_it("syslog_spool");
}
