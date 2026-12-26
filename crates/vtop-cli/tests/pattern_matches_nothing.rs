//! A pattern that matches no file has to show.
//!
//! After a reboot without the log disk, with a renamed directory or with a
//! misspelled path, the engine runs, finds nothing and archives nothing. Up to
//! v0.12.x no line and no metric said so. Every source that reads files is
//! tried through the real binary, because what counts is what an operator sees.
#![cfg(unix)]

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const NEVER: &str = "source pattern matches no file";
const AGAIN: &str = "source pattern is not empty any more";

/// A source section with two patterns: `there/*.log` and `mount/app/*.log`.
fn config(root: &Path, kind: &str, extra: &str) -> PathBuf {
    let at = root.display();
    let config = root.join("config.yaml");
    std::fs::write(
        &config,
        format!(
            r#"engine:
  name: pattern-matches-nothing
  state_store: 'sqlite://{at}/state.db'
  work_dir: '{at}/work'
batching: {{max_batch_age_seconds: 1, idle_poll_interval_ms: 100}}
compression: {{type: none}}
checksum: {{algorithm: sha256}}
sources:
  {kind}:
    enabled: true
{extra}    paths:
      - '{at}/there/*.log'
      - '{at}/mount/app/*.log'
upload:
  backend: localfs
  bucket: telemetry-data
  local_path: '{at}/store'
partitioning: {{}}
"#
        ),
    )
    .unwrap();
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

/// `vtopctl run` with its metrics endpoint. Killed when dropped.
struct Engine {
    child: Child,
    endpoint: SocketAddr,
    log: PathBuf,
}

impl Drop for Engine {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Engine {
    fn start(root: &Path, config: &Path) -> Self {
        let endpoint = TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .unwrap();
        let log = root.join("engine.log");
        let out = std::fs::File::create(&log).unwrap();
        let child = vtopctl(config, &["run"])
            .env("VTOP_METRICS_ADDR", endpoint.to_string())
            .stdin(Stdio::null())
            .stdout(out.try_clone().unwrap())
            .stderr(out)
            .spawn()
            .unwrap();
        Self {
            child,
            endpoint,
            log,
        }
    }

    /// The value of the one series of `metric` for `kind`.
    fn gauge(&self, metric: &str, kind: &str) -> Option<f64> {
        let mut stream = TcpStream::connect_timeout(&self.endpoint, Duration::from_secs(1)).ok()?;
        stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
        let request = "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        stream.write_all(request.as_bytes()).ok()?;
        let mut answer = String::new();
        stream.read_to_string(&mut answer).ok()?;
        let series = format!("{metric}{{source_type=\"{kind}\"}} ");
        let line = answer.lines().find_map(|l| l.strip_prefix(&series))?;
        line.parse().ok()
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Wait until the gauges read `files` and `empty`.
    fn reads(&self, kind: &str, files: f64, empty: f64) {
        let until = Instant::now() + Duration::from_secs(60);
        loop {
            let now = (
                self.gauge("vtop_source_files_matched", kind),
                self.gauge("vtop_source_patterns_empty", kind),
            );
            if now == (Some(files), Some(empty)) {
                return;
            }
            assert!(
                Instant::now() < until,
                "{kind}: files and empty patterns are {now:?}, not {files} and {empty}\n{}",
                self.log()
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// The lines that hold `what`, once there is one.
    fn said(&self, what: &str) -> Vec<String> {
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            let log = self.log();
            let said: Vec<String> = log
                .lines()
                .filter(|l| l.contains(what))
                .map(str::to_owned)
                .collect();
            if !said.is_empty() || Instant::now() > until {
                return said;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

fn an_empty_pattern_shows(kind: &str, extra: &str) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir(root.join("there")).unwrap();
    std::fs::write(root.join("there/a.log"), "a line\n").unwrap();
    // The mount point is there, and nothing is mounted.
    std::fs::create_dir(root.join("mount")).unwrap();
    let config = config(root, kind, extra);

    let source = if kind == "syslog_spool" {
        "syslog"
    } else {
        kind
    };
    let out = vtopctl(&config, &["process-once", "--source", source])
        .output()
        .unwrap();
    let text = [out.stdout.as_slice(), &out.stderr].concat();
    let text = String::from_utf8_lossy(&text);
    assert!(out.status.success(), "{text}");
    assert!(
        text.lines()
            .any(|l| l.contains(NEVER) && l.contains("mount/app/*.log")),
        "process-once says nothing: {text}"
    );

    let engine = Engine::start(root, &config);
    engine.reads(kind, 1.0, 1.0);
    let said = engine.said(NEVER);
    assert_eq!(said.len(), 1, "once, not on every pass: {said:?}");
    assert!(said[0].contains("mount/app/*.log"), "{}", said[0]);
    assert!(said[0].contains("WARN"), "{}", said[0]);

    // The disk comes back.
    std::fs::create_dir(root.join("mount/app")).unwrap();
    std::fs::write(root.join("mount/app/b.log"), "another\n").unwrap();
    engine.reads(kind, 2.0, 0.0);
    assert_eq!(engine.said(AGAIN).len(), 1);

    // And goes away. The line waits a minute, the gauge does not.
    std::fs::rename(root.join("mount/app"), root.join("gone")).unwrap();
    engine.reads(kind, 1.0, 1.0);
}

#[test]
fn a_file_source_says_which_pattern_matches_nothing() {
    an_empty_pattern_shows("file", "");
}

#[test]
fn a_whole_file_source_says_which_pattern_matches_nothing() {
    an_empty_pattern_shows("file", "    whole_file: true\n");
}

#[test]
fn a_syslog_spool_source_says_which_pattern_matches_nothing() {
    an_empty_pattern_shows("syslog_spool", "");
}

/// With `delete_after_commit` a directory without a file is what the engine
/// itself leaves behind. One that is gone is not.
#[test]
fn a_source_that_deletes_names_only_a_directory_that_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir(root.join("there")).unwrap();
    let config = config(root, "file", "    delete_after_commit: true\n");
    let engine = Engine::start(root, &config);
    engine.reads("file", 0.0, 1.0);
    let said = engine.said(NEVER);
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("mount/app/*.log"), "{}", said[0]);
}
