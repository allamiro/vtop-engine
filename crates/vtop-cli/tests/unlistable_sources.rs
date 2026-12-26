//! A source the engine cannot list is not archived, and that has to show.
//!
//! A read that fails counts in `vtop_source_read_errors_total` and logs its
//! path. A file or directory the engine could not even look up was left out
//! without a line, and a Kafka cluster nobody could reach counted nothing,
//! up to v0.12.11 (#727). Every source type is tried here with every way it
//! can go wrong, through the real binary, because what counts is what an
//! operator sees.
#![cfg(unix)]

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// A directory whose mode is given back, so that the test's own directory can
/// be removed.
struct Locked(PathBuf);

impl Locked {
    fn new(path: PathBuf, mode: u32) -> Self {
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        Self(path)
    }
}

impl Drop for Locked {
    fn drop(&mut self) {
        let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
    }
}

/// How a path on a disk can fail to be listed.
#[derive(Clone, Copy, Debug)]
enum Fault {
    /// `*` below a directory that cannot be read: the pattern's item is an
    /// error.
    DirectoryNotReadable,
    /// The directory lists its names and does not let anybody look them up:
    /// the item is there and its metadata is not.
    FileNotLookedUp,
    /// The file is named without a wildcard below a directory that cannot be
    /// searched: the pattern yields neither an item nor an error.
    NamedFileNotLookedUp,
    /// The same behind a wildcard: other directories have the file.
    NamedFileBehindWildcard,
    /// A wildcard matches a link to a directory below a closed one: the
    /// pattern takes it for no directory.
    LinkToBelowClosedDirectory,
}

const FAULTS: [Fault; 5] = [
    Fault::DirectoryNotReadable,
    Fault::FileNotLookedUp,
    Fault::NamedFileNotLookedUp,
    Fault::NamedFileBehindWildcard,
    Fault::LinkToBelowClosedDirectory,
];

/// A readable file `good/a.log`, and one below `closed` that has the fault.
/// The patterns that match both, and the text a log line has to name.
fn tree(root: &Path, fault: Fault) -> (Locked, Vec<String>, String) {
    for (name, line) in [
        ("good", "a line that can be read"),
        ("closed", "one nobody sees"),
    ] {
        std::fs::create_dir(root.join(name)).unwrap();
        std::fs::write(root.join(name).join("a.log"), format!("{line}\n")).unwrap();
    }
    std::fs::create_dir_all(root.join("closed/app")).unwrap();
    std::fs::write(root.join("closed/app/b.log"), "nor this\n").unwrap();
    std::fs::create_dir(root.join("links")).unwrap();
    std::os::unix::fs::symlink(root.join("closed/app"), root.join("links/app")).unwrap();
    let at = root.display();
    let good = format!("{at}/good/*.log");
    let (mode, bad) = match fault {
        Fault::DirectoryNotReadable => (0o000, format!("{at}/closed/*.log")),
        Fault::FileNotLookedUp => (0o444, format!("{at}/closed/*.log")),
        Fault::NamedFileNotLookedUp => (0o000, format!("{at}/closed/a.log")),
        Fault::NamedFileBehindWildcard => (0o000, format!("{at}/clos*/a.log")),
        Fault::LinkToBelowClosedDirectory => (0o000, format!("{at}/links/*/*.log")),
    };
    let closed = root.join("closed");
    let named = match fault {
        Fault::LinkToBelowClosedDirectory => root.join("links/app"),
        _ => closed.clone(),
    };
    let named = named.display().to_string();
    (Locked::new(closed, mode), vec![good, bad], named)
}

/// Root reads everything, so there is no fault to see.
fn permissions_apply(root: &Path) -> bool {
    let probe = root.join("probe");
    std::fs::create_dir(&probe).unwrap();
    let probe = Locked::new(probe, 0o000);
    std::fs::read_dir(&probe.0).is_err()
}

fn config(root: &Path, sources: &str) -> PathBuf {
    let at = root.display();
    let config = root.join("config.yaml");
    std::fs::write(
        &config,
        format!(
            r#"engine:
  name: unlistable-sources
  state_store: 'sqlite://{at}/state.db'
  work_dir: '{at}/work'
batching: {{max_batch_age_seconds: 1, idle_poll_interval_ms: 100}}
compression: {{type: none}}
checksum: {{algorithm: sha256}}
sources:
{sources}upload:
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

fn on_disk(kind: &str, extra: &str, paths: &[String]) -> String {
    let paths: String = paths.iter().map(|p| format!("      - '{p}'\n")).collect();
    format!("  {kind}:\n    enabled: true\n{extra}    paths:\n{paths}")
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

    fn get(&self, path: &str) -> Option<String> {
        let mut stream = TcpStream::connect_timeout(&self.endpoint, Duration::from_secs(1)).ok()?;
        stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
        write!(
            stream,
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        )
        .ok()?;
        let mut answer = String::new();
        stream.read_to_string(&mut answer).ok()?;
        Some(answer)
    }

    /// The sum of the series of `metric` whose labels hold `label`.
    fn sum(&self, metric: &str, label: &str) -> f64 {
        self.get("/metrics")
            .unwrap_or_default()
            .lines()
            .filter(|l| l.starts_with(&format!("{metric}{{")) && l.contains(label))
            .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
            .sum()
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn wait(&self, limit: Duration, done: impl Fn(&Self) -> bool) -> bool {
        let until = Instant::now() + limit;
        while Instant::now() < until {
            if done(self) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        false
    }

    /// What does not show of a source of type `kind` that cannot be listed:
    /// the count, and a WARN or ERROR line that holds `named`.
    fn silent_about(&self, kind: &str, named: &str, limit: Duration) -> Vec<String> {
        let label = format!("source_type=\"{kind}\"");
        let counted = |e: &Self| e.sum("vtop_source_read_errors_total", &label) > 0.0;
        let logged = |e: &Self| {
            e.log()
                .lines()
                .any(|l| (l.contains("WARN") || l.contains("ERROR")) && l.contains(named))
        };
        self.wait(limit, |e| counted(e) && logged(e));
        let mut silent = Vec::new();
        if !counted(self) {
            silent.push("vtop_source_read_errors_total did not rise".to_owned());
        }
        if !logged(self) {
            silent.push(format!("no WARN or ERROR line names {named}"));
        }
        silent
    }
}

/// Try every fault on one source type of the disk; the report names each that
/// stays silent.
fn every_fault_shows(kind: &str, extra: &str) {
    let mut silent = Vec::new();
    for fault in FAULTS {
        let dir = tempfile::tempdir().unwrap();
        if !permissions_apply(dir.path()) {
            eprintln!("skipped: this user can read a directory with mode 000");
            return;
        }
        let (_locked, paths, named) = tree(dir.path(), fault);
        let config = config(dir.path(), &on_disk(kind, extra, &paths));

        let engine = Engine::start(dir.path(), &config);
        // The engine is past its first passes, and one bad path does not
        // stop the others.
        assert!(
            engine.wait(Duration::from_secs(60), |e| {
                e.sum("vtop_commits_total", "tenant") >= 1.0
            }),
            "{kind}, {fault:?}: the file that can be read was not archived\n{}",
            engine.log()
        );
        let found = engine.silent_about(kind, &named, Duration::from_secs(5));
        if found.is_empty() {
            // It is tried again on every pass, and said once a minute.
            let label = format!("source_type=\"{kind}\"");
            assert!(
                engine.wait(Duration::from_secs(30), |e| {
                    e.sum("vtop_source_read_errors_total", &label) >= 5.0
                }),
                "{kind}, {fault:?}: it is not tried on every pass"
            );
            let log = engine.log();
            let said = log
                .lines()
                .filter(|l| l.contains("source read failed") && l.contains(&named));
            assert_eq!(said.count(), 1, "{kind}, {fault:?}:\n{log}");
        }
        for what in found {
            silent.push(format!("run, {fault:?}: {what}"));
        }
        drop(engine);

        // A drain repeats this command until it says that nothing is left.
        let source = if kind == "syslog_spool" {
            "syslog"
        } else {
            kind
        };
        let out = vtopctl(&config, &["process-once", "--source", source])
            .output()
            .unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.status.success(), "{kind}, {fault:?}: {text}");
        if !text.contains("source(s) could not be read") {
            silent.push(format!(
                "process-once, {fault:?}: says: {}",
                String::from_utf8_lossy(&out.stdout).trim()
            ));
        }
    }
    assert!(
        silent.is_empty(),
        "{kind} is silent:\n{}",
        silent.join("\n")
    );
}

#[test]
fn a_file_source_says_what_it_could_not_list() {
    every_fault_shows("file", "");
}

#[test]
fn a_whole_file_source_says_what_it_could_not_list() {
    every_fault_shows("file", "    whole_file: true\n");
}

#[test]
fn a_syslog_spool_source_says_what_it_could_not_list() {
    every_fault_shows("syslog_spool", "");
}

/// Nobody listens on the broker's port, so the topics cannot be listed.
#[cfg(feature = "kafka")]
#[test]
fn a_kafka_source_counts_a_cluster_it_cannot_reach() {
    let dir = tempfile::tempdir().unwrap();
    let broker = TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .unwrap();
    let config = config(
        dir.path(),
        &format!("  kafka:\n    enabled: true\n    bootstrap_servers: ['{broker}']\n"),
    );
    let engine = Engine::start(dir.path(), &config);
    // One listing gives up after 10 s.
    let silent = engine.silent_about("kafka", "process cycle error", Duration::from_secs(45));
    assert!(
        silent.is_empty(),
        "kafka is silent:\n{}\n/readyz says: {}\n{}",
        silent.join("\n"),
        engine.get("/readyz").unwrap_or_default(),
        engine.log()
    );
}
