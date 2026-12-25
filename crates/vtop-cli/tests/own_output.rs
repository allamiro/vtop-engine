//! An engine whose archive, ledger and work directory lie below a directory
//! that it reads.
//!
//! It took its own objects and manifests for sources. Each one that it archived
//! wrote more of them, so it did not stop before the disk was full, and with
//! `delete_after_commit` it deleted its own archive. Every source that reads
//! files is tried through the real binary: what counts is what is on the disk.
#![cfg(unix)]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;

const SAID: &str = "source pattern matches files that this engine writes itself";

fn config(root: &Path, kind: &str, extra: &str, bucket: &str) -> PathBuf {
    let at = root.join("data");
    let at = at.display();
    let config = root.join("config.yaml");
    std::fs::write(
        &config,
        format!(
            r#"engine:
  name: own-output
  state_store: 'sqlite://{at}/state.db'
  work_dir: '{at}/work'
batching: {{max_batch_age_seconds: 1, idle_poll_interval_ms: 100}}
compression: {{type: none}}
checksum: {{algorithm: sha256}}
sources:
  {kind}:
    enabled: true
{extra}    paths: ['{at}/**/*']
upload:
  backend: localfs
  bucket: '{bucket}'
  local_path: '{at}/archive'
partitioning: {{}}
"#
        ),
    )
    .unwrap();
    config
}

/// `process-once`, and what it printed.
fn pass(config: &Path, kind: &str) -> String {
    let source = if kind == "syslog_spool" {
        "syslog"
    } else {
        kind
    };
    let mut command = Command::new(env!("CARGO_BIN_EXE_vtopctl"));
    command.args(["process-once", "--source", source, "--config"]);
    command.arg(config);
    for (name, _) in std::env::vars() {
        if name.starts_with("OTEL_") || name.starts_with("VTOP_") || name == "RUST_LOG" {
            command.env_remove(name);
        }
    }
    let out = command.output().unwrap();
    let text = String::from_utf8_lossy(&[out.stdout, out.stderr].concat()).into_owned();
    assert!(out.status.success(), "{text}");
    text
}

/// Every file below `dir`.
fn files(dir: &Path) -> BTreeSet<PathBuf> {
    let mut found = BTreeSet::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(&path));
        } else {
            found.insert(path);
        }
    }
    found
}

fn the_engine_leaves_its_own_files_alone(kind: &str, extra: &str, bucket: &str) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let app = root.join("data/app");
    std::fs::create_dir_all(&app).unwrap();
    std::fs::write(app.join("a.log"), "2026-12-25T00:00:00Z a line\n").unwrap();
    // The application's file beside the archive is a source like any other.
    let beside = root.join("data/archive/beside.log");
    std::fs::create_dir_all(beside.parent().unwrap()).unwrap();
    std::fs::write(&beside, "2026-12-25T00:00:01Z another\n").unwrap();
    let config = config(root, kind, extra, bucket);

    let archive = || {
        let mut archive = files(&root.join("data/archive"));
        archive.remove(&beside);
        archive
    };
    pass(&config, kind);
    let first = archive();
    let manifests = |files: &BTreeSet<PathBuf>| {
        let names = files.iter().filter_map(|path| path.to_str());
        names
            .filter(|name| name.ends_with(".manifest.json"))
            .count()
    };
    assert_eq!(manifests(&first), 2, "{first:?}");

    for _ in 0..2 {
        let said = pass(&config, kind);
        assert_eq!(archive(), first, "{said}");
        let lines: Vec<&str> = said.lines().filter(|line| line.contains(SAID)).collect();
        assert_eq!(lines.len(), 1, "{said}");
        assert!(lines[0].contains("WARN"), "{}", lines[0]);
    }

    std::fs::write(app.join("b.log"), "2026-12-25T00:00:02Z later\n").unwrap();
    pass(&config, kind);
    let last = archive();
    assert!(last.is_superset(&first), "it removed something of its own");
    assert_eq!(manifests(&last), 3, "{last:?}");
}

#[test]
fn a_file_source_leaves_the_engines_own_files_alone() {
    the_engine_leaves_its_own_files_alone("file", "", "telemetry-data");
}

#[test]
fn a_whole_file_source_leaves_the_engines_own_files_alone() {
    the_engine_leaves_its_own_files_alone("file", "    whole_file: true\n", "telemetry-data");
}

/// A bucket for each format, so the engine cannot know their names at its
/// start.
#[test]
fn a_syslog_spool_source_leaves_the_engines_own_files_alone() {
    the_engine_leaves_its_own_files_alone("syslog_spool", "", "telemetry-{format}");
}

#[test]
fn a_source_that_deletes_leaves_the_engines_own_files_alone() {
    let extra = "    delete_after_commit: true\n    delete_quiet_seconds: 0\n    \
                 delete_without_open_check: true\n";
    the_engine_leaves_its_own_files_alone("file", extra, "telemetry-data");
}
