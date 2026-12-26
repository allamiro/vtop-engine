//! #736: one read pass reads every file of a tree that has more files than
//! the process may have open.
//!
//! A pass used to keep a descriptor open on each file it read until its last
//! read was done. Over more files than the open-files limit the rest of the
//! pass failed with "Too many open files", and `process-once` still exited 0
//! with most of the tree unread. It showed on a new backlog and on the first
//! pass after a restart, which opens every archived file.
//!
//! The real `vtopctl` runs here, under the 256 a macOS shell starts with; the
//! adapter's own tests count what a pass keeps open.
#![cfg(unix)]

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::path::Path;
use std::process::{Command, Output};

/// The open-files limit the child runs under.
const LIMIT: usize = 256;
/// More files than that, and well under the 4,096 one pass takes in.
const FILES: usize = 3 * LIMIT;

/// `vtopctl process-once` over the tree, with no more than [`LIMIT`] files
/// open: the shell sets the limit, then becomes `vtopctl`.
fn process_once(config: &Path) -> Output {
    let mut command = Command::new("sh");
    command
        .args(["-c", &format!("ulimit -n {LIMIT} && exec \"$@\""), "sh"])
        .arg(tested_binary(env!("CARGO_BIN_EXE_vtopctl")))
        .args(["process-once", "--source", "file", "--config"])
        .arg(config);
    for (name, _) in std::env::vars() {
        if name.starts_with("OTEL_") || name == "RUST_LOG" || name == "VTOP_LOG_FORMAT" {
            command.env_remove(name);
        }
    }
    command.output().unwrap()
}

/// What one run did: how many batches it committed, and how many files it
/// could not read, with the first reason.
fn outcome(out: &Output) -> (usize, usize, String) {
    let (stdout, log) = (
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    assert!(out.status.success(), "{stdout}\n{log}");
    let mut failed = log.lines().filter(|l| l.contains("source read failed"));
    let first = failed.next().unwrap_or_default().to_owned();
    (
        stdout.matches("committed=true").count(),
        usize::from(!first.is_empty()) + failed.count(),
        first,
    )
}

#[test]
fn a_tree_with_more_files_than_the_open_files_limit_is_archived_in_one_pass() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir(root.join("src")).unwrap();
    for n in 0..FILES {
        std::fs::write(
            root.join("src").join(format!("f{n:04}.log")),
            format!("l{n}\n"),
        )
        .unwrap();
    }
    let config = root.join("config.yaml");
    let at = root.display();
    std::fs::write(
        &config,
        format!(
            r#"engine:
  name: open-files
  state_store: "sqlite://{at}/state.db"
  work_dir: "{at}/work"
batching: {{}}
compression: {{type: none}}
checksum: {{algorithm: sha256}}
sources:
  file:
    enabled: true
    paths: ["{at}/src/*.log"]
upload:
  backend: localfs
  bucket: telemetry-data
  local_path: "{at}/store"
partitioning: {{}}
"#
        ),
    )
    .unwrap();

    let (committed, failed, first) = outcome(&process_once(&config));
    assert_eq!(
        (committed, failed),
        (FILES, 0),
        "(files archived, files not read) by one run over {FILES} new files, limit {LIMIT}: {first}"
    );

    // A second process: every file is archived, and every file is opened.
    let out = process_once(&config);
    let (committed, failed, first) = outcome(&out);
    assert_eq!(
        (committed, failed),
        (0, 0),
        "(files archived, files not read) by a restart over the {FILES} archived files, limit \
         {LIMIT}: {first}"
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.starts_with("no records available"), "{stdout}");
}
