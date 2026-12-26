//! A range that failed earlier and that one read cannot rebuild (#626).
//!
//! Such a range is sealed at its recorded end and only there, so it names the
//! object the failed attempt may have stored. `process-once` made one read of
//! it, dropped the part it had at exit, and printed `no records available`;
//! every run after it did the same, and the range was never archived (#736).

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const DRAINED: &str = "no records available";

/// A config whose store is `store` under `root`.
fn config(root: &Path, store: &str, batching: &str) -> PathBuf {
    let config = root.join("config.yaml");
    // Single-quoted YAML: a path is taken as it is.
    let at = root.display();
    std::fs::write(
        &config,
        format!(
            r#"engine:
  name: process-once-rebuild
  state_store: 'sqlite://{at}/state.db'
  work_dir: '{at}/work'
batching: {{{batching}}}
compression: {{type: none}}
checksum: {{algorithm: sha256}}
sources:
  file:
    enabled: true
    paths: ['{at}/src/*.log']
upload:
  backend: localfs
  bucket: telemetry-data
  local_path: '{at}/{store}'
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
        if name.starts_with("OTEL_") || name == "RUST_LOG" || name == "VTOP_LOG_FORMAT" {
            command.env_remove(name);
        }
    }
    command
}

/// What one run that exits 0 printed.
fn process_once(config: &Path) -> String {
    let Output {
        status,
        stdout,
        stderr,
    } = vtopctl(config, &["process-once", "--source", "file"])
        .output()
        .unwrap();
    let stdout = String::from_utf8(stdout).unwrap();
    assert!(
        status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&stderr)
    );
    stdout
}

/// The first run archives the range and does not say it is drained; the
/// second finds nothing and does.
fn is_archived_by_one_run(config: &Path, records: usize) {
    let first = process_once(config);
    assert!(!first.contains(DRAINED), "{first}");
    assert!(
        first.contains(&format!("committed=true  records={records}")),
        "the range as it was first cut: {first}"
    );
    let second = process_once(config);
    assert!(second.starts_with(DRAINED), "{second}");
}

/// A tree with one file, and a file where the store `broken` would be, so
/// every write to it fails.
fn tree(root: &Path, lines: usize) {
    std::fs::create_dir(root.join("src")).unwrap();
    std::fs::write(root.join("broken"), "not a directory").unwrap();
    let text: String = (0..lines).map(|n| format!("line {n:04}\n")).collect();
    std::fs::write(root.join("src/a.log"), text).unwrap();
}

/// The limits were lowered after the range failed: two reads reach its end.
#[test]
fn a_range_cut_under_higher_limits_is_archived_by_one_run() {
    let dir = tempfile::tempdir().unwrap();
    tree(dir.path(), 20);
    let failed = process_once(&config(dir.path(), "broken", "max_records: 20"));
    assert!(failed.contains("committed=false  records=20"), "{failed}");
    is_archived_by_one_run(&config(dir.path(), "store", "max_records: 10"), 20);
}

/// `run` filled the range from two reads. A read counts each line's newline
/// and a batch does not, so under the same limits eleven lines of 9 bytes fit
/// one batch of 100 bytes but not one read. It is killed after the batch failed.
#[test]
fn a_range_run_filled_from_several_reads_is_archived_by_one_run() {
    use std::io::{BufRead, BufReader};

    let dir = tempfile::tempdir().unwrap();
    tree(dir.path(), 11);
    let batching = "max_records: 11, max_bytes: 100, max_batch_age_seconds: 3600, \
                    idle_poll_interval_ms: 20";
    let mut child = vtopctl(&config(dir.path(), "broken", batching), &["run"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut log = BufReader::new(child.stderr.take().unwrap()).lines();
    log.by_ref()
        .map(Result::unwrap)
        .find(|line| line.contains("its range was handed back"))
        .expect("`run` ended without a failed batch");
    child.kill().unwrap();
    child.wait().unwrap();

    is_archived_by_one_run(&config(dir.path(), "store", batching), 11);
}

/// A range that cannot be rebuilt under the limits now set: a line in it is
/// longer than one read may be. The run ends, archives no part of it, and says
/// so instead of the line that ends a drain. Under the old limits the range is
/// archived whole.
#[test]
fn a_range_that_cannot_be_read_to_its_end_is_named_and_not_archived_in_part() {
    let dir = tempfile::tempdir().unwrap();
    tree(dir.path(), 20);
    let file = dir.path().join("src/a.log");
    let long = std::fs::read_to_string(&file)
        .unwrap()
        .replace("line 0014", &"x".repeat(200));
    std::fs::write(&file, long).unwrap();
    let failed = process_once(&config(dir.path(), "broken", "max_records: 20"));
    assert!(failed.contains("committed=false  records=20"), "{failed}");

    let lowered = config(dir.path(), "store", "max_records: 20, max_bytes: 100");
    for run in ["the first run", "the next one"] {
        let out = process_once(&lowered);
        assert!(!out.contains(DRAINED), "{run}: {out}");
        assert!(!out.contains("committed="), "no part of it, {run}: {out}");
        for note in [
            "1 range(s) that failed earlier were read again only in part",
            "set the limit back to what it was when the range failed",
            "1 source(s) could not be read",
        ] {
            assert!(out.contains(note), "{run}: {note}: {out}");
        }
    }
    is_archived_by_one_run(&config(dir.path(), "store", "max_records: 20"), 20);
}
