//! #736: one `vtopctl process-once` takes in the whole backlog that is there
//! when it starts, also when that is more files than one read pass takes in.
//!
//! A nightly job that ran it once would otherwise archive one pass's worth a
//! night, fall further behind with every larger night, and exit 0. Each test
//! runs over files and over syslog spools.

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

/// More files than the 4,096 one pass takes in.
const FILES: usize = 5_000;

/// The sources that read files: `--source`, and the key under `sources`.
const SOURCES: [(&str, &str); 2] = [("file", "file"), ("syslog", "syslog_spool")];

/// [`FILES`] files of one line, and a config that reads them as `source`.
fn tree(root: &Path, source: &str) -> PathBuf {
    std::fs::create_dir(root.join("src")).unwrap();
    for n in 0..FILES {
        std::fs::write(root.join(format!("src/f{n:05}.log")), format!("l{n}\n")).unwrap();
    }
    config(root, source)
}

/// A config that reads `src/*.log` as `source`, at most 100,000 bytes of each
/// in a run.
fn config(root: &Path, source: &str) -> PathBuf {
    let config = root.join("config.yaml");
    // Single-quoted YAML: a path is taken as it is.
    let at = root.display();
    std::fs::write(
        &config,
        format!(
            r#"engine:
  name: process-once-backlog
  state_store: 'sqlite://{at}/state.db'
  work_dir: '{at}/work'
batching: {{max_bytes: 100000}}
compression: {{type: none}}
checksum: {{algorithm: sha256}}
sources:
  {source}:
    enabled: true
    paths: ['{at}/src/*.log']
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
        if name.starts_with("OTEL_") || name == "RUST_LOG" || name == "VTOP_LOG_FORMAT" {
            command.env_remove(name);
        }
    }
    command
}

/// What a command that exits 0 wrote to stdout and to stderr.
fn run(config: &Path, args: &[&str]) -> (String, String) {
    let Output {
        status,
        stdout,
        stderr,
    } = vtopctl(config, args).output().unwrap();
    let (stdout, stderr) = (
        String::from_utf8(stdout).unwrap(),
        String::from_utf8(stderr).unwrap(),
    );
    assert!(status.success(), "{status}\n{stderr}");
    (stdout, stderr)
}

/// How many batches the ledger holds as committed, and of how many files.
fn committed(config: &Path) -> (usize, usize) {
    let (stdout, _) = run(config, &["--json", "list-batches"]);
    let rows: Vec<serde_json::Value> = serde_json::from_str(&stdout).unwrap();
    let names: Vec<&str> = rows
        .iter()
        .filter(|row| row["state"] == "source_committed")
        .map(|row| row["source_name"].as_str().unwrap())
        .collect();
    (names.len(), names.iter().collect::<BTreeSet<_>>().len())
}

/// Over two passes `--json` prints one array with the batches of both, and a
/// file that cannot be read is counted once.
#[test]
fn one_run_archives_more_files_than_one_pass_takes_in() {
    for (source, key) in SOURCES {
        let dir = tempfile::tempdir().unwrap();
        let config = tree(dir.path(), key);
        // One record longer than `max_bytes`: refused on every pass.
        let long = format!("{}\n", "x".repeat(200_000));
        std::fs::write(dir.path().join("src/long.log"), long).unwrap();

        let once = ["--json", "process-once", "--source", source];
        let (stdout, stderr) = run(&config, &once);
        let batches: Vec<serde_json::Value> = serde_json::from_str(&stdout).unwrap();
        let done = batches.iter().filter(|b| b["committed"] == true).count();
        assert_eq!(
            (batches.len(), done),
            (FILES, FILES),
            "(batches, committed)"
        );
        assert_eq!(committed(&config), (FILES, FILES), "(batches, files)");
        assert!(
            stderr.contains("\n1 source(s) could not be read"),
            "the file too long to read, once"
        );
        assert!(
            !stderr.contains("left for the next run"),
            "nothing was left for another run"
        );
    }
}

/// Stopped between two passes, it ends as it always has, by the signal. What
/// it committed stays committed, its log says how many files were still to be
/// read, and the next run archives those, each once.
#[cfg(unix)]
#[test]
fn a_run_stopped_between_two_passes_is_finished_by_the_next() {
    use std::io::{BufRead, BufReader};
    use std::os::unix::process::ExitStatusExt;

    for (source, key) in SOURCES {
        let dir = tempfile::tempdir().unwrap();
        let config = tree(dir.path(), key);
        let once = ["process-once", "--source", source];
        let mut child = vtopctl(&config, &once)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut log = BufReader::new(child.stderr.take().unwrap()).lines();
        let said = log
            .by_ref()
            .map(Result::unwrap)
            .find(|line| line.contains("going on with the next pass"))
            .expect("the run ended without a second pass");
        assert!(said.contains("904 source(s)"), "{said}");
        let pid = child.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status();
        assert!(sent.unwrap().success());
        // Read on, so a full pipe cannot hold it.
        log.for_each(drop);
        assert_eq!(child.wait().unwrap().signal(), Some(15), "ended by SIGTERM");

        let (batches, files) = committed(&config);
        assert_eq!(batches, files, "no file twice");
        assert!((4_096..FILES).contains(&files), "{files} files committed");
        run(&config, &once);
        assert_eq!(committed(&config), (FILES, FILES), "(batches, files)");
    }
}

/// One run reads `max_bytes` of a file. A run that leaves the rest does not
/// look like the end of a drain: it says so after its batches, or on stderr
/// with `--json`, and the line that ends a drain comes when all is archived.
#[test]
fn a_run_says_that_a_source_holds_more_than_it_read() {
    for (source, key) in SOURCES {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("src")).unwrap();
        // 250,000 bytes: three runs. The other ends in a line still being
        // written, which is nothing to run again for.
        let line = format!("{}\n", "x".repeat(99));
        std::fs::write(dir.path().join("src/large.log"), line.repeat(2_500)).unwrap();
        std::fs::write(dir.path().join("src/small.log"), "whole\nhal").unwrap();
        let config = config(dir.path(), key);
        let once = ["process-once", "--source", source];
        let more = "1 source(s) hold more than one run reads of each";

        let (stdout, _) = run(&config, &once);
        assert!(stdout.contains(&format!("\n{more}")), "{stdout}");
        assert!(!stdout.contains("no records available"), "{stdout}");
        assert_eq!(committed(&config), (2, 2), "(batches, files)");

        let (stdout, stderr) = run(&config, &["--json", once[0], once[1], once[2]]);
        let batches: Vec<serde_json::Value> = serde_json::from_str(&stdout).unwrap();
        assert_eq!(batches.len(), 1);
        assert!(stderr.contains(&format!("\n{more}")), "{stderr}");
        let event = "\"sources_read_in_part\":1";
        assert!(stderr.contains(event), "{stderr}");

        let (stdout, _) = run(&config, &once);
        assert!(!stdout.contains("source(s) hold more"), "{stdout}");
        assert_eq!(committed(&config), (4, 2), "(batches, files)");
        let (stdout, _) = run(&config, &once);
        assert!(stdout.starts_with("no records available"), "{stdout}");
    }
}

/// A whole file is archived as one record, or refused when it is over
/// `max_bytes`: it is never read in part, and a run does not say so.
#[test]
fn a_whole_file_is_never_said_to_be_read_in_part() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("src")).unwrap();
    std::fs::write(dir.path().join("src/fits.log"), "x\n".repeat(50_000)).unwrap();
    std::fs::write(dir.path().join("src/large.log"), "x\n".repeat(50_001)).unwrap();
    let config = config(dir.path(), "file");
    let lines = std::fs::read_to_string(&config).unwrap();
    let whole = lines.replace("enabled: true\n", "enabled: true\n    whole_file: true\n");
    assert_ne!(lines, whole);
    std::fs::write(&config, whole).unwrap();

    let (stdout, _) = run(&config, &["process-once", "--source", "file"]);
    assert_eq!(committed(&config), (1, 1), "(batches, files)");
    assert!(
        stdout.contains("\n1 source(s) could not be read"),
        "{stdout}"
    );
    assert!(!stdout.contains("source(s) hold more"), "{stdout}");
}
