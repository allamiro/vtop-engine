//! What `vtopctl process-once` prints when a source could not be read.
//!
//! A drain repeats the command until it prints `no records available`. It
//! used to print that line whenever a pass produced no batch, also when files
//! could not be read, so the drain ended with those files unarchived (#736). It
//! did so too with open batches of another engine name.

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::path::Path;
use std::process::{Command, Output};

#[cfg(unix)]
use vtop_state::StateStore;

const DRAINED: &str = "no records available";
const NOT_READ: &str = "1 source(s) could not be read";

/// A tree with one file the pass can archive and one it cannot read: a record
/// longer than `max_bytes` is refused on every pass.
fn tree(root: &Path) -> std::path::PathBuf {
    std::fs::create_dir(root.join("src")).unwrap();
    std::fs::write(root.join("src/a.log"), "short\n").unwrap();
    std::fs::write(
        root.join("src/b.log"),
        format!("{}\nshort\n", "x".repeat(200)),
    )
    .unwrap();
    let config = root.join("config.yaml");
    // Single-quoted YAML: a path is taken as it is.
    let at = root.display();
    std::fs::write(
        &config,
        format!(
            r#"engine:
  name: process-once-messages
  state_store: 'sqlite://{at}/state.db'
  work_dir: '{at}/work'
batching: {{max_bytes: 100}}
compression: {{type: none}}
checksum: {{algorithm: sha256}}
sources:
  file:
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

/// One run: it exits 0, and what it wrote to stdout and to stderr.
fn process_once(config: &Path, global: &[&str]) -> (String, String) {
    let mut command = Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")));
    command
        .args(global)
        .args(["process-once", "--source", "file", "--config"])
        .arg(config);
    for (name, _) in std::env::vars() {
        if name.starts_with("OTEL_") || name == "RUST_LOG" || name == "VTOP_LOG_FORMAT" {
            command.env_remove(name);
        }
    }
    let Output {
        status,
        stdout,
        stderr,
    } = command.output().unwrap();
    let (stdout, stderr) = (
        String::from_utf8(stdout).unwrap(),
        String::from_utf8(stderr).unwrap(),
    );
    assert!(status.success(), "{stdout}\n{stderr}");
    (stdout, stderr)
}

#[test]
fn no_records_available_is_printed_only_when_every_source_was_read() {
    let dir = tempfile::tempdir().unwrap();
    let config = tree(dir.path());

    // One file archived, one not read.
    let (stdout, log) = process_once(&config, &[]);
    assert_eq!(stdout.matches("committed=true").count(), 1, "{stdout}");
    assert!(stdout.contains(NOT_READ), "{stdout}");
    assert!(
        log.lines()
            .any(|line| line.contains("skipping this cycle") && line.contains("b.log")),
        "the line the message names is in the log: {log}"
    );

    // Nothing to archive but the file it still cannot read: not drained.
    let (stdout, log) = process_once(&config, &[]);
    assert!(stdout.contains(NOT_READ), "{stdout}");
    assert!(
        !stdout.contains(DRAINED) && !log.contains(DRAINED),
        "the drain's last line, with a file unread: {stdout}\n{log}"
    );

    // The cause fixed: its records are archived, and then it is drained.
    std::fs::write(dir.path().join("src/b.log"), "now short\n").unwrap();
    let (stdout, _) = process_once(&config, &[]);
    assert_eq!(stdout.matches("committed=true").count(), 1, "{stdout}");
    assert!(!stdout.contains("could not be read"), "{stdout}");
    let (stdout, _) = process_once(&config, &[]);
    assert!(stdout.starts_with(DRAINED), "{stdout}");
    assert!(!stdout.contains("could not be read"), "{stdout}");
}

/// With `--json`, stdout stays one JSON document and the line goes to stderr.
#[test]
fn with_json_the_sources_not_read_are_named_on_stderr() {
    let dir = tempfile::tempdir().unwrap();
    let config = tree(dir.path());
    process_once(&config, &[]);
    let (stdout, stderr) = process_once(&config, &["--json"]);
    let batches: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(batches, serde_json::json!([]), "{stdout}");
    assert!(stderr.contains(NOT_READ), "{stderr}");
    // For whoever collects the log: `[]` alone reads as "nothing left".
    let event = stderr
        .lines()
        .filter(|line| line.contains("\"sources_not_read\":1"))
        .collect::<Vec<_>>();
    assert_eq!(event.len(), 1, "one event: {stderr}");
    assert!(event[0].contains("WARN"), "{}", event[0]);
}

/// A batch failed, and its file is gone when the next run would read it
/// again. Recovery logged that the range will not be re-read, and the run
/// then found nothing and printed that nothing was left.
#[test]
fn a_range_its_source_no_longer_has_is_named_and_is_not_nothing_left() {
    let dir = tempfile::tempdir().unwrap();
    let config = tree(dir.path());
    std::fs::remove_file(dir.path().join("src/b.log")).unwrap();
    // A file where the store's directory would be: every write fails.
    let store = dir.path().join("store");
    std::fs::write(&store, "not a directory").unwrap();
    let (stdout, log) = process_once(&config, &[]);
    assert_eq!(stdout.matches("committed=false  ").count(), 1, "{stdout}");
    // Said last, after the batch it is about, and in the log.
    let last = stdout.lines().last().unwrap();
    assert!(
        last.starts_with("1 batch(es) were not committed"),
        "{stdout}"
    );
    assert!(log.contains("batches_not_committed"), "{log}");
    std::fs::remove_file(&store).unwrap();
    std::fs::remove_file(dir.path().join("src/a.log")).unwrap();

    for run in 1..=2 {
        let (stdout, log) = process_once(&config, &[]);
        assert!(
            stdout.contains("1 range(s) that failed earlier could not be read again"),
            "run {run}: {stdout}\n{log}"
        );
        assert!(!stdout.contains(DRAINED), "run {run}: {stdout}");
        assert!(
            log.lines()
                .any(|line| line.contains("ERROR") && line.contains("will not be re-read")),
            "the line the message names is in the log: {log}"
        );
    }
}

/// `engine.name` was changed after a crash, and the lease of the old name still
/// runs. Its open batch is left alone, which only the log said. It is said until
/// the lease has run out and a run has taken the batch over. A batch of another
/// source type does not concern the run.
#[tokio::test]
async fn an_open_batch_of_another_engine_name_is_named_and_is_not_nothing_left() {
    use vtop_core::state_machine::BatchState;
    use vtop_core::types::SourceType;
    use vtop_state::StateStore;

    let dir = tempfile::tempdir().unwrap();
    let config = tree(dir.path());
    std::fs::remove_file(dir.path().join("src/b.log")).unwrap();
    process_once(&config, &[]);
    let (stdout, _) = process_once(&config, &[]);
    assert!(stdout.starts_with(DRAINED), "SETUP: {stdout}");

    let url = format!("sqlite://{}", dir.path().join("state.db").display());
    let ledger = vtop_state::SqliteStateStore::connect(&url).await.unwrap();
    let archived = ledger.list_batches().await.unwrap().remove(0);
    let held = |batch_id: &str, source_type| vtop_state::BatchRecord {
        batch_id: batch_id.into(),
        source_type,
        state: BatchState::Batching,
        owner: Some("the-old-name".into()),
        lease_expires_at: Some("2100-01-01T00:00:00Z".into()),
        ..archived.clone()
    };
    let kafka = held("of-kafka", SourceType::Kafka);
    ledger.save_batch_state(&kafka).await.unwrap();
    let (stdout, _) = process_once(&config, &[]);
    assert!(stdout.starts_with(DRAINED), "of another source: {stdout}");

    let file = held("of-a-file", SourceType::File);
    ledger.save_batch_state(&file).await.unwrap();
    const NOTE: &str = "1 batch(es) that are not committed belong to another engine name";
    let (stdout, log) = process_once(&config, &[]);
    assert!(stdout.starts_with(NOTE), "{stdout}\n{log}");
    assert!(
        stdout.contains("the-old-name (until 2100-01-01T00:00:00"),
        "{stdout}"
    );
    assert!(!stdout.contains(DRAINED), "{stdout}");
    let (stdout, log) = process_once(&config, &["--json"]);
    assert_eq!(stdout, "[]\n");
    assert!(log.contains(NOTE), "{log}");
    assert!(log.contains("\"batches_of_another_engine\":1"), "{log}");

    // The lease has run out: a run takes the batch over, and the drain ends.
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    let ends = "UPDATE batches SET lease_expires_at = '2000-01-01T00:00:00.000000Z' \
                WHERE batch_id = 'of-a-file'";
    assert_eq!(
        sqlx::query(ends)
            .execute(&pool)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    pool.close().await;
    let mut said = String::new();
    for _ in 0..5 {
        let (stdout, _) = process_once(&config, &[]);
        assert!(!stdout.contains("another engine name"), "{stdout}");
        said.push_str(&stdout);
        if stdout.starts_with(DRAINED) {
            break;
        }
    }
    assert!(said.contains(DRAINED), "{said}");
}

/// A run ended after a batch was VERIFIED and before it was committed, its file
/// is gone, and the store refuses to be read when the next run starts. The run
/// says that the batch waits, not that it is lost nor that nothing is left; the
/// run after the store is back commits it.
#[cfg(unix)]
#[tokio::test]
async fn a_batch_whose_object_cannot_be_read_is_named_and_is_not_nothing_left() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let config = tree(dir.path());
    std::fs::remove_file(dir.path().join("src/b.log")).unwrap();
    let (stdout, _) = process_once(&config, &[]);
    assert_eq!(stdout.matches("committed=true").count(), 1, "{stdout}");
    let url = format!("sqlite://{}", dir.path().join("state.db").display());
    let ledger = vtop_state::SqliteStateStore::connect(&url).await.unwrap();
    ledger
        .execute_raw("UPDATE batches SET state = 'verified'")
        .await
        .unwrap();
    std::fs::remove_file(dir.path().join("src/a.log")).unwrap();
    let manifests = manifests(&dir.path().join("store"));
    assert_eq!(manifests.len(), 1);
    let mode = |mode| {
        for path in &manifests {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        }
    };
    mode(0o000);
    if std::fs::File::open(&manifests[0]).is_ok() {
        return; // This user reads a file whatever its mode.
    }

    let waits = "1 batch(es) of an earlier run are not committed yet";
    let (stdout, log) = process_once(&config, &[]);
    assert!(stdout.starts_with(waits), "{stdout}\n{log}");
    assert!(!stdout.contains(DRAINED), "{stdout}");
    assert!(!log.contains("ERROR"), "nothing is lost: {log}");
    let said = "so the batch stays VERIFIED and is not given up";
    assert!(log.contains(said), "{log}");
    let (stdout, log) = process_once(&config, &["--json"]);
    assert_eq!(stdout.trim(), "[]", "{stdout}");
    assert!(log.contains(waits), "{log}");
    assert!(log.contains("\"batches_waiting_for_the_store\":1"), "{log}");

    mode(0o644);
    let (stdout, log) = process_once(&config, &[]);
    assert!(stdout.starts_with(DRAINED), "{stdout}\n{log}");
    let rows = ledger.list_batches().await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].state,
        vtop_core::state_machine::BatchState::SourceCommitted
    );
}

/// The manifests under `dir`.
#[cfg(unix)]
fn manifests(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(manifests(&path));
        } else if path.to_string_lossy().ends_with(".manifest.json") {
            found.push(path);
        }
    }
    found
}
