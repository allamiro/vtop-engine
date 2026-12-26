//! The audit trail of the ledger commands (#694), through the real binary:
//! what an operator and an auditor read is the binary's output, its log
//! stream, the audit file and the state store's `audit_events` table.

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use vtop_core::state_machine::BatchState;
use vtop_state::{BatchPatch, SqliteStateStore, StateStore, VerificationClass};

fn write_config(dir: &Path) -> PathBuf {
    let config = dir.join("config.yaml");
    let input = dir.join("in.log");
    std::fs::write(&input, "").unwrap();
    let yaml = format!(
        r#"engine:
  name: vtop-audit-test
  tenant: default
  state_store: "sqlite://{state}"
  work_dir: {work}
  log_level: info
batching:
  max_records: 200
  max_bytes: 104857600
  max_batch_age_seconds: 60
  idle_poll_interval_ms: 2000
compression:
  type: gzip
  level: 1
checksum:
  algorithm: sha256
sources:
  file:
    enabled: true
    paths:
      - "{input}"
upload:
  backend: mock
  bucket: "telemetry-data"
  prefix: "audit-test"
  region: us-east-1
"#,
        state = dir.join("state.db").display(),
        work = dir.join("work").display(),
        input = input.display(),
    );
    std::fs::write(&config, yaml).unwrap();
    config
}

fn state_url(dir: &Path) -> String {
    format!("sqlite://{}", dir.join("state.db").display())
}

/// Run vtopctl with `VTOP_AUDIT_LOG` set to `audit_log` (when given), JSON
/// logs, and `RUST_LOG=error`: every audit record must still reach the log.
fn vtopctl(args: &[&str], audit_log: Option<&Path>) -> Output {
    vtopctl_to(Stdio::piped(), Stdio::piped(), args, audit_log)
}

/// [`vtopctl`] with its stdout and stderr given.
fn vtopctl_to(stdout: Stdio, stderr: Stdio, args: &[&str], audit_log: Option<&Path>) -> Output {
    let mut command = Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")));
    command.args(args);
    run(command, stdout, stderr, audit_log)
}

fn run(mut command: Command, stdout: Stdio, stderr: Stdio, audit_log: Option<&Path>) -> Output {
    command
        .env("VTOP_LOG_FORMAT", "json")
        .env("RUST_LOG", "error")
        .env_remove("VTOP_AUDIT_LOG")
        .env_remove("OTEL_EXPORTER_OTLP_ENDPOINT")
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(stderr);
    if let Some(path) = audit_log {
        command.env("VTOP_AUDIT_LOG", path);
    }
    command.output().expect("spawn vtopctl")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn records(path: &Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// The audit records on the log stream (stderr, JSON lines).
fn logged(stderr: &[u8]) -> Vec<serde_json::Value> {
    text(stderr)
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter(|l| l["target"] == "vtop::audit" && l["fields"]["record"].is_string())
        .collect()
}

/// Three committed rows for one Kafka partition: `prune-ledger
/// --older-than-days 0` may delete the two older ones (the newest is the
/// restart cursor and always survives).
async fn seed_committed(dir: &Path) {
    let store = SqliteStateStore::connect(&state_url(dir)).await.unwrap();
    for i in 0..3 {
        let id = format!("committed-{i}");
        store
            .save_batch_state(&vtop_state::test_battery::sample_record(&id))
            .await
            .unwrap();
        for state in [
            BatchState::Sealed,
            BatchState::Compressed,
            BatchState::Checksummed,
            BatchState::ObjectUploaded,
            BatchState::ManifestUploaded,
        ] {
            store
                .update_batch_state(&id, state, &BatchPatch::default())
                .await
                .unwrap();
        }
        store
            .mark_verified(&id, VerificationClass::Strong)
            .await
            .unwrap();
        store.mark_source_committed(&id).await.unwrap();
    }
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
}

async fn batch_count(dir: &Path) -> usize {
    let store = SqliteStateStore::connect(&state_url(dir)).await.unwrap();
    store.list_batches().await.unwrap().len()
}

fn ledger_records(config: &Path) -> Vec<serde_json::Value> {
    let out = vtopctl(
        &[
            "--json",
            "audit",
            "list",
            "--config",
            config.to_str().unwrap(),
        ],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    text(&out.stdout)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// `prune-ledger` writes its attempt before it deletes and its outcome
/// after, to the log stream (under RUST_LOG=error), the audit file and the
/// ledger's audit table, and names the record in its output.
#[tokio::test]
async fn prune_ledger_records_an_attempt_then_its_outcome_in_every_sink() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    seed_committed(dir.path()).await;
    let audit_log = dir.path().join("audit.jsonl");
    let digests = dir.path().join("digests");
    let out = vtopctl(
        &[
            "prune-ledger",
            "--config",
            config.to_str().unwrap(),
            "--older-than-days",
            "0",
            "--digest-dir",
            digests.to_str().unwrap(),
        ],
        Some(&audit_log),
    );
    let stdout = text(&out.stdout);
    assert!(out.status.success(), "{stdout}\n{}", text(&out.stderr));
    assert_eq!(
        batch_count(dir.path()).await,
        1,
        "the two older rows are pruned"
    );

    let file = records(&audit_log);
    assert_eq!(file.len(), 2, "one attempt and one outcome: {file:#?}");
    let (attempt, done) = (&file[0], &file[1]);
    assert_eq!(attempt["audit_version"], 1);
    assert_eq!(attempt["action"], "ledger.prune");
    assert_eq!(attempt["outcome"], "attempt");
    assert_eq!(attempt["stage"], "local");
    assert_eq!(attempt["actor"]["kind"], "os");
    assert_eq!(attempt["actor"]["source"], "os");
    assert!(attempt["actor"]["uid"].is_u64());
    assert_eq!(attempt["params"]["older_than_days"], "0");
    assert_eq!(attempt["params"]["limit"], "500");
    assert_eq!(attempt["engine"], "vtop-audit-test");
    assert_eq!(done["outcome"], "success");
    assert_eq!(done["after"]["deleted"], 2);
    assert_eq!(done["correlation"]["attempt_id"], attempt["audit_id"]);
    assert_eq!(
        done["correlation"]["request_id"],
        attempt["correlation"]["request_id"]
    );
    let audit_id = done["audit_id"].as_str().unwrap();
    assert!(
        stdout.contains(&format!("audit record {audit_id}")),
        "the operator is told where the record is: {stdout}"
    );

    let log = logged(&out.stderr);
    assert_eq!(
        log.len(),
        2,
        "both records reach the log stream under RUST_LOG=error: {}",
        text(&out.stderr)
    );
    assert_eq!(log[1]["fields"]["audit_id"], audit_id);

    let ledger = ledger_records(&config);
    assert_eq!(
        ledger, file,
        "the ledger rows are the records, byte for byte"
    );
    // Pruning never deletes audit rows: a second prune adds two more.
    let again = vtopctl(
        &[
            "prune-ledger",
            "--config",
            config.to_str().unwrap(),
            "--older-than-days",
            "0",
            "--digest-dir",
            digests.to_str().unwrap(),
        ],
        Some(&audit_log),
    );
    assert!(again.status.success(), "{}", text(&again.stderr));
    assert_eq!(ledger_records(&config).len(), 4);
    let verify = vtopctl(
        &["audit", "verify", "--config", config.to_str().unwrap()],
        None,
    );
    assert!(
        verify.status.success() && text(&verify.stdout).contains("4 row(s)"),
        "{}\n{}",
        text(&verify.stdout),
        text(&verify.stderr)
    );
}

/// The plan's refusal: when the attempt cannot be written to the ledger's
/// audit table, nothing is pruned, the operator is told so and what to do,
/// and the refusal itself is recorded where it can be.
#[tokio::test]
async fn prune_ledger_is_refused_when_its_attempt_cannot_be_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    seed_committed(dir.path()).await;
    // A store whose audit insert fails (as a full disk or a missing grant
    // would make it fail); the trigger survives the schema step on open.
    sql(
        dir.path(),
        "CREATE TRIGGER fail_audit BEFORE INSERT ON audit_events \
         BEGIN SELECT RAISE(ABORT, 'disk I/O error (test)'); END",
    )
    .await;
    let audit_log = dir.path().join("audit.jsonl");
    let out = vtopctl(
        &[
            "prune-ledger",
            "--config",
            config.to_str().unwrap(),
            "--older-than-days",
            "0",
            "--digest-dir",
            dir.path().join("digests").to_str().unwrap(),
        ],
        Some(&audit_log),
    );
    let stderr = text(&out.stderr);
    assert!(!out.status.success(), "the prune must be refused: {stderr}");
    assert!(
        stderr.contains("could not record the audit attempt")
            && stderr.contains("prune-ledger was not run and the ledger was not changed")
            && stderr.contains("disk I/O error (test)"),
        "what happened, what the engine did, what to do: {stderr}"
    );
    assert_eq!(batch_count(dir.path()).await, 3, "nothing was pruned");
    let file = records(&audit_log);
    let outcomes: Vec<_> = file.iter().map(|r| r["outcome"].clone()).collect();
    assert_eq!(outcomes, vec!["attempt", "refused"], "{file:#?}");
    assert!(file[1]["reason"]
        .as_str()
        .unwrap()
        .contains("attempt record could not be written"));
}

/// Raw SQL on the test's ledger file, as someone with the file could run it.
async fn sql(dir: &Path, statement: &'static str) {
    SqliteStateStore::connect(&state_url(dir))
        .await
        .unwrap()
        .execute_raw(statement)
        .await
        .unwrap();
}

/// `VTOP_AUDIT_LOG` naming a file that cannot be opened stops the command
/// at startup, naming the path, before anything is changed.
#[tokio::test]
async fn an_unwritable_audit_file_fails_startup_naming_the_path() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    seed_committed(dir.path()).await;
    let missing = dir.path().join("no-such-dir").join("audit.jsonl");
    let out = vtopctl(
        &[
            "prune-ledger",
            "--config",
            config.to_str().unwrap(),
            "--older-than-days",
            "0",
            "--digest-dir",
            dir.path().join("digests").to_str().unwrap(),
        ],
        Some(&missing),
    );
    let stderr = text(&out.stderr);
    assert!(!out.status.success());
    assert!(
        stderr.contains(&format!("VTOP_AUDIT_LOG={}", missing.display()))
            && stderr.contains("Nothing was run"),
        "{stderr}"
    );
    assert_eq!(batch_count(dir.path()).await, 3);
}

/// `replay` records its attempt before recovery moves a row, and its
/// outcome with what recovery did; `--batch-id` names the batch.
#[tokio::test]
async fn replay_records_what_recovery_did() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    {
        let store = SqliteStateStore::connect(&state_url(dir.path()))
            .await
            .unwrap();
        store
            .save_batch_state(&vtop_state::test_battery::sample_record("stuck-1"))
            .await
            .unwrap();
    }
    let audit_log = dir.path().join("audit.jsonl");
    let out = vtopctl(
        &[
            "replay",
            "--config",
            config.to_str().unwrap(),
            "--batch-id",
            "stuck-1",
        ],
        Some(&audit_log),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    let file = records(&audit_log);
    assert_eq!(file.len(), 2, "{file:#?}");
    assert_eq!(file[0]["action"], "ledger.replay");
    assert_eq!(file[0]["outcome"], "attempt");
    // Recovery covers every incomplete batch, whatever --batch-id names
    // (it only prints that batch's state): the target is the ledger
    // (review of #705).
    assert_eq!(file[0]["target"]["kind"], "ledger");
    assert_eq!(file[0]["params"]["batch_id"], "stuck-1");
    assert_eq!(file[1]["outcome"], "success");
    let after = &file[1]["after"];
    assert_eq!(
        after["replay_required"], 1,
        "the incomplete row was sent back to be re-read: {after}"
    );
    for key in ["committed", "superseded", "still_pending"] {
        assert!(after[key].is_u64(), "{key} is recorded: {after}");
    }
    assert_eq!(ledger_records(&config).len(), 2);
}

/// Rows have moved when `replay` prints: that nobody can read it is an error
/// of the command, and the outcome is on the record like any other.
#[tokio::test]
async fn replay_records_its_outcome_when_its_output_cannot_be_written() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    let audit_log = dir.path().join("audit.jsonl");
    let out = vtopctl_to(
        nobody_reads(),
        Stdio::piped(),
        &["replay", "--config", config.to_str().unwrap()],
        Some(&audit_log),
    );
    let stderr = text(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("the output could not be written") && !stderr.contains("panicked"),
        "{stderr}"
    );
    let outcomes: Vec<_> = records(&audit_log)
        .iter()
        .map(|record| record["outcome"].clone())
        .collect();
    assert_eq!(outcomes, ["attempt", "success"]);
}

/// The table does not take the rows of a migration that is done: the log and
/// the file, where the error points, have its outcome.
#[tokio::test]
async fn migrate_records_its_outcome_when_the_table_takes_no_row() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    let audit_log = dir.path().join("audit.jsonl");
    empty_ledger(dir.path()).await;
    sql(
        dir.path(),
        "CREATE TRIGGER fail_audit BEFORE INSERT ON audit_events \
         BEGIN SELECT RAISE(ABORT, 'disk I/O error (test)'); END",
    )
    .await;
    let out = vtopctl(
        &["migrate", "--config", config.to_str().unwrap()],
        Some(&audit_log),
    );
    let stderr = text(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("disk I/O error (test)") && stderr.contains("the log stream"),
        "{stderr}"
    );
    let outcomes: Vec<_> = records(&audit_log)
        .iter()
        .map(|record| record["outcome"].clone())
        .collect();
    assert_eq!(outcomes, ["attempt", "success"]);
    assert_eq!(
        logged(&out.stderr).len(),
        2,
        "each is logged once: {stderr}"
    );
}

/// A pipe without a reader: what is written to it fails.
fn nobody_reads() -> Stdio {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    writer.into()
}

/// The log stream takes nothing. Without an audit file the ledger's table has
/// the attempt, and `prune-ledger` runs. `migrate` has no table yet for it: no
/// sink has the attempt, and it is refused.
#[tokio::test]
async fn a_dead_log_stream_refuses_a_ledger_command_only_when_no_sink_has_its_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    let config_arg = config.to_str().unwrap();
    let migrate = ["migrate", "--config", config_arg];
    let refused = vtopctl_to(Stdio::piped(), nobody_reads(), &migrate, None);
    assert_eq!(refused.status.code(), Some(1), "{}", text(&refused.stdout));
    assert!(
        !dir.path().join("state.db").exists(),
        "nothing was migrated"
    );

    seed_committed(dir.path()).await;
    let prune = [
        "prune-ledger",
        "--config",
        config_arg,
        "--older-than-days",
        "0",
    ];
    let out = vtopctl_to(Stdio::piped(), nobody_reads(), &prune, None);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stdout));
    assert_eq!(batch_count(dir.path()).await, 1);
    let outcomes: Vec<_> = ledger_records(&config)
        .iter()
        .map(|record| record["outcome"].clone())
        .collect();
    assert_eq!(outcomes, ["attempt", "success"]);
}

/// An audit file that takes nothing refuses the command, also when the log
/// stream takes nothing either and the ledger's table has the attempt.
#[cfg(unix)]
#[cfg_attr(
    target_os = "macos",
    ignore = "macOS compares the limit with the position of the descriptor, which is 0 before the \
              first append, so that one is written past the limit and only the next one fails"
)]
#[tokio::test]
async fn an_audit_file_that_takes_nothing_refuses_a_ledger_command_whatever_the_log_does() {
    use std::os::unix::fs::OpenOptionsExt;
    for (log, stderr) in [("taken", Stdio::piped()), ("not taken", nobody_reads())] {
        let dir = tempfile::tempdir().unwrap();
        let config = write_config(dir.path());
        seed_committed(dir.path()).await;
        // Larger than a file may get in the process below, whose limit is 4 or
        // 8 MiB: a write to it fails as one to a full disk does.
        let audit_log = dir.path().join("audit.jsonl");
        std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&audit_log)
            .and_then(|file| file.set_len(16 << 20))
            .unwrap();
        let mut limited = Command::new("sh");
        limited
            .args(["-c", r#"trap "" XFSZ; ulimit -f 8192; exec "$0" "$@""#])
            .arg(tested_binary(env!("CARGO_BIN_EXE_vtopctl")))
            .args(["prune-ledger", "--older-than-days", "0", "--config"])
            .arg(&config);
        let out = run(limited, Stdio::piped(), stderr, Some(&audit_log));
        let stderr = text(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "log {log}: {stderr}");
        if log == "taken" {
            assert!(
                stderr.contains("could not be appended to VTOP_AUDIT_LOG=")
                    && stderr.contains("prune-ledger was not run"),
                "{stderr}"
            );
        }
        assert_eq!(batch_count(dir.path()).await, 3, "nothing was deleted");
        let outcomes: Vec<_> = ledger_records(&config)
            .iter()
            .map(|record| record["outcome"].clone())
            .collect();
        assert_eq!(outcomes, ["attempt", "refused"], "log {log}: {stderr}");
    }
}

/// `migrate` cannot write its attempt row into the table it creates: the
/// attempt goes to the log and the file first, and both rows follow.
#[tokio::test]
async fn migrate_records_its_attempt_before_and_its_rows_after() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    let audit_log = dir.path().join("audit.jsonl");
    let out = vtopctl(
        &["migrate", "--config", config.to_str().unwrap()],
        Some(&audit_log),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    let file = records(&audit_log);
    assert_eq!(file.len(), 2, "{file:#?}");
    assert_eq!(file[0]["action"], "ledger.migrate");
    assert_eq!(file[0]["params"]["backend"], "sqlite");
    assert_eq!(file[1]["outcome"], "success");
    assert!(
        !serde_json::to_string(&file).unwrap().contains("sqlite://"),
        "the connection string is never recorded"
    );
    assert_eq!(ledger_records(&config), file);
}

/// `audit list --file` reads a node's audit file, and the table's chain
/// breaks when a row is edited.
#[tokio::test]
async fn audit_verify_finds_an_edited_row() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    let out = vtopctl(&["migrate", "--config", config.to_str().unwrap()], None);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let verify = vtopctl(
        &["audit", "verify", "--config", config.to_str().unwrap()],
        None,
    );
    assert!(verify.status.success(), "{}", text(&verify.stdout));
    sql(
        dir.path(),
        "DROP TRIGGER trg_audit_events_no_update; \
         UPDATE audit_events SET record = replace(record, 'sqlite', 'postgresql') WHERE seq = 1",
    )
    .await;
    let verify = vtopctl(
        &["audit", "verify", "--config", config.to_str().unwrap()],
        None,
    );
    let stdout = text(&verify.stdout);
    assert!(!verify.status.success(), "{stdout}");
    assert!(
        stdout.contains("BROKEN: row 1") && stdout.contains("edited"),
        "{stdout}"
    );
}

/// A scrub that keeps a cursor records the run: whether the cursor moved,
/// and the cursor file it keeps.
#[tokio::test]
async fn a_scrub_that_keeps_a_cursor_is_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    empty_ledger(dir.path()).await;
    let audit_log = dir.path().join("audit.jsonl");
    let cursor = dir.path().join("scrub.cursor");
    let out = vtopctl(
        &[
            "scrub",
            "--config",
            config.to_str().unwrap(),
            "--cursor-file",
            cursor.to_str().unwrap(),
            "--limit",
            "10",
            "--digest-dir",
            dir.path().join("digests").to_str().unwrap(),
        ],
        Some(&audit_log),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    let file = records(&audit_log);
    assert_eq!(file.len(), 1, "{file:#?}");
    assert_eq!(file[0]["action"], "scrub.cursor");
    assert_eq!(file[0]["outcome"], "success");
    assert_eq!(
        file[0]["params"]["cursor_file"],
        cursor.display().to_string()
    );
    assert_eq!(file[0]["params"]["limit"], "10");
    // #671 release B: whether a missing receipt was a finding.
    assert_eq!(file[0]["params"]["require_receipts"], "false");
    assert!(file[0]["after"]["cursor_moved"].is_boolean());
    // Without a cursor the scrub changes nothing and writes no record.
    let out = vtopctl(
        &[
            "scrub",
            "--config",
            config.to_str().unwrap(),
            "--digest-dir",
            dir.path().join("digests").to_str().unwrap(),
        ],
        Some(&audit_log),
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(records(&audit_log).len(), 1);
}

/// Run a command whose SQLite ledger is not at the configured path. It is
/// refused: the error names the path and what to check, nothing is printed,
/// and no ledger is created. `dir` keeps the files it had, and gains `new`.
fn refused_without_a_ledger(dir: &Path, args: &[&str], audit_log: Option<&Path>, new: &[&str]) {
    let files = || -> BTreeMap<String, String> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap())
            .map(|entry| {
                let name = entry.file_name().into_string().unwrap();
                let text = std::fs::read_to_string(entry.path()).unwrap_or_default();
                (name, text)
            })
            .collect()
    };
    let before = files();
    let out = vtopctl(args, audit_log);
    let stderr = text(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    let missing = format!("there is no ledger at {}", dir.join("state.db").display());
    assert!(
        stderr.contains(&missing) && stderr.contains("check engine.state_store in the config"),
        "{stderr}"
    );
    assert_eq!(text(&out.stdout), "");
    let mut after = files();
    for name in new {
        assert!(after.remove(*name).is_some(), "no {name}: {after:?}");
    }
    assert_eq!(after, before);
}

/// Create the ledger, with no batch in it.
async fn empty_ledger(dir: &Path) {
    SqliteStateStore::connect(&state_url(dir)).await.unwrap();
}

/// With the ledger created on the way, the scrub would find no batch wrong,
/// pass, stamp the last success and complete the cursor's pass.
#[tokio::test]
async fn a_scrub_without_a_ledger_is_refused_and_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    let at = |name: &str| dir.path().join(name);
    let (audit_log, cursor, metrics) = (at("audit.jsonl"), at("scrub.cursor"), at("scrub.prom"));
    let mid_pass = r#"{"vtop_scrub_cursor": 1, "after": "batch-7", "passes_completed": 3,
        "pass_started_at": null, "updated_at": ""}"#;
    std::fs::write(&cursor, mid_pass).unwrap();
    std::fs::write(&metrics, "vtop_scrub_last_success_timestamp_seconds 41\n").unwrap();
    let args = [
        "scrub",
        "--config",
        config.to_str().unwrap(),
        "--cursor-file",
        cursor.to_str().unwrap(),
        "--metrics-file",
        metrics.to_str().unwrap(),
    ];
    refused_without_a_ledger(dir.path(), &args, Some(&audit_log), &["audit.jsonl"]);
    let record = records(&audit_log).pop().unwrap();
    assert_eq!(record["outcome"], "failure", "{record:#}");
    assert_eq!(record["after"]["cursor_moved"], false, "{record:#}");

    // A ledger that is there and holds nothing is checked, as before.
    empty_ledger(dir.path()).await;
    let out = vtopctl(&args, Some(&audit_log));
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(text(&out.stdout).contains("scrub PASSED"));
}

/// With the ledger created on the way, the audit would find no hole in it and
/// put `passed 1` with the time of the run in the metrics file.
#[tokio::test]
async fn a_coverage_audit_without_a_ledger_is_refused_and_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    let metrics = dir.path().join("coverage.prom");
    std::fs::write(&metrics, "vtop_coverage_audit_passed 0\n").unwrap();
    let args = [
        "audit-coverage",
        "--config",
        config.to_str().unwrap(),
        "--metrics-file",
        metrics.to_str().unwrap(),
    ];
    refused_without_a_ledger(dir.path(), &args, None, &[]);

    empty_ledger(dir.path()).await;
    let out = vtopctl(&args, None);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(text(&out.stdout).contains("coverage audit PASSED"));
    let published = std::fs::read_to_string(&metrics).unwrap();
    assert!(
        published.contains("vtop_coverage_audit_passed 1\n"),
        "{published}"
    );
}

/// With the ledger created on the way, the chain would have no row to doubt.
#[tokio::test]
async fn audit_verify_without_a_ledger_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    let args = ["audit", "verify", "--config", config.to_str().unwrap()];
    refused_without_a_ledger(dir.path(), &args, None, &[]);

    empty_ledger(dir.path()).await;
    let out = vtopctl(&args, None);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let stdout = text(&out.stdout);
    assert!(
        stdout.contains("audit chain: 0 row(s)") && stdout.contains("verdict: PASSED"),
        "{stdout}"
    );
}

/// With the ledger created on the way, the prune would start an audit chain
/// in it, and an engine that then starts there archives everything again.
#[tokio::test]
async fn a_prune_without_a_ledger_is_refused_and_starts_no_audit_chain() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    let audit_log = dir.path().join("audit.jsonl");
    let args = [
        "prune-ledger",
        "--config",
        config.to_str().unwrap(),
        "--older-than-days",
        "0",
    ];
    refused_without_a_ledger(dir.path(), &args, Some(&audit_log), &["audit.jsonl"]);
    assert!(records(&audit_log).is_empty(), "nothing was attempted");

    empty_ledger(dir.path()).await;
    let out = vtopctl(&args, Some(&audit_log));
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(text(&out.stdout).contains("pruned 0 committed ledger row(s)"));
    assert_eq!(ledger_records(&config).len(), 2);
}

/// `node repair` and `node reconfigure-range` record the local actor and
/// their outcome, a failure included.
#[tokio::test]
async fn node_commands_record_the_local_actor_and_a_failure() {
    let dir = tempfile::tempdir().unwrap();
    let audit_log = dir.path().join("audit.jsonl");
    let node_config = dir.path().join("node.yaml");
    std::fs::write(&node_config, "not: [a node config").unwrap();
    let out = vtopctl(
        &[
            "node",
            "repair",
            "--config",
            node_config.to_str().unwrap(),
            "--from",
            "00000000-0000-0000-0000-000000000bee",
            "--into",
            dir.path().join("replica").to_str().unwrap(),
            "--fencing-epoch",
            "7",
        ],
        Some(&audit_log),
    );
    assert!(!out.status.success());
    let out = vtopctl(
        &[
            "node",
            "reconfigure-range",
            "--data-dir",
            dir.path().join("no-such-range").to_str().unwrap(),
            "--max-segment-bytes",
            "1048576",
        ],
        Some(&audit_log),
    );
    assert!(!out.status.success());
    let file = records(&audit_log);
    assert_eq!(file.len(), 2, "{file:#?}");
    assert_eq!(file[0]["action"], "node.repair");
    assert_eq!(file[0]["outcome"], "failure");
    assert_eq!(file[0]["actor"]["kind"], "os");
    assert_eq!(file[0]["params"]["side"], "client");
    assert_eq!(file[0]["params"]["fencing_epoch"], "7");
    // #727: whether the source was held to what metadata records.
    assert_eq!(
        file[0]["params"]["checked_against_metadata"],
        "not_requested"
    );
    assert!(file[0]["reason"].is_string());
    assert_eq!(file[1]["action"], "node.reconfigure_range");
    assert_eq!(file[1]["outcome"], "failure");
    assert_eq!(file[1]["params"]["max_segment_bytes"], "1048576");
}

/// The thresholds are changed when `reconfigure-range` prints.
#[test]
fn reconfigure_range_records_its_outcome_when_its_output_cannot_be_written() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("range");
    std::fs::create_dir(&data_dir).unwrap();
    let descriptor = vtop_log::SegmentDescriptor {
        segment_id: uuid::Uuid::from_u128(81),
        topic: "telemetry".into(),
        topic_epoch: 1,
        lineage: vtop_log::RangeLineage::root(uuid::Uuid::from_u128(82)),
        base_offset: 0,
    };
    let env = vtop_log::env::Env::real();
    drop(vtop_log::SegmentSet::create_in(&env, &data_dir, descriptor, Default::default()).unwrap());
    let audit_log = dir.path().join("audit.jsonl");
    let out = vtopctl_to(
        nobody_reads(),
        Stdio::piped(),
        &[
            "node",
            "reconfigure-range",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--max-segment-records",
            "200",
        ],
        Some(&audit_log),
    );
    let stderr = text(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(!stderr.contains("panicked"), "{stderr}");
    let range = vtop_log::SegmentSet::open_in(&env, &data_dir)
        .unwrap()
        .unwrap();
    assert_eq!(range.active().config().max_segment_records, 200);
    let file = records(&audit_log);
    assert_eq!(file.len(), 1, "{file:#?}");
    assert_eq!(file[0]["outcome"], "success");
}

/// The directory of a stopped metadata voter that saved node 2 as the leader of
/// term 5.
fn stopped_voter(dir: &Path) {
    use vtop_meta::storage::hardstate::HardState;
    use vtop_meta::{MetaLogEntry, MetaLogPayload, MetaMembership, MetaNodeId, MetaStorage};
    let env = vtop_log::env::Env::real();
    let mut storage = MetaStorage::open_in(&env, dir, META_CLUSTER.parse().unwrap()).unwrap();
    storage.ensure_raft_applied_frontier().unwrap();
    // A node makes it when it starts. That was a minute ago.
    let lock = std::fs::File::create(dir.join("meta.lock")).unwrap();
    let start = std::time::SystemTime::now() - std::time::Duration::from_secs(60);
    lock.set_modified(start).unwrap();
    let membership = MetaMembership {
        voters: vec![MetaNodeId(1), MetaNodeId(2), MetaNodeId(3)],
        learners: Vec::new(),
        joint_outgoing: None,
    };
    storage
        .append(&[MetaLogEntry {
            term: 4,
            index: 1,
            payload: MetaLogPayload::Membership(membership),
        }])
        .unwrap();
    storage
        .save_hard_state(HardState {
            term: 5,
            voted_for: Some(MetaNodeId(2)),
            vote_committed: true,
        })
        .unwrap();
}

const META_CLUSTER: &str = "7e120000-0000-0000-0000-000000000001";

/// The way of `docs/operate/metadata-without-a-leader.md`: a file of each voter,
/// one comparison, and the command it prints for each voter to use. Only runs
/// with `--term` leave a record.
#[test]
fn a_raise_takes_a_comparison_and_confirm_and_is_recorded() {
    let trail = tempfile::tempdir().unwrap();
    let audit_log = trail.path().join("audit.jsonl");
    let run = |args: &[&str]| {
        let out = vtopctl(args, Some(&audit_log));
        (out.status.success(), text(&out.stdout), text(&out.stderr))
    };
    let dirs = [1, 2, 3].map(|_| tempfile::tempdir().unwrap());
    let node = |id: usize| {
        let dir = dirs[id - 1].path().to_str().unwrap();
        let args = "--json meta raise-term --cluster-id";
        let mut args: Vec<String> = args.split(' ').map(str::to_owned).collect();
        args.extend(
            [
                META_CLUSTER,
                "--node-id",
                &id.to_string(),
                "--data-dir",
                dir,
            ]
            .map(str::to_owned),
        );
        args
    };
    let saved = || std::fs::read(dirs[0].path().join("meta.hardstate")).unwrap();
    let mut files = Vec::new();
    for id in [1, 2, 3] {
        stopped_voter(dirs[id - 1].path());
        let args = node(id);
        let args: Vec<_> = args.iter().map(String::as_str).collect();
        let (ok, stdout, stderr) = run(&args);
        assert!(ok, "{stderr}");
        let file = trail.path().join(format!("node-{id}.json"));
        std::fs::write(&file, stdout).unwrap();
        files.push(file.to_str().unwrap().to_owned());
        let (ok, stdout, stderr) = run(&args[1..]);
        assert!(ok, "{stderr}");
        assert!(stdout.contains("term 5, node 2 is the leader"), "{stdout}");
        assert!(stdout.contains("  term 4  index 1  "), "{stdout}");
    }
    let before = saved();

    let [one, two, three] = [&*files[0], &*files[1], &*files[2]];
    let (ok, stdout, stderr) = run(&["meta", "compare-voters", one, two]);
    assert!(!ok && stdout.is_empty(), "{stdout}");
    assert!(stderr.contains("no file of node 3"), "{stderr}");
    assert!(stderr.contains("Raise nothing"), "{stderr}");
    assert!(!stderr.contains("cannot be repaired"), "{stderr}");
    // What a step that failed leaves behind says nothing about the group.
    let empty = trail.path().join("empty.json");
    std::fs::write(&empty, "").unwrap();
    for no_file in [empty, trail.path().join("not-there.json")] {
        let no_file = no_file.to_str().unwrap();
        let (ok, stdout, stderr) = run(&["meta", "compare-voters", one, two, no_file]);
        assert!(!ok && stdout.is_empty(), "{stdout}");
        assert!(stderr.contains("nothing was compared"), "{stderr}");
        assert!(stderr.contains(no_file), "{stderr}");
        assert!(!stderr.contains("cannot be repaired"), "{stderr}");
    }
    let compare = ["--json", "meta", "compare-voters", one, two, three];
    let (ok, _, stderr) = run(&compare);
    assert!(ok, "{stderr}");
    let (ok, stdout, stderr) = run(&compare[1..]);
    assert!(ok, "{stderr}");
    assert!(stdout.contains("voters to use: 1, 2, 3"), "{stdout}");
    let whose = format!("{three}: node 3, {}", dirs[2].path().display());
    assert!(stdout.contains(&whose), "{stdout}");
    let command = stdout
        .lines()
        .map(str::trim)
        .find(|line| line.starts_with("vtopctl ") && line.contains("--node-id 1 "))
        .unwrap();
    let confirmed: Vec<_> = command.split(' ').skip(1).collect();

    // The check of a voter, without a raise. It fails once the voter was started.
    let of_node_3 = stdout.lines().find(|line| line.contains("--node-id 3 "));
    let words = of_node_3.unwrap().split(' ');
    let state_id = words.skip_while(|word| *word != "--state-id").nth(1);
    let mut check = node(3);
    check.extend(["--state-id", state_id.unwrap()].map(str::to_owned));
    let check: Vec<_> = check.iter().map(String::as_str).collect();
    let (ok, answer, stderr) = run(&check[1..]);
    assert!(ok, "{stderr}");
    assert!(answer.contains("nothing was raised"), "{answer}");
    let lock = std::fs::File::options()
        .write(true)
        .open(dirs[2].path().join("meta.lock"))
        .unwrap();
    lock.set_modified(std::time::SystemTime::now()).unwrap();
    let (ok, answer, stderr) = run(&check[1..]);
    assert!(!ok && answer.is_empty(), "{answer}");
    assert!(stderr.contains("started since"), "{stderr}");
    assert!(records(&audit_log).is_empty(), "it only read");

    let (ok, _, stderr) = run(&confirmed[..confirmed.len() - 1]);
    assert!(!ok && stderr.contains("with --confirm"), "{stderr}");
    let replaced = |name: &str, value: &'static str| {
        let mut args = confirmed.clone();
        let at = args.iter().position(|arg| *arg == name).unwrap();
        args[at + 1] = value;
        args
    };
    let (ok, _, stderr) = run(&replaced("--term", "5"));
    assert!(!ok && stderr.contains("has voted in term 5"), "{stderr}");
    let (ok, _, stderr) = run(&replaced("--state-id", "0"));
    assert!(!ok && stderr.contains("compare them again"), "{stderr}");
    assert_eq!(saved(), before, "nothing was written");

    let (ok, stdout, stderr) = run(&confirmed);
    assert!(ok, "{stderr}");
    assert!(stdout.contains("term 6, no vote"), "{stdout}");
    assert_ne!(saved(), before);
    let (ok, stdout, stderr) = run(&confirmed);
    assert!(ok, "{stderr}");
    assert!(stdout.contains("nothing to do"), "{stdout}");

    let file = records(&audit_log);
    let outcomes: Vec<_> = file.iter().map(|record| &record["outcome"]).collect();
    let expected = ["refused", "refused", "refused", "success", "success"];
    assert_eq!(outcomes, expected, "{file:#?}");
    for record in &file {
        assert_eq!(record["action"], "meta.raise_term");
        assert_eq!(record["actor"]["kind"], "os");
        assert_eq!(record["params"]["node_id"], "1");
    }
    let (raised, again) = (&file[3], &file[4]);
    assert_eq!(raised["params"]["term"], "6");
    let at = confirmed.iter().position(|arg| *arg == "--state-id");
    let state_id = confirmed[at.unwrap() + 1];
    assert_eq!(raised["params"]["state_id"], state_id, "not left out");
    assert_eq!(raised["params"]["above_the_clock"], "false");
    assert_eq!(raised["before"]["vote"]["term"], 5);
    assert_eq!(raised["before"]["vote"]["voted_for"], 2);
    for record in [raised, again] {
        assert_eq!(record["after"]["vote"]["term"], 6);
        assert!(record["after"]["vote"]["voted_for"].is_null());
    }
    assert_eq!(again["before"], again["after"]);
}

/// Review of #705: a config that names a manifest MAC key keys the chain, so
/// `prune-ledger` needs the key and says why when it is missing; reading the
/// trail does not need it.
#[tokio::test]
async fn reading_the_trail_needs_no_key_and_a_keyed_prune_names_the_missing_one() {
    let dir = tempfile::tempdir().unwrap();
    let config = write_config(dir.path());
    let yaml = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        format!("manifest_mac_key_env: VTOP_AUDIT_TEST_KEY_NOT_SET\n{yaml}"),
    )
    .unwrap();
    seed_committed(dir.path()).await;
    let out = vtopctl(
        &["audit", "list", "--config", config.to_str().unwrap()],
        None,
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    let out = vtopctl(
        &[
            "prune-ledger",
            "--config",
            config.to_str().unwrap(),
            "--older-than-days",
            "0",
            "--digest-dir",
            dir.path().join("digests").to_str().unwrap(),
        ],
        None,
    );
    let stderr = text(&out.stderr);
    assert!(!out.status.success());
    assert!(
        stderr.contains("VTOP_AUDIT_TEST_KEY_NOT_SET") && stderr.contains("audit"),
        "{stderr}"
    );
    assert_eq!(batch_count(dir.path()).await, 3);
}
