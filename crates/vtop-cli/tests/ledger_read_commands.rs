//! `status`, `list-batches`, `audit-coverage` and `scrub` over a whole ledger
//! (#736).
//!
//! They used to load every row before they printed anything. These tests run
//! the real `vtopctl` on a SQLite ledger (`ledger_read_memory.rs` measures the
//! memory it takes) and pin:
//!
//! - what `status` and `list-batches` print is what the whole list gives, with
//!   the range and the error of a batch that failed, and their filters;
//! - a row this release cannot read fails each command as it did when the
//!   rows were loaded together, whichever column it is;
//! - a `list-batches` that fails after its first page leaves no JSON that
//!   parses as a complete answer;
//! - a reader that closes the pipe early makes no command fail over a short
//!   report, and none panic over a long one;
//! - a storage check, or a scrub, whose ledger goes away keeps what it found
//!   and says how far it came. The metrics file then says that data is lost,
//!   or, when nothing was found, stays as it was.
#![cfg(unix)]

#[path = "support/ledger.rs"]
mod support;

use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use support::{tested_binary, Ledger};
use vtop_cli::coverage::write_digest;
use vtop_core::state_machine::BatchState;
use vtop_core::types::ProgressMarker;
use vtop_state::{BatchRecord, SqliteStateStore, StateStore};

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn passed(out: Output) -> String {
    assert!(out.status.success(), "{}", text(&out.stderr));
    text(&out.stdout)
}

/// An error with a signed URL in it, over two lines, and how it is printed.
const ERROR: (&str, &str) = (
    "object upload failed: PUT HTTPS://u:p@s3.example/b/k?X-Amz-Signature=abc AKIAIOSFODNN7EXAMPLE\nhttp 503",
    "object upload failed: PUT HTTPS://s3.example/b/k?[redacted] <key-id> http 503",
);

const TABLE: &str =
    "STATE              RECORDS    TYPE           AGE   RANGE                    SOURCE\n";

/// A row of [`Ledger::committed`] as the table has it. Its age is in days.
fn table_row(b: &BatchRecord, now: chrono::DateTime<chrono::Utc>) -> String {
    let created: chrono::DateTime<chrono::Utc> = b.created_at.parse().unwrap();
    let age = format!("{}d", (now - created).num_days());
    let mut row = format!(
        "{:<18} {:<10} {:<14} {:<5} {:<24} {}\n",
        b.state.as_str(),
        b.record_count.unwrap_or(0),
        b.source_type.as_str(),
        age,
        "b0-4000",
        b.source_name.replace('\n', " "),
    );
    if b.state == BatchState::Failed {
        let error = b
            .error_message
            .as_ref()
            .map_or("none recorded", |_| ERROR.1);
        row += &format!("    batch: {}\n    error: {error}\n", b.batch_id);
        row += &format!("    manifest: {}\n", b.manifest_uri.as_ref().unwrap());
    }
    row
}

/// What a command prints of the whole list, as JSON or text, at a time.
type Whole = fn(&[BatchRecord], bool, chrono::DateTime<chrono::Utc>) -> String;

/// What `status` prints of the whole list.
fn whole_status(rows: &[BatchRecord], json: bool, now: chrono::DateTime<chrono::Utc>) -> String {
    let mut counts: std::collections::BTreeMap<String, usize> = Default::default();
    for b in rows {
        *counts.entry(b.state.to_string()).or_default() += 1;
    }
    if json {
        return serde_json::to_string_pretty(&counts).unwrap() + "\n";
    }
    let mut out = format!("total batches: {}\n", rows.len());
    for (state, n) in counts {
        out += &format!("  {state:<18} {n}\n");
    }
    let failed: Vec<_> = rows
        .iter()
        .filter(|b| b.state == BatchState::Failed)
        .collect();
    if failed.is_empty() {
        return out;
    }
    let all = failed.len();
    out += &format!("\nbatches that failed, newest first ({all} of {all}):\n{TABLE}");
    out.extend(failed.into_iter().map(|b| table_row(b, now)));
    out + "\nA running engine reads these ranges again, as new batches. A row above stays until a start\n\
           or `vtopctl replay` finds that its source has been committed past it.\n\
           `vtopctl audit-coverage` says which ranges are not archived.\n"
}

/// What `list-batches` prints of the whole list.
fn whole_list(rows: &[BatchRecord], json: bool, now: chrono::DateTime<chrono::Utc>) -> String {
    if json {
        let v: Vec<_> = rows
            .iter()
            .map(|b| {
                serde_json::json!({
                    "batch_id": b.batch_id,
                    "state": b.state.as_str(),
                    "source_type": b.source_type.as_str(),
                    "source_name": b.source_name,
                    "range": {
                        "path": path_of(b), "inode": 7, "start_byte": 0, "end_byte": 4_000,
                    },
                    "created_at": b.created_at,
                    "updated_at": b.updated_at,
                    "object_uri": b.object_uri,
                    "manifest_uri": b.manifest_uri,
                    "record_count": b.record_count,
                    "error_message": b.error_message.as_ref().map(|_| ERROR.1.replace(" http 503", "\nhttp 503")),
                })
            })
            .collect();
        return serde_json::to_string_pretty(&v).unwrap() + "\n";
    }
    rows.iter()
        .fold(TABLE.to_owned(), |out, b| out + &table_row(b, now))
}

fn path_of(b: &BatchRecord) -> &str {
    match &b.progress_end {
        ProgressMarker::File { path, .. } => path,
        other => panic!("{other:?}"),
    }
}

/// Byte for byte, on an empty ledger, one row, exactly one page of rows, and
/// more than two pages with several states, a missing object, an error and a
/// name that JSON has to escape.
#[tokio::test]
async fn status_and_list_batches_print_what_the_whole_list_gives() {
    let ledger = Ledger::new().await;
    let mut written = 0;
    for rows in [0, 1, 500, 1_203] {
        if rows > written {
            ledger.committed(written, rows).await;
            written = rows;
        }
        if rows == 1_203 {
            ledger
                .sql(format!(
                    "UPDATE batches SET state = 'failed', object_uri = NULL, record_count = NULL \
                     WHERE batch_id IN ('row-00000003', 'row-00000777'); \
                     UPDATE batches SET error_message = '{}' WHERE batch_id = 'row-00000777'; \
                     UPDATE batches SET state = 'superseded', source_name = 'a \"b\"' || char(10) || 'c' \
                     WHERE batch_id = 'row-00000501'",
                    ERROR.0
                ))
                .await;
        }
        let list = ledger.store.list_batches().await.unwrap();
        assert_eq!(list.len(), rows as usize);
        for (args, json) in [(&[][..], false), (&["--json"][..], true)] {
            let commands: [(&str, Whole); 2] =
                [("status", whole_status), ("list-batches", whole_list)];
            for (command, whole) in commands {
                // The ages in days change at midnight.
                let before = chrono::Utc::now();
                let out = passed(ledger.run(&[args, &[command]].concat()));
                // Not `assert_eq!`: a failure would print both ledgers.
                assert!(
                    out == whole(&list, json, before)
                        || out == whole(&list, json, chrono::Utc::now()),
                    "{command}, {rows} rows, json {json}"
                );
            }
        }
    }
}

/// The failed batch of each source, found among committed ones: which part of
/// which source it is, and why it failed.
#[tokio::test]
async fn a_failed_batch_is_found_by_state_source_and_time() {
    let ledger = Ledger::new().await;
    ledger.committed(0, 40).await;
    let kafka = |start_offset, end_offset| ProgressMarker::Kafka {
        topic: "orders".into(),
        partition: 3,
        start_offset,
        end_offset,
        consumer_group: "vtop".into(),
        topic_id: None,
    };
    let file = |start_byte, end_byte| ProgressMarker::File {
        path: "/var/log/app.log".into(),
        inode: Some(12),
        start_byte,
        end_byte,
        file_size: 900,
        mtime: String::new(),
        content_fingerprint: None,
        tail_fingerprint: None,
        ctime: None,
        prefix_digest: None,
        born: None,
    };
    let spool = |start_byte, end_byte| ProgressMarker::SyslogSpool {
        spool_id: "s".into(),
        path: "/spool/a.log".into(),
        inode: None,
        start_byte,
        end_byte,
        received_time_start: None,
        received_time_end: None,
        file_size: None,
        content_fingerprint: None,
        born: None,
    };
    // A batch of several reads: the end marker has the last read's start.
    for (id, name, start, end, begun) in [
        (
            "b-kafka",
            "orders",
            kafka(100, 109),
            kafka(200, 219),
            "10:00:00",
        ),
        (
            "b-file",
            "/var/log/app.log",
            file(0, 90),
            file(90, 500),
            "11:00:00",
        ),
        (
            "b-spool",
            "/spool/a.log",
            spool(8, 16),
            spool(16, 64),
            "12:00:00",
        ),
    ] {
        let row = BatchRecord {
            source_type: start.source_type(),
            source_name: name.into(),
            progress_start: start,
            progress_end: end,
            created_at: format!("2026-02-01T{begun}+00:00"),
            manifest_uri: None,
            error_message: None,
            state: BatchState::Batching,
            batch_id: id.into(),
            ..ledger
                .store
                .get_batch("row-00000000")
                .await
                .unwrap()
                .unwrap()
        };
        ledger.store.save_batch_state(&row).await.unwrap();
        ledger.store.mark_failed(id, ERROR.0).await.unwrap();
    }
    // As the engine leaves a batch that failed.
    ledger
        .store
        .update_batch_state(
            "b-file",
            BatchState::ReplayRequired,
            &vtop_state::BatchPatch::default(),
        )
        .await
        .unwrap();

    let list = |args: &[&str]| -> Vec<serde_json::Value> {
        let args = [&["--json", "list-batches"][..], args].concat();
        serde_json::from_str(&passed(ledger.run(&args))).unwrap()
    };
    let ids = |args: &[&str]| -> Vec<String> {
        list(args)
            .iter()
            .map(|row| row["batch_id"].as_str().unwrap().to_owned())
            .collect()
    };
    let failed = "--state=failed,REPLAY_REQUIRED";
    assert_eq!(ids(&[failed]), ["b-spool", "b-file", "b-kafka"]);
    assert_eq!(ids(&["--state", "failed"]), ["b-spool", "b-kafka"]);
    assert_eq!(ids(&[failed, "--limit", "1"]), ["b-spool"]);
    assert_eq!(ids(&["--limit", "2"]), ["b-spool", "b-file"]);
    assert_eq!(ids(&["--source", "app.log"]), ["b-file"]);
    assert_eq!(
        ids(&["--since", "2026-02-01T12:00:00+01:00"]),
        ["b-spool", "b-file"]
    );
    assert_eq!(ids(&["--since", "0s"]), [""; 0]);
    assert_eq!(
        ids(&[failed, "--source=orders", "--since=2026-02-01T00:00:00Z"]),
        ["b-kafka"]
    );

    let rows = list(&[failed]);
    for (row, range) in rows.iter().zip([
        serde_json::json!({
            "path": "/spool/a.log", "inode": null, "start_byte": 8, "end_byte": 64,
        }),
        serde_json::json!({
            "path": "/var/log/app.log", "inode": 12, "start_byte": 0, "end_byte": 500,
        }),
        serde_json::json!({
            "topic": "orders", "partition": 3, "start_offset": 100, "end_offset": 219,
            "consumer_group": "vtop",
        }),
    ]) {
        assert_eq!(row["range"], range);
        let error = row["error_message"].as_str().unwrap();
        assert_eq!(error.replace('\n', " "), ERROR.1);
    }

    let text = passed(ledger.run(&["status", "--source", "o", "--limit", "2"]));
    for part in [
        "batches that match: 43\n",
        "\nbatches that failed, newest first (2 of 3):\n",
        " b8-64 ",
        " b0-500 ",
        "    batch: b-file\n",
        &format!("    error: {}\n", ERROR.1),
    ] {
        assert!(text.contains(part), "{part:?} in {text}");
    }
    assert!(!text.contains("b-kafka"), "over the limit: {text}");
    let text = passed(ledger.run(&["status", "--source", "orders"]));
    assert!(text.starts_with("batches that match: 1\n  failed             1\n"));
    assert!(text.contains(" p3-100-219 "), "{text}");
    // The counts alone, and still a map from state to count.
    assert_eq!(
        passed(ledger.run(&["--json", "status", "--since", "2026-02-01T11:00:00Z"])),
        "{\n  \"failed\": 1,\n  \"replay_required\": 1\n}\n"
    );

    // A list that was cut says so, and one that was not does not.
    let more = "\nThese are the newest 2, and there are more. --limit sets how many are listed.\n";
    let cut = passed(ledger.run(&["list-batches", failed, "--limit", "2"]));
    assert!(cut.ends_with(more), "{cut}");
    let whole = passed(ledger.run(&["list-batches", failed, "--limit", "3"]));
    assert!(!whole.contains("there are more"), "{whole}");
    // `failed` alone leaves most of them out.
    let note = "--state failed,replay_required\n";
    for command in ["status", "list-batches"] {
        let alone = passed(ledger.run(&[command, "--state", "failed"]));
        assert!(alone.contains(note), "{command}: {alone}");
        let both = passed(ledger.run(&[command, failed]));
        assert!(!both.contains("normally"), "{command}: {both}");
    }

    // Recovery hands each range back once more. Why it failed stays, whichever
    // state the engine left the row in.
    let replayed = passed(ledger.run(&["replay"]));
    assert!(replayed.contains("replay_required=3 "), "{replayed}");
    let rows = list(&["--state", "replay_required"]);
    assert_eq!(rows.len(), 3);
    for row in &rows {
        let error = row["error_message"].as_str().unwrap();
        assert_eq!(error.replace('\n', " "), ERROR.1, "{row}");
    }
    let text = passed(ledger.run(&["status"]));
    let shown = format!("    error: {}\n", ERROR.1);
    assert_eq!(text.matches(&shown).count(), 3, "{text}");

    for args in [
        ["--state", "lost"],
        ["--since", "yesterday"],
        ["--limit", "0"],
    ] {
        let out = ledger.run(&[&["list-batches"][..], &args].concat());
        assert_eq!(out.status.code(), Some(2), "{args:?}");
    }
}

/// How the whole-list read answers a ledger.
#[derive(Debug, PartialEq)]
enum Read {
    Rows,
    /// An error: exit status 1 and this text.
    Refused(String),
    /// A value of another type than the column's: a panic with this text,
    /// which its line shows when asked to, and exit status 101.
    Panicked(String),
}

async fn whole_read(store: &Arc<SqliteStateStore>) -> Read {
    let store = store.clone();
    match tokio::spawn(async move { store.list_batches().await }).await {
        Ok(Ok(_)) => Read::Rows,
        Ok(Err(error)) => Read::Refused(error.to_string()),
        Err(join) => {
            let panic = join.into_panic();
            Read::Panicked(panic.downcast_ref::<String>().cloned().unwrap_or_default())
        }
    }
}

/// One row with one unreadable column, each column in turn. A command that
/// read fewer columns than before would pass over a row it used to refuse:
/// a damaged ledger, or one a newer release wrote.
#[tokio::test]
async fn a_row_with_any_unreadable_column_fails_each_command_as_before() {
    const NOT_TEXT: &str = "X'00FF'";
    let columns: &[(&str, &str)] = &[
        ("batch_id", NOT_TEXT),
        ("tenant", NOT_TEXT),
        ("source_type", NOT_TEXT),
        ("source_type", "'carrier-pigeon'"),
        ("source_name", NOT_TEXT),
        ("format", NOT_TEXT),
        ("format", "'papyrus'"),
        ("state", NOT_TEXT),
        ("state", "'archived_twice'"),
        ("progress_start_json", NOT_TEXT),
        ("progress_start_json", "'{}'"),
        // `{}` as SQLite's binary JSON: an index reads this column as JSON, so
        // the database itself refuses a value that is none.
        ("progress_end_json", "X'0C'"),
        ("progress_end_json", "'{}'"),
        ("object_uri", NOT_TEXT),
        ("manifest_uri", NOT_TEXT),
        ("object_sha256", NOT_TEXT),
        ("manifest_sha256", NOT_TEXT),
        ("manifest_version_id", NOT_TEXT),
        ("object_size_bytes", "'many'"),
        ("verification_class", NOT_TEXT),
        ("verification_class", "'trust-me'"),
        ("record_count", "'many'"),
        ("error_message", NOT_TEXT),
        ("owner", NOT_TEXT),
        ("lease_expires_at", NOT_TEXT),
        ("created_at", NOT_TEXT),
        ("updated_at", NOT_TEXT),
        ("sealed_at", NOT_TEXT),
    ];
    let mut refused = 0;
    for (column, value) in columns {
        let ledger = Ledger::new().await;
        ledger.committed(0, 3).await;
        ledger
            .sql(format!(
                "UPDATE batches SET {column} = {value} WHERE batch_id = 'row-00000001'"
            ))
            .await;
        let expected = whole_read(&ledger.store).await;
        for args in [
            &["status"][..],
            &["--json", "status"],
            &["list-batches"],
            &["--json", "list-batches"],
            &["audit-coverage"],
            &["audit-coverage", "--check-storage"],
            &["--json", "audit-coverage"],
            &["scrub"],
            &["--json", "scrub"],
        ] {
            let case = format!("{args:?} with {column} = {value}");
            let mut command = ledger.command(args);
            let out = command.env("VTOP_PANIC_MESSAGE", "1").output().unwrap();
            let (stdout, stderr) = (text(&out.stdout), text(&out.stderr));
            match &expected {
                Read::Rows => {
                    // Nothing is at the mock store, so a check of it fails.
                    let asks = args.contains(&"--check-storage") || args.contains(&"scrub");
                    let code = i32::from(asks);
                    assert_eq!(out.status.code(), Some(code), "{case}: {stderr}");
                    assert!(!stdout.is_empty(), "{case}: no output");
                }
                Read::Refused(message) => {
                    assert_eq!(out.status.code(), Some(1), "{case}: {stderr}");
                    assert!(
                        stderr.contains(&format!("error: {message}\n")),
                        "{case}: expected {message:?} in {stderr}"
                    );
                    assert_eq!(stdout, "", "{case}: printed from an unreadable ledger");
                }
                Read::Panicked(message) => {
                    assert_eq!(out.status.code(), Some(101), "{case}: {stderr}");
                    let lines: Vec<_> = stderr
                        .lines()
                        .filter(|line| line.contains("a thread panicked"))
                        .collect();
                    let [line] = lines[..] else {
                        panic!("{case}: not one line of a panic in {stderr}");
                    };
                    if args.contains(&"--json") {
                        let line: serde_json::Value = serde_json::from_str(line).unwrap();
                        assert_eq!(line["fields"]["panic_message"], **message, "{case}");
                    } else {
                        // The quotes at both ends make it the whole message.
                        let shown = format!(" panic_message={message:?}");
                        assert!(line.contains(&shown), "{case}: expected {shown} in {line}");
                    }
                    assert_eq!(stdout, "", "{case}: printed from an unreadable ledger");
                }
            }
        }
        refused += usize::from(expected != Read::Rows);
    }
    // The class tolerates a value it does not know; every other case fails.
    assert_eq!(refused, columns.len() - 1);
}

/// The oldest of 1,203 rows cannot be read, so the failure comes after two
/// pages were printed. The exit status and stderr say so, and a script that
/// reads only stdout cannot take what it got for the whole ledger.
#[tokio::test]
async fn a_list_that_fails_midway_does_not_parse_as_complete() {
    let ledger = Ledger::new().await;
    ledger.committed(0, 1_203).await;
    ledger
        .sql("UPDATE batches SET state = 'archived_twice' WHERE batch_id = 'row-00000000'".into())
        .await;
    let Read::Refused(message) = whole_read(&ledger.store).await else {
        panic!("an unknown state must be refused");
    };
    let out = ledger.run(&["--json", "list-batches"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(text(&out.stderr).contains(&message));
    let stdout = text(&out.stdout);
    assert!(
        serde_json::from_str::<serde_json::Value>(&stdout).is_err(),
        "a list cut short parses as a complete one"
    );
    let out = ledger.run(&["list-batches"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(text(&out.stderr).contains(&message));
}

/// Run `args` and close its output after one line, as `| head -n 1` does.
fn first_line(ledger: &Ledger, args: &[&str]) -> (Option<i32>, String) {
    let mut child = ledger
        .command(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn vtopctl");
    let mut stdout = child.stdout.take().unwrap();
    let mut byte = [0];
    while std::io::Read::read(&mut stdout, &mut byte).unwrap() == 1 && byte != *b"\n" {}
    drop(stdout);
    let out = child.wait_with_output().unwrap();
    (out.status.code(), text(&out.stderr))
}

/// Each command wrote line by line or piece by piece, so whether it failed
/// depended on whether the reader was gone before the last of them.
#[tokio::test]
async fn a_reader_that_takes_one_line_fails_no_command_and_panics_none() {
    let ledger = Ledger::new().await;
    ledger.committed(0, 40).await;
    let forms = [
        &["list-batches"][..],
        &["--json", "list-batches"],
        &["audit-coverage"],
        &["--json", "audit-coverage"],
    ];
    for args in forms {
        for run in 0..10 {
            let (code, stderr) = first_line(&ledger, args);
            assert_eq!(code, Some(0), "{args:?}, run {run}: {stderr}");
        }
    }
    // Far more than a pipe holds: the command cannot finish, and says why.
    ledger.committed(40, 2_000).await;
    for args in forms {
        let (code, stderr) = first_line(&ledger, args);
        assert_eq!(code, Some(1), "{args:?}: {stderr}");
        assert!(
            stderr.contains("the output could not be written") && !stderr.contains("panicked"),
            "{args:?}: {stderr}"
        );
    }
}

/// `args` on a ledger that goes away while the objects of its first page are
/// asked about: a database failover an hour into the run. The object store has
/// every object, except row 7's if `one_missing`, and they hold nothing.
async fn run_losing_the_ledger(ledger: &Ledger, args: &[&str], one_missing: bool) -> Output {
    let dir = ledger.dir.path().display();
    let missing = if one_missing {
        "00000007.raw.gz"
    } else {
        "no-object-is-missing"
    };
    // Stands in for the object store's command-line client. Its answers wait
    // until the ledger is gone.
    let client = ledger.dir.path().join("client");
    std::fs::write(
        &client,
        format!(
            "#!/bin/sh\n[ \"$1\" = --version ] && {{ echo aws-cli/2; exit; }}\n\
             : > '{dir}/asked'\nwhile [ ! -e '{dir}/gone' ]; do sleep 0.05; done\n\
             case \"$*\" in *{missing}*) echo missing >&2; exit 1;; esac\n\
             echo '{{\"ContentLength\": 900}}'\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&client, std::fs::Permissions::from_mode(0o755)).unwrap();
    let config = ledger.config();
    let with_client = std::fs::read_to_string(&config).unwrap().replace(
        "backend: mock",
        &format!("backend: awscli\n  command_binary: '{}'", client.display()),
    );
    std::fs::write(&config, with_client).unwrap();
    ledger.impatient();

    let child = std::process::Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")))
        .args(args)
        .arg("--config")
        .arg(&config)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn vtopctl");
    // Read while it runs: a report of 501 rows is more than a pipe holds.
    let reading = std::thread::spawn(move || child.wait_with_output().unwrap());
    let started = Instant::now();
    while !ledger.dir.path().join("asked").exists() {
        assert!(started.elapsed() < Duration::from_secs(60), "not asked");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    ledger
        .sql("ALTER TABLE batches RENAME TO batches_gone".into())
        .await;
    std::fs::write(ledger.dir.path().join("gone"), "").unwrap();
    reading.join().unwrap()
}

/// What was found, and how far the check came, are printed, and nothing looks
/// like a check that ended. Lost data the audit saw is in the metrics whatever
/// stopped it after that; without any, last night's metrics stay.
#[tokio::test]
async fn a_storage_check_whose_ledger_goes_away_keeps_what_it_found() {
    const ROWS: u32 = 501;
    const BEFORE: &str = "vtop_coverage_audit_passed 1\n";
    for (hole, one_missing) in [(false, true), (true, false), (true, true), (false, false)] {
        for json in [false, true] {
            let case = format!("hole {hole}, one missing {one_missing}, json {json}");
            let ledger = Ledger::new().await;
            ledger.committed(0, ROWS).await;
            if hole {
                // The last file's first range failed, and its second one was
                // committed: 501 batches to check, as without it.
                ledger.committed(ROWS, ROWS + 1).await;
                ledger
                    .sql(
                        "UPDATE batches SET source_name = file.source_name, \
                         progress_start_json = json_set(file.progress_start_json, \
                             '$.start_byte', 4000, '$.end_byte', 4000), \
                         progress_end_json = json_set(file.progress_end_json, \
                             '$.start_byte', 4000, '$.end_byte', 8000, '$.file_size', 8000) \
                         FROM (SELECT * FROM batches WHERE batch_id = 'row-00000500') AS file \
                         WHERE batches.batch_id = 'row-00000501'; \
                         UPDATE batches SET state = 'failed' WHERE batch_id = 'row-00000500'"
                            .into(),
                    )
                    .await;
            }
            let metrics = ledger.dir.path().join("coverage.prom");
            std::fs::write(&metrics, BEFORE).unwrap();
            let args = [
                "--json",
                "audit-coverage",
                "--check-storage",
                "--metrics-file",
            ];
            let args = [&args[usize::from(!json)..], &[metrics.to_str().unwrap()]].concat();
            let out = run_losing_the_ledger(&ledger, &args, one_missing).await;

            let (stdout, stderr) = (text(&out.stdout), text(&out.stderr));
            assert_eq!(out.status.code(), Some(1), "{case}: {stderr}");
            let found = hole || one_missing;
            assert_eq!(
                stderr.contains("coverage.prom was left as it was"),
                !found,
                "{case}: {stderr}"
            );
            let published = std::fs::read_to_string(&metrics).unwrap();
            if found {
                // -1: not checked. No object was found missing, and not every
                // one was asked about.
                let storage = if one_missing { 1 } else { -1 };
                let storage = format!("vtop_coverage_audit_storage_findings {storage}");
                let holes = format!(
                    "vtop_coverage_audit_failed_holes{{source_type=\"file\"}} {}",
                    u8::from(hole)
                );
                for line in ["vtop_coverage_audit_passed 0", &storage, &holes] {
                    assert!(
                        published.lines().any(|published| published == line),
                        "{case}: no {line:?} in:\n{published}"
                    );
                }
            } else {
                assert_eq!(published, BEFORE, "{case}");
            }
            if json {
                let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
                assert_eq!(report["ledger_rows"], ROWS + u32::from(hole), "{case}");
                assert_eq!(report["units"].as_array().unwrap().len(), ROWS as usize);
                let storage = report["storage"].as_array().unwrap();
                assert_eq!(storage.len(), usize::from(one_missing), "{case}");
                if one_missing {
                    assert_eq!(storage[0]["batch_id"], "row-00000007");
                }
                let stop = &report["storage_incomplete"];
                assert_eq!((&stop["checked"], &stop["of"]), (&500.into(), &ROWS.into()));
                assert!(stop["error"].as_str().unwrap().contains("batches"));
            } else {
                assert_eq!(
                    stdout.contains("(row-00000007): not readable"),
                    one_missing,
                    "{case}: {stdout}"
                );
                assert!(
                    stdout.contains("storage: INCOMPLETE: 500 of 501 committed batch(es) checked"),
                    "{case}: {stdout}"
                );
                let verdict = if found { "FAILED" } else { "INCOMPLETE" };
                assert!(
                    stdout.ends_with(&format!("coverage audit {verdict}\n")),
                    "{case}: {stdout}"
                );
            }
        }
    }
}

/// The ledger goes away after the verdict, before the storage check has listed
/// what it has to ask about: nothing was checked, and the audit says so.
#[tokio::test]
async fn a_storage_check_that_cannot_list_the_ledger_has_checked_nothing() {
    const BEFORE: &str = "vtop_coverage_audit_passed 1\n";
    let ledger = Ledger::new().await;
    ledger.committed(0, 3).await;
    // The audit reads the digests after the ledger. This one is a pipe, so the
    // audit waits there until the ledger is gone.
    let digests = ledger.dir.path().join("digests");
    let digest = write_digest(&digests, "2026-01-01T00:00:00+00:00", &[]).unwrap();
    let whole = std::fs::read(&digest).unwrap();
    std::fs::remove_file(&digest).unwrap();
    let made = std::process::Command::new("mkfifo").arg(&digest).status();
    assert!(made.unwrap().success());
    let metrics = ledger.dir.path().join("coverage.prom");
    std::fs::write(&metrics, BEFORE).unwrap();
    let child = ledger
        .command(&[
            "audit-coverage",
            "--check-storage",
            "--digest-dir",
            digests.to_str().unwrap(),
            "--metrics-file",
            metrics.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let started = Instant::now();
    let mut pipe = loop {
        // Refused as long as nobody has the pipe open to read.
        let opened = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&digest);
        if let Ok(pipe) = opened {
            break pipe;
        }
        assert!(started.elapsed() < Duration::from_secs(60), "not read");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    ledger
        .sql("ALTER TABLE batches RENAME TO batches_gone".into())
        .await;
    pipe.write_all(&whole).unwrap();
    drop(pipe);

    let out = child.wait_with_output().unwrap();
    let (stdout, stderr) = (text(&out.stdout), text(&out.stderr));
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(
        stdout.contains("storage: INCOMPLETE: 0 of 3 committed batch(es) checked"),
        "{stdout}"
    );
    assert!(stdout.ends_with("coverage audit INCOMPLETE\n"), "{stdout}");
    assert!(stderr.contains("coverage.prom was left as it was"));
    assert_eq!(std::fs::read_to_string(&metrics).unwrap(), BEFORE);
}

/// The same for a scrub, and its next run goes on after the last batch the
/// report names. Until then no clean run's metrics stand beside its findings.
#[tokio::test]
async fn a_scrub_whose_ledger_goes_away_keeps_what_it_found() {
    const ROWS: u32 = 501;
    const BEFORE: &str = "vtop_scrub_last_run_findings 0\n";
    for (with_metrics, json) in [(true, false), (true, true), (false, true)] {
        let ledger = Ledger::new().await;
        ledger.committed(0, ROWS).await;
        let cursor = ledger.dir.path().join("scrub.cursor");
        let metrics = ledger.dir.path().join("scrub.prom");
        std::fs::write(&metrics, BEFORE).unwrap();
        let mut args = vec!["scrub", "--cursor-file", cursor.to_str().unwrap()];
        if with_metrics {
            args.extend(["--metrics-file", metrics.to_str().unwrap()]);
        }
        if json {
            args.push("--json");
        }
        // The objects hold nothing, so every batch is a finding.
        let out = run_losing_the_ledger(&ledger, &args, false).await;
        let (stdout, stderr) = (text(&out.stdout), text(&out.stderr));
        assert_eq!(out.status.code(), Some(1), "{stderr}");
        assert!(
            stderr.contains("only 500 of 501 batch(es) checked"),
            "{stderr}"
        );
        assert!(!stderr.contains("was left as it was"), "{stderr}");
        // It waited for the ledger, which it says once.
        let waits = stderr.matches("scrub waiting: ").count();
        assert_eq!(waits, 1, "{stderr}");
        assert!(stderr.contains("tries again for 4s"), "{stderr}");
        let published = || std::fs::read_to_string(&metrics).unwrap();
        if with_metrics {
            let text = published();
            assert!(text.contains("_last_run_findings 500\n"), "{text}");
            assert!(text.contains("_last_success_timestamp_seconds 0\n"));
            assert!(text.contains("_last_pass_complete_timestamp_seconds 0\n"));
            assert!(!text.contains("_last_finding_timestamp_seconds 0\n"));
        } else {
            assert_eq!(published(), BEFORE);
        }
        let saved = std::fs::read_to_string(&cursor).unwrap();
        assert!(saved.contains("row-00000499"), "{saved}");
        if json {
            let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
            let stop = &report["incomplete"];
            assert_eq!((&stop["checked"], &stop["of"]), (&500.into(), &ROWS.into()));
            assert!(stop["error"].as_str().unwrap().contains("batches"));
            assert_eq!(report["checked"], 500);
            assert_eq!(report["findings"].as_array().unwrap().len(), 500);
            assert_eq!(report["cursor"]["next_after"], "row-00000499");
        } else {
            for line in [
                "scrub.cursor: the next run resumes after row-00000499\n",
                "scrub: INCOMPLETE: 500 of 501 batch(es) checked, then the scrub stopped: ",
            ] {
                assert!(stdout.contains(line), "{line} is not in {stdout}");
            }
            assert!(stdout.ends_with("scrub FAILED\n"), "{stdout}");
        }

        // The ledger is back: the batch that was not checked, and only it.
        ledger
            .sql("ALTER TABLE batches_gone RENAME TO batches".into())
            .await;
        let mut again = vec!["--json"];
        again.extend(args.iter().filter(|arg| **arg != "--json"));
        let out = ledger
            .command_with_config_as_it_is(&again)
            .output()
            .unwrap();
        let (stdout, stderr) = (text(&out.stdout), text(&out.stderr));
        assert_eq!(out.status.code(), Some(1), "{stderr}");
        let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
        assert!(report.get("incomplete").is_none(), "{stdout}");
        assert_eq!(report["checked"], 1, "{stdout}");
        assert_eq!(report["findings"][0]["batch_id"], "row-00000500");
        assert_eq!(report["cursor"]["pass_complete"], true);
        if with_metrics {
            let text = published();
            assert!(text.contains("_last_run_findings 1\n"), "{text}");
            // Every finding of both runs, each counted once.
            let counted: u64 = text
                .lines()
                .filter(|line| line.starts_with("vtop_scrub_objects_total"))
                .map(|line| line.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
                .sum();
            assert_eq!(counted, u64::from(ROWS), "{text}");
        }
    }
}

/// A ledger with `files` batches whose objects are in a store on disk.
async fn archived(files: usize) -> Ledger {
    let ledger = Ledger::new().await;
    let at = ledger.dir.path();
    std::fs::create_dir(at.join("src")).unwrap();
    for n in 0..files {
        std::fs::write(at.join(format!("src/{n:04}.log")), format!("line {n}\n")).unwrap();
    }
    let config = ledger.config();
    let archive = std::fs::read_to_string(&config)
        .unwrap()
        .replace("app.log", "src/*.log")
        .replace(
            "backend: mock",
            &format!("backend: localfs\n  local_path: '{}/store'", at.display()),
        );
    std::fs::write(&config, archive).unwrap();
    let archive = ["process-once", "--source", "file"];
    passed(
        ledger
            .command_with_config_as_it_is(&archive)
            .output()
            .unwrap(),
    );
    assert_eq!(ledger.store.list_batches().await.unwrap().len(), files);
    ledger
}

/// A scrub that cannot write its report, for a reader that is gone or a full
/// disk behind stdout, says so and exits 1. The metrics file has its result
/// all the same and the cursor moves on: put back, it would keep every run on
/// the same slice for as long as the disk is full.
#[tokio::test]
async fn a_scrub_whose_report_cannot_be_written_publishes_its_metrics() {
    for damaged in [false, true] {
        let ledger = archived(3).await;
        if damaged {
            damage_the_first(&ledger).await;
        }
        let at = ledger.dir.path();
        let (cursor, metrics) = (at.join("scrub.cursor"), at.join("scrub.prom"));
        std::fs::write(&metrics, "vtop_scrub_last_run_findings 7\n").unwrap();
        let args = [
            "scrub",
            "--limit",
            "2",
            "--cursor-file",
            cursor.to_str().unwrap(),
            "--metrics-file",
            metrics.to_str().unwrap(),
        ];
        let findings = usize::from(damaged);
        let stderr = without_a_reader(ledger.command_with_config_as_it_is(&args));
        let counted = format!("2 batch(es) checked, {findings} finding(s)");
        assert!(
            stderr.contains("the output could not be written") && stderr.contains(&counted),
            "{stderr}"
        );
        assert!(!stderr.contains("put back"), "{stderr}");
        let published = std::fs::read_to_string(&metrics).unwrap();
        let last_run = format!("vtop_scrub_last_run_findings {findings}\n");
        assert!(published.contains(&last_run), "{published}");

        // The next run has the rest of the pass.
        let again = [&["--json"], &args[..]].concat();
        let out = ledger.command_with_config_as_it_is(&again).output();
        let report: serde_json::Value = serde_json::from_str(&passed(out.unwrap())).unwrap();
        assert_eq!(report["checked"], 1, "{report:#}");
        assert_eq!(report["pass_complete"], true, "{report:#}");
    }
}

/// Without a metrics file the report was the only place for a finding, so the
/// cursor does not pass one whose report was not written.
#[tokio::test]
async fn a_finding_that_is_written_nowhere_is_found_again() {
    let ledger = archived(3).await;
    damage_the_first(&ledger).await;
    let cursor = ledger.dir.path().join("scrub.cursor");
    let args = [
        "scrub",
        "--limit",
        "2",
        "--cursor-file",
        cursor.to_str().unwrap(),
    ];
    let stderr = without_a_reader(ledger.command_with_config_as_it_is(&args));
    assert!(
        stderr.contains("the output could not be written")
            && stderr.contains("2 batch(es) checked, 1 finding(s)"),
        "{stderr}"
    );

    let again = [&["--json"], &args[..]].concat();
    let out = ledger
        .command_with_config_as_it_is(&again)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let report: serde_json::Value = serde_json::from_str(&text(&out.stdout)).unwrap();
    assert_eq!(
        report["findings"].as_array().unwrap().len(),
        1,
        "{report:#}"
    );
}

/// The audit record says whether the cursor moved, also for a run that found
/// nothing and for one that could not print its report.
#[tokio::test]
async fn the_audit_record_says_whether_the_cursor_moved() {
    let ledger = archived(3).await;
    let at = ledger.dir.path();
    let (cursor, audit) = (at.join("scrub.cursor"), at.join("audit.jsonl"));
    let args = [
        "scrub",
        "--limit",
        "2",
        "--cursor-file",
        cursor.to_str().unwrap(),
    ];
    let scrub = || {
        let mut command = ledger.command_with_config_as_it_is(&args);
        command.env("VTOP_AUDIT_LOG", &audit);
        command
    };
    let mut runs = 0;
    let mut recorded = |outcome: &str, moved: bool, passed: bool| {
        runs += 1;
        let text = std::fs::read_to_string(&audit).unwrap();
        assert_eq!(text.lines().count(), runs, "{text}");
        let record: serde_json::Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
        assert_eq!(record["action"], "scrub.cursor", "{record:#}");
        assert_eq!(record["outcome"], outcome, "{record:#}");
        assert_eq!(record["after"]["cursor_moved"], moved, "{record:#}");
        assert_eq!(record["after"]["passed"], passed, "{record:#}");
    };

    // Into the pass, and to its end, which is a move back to no batch.
    passed(scrub().output().unwrap());
    recorded("success", true, true);
    passed(scrub().output().unwrap());
    recorded("success", true, true);
    // The same without a reader: the command fails after the cursor moved.
    without_a_reader(scrub());
    recorded("success", true, false);
    without_a_reader(scrub());
    recorded("success", true, false);

    // A finding in the first batch that is written nowhere holds the cursor.
    damage_the_first(&ledger).await;
    without_a_reader(scrub());
    recorded("failure", false, false);
    // Once it is reported the cursor moves on.
    assert_eq!(scrub().output().unwrap().status.code(), Some(1));
    recorded("success", true, false);
}

/// Other bytes in the object of the ledger's first batch, in batch-id order.
async fn damage_the_first(ledger: &Ledger) {
    let rows = ledger.store.list_batches().await.unwrap();
    let first = rows.into_iter().min_by(|a, b| a.batch_id.cmp(&b.batch_id));
    let uri = first.unwrap().object_uri.unwrap();
    let key = uri.strip_prefix("s3://").unwrap();
    let object = ledger.dir.path().join("store").join(key);
    let mut bytes = std::fs::read(&object).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(&object, bytes).unwrap();
}

/// What a command whose standard output nobody reads says on standard error
/// before it exits 1.
fn without_a_reader(mut command: Command) -> String {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let out = command
        .stdout(writer)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
        .wait_with_output()
        .unwrap();
    let stderr = text(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    stderr
}

/// A scrub that had found nothing when its ledger went away is not in the
/// metrics, so it does not count: the cursor goes back, and the next run
/// checks the same batches again and publishes them.
#[tokio::test]
async fn a_clean_scrub_whose_ledger_goes_away_leaves_the_metrics_and_the_cursor() {
    const FILES: usize = 501;
    const BEFORE: &str = "vtop_scrub_last_run_findings 0\n";
    let ledger = archived(FILES).await;
    ledger.impatient();
    let at = ledger.dir.path();
    let run = |args: &[&str]| ledger.command_with_config_as_it_is(args).output().unwrap();

    let (cursor, metrics) = (at.join("scrub.cursor"), at.join("scrub.prom"));
    std::fs::write(&metrics, BEFORE).unwrap();
    let args = [
        "scrub",
        "--cursor-file",
        cursor.to_str().unwrap(),
        "--metrics-file",
        metrics.to_str().unwrap(),
    ];
    // Slow enough that the ledger is gone well before its second page is due.
    let slowly = [&args[..], &["--max-objects-per-sec", "50"]].concat();
    let child = ledger
        .command_with_config_as_it_is(&slowly)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let reading = std::thread::spawn(move || child.wait_with_output().unwrap());
    let started = Instant::now();
    while !cursor.exists() {
        assert!(started.elapsed() < Duration::from_secs(60), "no progress");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    ledger
        .sql("ALTER TABLE batches RENAME TO batches_gone".into())
        .await;
    let out = reading.join().unwrap();
    let (stdout, stderr) = (text(&out.stdout), text(&out.stderr));
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("0 finding(s), and only 500 of 501 batch(es) checked"),
        "{stderr}"
    );
    assert!(stderr.contains("scrub.prom was left as it was"), "{stderr}");
    assert!(
        stdout.contains("scrub.cursor: the next run starts at the first batch\n"),
        "{stdout}"
    );
    assert!(stdout.ends_with("scrub INCOMPLETE\n"), "{stdout}");
    assert_eq!(std::fs::read_to_string(&metrics).unwrap(), BEFORE);
    // It was a first run: put back, there is no cursor file.
    assert!(!cursor.exists());

    ledger
        .sql("ALTER TABLE batches_gone RENAME TO batches".into())
        .await;
    let stdout = passed(run(&[&["--json"], &args[..]].concat()));
    let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(report["checked"], FILES);
    assert_eq!(report["cursor"]["pass_complete"], true);
    let published = std::fs::read_to_string(&metrics).unwrap();
    assert!(
        !published.contains("_last_pass_complete_timestamp_seconds 0\n"),
        "{published}"
    );
}
