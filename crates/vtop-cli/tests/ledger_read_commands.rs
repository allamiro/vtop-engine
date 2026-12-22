//! `status`, `list-batches` and `audit-coverage` over a whole ledger (#736).
//!
//! They used to load every row before they printed anything. These tests run
//! the real `vtopctl` on a SQLite ledger (`ledger_read_memory.rs` measures the
//! memory it takes) and pin:
//!
//! - what `status` and `list-batches` print is what the whole list gives;
//! - a row this release cannot read fails each command as it did when the
//!   rows were loaded together, whichever column it is;
//! - a `list-batches` that fails after its first page leaves no JSON that
//!   parses as a complete answer;
//! - a reader that closes the pipe early makes no command fail over a short
//!   report, and none panic over a long one;
//! - a storage check whose ledger goes away keeps what it found and says how
//!   far it came. The metrics file then says that data is lost, or, when
//!   nothing was found, stays as it was.
#![cfg(unix)]

#[path = "support/ledger.rs"]
mod support;

use std::os::unix::fs::PermissionsExt;
use std::process::{Output, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use support::Ledger;
use vtop_state::{BatchRecord, SqliteStateStore, StateStore};

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn passed(out: Output) -> String {
    assert!(out.status.success(), "{}", text(&out.stderr));
    text(&out.stdout)
}

/// What `status` printed when it held every row.
fn whole_status(rows: &[BatchRecord], json: bool) -> String {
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
    out
}

/// What `list-batches` printed when it held every row.
fn whole_list(rows: &[BatchRecord], json: bool) -> String {
    if json {
        let v: Vec<_> = rows
            .iter()
            .map(|b| {
                serde_json::json!({
                    "batch_id": b.batch_id,
                    "state": b.state.as_str(),
                    "source_type": b.source_type.as_str(),
                    "source_name": b.source_name,
                    "object_uri": b.object_uri,
                    "record_count": b.record_count,
                })
            })
            .collect();
        return serde_json::to_string_pretty(&v).unwrap() + "\n";
    }
    let mut out = format!("{:<18} {:<10} {:<14} SOURCE\n", "STATE", "RECORDS", "TYPE");
    for b in rows {
        out += &format!(
            "{:<18} {:<10} {:<14} {}\n",
            b.state,
            b.record_count.unwrap_or(0),
            b.source_type,
            b.source_name
        );
    }
    out
}

/// Byte for byte, on an empty ledger, one row, exactly one page of rows, and
/// more than two pages with several states, a missing object and a name that
/// JSON has to escape.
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
                .sql(
                    "UPDATE batches SET state = 'failed', object_uri = NULL, record_count = NULL \
                     WHERE batch_id IN ('row-00000003', 'row-00000777'); \
                     UPDATE batches SET state = 'superseded', source_name = 'a \"b\"' || char(10) || 'c' \
                     WHERE batch_id = 'row-00000501'"
                        .into(),
                )
                .await;
        }
        let list = ledger.store.list_batches().await.unwrap();
        assert_eq!(list.len(), rows as usize);
        for (args, json) in [(&[][..], false), (&["--json"][..], true)] {
            let run = |command: &str| passed(ledger.run(&[args, &[command]].concat()));
            // Not `assert_eq!`: a failure would print both ledgers.
            assert!(
                run("status") == whole_status(&list, json),
                "status, {rows} rows, json {json}"
            );
            assert!(
                run("list-batches") == whole_list(&list, json),
                "list-batches, {rows} rows, json {json}"
            );
        }
    }
}

/// How the whole-list read answers a ledger.
#[derive(Debug, PartialEq)]
enum Read {
    Rows,
    /// An error: exit status 1 and this text.
    Refused(String),
    /// A value of another type than the column's: a panic with this text,
    /// exit status 101.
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
        ] {
            let case = format!("{args:?} with {column} = {value}");
            let out = ledger.run(args);
            let (stdout, stderr) = (text(&out.stdout), text(&out.stderr));
            match &expected {
                Read::Rows => {
                    // Nothing is at the mock store, so its check fails.
                    let code = i32::from(args.contains(&"--check-storage"));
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
                    assert!(
                        stderr.contains(message),
                        "{case}: expected {message:?} in {stderr}"
                    );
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

    let child = std::process::Command::new(env!("CARGO_BIN_EXE_vtopctl"))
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
