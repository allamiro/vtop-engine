//! A watched file renamed to a name no source pattern matches is read to its
//! end by the engine that was reading it.
//!
//! `logrotate` with a pattern for `app.log` alone is the common case: the file
//! becomes `app.log-20260101`, a new `app.log` is created, and whatever the
//! engine had not read by the rename is reachable only through the descriptor
//! it kept. The adapter's own tests (`file_source::follow_tests`) hold each
//! rule of that. These run the real `vtopctl`, line by line and with
//! `whole_file`, on a SQLite ledger and, when `VTOP_TEST_POSTGRES` names a role
//! that may create databases, on PostgreSQL (`--features postgres`; they drop
//! and create the `vtop_renamed_*` databases):
//!
//! - the engine is stopped with SIGSTOP while the file grows and is renamed, so
//!   that every line written then is unread at the rename;
//! - the engine is not running at the rename: the lines are not archived, and
//!   both `run` and `process-once` say so;
//! - a new file that a pattern matches is given the inode number of an archived
//!   one that was deleted, and starts with the same lines: it is not that one
//!   renamed, and is archived from its start;
//! - a ledger of v0.10.x or v0.11.x, whose rows have no digest of what was read,
//!   and a file whose times say that it was made after that;
//! - a range failed, its file was replaced by one with the same inode number and
//!   the same pages, and the range of that one is archived: the first stays named;
//! - the same for a syslog spool, and with failed ranges of both files, whichever
//!   of the two begins lower;
//! - with `--features failpoints`, the engine is killed while it archives the
//!   rest of the renamed file, before and after the ledger has a row for it.
#![cfg(unix)]

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use vtop_core::state_machine::BatchState;
use vtop_core::types::ProgressMarker;
use vtop_state::{SqliteStateStore, StateStore};

/// How long the engine may take over anything it is waited for: a debug build
/// on a shared runner. The fault these tests are for never ends at all.
const BOUND: Duration = Duration::from_secs(90);

/// Lines archived before the rename, and lines not read by then.
const READ: usize = 1_000;
const UNREAD: usize = 30_000;

#[derive(Clone, Copy, Debug)]
enum LedgerKind {
    Sqlite,
    #[cfg_attr(not(feature = "postgres"), allow(dead_code))]
    Postgres,
}

enum Ledger {
    Sqlite(PathBuf),
    #[cfg(feature = "postgres")]
    Postgres(String),
}

fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

#[cfg(feature = "postgres")]
fn postgres_ledger(name: &str) -> Option<Ledger> {
    let Ok(admin) = std::env::var("VTOP_TEST_POSTGRES") else {
        eprintln!("VTOP_TEST_POSTGRES not set; skipping {name} on PostgreSQL");
        return None;
    };
    // One at a time: CREATE DATABASE copies template1, which must be idle.
    static CREATE: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _one = CREATE.lock().unwrap_or_else(|e| e.into_inner());
    let (base, _) = admin.rsplit_once('/').unwrap();
    let url = format!("{base}/vtop_renamed_{name}");
    block_on(async {
        vtop_state::migrate_state_store(&admin).await.unwrap();
        let on = vtop_state::PgStateStore::connect(&admin).await.unwrap();
        for sql in [
            format!("DROP DATABASE IF EXISTS vtop_renamed_{name}"),
            format!("CREATE DATABASE vtop_renamed_{name}"),
        ] {
            // `execute_raw` takes literals; a test process is short.
            on.execute_raw(Box::leak(sql.into_boxed_str()))
                .await
                .unwrap();
        }
        vtop_state::migrate_state_store(&url).await.unwrap();
    });
    Some(Ledger::Postgres(url))
}

#[cfg(not(feature = "postgres"))]
fn postgres_ledger(name: &str) -> Option<Ledger> {
    panic!("built without the postgres feature: no PostgreSQL ledger for {name}")
}

struct Lab {
    dir: tempfile::TempDir,
    ledger: Ledger,
    config: PathBuf,
    /// The path the pattern names, and the name the file is renamed to.
    input: PathBuf,
    rotated: PathBuf,
    /// Another name a pattern matches, that no file has.
    listed: PathBuf,
}

impl Lab {
    /// `None` when the ledger is PostgreSQL and there is none to test on.
    fn new(kind: LedgerKind, name: &str, whole_file: bool) -> Option<Self> {
        let dir = tempfile::tempdir().unwrap();
        let mode = if whole_file { "whole" } else { "lines" };
        let ledger = match kind {
            LedgerKind::Sqlite => Ledger::Sqlite(dir.path().join("state.db")),
            LedgerKind::Postgres => postgres_ledger(&format!("{name}_{mode}"))?,
        };
        let state_store = match &ledger {
            Ledger::Sqlite(path) => format!("\"sqlite://{}\"", path.display()),
            #[cfg(feature = "postgres")]
            Ledger::Postgres(url) => {
                use std::os::unix::fs::PermissionsExt;
                // A PostgreSQL URL is taken only from a secret reference.
                let file = dir.path().join("state-store-url");
                std::fs::write(&file, url).unwrap();
                std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
                format!("{{ file: \"{}\" }}", file.display())
            }
        };
        std::fs::create_dir(dir.path().join("logs")).unwrap();
        let input = dir.path().join("logs/app.log");
        let listed = dir.path().join("logs/found.log");
        let config = dir.path().join("config.yaml");
        std::fs::write(
            &config,
            format!(
                r#"engine:
  name: vtop-renamed-test
  tenant: default
  state_store: {state_store}
  work_dir: "{work}"
  log_level: info
batching:
  max_records: 10000
  max_bytes: 104857600
  max_batch_age_seconds: 1
  idle_poll_interval_ms: 200
compression:
  type: none
checksum:
  algorithm: sha256
sources:
  file:
    enabled: true
    whole_file: {whole_file}
    paths:
      - "{input}"
      - "{listed}"
upload:
  backend: localfs
  local_path: "{store}"
  bucket: "telemetry-data"
  prefix: "renamed"
  region: us-east-1
"#,
                work = dir.path().join("work").display(),
                input = input.display(),
                listed = listed.display(),
                store = dir.path().join("store").display(),
            ),
        )
        .unwrap();
        Some(Self {
            rotated: dir.path().join("logs/app.log-20260101"),
            dir,
            ledger,
            config,
            input,
            listed,
        })
    }

    /// An archived file is deleted, once it is quiet for long enough: not here.
    fn delete_after_commit(&self, whole_file: bool) {
        let config = std::fs::read_to_string(&self.config).unwrap();
        let key = format!("    whole_file: {whole_file}\n");
        let with = format!("{key}    delete_after_commit: true\n");
        let now = config.replace(&key, &with);
        assert_ne!(now, config);
        std::fs::write(&self.config, now).unwrap();
    }

    /// The path is a syslog spool's.
    fn is_a_spool(&self) {
        let config = std::fs::read_to_string(&self.config).unwrap();
        let now = config
            .replace("  file:\n", "  syslog_spool:\n")
            .replace("    whole_file: false\n", "");
        assert_ne!(now, config);
        std::fs::write(&self.config, now).unwrap();
    }

    fn vtopctl(&self) -> Command {
        let mut command = Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")));
        command
            .env_remove("RUST_LOG")
            .env_remove("VTOP_LOG_FORMAT")
            .env_remove("VTOP_FAILPOINT")
            .stdin(Stdio::null());
        command
    }

    /// Start `vtopctl run`, to be killed at `failpoint` if there is one.
    fn run(&self, failpoint: Option<&str>) -> Running {
        let log = self.dir.path().join("engine.log");
        let out = std::fs::File::create(&log).unwrap();
        let mut command = self.vtopctl();
        command
            .args(["--log-level", "info", "run", "--config"])
            .arg(&self.config)
            .stdout(out.try_clone().unwrap())
            .stderr(out);
        if let Some(point) = failpoint {
            command.env("VTOP_FAILPOINT", point);
        }
        Running {
            child: command.spawn().expect("spawn vtopctl run"),
            log,
        }
    }

    fn process_once(&self) -> Output {
        let out = self.process_once_or_fail();
        assert!(out.status.success(), "{}", said(&out));
        out
    }

    fn process_once_or_fail(&self) -> Output {
        let config = std::fs::read_to_string(&self.config).unwrap();
        let is_spool = config.contains("  syslog_spool:\n");
        let source = if is_spool { "syslog" } else { "file" };
        self.vtopctl()
            .args(["process-once", "--source", source, "--config"])
            .arg(&self.config)
            .output()
            .unwrap()
    }

    fn audit(&self, options: &[&str]) -> Output {
        self.vtopctl()
            .args(["audit-coverage", "--config"])
            .arg(&self.config)
            .args(options)
            .output()
            .unwrap()
    }

    /// The store takes nothing: a file is in the place of each directory. Or it
    /// does again, with all that it held.
    fn store_is_away(&self, away: bool) {
        let store = self.dir.path().join("store/telemetry-data");
        let kept = self.dir.path().join("kept");
        let _ = std::fs::create_dir(&kept);
        let mut moved = 0;
        for entry in std::fs::read_dir(if away { &store } else { &kept }).unwrap() {
            let entry = entry.unwrap();
            if !entry.file_type().unwrap().is_dir() {
                continue;
            }
            let [there, here] = [&store, &kept].map(|dir| dir.join(entry.file_name()));
            if away {
                std::fs::rename(&there, &here).unwrap();
                std::fs::write(&there, "").unwrap();
            } else {
                std::fs::remove_file(&there).unwrap();
                std::fs::rename(&here, &there).unwrap();
            }
            moved += 1;
        }
        assert!(moved > 0, "nothing was archived before");
    }

    /// Rename the file to a name no pattern matches, as `logrotate` does.
    fn rotate(&self) {
        std::fs::rename(&self.input, &self.rotated).unwrap();
    }

    /// How often each line is in the archive's objects, by its number.
    fn archived(&self) -> BTreeMap<usize, usize> {
        let mut found = BTreeMap::new();
        let mut dirs = vec![self.dir.path().join("store")];
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    dirs.push(path);
                } else if !path.to_string_lossy().ends_with(".json") {
                    // An object still being written may be cut anywhere.
                    let text = std::fs::read(&path).unwrap_or_default();
                    for line in String::from_utf8_lossy(&text).split_inclusive('\n') {
                        let number = line
                            .strip_suffix('\n')
                            .and_then(|l| l.strip_prefix("line-"));
                        if let Some(Ok(number)) = number.map(str::parse) {
                            *found.entry(number).or_default() += 1;
                        }
                    }
                }
            }
        }
        found
    }

    /// The committed ranges of the file with `inode`, sorted. Every row must
    /// name the path it was listed under.
    fn committed(&self, inode: u64) -> Vec<(u64, u64)> {
        let rows = self.rows();
        for (path, ..) in &rows {
            assert_eq!(*path, self.input, "the path of a row: {rows:?}");
        }
        let of_it = rows.into_iter().filter(|(_, of, _)| *of == inode);
        of_it.map(|(_, _, range)| range).collect()
    }

    /// The committed ranges archived under `path`, sorted.
    fn committed_as(&self, path: &Path) -> Vec<(u64, u64)> {
        let of_it = self.rows().into_iter().filter(|(of, ..)| of == path);
        of_it.map(|(_, _, range)| range).collect()
    }

    /// Every row is of a file with this inode number.
    fn archived_with_inode(&self, inode: u64) {
        self.change_markers(
            |column| format!("json_set({column}, '$.inode', {inode})"),
            |column| format!("jsonb_set({column}::jsonb, '{{inode}}', '{inode}')::text"),
            "",
        );
    }

    /// The same, and only of the rows of `path`.
    fn inode_of_rows_of(&self, path: &str, inode: u64) {
        let is_it = |column: &str| format!("CASE WHEN source_name = '{path}' THEN {column}");
        self.change_markers(
            |column| {
                let of_it = is_it(&format!("json_set({column}, '$.inode', {inode})"));
                format!("{of_it} ELSE {column} END")
            },
            |column| {
                let new = format!("jsonb_set({column}::jsonb, '{{inode}}', '{inode}')::text");
                format!("{} ELSE {column} END", is_it(&new))
            },
            "",
        );
    }

    /// No marker has this field.
    fn forget(&self, field: &str) {
        self.change_markers(
            |column| format!("json_remove({column}, '$.{field}')"),
            |column| format!("({column}::jsonb - '{field}')::text"),
            "",
        );
    }

    /// The rows are as v0.11.x wrote them, of a file with this inode number whose
    /// ctime was `seen`. The batch of the last one failed, if one `has_failed`.
    fn left_by_v0_11(&self, inode: u64, seen: &str, has_failed: bool) {
        let failed = "UPDATE batches SET state = 'replay_required' \
                      WHERE created_at = (SELECT MAX(created_at) FROM batches);";
        self.change_markers(
            |column| {
                format!(
                    "json_remove(json_set({column}, '$.inode', {inode}, '$.ctime', '{seen}'), \
                     '$.prefix_digest', '$.born')"
                )
            },
            |column| {
                format!(
                    "(jsonb_set(jsonb_set({column}::jsonb, '{{inode}}', '{inode}'), '{{ctime}}', \
                     '\"{seen}\"') - 'prefix_digest' - 'born')::text"
                )
            },
            if has_failed { failed } else { "" },
        );
        for row in self.batches() {
            for marker in [&row.progress_start, &row.progress_end] {
                assert_eq!(marker.ctime(), Some(seen), "{row:?}");
                assert_eq!(marker.prefix_digest(), None, "{row:?}");
                assert_eq!(marker.born(), None, "{row:?}");
            }
        }
    }

    /// Set the two markers of every row to what the ledger's own expression makes
    /// of them, and run `then`.
    fn change_markers(
        &self,
        sqlite: impl Fn(&str) -> String,
        postgres: impl Fn(&str) -> String,
        then: &str,
    ) {
        let update = |to: &dyn Fn(&str) -> String| {
            let (start, end) = ("progress_start_json", "progress_end_json");
            let (new_start, new_end) = (to(start), to(end));
            format!("UPDATE batches SET {start} = {new_start}, {end} = {new_end}; {then}")
        };
        // `execute_raw` takes literals; a test process is short.
        let run = |sql: String| -> &'static str { Box::leak(sql.into_boxed_str()) };
        block_on(async {
            match &self.ledger {
                Ledger::Sqlite(path) => {
                    SqliteStateStore::connect(&format!("sqlite://{}", path.display()))
                        .await
                        .unwrap()
                        .execute_raw(run(update(&sqlite)))
                        .await
                        .unwrap();
                }
                #[cfg(feature = "postgres")]
                Ledger::Postgres(url) => {
                    // A trigger refuses a change of committed rows.
                    vtop_state::PgStateStore::connect(url)
                        .await
                        .unwrap()
                        .execute_raw(run(format!(
                            "ALTER TABLE batches DISABLE TRIGGER USER; {} \
                             ALTER TABLE batches ENABLE TRIGGER USER",
                            update(&postgres)
                        )))
                        .await
                        .unwrap();
                }
            }
        });
        // Only the ledger that is built in has a use for its own.
        let _ = &postgres;
    }

    /// Every row.
    fn batches(&self) -> Vec<vtop_state::BatchRecord> {
        block_on(async {
            let store: Arc<dyn StateStore> = match &self.ledger {
                Ledger::Sqlite(path) => Arc::new(
                    SqliteStateStore::connect(&format!("sqlite://{}", path.display()))
                        .await
                        .unwrap(),
                ),
                #[cfg(feature = "postgres")]
                Ledger::Postgres(url) => {
                    Arc::new(vtop_state::PgStateStore::connect(url).await.unwrap())
                }
            };
            store.list_batches().await.unwrap()
        })
    }

    /// How many rows are of batches that failed and are still to be archived.
    fn open_rows(&self) -> usize {
        let is_open = |state| matches!(state, BatchState::Failed | BatchState::ReplayRequired);
        let rows = self.batches();
        rows.iter().filter(|row| is_open(row.state)).count()
    }

    /// The path, the inode and the range of every committed row, sorted.
    fn rows(&self) -> Vec<(PathBuf, u64, (u64, u64))> {
        let mut committed = Vec::new();
        for row in self.batches() {
            let ProgressMarker::File {
                path,
                inode: Some(of),
                start_byte,
                ..
            } = &row.progress_start
            else {
                panic!("a file row without a file marker or an inode: {row:?}");
            };
            let ProgressMarker::File { end_byte, .. } = &row.progress_end else {
                panic!("a file row without a file marker: {row:?}");
            };
            if row.state == BatchState::SourceCommitted {
                committed.push((PathBuf::from(path), *of, (*start_byte, *end_byte)));
            }
        }
        committed.sort_unstable();
        committed
    }
}

/// `vtopctl run`, killed if a failed assertion unwinds past it.
struct Running {
    child: Child,
    log: PathBuf,
}

impl Drop for Running {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

impl Running {
    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// The end of the log, for a failure message.
    fn tail(&self) -> String {
        let log = self.log();
        let lines: Vec<&str> = log.lines().collect();
        lines[lines.len().saturating_sub(40)..].join("\n")
    }

    fn signal(&self, signal: &str) {
        let sent = Command::new("kill")
            .arg(format!("-{signal}"))
            .arg(self.child.id().to_string())
            .status()
            .expect("run kill");
        assert!(sent.success(), "kill -{signal} failed");
    }

    /// Wait until `done`, while the engine runs.
    fn until(&mut self, what: &str, mut done: impl FnMut(&Self) -> bool) {
        let started = Instant::now();
        while !done(self) {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!(
                    "vtopctl run ended ({status}) before {what}:\n{}",
                    self.tail()
                );
            }
            assert!(
                started.elapsed() < BOUND,
                "not after {BOUND:?}: {what}\n{}",
                self.tail()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Stop it where it is, and wait until it is stopped.
    fn freeze(&mut self) {
        self.signal("STOP");
        self.until("the engine is stopped", |engine| {
            let state = Command::new("ps")
                .args(["-o", "stat=", "-p"])
                .arg(engine.child.id().to_string())
                .output()
                .unwrap();
            String::from_utf8_lossy(&state.stdout)
                .trim()
                .starts_with('T')
        });
    }

    fn end(&mut self) -> ExitStatus {
        let started = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(
                started.elapsed() < BOUND,
                "still running after {BOUND:?}:\n{}",
                self.tail()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn stop(&mut self) {
        self.signal("TERM");
        let status = self.end();
        assert!(status.success(), "{status}:\n{}", self.tail());
    }
}

/// Append lines `from..to` to `path`, making the file if there is none.
fn write_lines(path: &Path, from: usize, to: usize) {
    let text: String = (from..to).map(|i| format!("line-{i:08}\n")).collect();
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    file.write_all(text.as_bytes()).unwrap();
}

fn said(out: &Output) -> String {
    format!(
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

/// Lines `0..to` that are not archived, counted.
fn missing(archived: &BTreeMap<usize, usize>, to: usize) -> usize {
    (0..to).filter(|i| !archived.contains_key(i)).count()
}

/// Whether sorted `ranges` cover `[0, len)` once each.
fn tiles(ranges: &[(u64, u64)], len: u64) -> bool {
    let end = ranges
        .iter()
        .try_fold(0, |at, &(start, end)| (start == at).then_some(end));
    end == Some(len)
}

/// The engine is frozen, the file grows, it is renamed to a name no pattern
/// matches and a new file takes the path. Once the engine goes on, every line
/// of both files is archived once, with no fault and no replay.
fn a_running_engine_reads_a_renamed_file_to_its_end(kind: LedgerKind) {
    for whole_file in [false, true] {
        let Some(lab) = Lab::new(kind, "running", whole_file) else {
            return;
        };
        write_lines(&lab.input, 0, READ);
        let inode = std::fs::metadata(&lab.input).unwrap().ino();
        let mut engine = lab.run(None);
        engine.until("the first lines are archived", |_| {
            missing(&lab.archived(), READ) == 0
        });

        engine.freeze();
        write_lines(&lab.input, READ, READ + UNREAD);
        lab.rotate();
        let all = READ + UNREAD + 500;
        write_lines(&lab.input, READ + UNREAD, all);
        engine.signal("CONT");

        engine.until("every line of both files is archived", |_| {
            missing(&lab.archived(), all) == 0
        });
        engine.stop();

        let archived = lab.archived();
        let twice = archived.values().filter(|&&n| n > 1).count();
        assert_eq!(
            (archived.len(), twice),
            (all, 0),
            "whole_file {whole_file}: lines, and lines archived twice\n{}",
            engine.tail()
        );
        let ranges = lab.committed(inode);
        let len = std::fs::metadata(&lab.rotated).unwrap().len();
        assert!(
            tiles(&ranges, len),
            "whole_file {whole_file}: {ranges:?} of {len} bytes"
        );
        let new = std::fs::metadata(&lab.input).unwrap();
        assert!(tiles(&lab.committed(new.ino()), new.len()));

        // Nothing of it is left to say at the next start.
        let out = lab.process_once();
        assert!(!said(&out).contains("renamed"), "{}", said(&out));
    }
}

/// What the message tells the operator to do.
#[derive(Clone, Copy, Debug)]
enum Advice {
    /// Have a pattern match the name the file has now.
    AddThePattern,
    /// Rename the file to a name a pattern matches.
    Rename,
}

/// No descriptor outlives the process: what is written to the file while no
/// engine runs, before the rename, is not archived. A start says which file
/// holds it, how much, and what to do; the new file is read as ever. Doing
/// that archives the rest, and nothing a second time.
fn a_start_says_what_a_file_renamed_while_stopped_still_holds(kind: LedgerKind) {
    for (whole_file, advice) in [
        (false, Advice::AddThePattern),
        (true, Advice::AddThePattern),
        (false, Advice::Rename),
        (true, Advice::Rename),
    ] {
        let name = format!("stopped_{advice:?}").to_lowercase();
        let Some(lab) = Lab::new(kind, &name, whole_file) else {
            return;
        };
        write_lines(&lab.input, 0, READ);
        lab.process_once();
        assert_eq!(missing(&lab.archived(), READ), 0);

        let archived = std::fs::metadata(&lab.input).unwrap().len();
        write_lines(&lab.input, READ, READ + 200);
        let unread = std::fs::metadata(&lab.input).unwrap().len() - archived;
        lab.rotate();
        let all = READ + 200 + 300;
        write_lines(&lab.input, READ + 200, all);

        let warning = format!(
            "{unread} bytes of {} are not archived",
            lab.rotated.display()
        );
        let once = lab.process_once();
        assert!(said(&once).contains(&warning), "{}", said(&once));
        let stdout = String::from_utf8_lossy(&once.stdout);
        assert!(
            stdout.contains("1 file(s) were renamed or removed since they were last read"),
            "whole_file {whole_file}: {stdout}"
        );
        assert_eq!(
            missing(&lab.archived(), all),
            200,
            "whole_file {whole_file}"
        );

        assert!(said(&once).contains("To archive the rest, stop the engine"));
        match advice {
            Advice::AddThePattern => {
                let config = std::fs::read_to_string(&lab.config).unwrap();
                let listed = lab.listed.display().to_string();
                let now = config.replace(&listed, &lab.rotated.display().to_string());
                assert_ne!(now, config);
                std::fs::write(&lab.config, now).unwrap();
            }
            Advice::Rename => std::fs::rename(&lab.rotated, &lab.listed).unwrap(),
        }
        let case = format!("whole_file {whole_file}, {advice:?}");
        for _ in 0..2 {
            let out = lab.process_once();
            assert!(
                !said(&out).contains("are not archived:"),
                "{case}: {}",
                said(&out)
            );
            let archived = lab.archived();
            let twice = archived.values().filter(|&&n| n > 1).count();
            assert_eq!((missing(&archived, all), twice), (0, 0), "{case}");
        }
    }
}

/// The archived file is deleted while no engine runs, and the next new file
/// gets its inode number and starts with all that it held. It was taken for the
/// archived file renamed: no row of the new one covered those bytes, and
/// nothing said so. With `delete_after_commit` no file is recognised, and it
/// was archived from its start before too.
///
/// The new file is a real one, made after the old one was deleted. Which number
/// it gets is up to the filesystem and to what else creates files meanwhile, so
/// the old one's row is given that number.
fn a_new_file_with_the_inode_of_a_deleted_one_is_archived_from_its_start(kind: LedgerKind) {
    for whole_file in [false, true] {
        for (delete, lines) in [(false, 3), (false, READ), (true, 3)] {
            let name = format!("reused_{lines}_{delete}");
            let Some(lab) = Lab::new(kind, &name, whole_file) else {
                return;
            };
            if delete {
                lab.delete_after_commit(whole_file);
            }
            write_lines(&lab.input, 0, lines);
            lab.process_once();
            assert_eq!(missing(&lab.archived(), lines), 0, "the control");

            // Still there with the delete on too: its quiet period is not over.
            std::fs::remove_file(&lab.input).unwrap();
            write_lines(&lab.listed, 0, lines + 5);
            let new = std::fs::metadata(&lab.listed).unwrap();
            lab.archived_with_inode(new.ino());
            assert!(!lab.committed(new.ino()).is_empty(), "the control");
            let out = lab.process_once();

            let case = format!("whole_file {whole_file}, {name}:\n{}", said(&out));
            let ranges = lab.committed_as(&lab.listed);
            assert!(tiles(&ranges, new.len()), "{ranges:?}, {case}");
            let archived = lab.archived();
            assert!((0..lines).all(|line| archived[&line] == 2), "{case}");
            assert!(
                (lines..lines + 5).all(|line| archived[&line] == 1),
                "{case}"
            );
            let not_it = "nothing shows that it is that file renamed";
            assert_eq!(said(&out).contains(not_it), !delete, "{case}");
        }
    }
}

/// The ledger was written by v0.10.x or v0.11.x, whose rows have the ctime of a
/// read and no digest of what was read. The times of the file say that it was made
/// after that: its clock was set back, or it is on overlayfs. Of a file that was no
/// longer than a page that page holds every byte, and the bytes decide: it is read
/// on, the failed range is archived once, and its row is closed. With other bytes
/// it is a new file. Of a longer file nothing tells: it is archived again from its
/// start, once, and the failed range is named at every start.
fn a_file_of_an_older_ledger_is_told_by_its_page(kind: LedgerKind) {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Now {
        Same,
        Grown,
        /// And no batch had failed: the first to ask is the pass that reads.
        Committed,
        Replaced,
        /// Grown too, and longer than a page.
        Long,
    }
    for whole_file in [false, true] {
        for now in [
            Now::Same,
            Now::Grown,
            Now::Committed,
            Now::Replaced,
            Now::Long,
        ] {
            let name = format!("no_digest_{now:?}").to_lowercase();
            let Some(lab) = Lab::new(kind, &name, whole_file) else {
                return;
            };
            let lines = if now == Now::Long { READ } else { 3 };
            let len = || std::fs::metadata(&lab.input).unwrap().len();
            write_lines(&lab.input, 0, lines);
            lab.process_once();
            let archived = len();
            write_lines(&lab.input, lines, lines + 2);
            lab.process_once();
            let failed = len();
            assert_eq!(
                lab.committed_as(&lab.input),
                [(0, archived), (archived, failed)],
                "the control"
            );
            match now {
                Now::Same => {}
                Now::Grown | Now::Committed | Now::Long => {
                    write_lines(&lab.input, lines + 2, lines + 5)
                }
                Now::Replaced => {
                    let text = std::fs::read_to_string(&lab.input).unwrap();
                    std::fs::remove_file(&lab.input).unwrap();
                    std::fs::write(&lab.input, text.replace("line", "LINE")).unwrap();
                }
            }
            let file = std::fs::metadata(&lab.input).unwrap();
            let born = chrono::DateTime::<chrono::Utc>::from(file.created().unwrap());
            let seen = (born - chrono::Duration::hours(1)).to_rfc3339();
            let has_failed = now != Now::Committed;
            lab.left_by_v0_11(file.ino(), &seen, has_failed);
            assert_eq!(lab.open_rows(), usize::from(has_failed), "the control");

            let starts = [(); 3].map(|()| said(&lab.process_once()));
            let case = format!("whole_file {whole_file}, {now:?}:\n{}", starts.concat());
            let ranges = lab.committed_as(&lab.input);
            let is_it = !matches!(now, Now::Replaced | Now::Long);
            if is_it {
                assert!(tiles(&ranges, len()), "{ranges:?}, {case}");
            } else {
                assert_eq!(ranges, [(0, archived), (0, len())], "{case}");
            }
            assert_eq!(lab.open_rows(), usize::from(!is_it), "{case}");
            for start in &starts {
                let named = start.contains("will not be re-read");
                assert_eq!(named, !is_it, "{case}");
                // It can be archived all the same, and the line says where to look.
                let has_both = |line: &str| {
                    line.contains("will not be re-read")
                        && line.contains("`vtopctl audit-coverage` shows whether")
                };
                let is_told = start.lines().any(has_both);
                assert!(is_told || now != Now::Long, "{case}");
                assert!(!start.contains("was not handed back"), "{case}");
            }
            let made_again = |said: &String| said.contains("file replaced at the same inode");
            let made_again = starts.iter().filter(|said| made_again(said)).count();
            assert_eq!(made_again, usize::from(now == Now::Long), "{case}");
        }
    }
}

/// The store was away and a range failed. The file is replaced while no engine
/// runs: the new one has the old one's inode number, its first page and its page
/// below the end of the range, and other lines in between. It fails too, and is
/// archived once the store is back. That does not archive the range of the old
/// file: its row stays open, every start names it, and the audit fails from then
/// on.
///
/// The digests of the two rows tell, or else that the files were made at two
/// times. Where the rows have neither, the engine closes the row and says so once,
/// and the audit lists the range as undecided from then on.
fn a_range_that_was_lost_with_its_file_stays_named(kind: LedgerKind) {
    for whole_file in [false, true] {
        for (has_digest, says_when, delete) in [
            (true, true, false),
            (true, false, true),
            (false, true, false),
            (false, true, true),
            (false, false, false),
        ] {
            let name = format!("lost_{has_digest}_{says_when}_{delete}");
            let Some(lab) = Lab::new(kind, &name, whole_file) else {
                return;
            };
            if delete {
                lab.delete_after_commit(whole_file);
            }
            let case = format!("whole_file {whole_file}, {name}");
            write_lines(&lab.input, 0, READ);
            lab.process_once();
            let start = std::fs::metadata(&lab.input).unwrap().len();
            if !has_digest {
                // As an earlier release left it: what is read on has none either.
                lab.forget("prefix_digest");
            }
            write_lines(&lab.input, READ, 2 * READ);
            let end = std::fs::metadata(&lab.input).unwrap().len();
            lab.store_is_away(true);
            lab.process_once_or_fail();
            let failed: Vec<_> = lab
                .batches()
                .into_iter()
                .filter(|row| row.state != BatchState::SourceCommitted)
                .collect();
            assert!(!failed.is_empty(), "{case}: the control");
            for row in &failed {
                let marker = &row.progress_end;
                assert_eq!(marker.prefix_digest().is_some(), has_digest, "{case}");
                assert!(marker.born().is_some(), "{case}: the control");
            }

            let mut text = std::fs::read_to_string(&lab.input).unwrap();
            for line in READ + 100..READ + 300 {
                let other = format!("line-{:08}", line + 50_000);
                text = text.replace(&format!("line-{line:08}"), &other);
            }
            std::fs::remove_file(&lab.input).unwrap();
            // In another tick of the file system's clock.
            std::thread::sleep(Duration::from_millis(50));
            std::fs::write(&lab.input, text).unwrap();
            let new = std::fs::metadata(&lab.input).unwrap();
            assert_eq!(new.len(), end, "{case}: the control");
            lab.archived_with_inode(new.ino());

            let mut starts = vec![said(&lab.process_once_or_fail())];
            lab.store_is_away(false);
            starts.push(said(&lab.process_once()));
            let archived = lab.archived();
            let lost = missing(&archived, 2 * READ);
            assert_eq!(lost, 200, "{case}: the control:\n{}", starts.concat());
            let mut new_lines = READ + 50_100..READ + 50_300;
            let is_there = new_lines.all(|line| archived.contains_key(&line));
            assert!(is_there, "{case}: the new file:\n{}", starts.concat());
            let rows = lab.batches();
            let ends = |row: &&vtop_state::BatchRecord| {
                row.progress_end.tail_fingerprint() == failed[0].progress_end.tail_fingerprint()
            };
            let mut later = rows.iter().filter(ends);
            let is_archived = |row: &vtop_state::BatchRecord| {
                row.state == BatchState::SourceCommitted
                    && row.progress_end.content_fingerprint()
                        == failed[0].progress_end.content_fingerprint()
            };
            assert!(
                later.any(is_archived),
                "{case}: with both pages, the control"
            );
            let range = format!("[{start}, {end})");
            let kind = if has_digest { "hole" } else { "undecided" };
            let audit = lab.audit(&[]);
            let printed = said(&audit);
            assert!(!audit.status.success(), "{case}:\n{printed}");
            let is_listed = printed.contains(&format!("{kind} {range}"));
            assert!(is_listed, "{case}:\n{printed}");
            if !says_when {
                lab.forget("born");
            }
            starts.push(said(&lab.process_once()));
            starts.push(said(&lab.process_once()));

            let all = format!("{case}:\n{}", starts.concat());
            let is_told = has_digest || says_when;
            for (nth, start) in starts.iter().enumerate() {
                let is_named = start.contains("will not be re-read");
                assert_eq!(is_named, is_told || nth <= 1, "start {nth}, {all}");
                let closes = start.contains("is taken as archived, without proof");
                assert_eq!(closes, !is_told && nth == 2, "start {nth}, {all}");
            }
            assert_eq!(lab.open_rows() > 0, is_told, "{all}");
            let rows = lab.batches();
            for row in rows.iter().filter(|_| !is_told) {
                if failed.iter().any(|old| old.batch_id == row.batch_id) {
                    let error = row.error_message.clone().unwrap_or_default();
                    let why = "; closed without proof that its range is archived: batch ";
                    let (first, _) = error.split_once(why).expect(&error);
                    assert!(!first.is_empty(), "{error}, {all}");
                }
            }

            for (options, passes) in [(&[][..], false), (&["--allow-undecided"][..], !has_digest)] {
                let audit = lab.audit(options);
                let printed = said(&audit);
                let at = format!("{options:?}, {all}\n{printed}");
                assert_eq!(audit.status.success(), passes, "{at}");
                assert!(printed.contains(&format!("{kind} {range}")), "{at}");
                let verdict = "coverage audit PASSED, 1 range undecided";
                assert_eq!(printed.contains(verdict), passes, "{at}");
            }
        }
    }
}

/// `run` says the same as `process-once` does at its start.
fn a_running_engine_says_what_was_renamed_before_it_started(kind: LedgerKind) {
    let Some(lab) = Lab::new(kind, "restarted", false) else {
        return;
    };
    write_lines(&lab.input, 0, READ);
    let mut engine = lab.run(None);
    engine.until("the first lines are archived", |_| {
        missing(&lab.archived(), READ) == 0
    });
    engine.stop();
    write_lines(&lab.input, READ, READ + 200);
    lab.rotate();
    write_lines(&lab.input, READ + 200, READ + 500);

    let mut engine = lab.run(None);
    engine.until("the new file is archived", |_| {
        lab.archived().contains_key(&(READ + 499))
    });
    engine.stop();
    let warning = format!("of {} are not archived", lab.rotated.display());
    assert_eq!(
        engine.log().matches(&warning).count(),
        1,
        "{}",
        engine.tail()
    );
    // The advice followed, with `run`.
    std::fs::rename(&lab.rotated, &lab.listed).unwrap();
    let mut engine = lab.run(None);
    engine.until("the rest is archived", |_| {
        missing(&lab.archived(), READ + 500) == 0
    });
    engine.stop();
    let archived = lab.archived();
    let twice = archived.values().filter(|&&n| n > 1).count();
    assert_eq!(twice, 0, "{}", engine.tail());
}

/// Kill the engine at `point` of the second batch, which holds the rest of a
/// file renamed while the engine was frozen.
#[cfg(feature = "failpoints")]
fn killed_over_the_rest(lab: &Lab, point: &str) {
    use std::os::unix::process::ExitStatusExt;
    write_lines(&lab.input, 0, READ);
    let mut engine = lab.run(Some(&format!("{point}:2")));
    engine.until("the first lines are committed", |engine| {
        missing(&lab.archived(), READ) == 0 && engine.log().contains("source_committed")
    });
    engine.freeze();
    write_lines(&lab.input, READ, READ + 2_000);
    lab.rotate();
    // Empty, so that the second batch is of the renamed file.
    std::fs::write(&lab.input, "").unwrap();
    engine.signal("CONT");
    let status = engine.end();
    assert_eq!(
        status.signal(),
        Some(9),
        "{point}: {status}\n{}",
        engine.tail()
    );
    assert!(engine.log().contains(&format!("failpoint {point} fired")));
}

/// Killed before the ledger has a row for the rest: nothing tells the next
/// start of it but the file itself, which it finds, and names.
#[cfg(feature = "failpoints")]
fn killed_before_the_rest_has_a_row_the_next_start_names_the_file(kind: LedgerKind) {
    for whole_file in [false, true] {
        let Some(lab) = Lab::new(kind, "before_row", whole_file) else {
            return;
        };
        killed_over_the_rest(&lab, vtop_cli::failpoints::BEFORE_INSERT);
        let out = lab.process_once();
        let warning = format!("of {} are not archived", lab.rotated.display());
        assert!(said(&out).contains(&warning), "{}", said(&out));
        assert!(said(&out).contains("1 file(s) were renamed or removed"));
    }
}

/// Killed at any step after that: the row names the file by inode, and the
/// next start archives what is missing of it from under its new name.
#[cfg(feature = "failpoints")]
fn killed_once_the_rest_has_a_row_the_next_start_archives_it(kind: LedgerKind) {
    use vtop_cli::failpoints;
    for (case, point) in [
        failpoints::AFTER_INSERT,
        failpoints::AFTER_LEDGER_CHECKSUMMED,
        failpoints::BEFORE_SOURCE_COMMIT,
        failpoints::AFTER_SOURCE_COMMIT_BEFORE_LEDGER,
    ]
    .into_iter()
    .enumerate()
    {
        for whole_file in [false, true] {
            let Some(lab) = Lab::new(kind, &format!("row_{case}"), whole_file) else {
                return;
            };
            killed_over_the_rest(&lab, point);
            let inode = std::fs::metadata(&lab.rotated).unwrap().ino();
            let len = std::fs::metadata(&lab.rotated).unwrap().len();
            let mut said_at_start = String::new();
            for _ in 0..3 {
                said_at_start.push_str(&said(&lab.process_once()));
            }
            assert_eq!(
                missing(&lab.archived(), READ + 2_000),
                0,
                "{point}, whole_file {whole_file}:\n{said_at_start}"
            );
            let ranges = lab.committed(inode);
            assert!(
                tiles(&ranges, len),
                "{point}, whole_file {whole_file}: {ranges:?} of {len} bytes"
            );
            assert!(
                !said_at_start.contains("not archived"),
                "{point}, whole_file {whole_file}:\n{said_at_start}"
            );
        }
    }
}

/// A syslog spool of which a range has failed is replaced while no engine runs:
/// the new one has its inode number, its first page and its length, and other
/// lines from there on. A spool's rows have no digest, so that it was made at
/// another time is all that tells. It is archived from its start, and the failed
/// range is named, and the audit cannot decide on it and fails. Where the ledger
/// does not say when it was made, the new one is read on at the old position, and
/// lines of it are never archived: that is the limit.
fn a_new_spool_with_the_inode_of_the_old_one_is_archived_from_its_start(kind: LedgerKind) {
    for says_when in [true, false] {
        let name = format!("spool_again_{says_when}");
        let Some(lab) = Lab::new(kind, &name, false) else {
            return;
        };
        lab.is_a_spool();
        write_lines(&lab.input, 0, READ);
        lab.process_once();
        let start = std::fs::metadata(&lab.input).unwrap().len();
        write_lines(&lab.input, READ, 2 * READ);
        let end = std::fs::metadata(&lab.input).unwrap().len();
        lab.store_is_away(true);
        lab.process_once_or_fail();
        assert!(lab.open_rows() > 0, "the control");
        lab.store_is_away(false);

        let mut text = std::fs::read_to_string(&lab.input).unwrap();
        for line in (500..700).chain(READ + 100..READ + 300) {
            let other = format!("line-{:08}", line + 50_000);
            text = text.replace(&format!("line-{line:08}"), &other);
        }
        std::fs::remove_file(&lab.input).unwrap();
        // In another tick of the file system's clock.
        std::thread::sleep(Duration::from_millis(50));
        std::fs::write(&lab.input, text).unwrap();
        let new = std::fs::metadata(&lab.input).unwrap();
        assert_eq!(new.len(), end, "the control");
        lab.archived_with_inode(new.ino());
        if !says_when {
            lab.forget("born");
        }

        let starts = [(); 2].map(|()| said(&lab.process_once()));
        let case = format!("{name}:\n{}", starts.concat());
        let archived = lab.archived();
        let has = |mut lines: std::ops::Range<usize>| lines.all(|n| archived.contains_key(&n));
        assert_eq!(has(50_500..50_700), says_when, "{case}");
        assert!(has(READ + 50_100..READ + 50_300), "{case}");
        let replaced = "file replaced at the same inode (this one was made at";
        assert_eq!(starts[0].contains(replaced), says_when, "{case}");
        assert!(!starts[1].contains(replaced), "{case}");
        assert_eq!(
            starts[0].contains("will not be re-read"),
            says_when,
            "{case}"
        );
        if says_when {
            let audit = lab.audit(&[]);
            let printed = said(&audit);
            assert!(!audit.status.success(), "{case}\n{printed}");
            let undecided = format!("undecided [{start}, {end})");
            assert!(printed.contains(&undecided), "{case}\n{printed}");
        }
    }
}

/// A range of a file failed, the file is replaced, and a range of the new one
/// failed as well: a start hands both back, and the source takes one position for
/// a path. The new file has the inode number and the first page of the old one.
/// Whichever of the two ranges begins lower, and if they begin at one byte, the
/// new one is archived, and every start names the old one, which stays open. It
/// was read from the new file before, so that the row of the old one was closed
/// for bytes that were never in it, and no line said so.
fn a_lost_range_is_not_read_from_the_new_file(kind: LedgerKind) {
    #[derive(Clone, Copy, Debug)]
    enum Source {
        Lines,
        WholeFile,
        Spool,
    }
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Lower {
        Old,
        New,
        Neither,
    }
    // Batches of so many lines, and all lines are of one length.
    let end_of = |lines: usize| (lines * "line-00000000\n".len()) as u64;
    for source in [Source::Lines, Source::WholeFile, Source::Spool] {
        for lower in [Lower::Old, Lower::New, Lower::Neither] {
            let name = format!("both_failed_{source:?}_{lower:?}").to_lowercase();
            let whole_file = matches!(source, Source::WholeFile);
            let Some(lab) = Lab::new(kind, &name, whole_file) else {
                return;
            };
            if matches!(source, Source::Spool) {
                lab.is_a_spool();
            }
            let config = std::fs::read_to_string(&lab.config).unwrap();
            let max = format!("max_records: {READ}\n");
            std::fs::write(&lab.config, config.replace("max_records: 10000\n", &max)).unwrap();
            // So that there is a store that can be away.
            write_lines(&lab.listed, 90_000, 90_003);
            lab.process_once();

            let (archived, failed) = match lower {
                Lower::New => (READ, 2 * READ),
                Lower::Old | Lower::Neither => (0, READ),
            };
            write_lines(&lab.input, 0, archived);
            lab.process_once();
            write_lines(&lab.input, archived, failed);
            lab.store_is_away(true);
            lab.process_once_or_fail();
            let mut old_rows = lab.batches();
            old_rows.retain(|row| row.state != BatchState::SourceCommitted);
            let old_range = format!("b{}-{}", end_of(archived), end_of(failed));
            let range_of = |row: &vtop_state::BatchRecord| row.progress_end.range_token();
            // It can have failed more than once.
            let ranges: BTreeSet<_> = old_rows.iter().map(range_of).collect();
            let only = BTreeSet::from([old_range.clone()]);
            assert_eq!(ranges, only, "{name}: the control");

            // The new one: the same first page, and other lines after it.
            let mut text = std::fs::read_to_string(&lab.input).unwrap();
            for line in (500..700).chain(READ + 100..READ + 300) {
                let other = format!("line-{:08}", line + 50_000);
                text = text.replace(&format!("line-{line:08}"), &other);
            }
            std::fs::remove_file(&lab.input).unwrap();
            // In another tick of the file system's clock.
            std::thread::sleep(Duration::from_millis(50));
            std::fs::write(&lab.input, text).unwrap();
            let new = std::fs::metadata(&lab.input).unwrap();
            let of_path = lab.input.display().to_string();
            lab.inode_of_rows_of(&of_path, new.ino());

            let mut starts = Vec::new();
            if lower == Lower::Old {
                // All of the new file is archived, and more of it fails.
                lab.store_is_away(false);
                starts.push(said(&lab.process_once()));
                write_lines(&lab.input, READ, 2 * READ);
                lab.store_is_away(true);
            }
            starts.push(said(&lab.process_once_or_fail()));
            let new_rows = lab.batches().into_iter().filter(|row| {
                let is_old = old_rows.iter().any(|old| old.batch_id == row.batch_id);
                row.state != BatchState::SourceCommitted && !is_old
            });
            let new_rows: Vec<_> = new_rows.collect();
            let from: BTreeSet<_> = new_rows.iter().map(range_of).collect();
            let first = if lower == Lower::Old { end_of(READ) } else { 0 };
            let first = format!("b{first}-");
            let is_there = from.iter().any(|range| range.starts_with(&first));
            assert!(is_there, "{name}: the control: {from:?}");
            lab.store_is_away(false);
            for _ in 0..3 {
                starts.push(said(&lab.process_once()));
            }

            let case = format!("{name}:\n{}", starts.join("\n== the next start\n"));
            for (nth, start) in starts.iter().enumerate() {
                let is_error = |line: &&str| line.contains("it will not be re-read");
                let named: Vec<_> = start.lines().filter(is_error).collect();
                assert_eq!(named.len(), 1, "start {nth}: {named:#?}\n{case}");
                assert!(named[0].contains(&old_range), "start {nth}, {case}");
                // And `process-once` says so itself.
                let is_told = start.contains("1 range(s) that failed earlier could not be read");
                assert!(is_told, "start {nth}, {case}");
                // Nor does another line promise that it is tried again. The source can have
                // refused the position for both ranges: then the one of the new file is
                // promised, and it is archived in the same start, the first with the store.
                let promises: Vec<_> = start
                    .lines()
                    .filter(|line| line.contains("is not given up"))
                    .collect();
                let is_of_the_new = |line: &&str| {
                    let mut ranges = from.iter();
                    ranges.any(|range| line.contains(&format!("range {range} of ")))
                };
                assert!(promises.iter().all(is_of_the_new), "start {nth}, {case}");
                let is_first = nth + 3 == starts.len();
                assert!(
                    promises.len() <= usize::from(is_first),
                    "start {nth}, {case}"
                );
                if lower == Lower::Old {
                    let of_the_old = |line: &&str| line.contains(&old_range);
                    assert!(!promises.iter().any(of_the_old), "start {nth}, {case}");
                }
                if !promises.is_empty() || lower == Lower::Neither && is_first {
                    let is_archived = start.contains("state=source_committed");
                    assert!(is_archived, "start {nth}, {case}");
                }
            }
            let archived = lab.archived();
            let mut lost = 0;
            for line in 0..failed.max(if lower == Lower::Old { 2 * READ } else { 0 }) {
                let is_other = (500..700).contains(&line)
                    || line < failed && (READ + 100..READ + 300).contains(&line);
                let now = if is_other { line + 50_000 } else { line };
                assert!(archived.contains_key(&now), "line {now}, {case}");
                lost += usize::from(!archived.contains_key(&line));
            }
            // Of the old file, what was in the failed range and is in no other.
            assert_eq!(lost, 200, "{case}");
            let mut open = lab.batches();
            open.retain(|row| matches!(row.state, BatchState::Failed | BatchState::ReplayRequired));
            let ids = |rows: &[vtop_state::BatchRecord]| -> BTreeSet<String> {
                rows.iter().map(|row| row.batch_id.clone()).collect()
            };
            let mut expected = ids(&old_rows);
            if !matches!(source, Source::Spool) {
                // The row of a later read of a file up to the same byte stays open
                // beside it: it shows each start that these are not the old bytes.
                let old_end = format!("-{}", end_of(failed));
                let mut shows = new_rows;
                shows.retain(|row| range_of(row).ends_with(&old_end));
                expected.extend(ids(&shows));
            }
            assert_eq!(ids(&open), expected, "{case}");
            let audit = lab.audit(&[]);
            assert!(!audit.status.success(), "{case}\n{}", said(&audit));
        }
    }
}

/// Each case on both ledgers, as tests of their own. Without the `postgres`
/// feature there are no PostgreSQL ones, rather than some that pass untested.
macro_rules! on_each_ledger {
    ($($(#[$when:meta])* $name:ident),+ $(,)?) => {
        mod sqlite {
            $($(#[$when])* #[test] fn $name() { super::$name(super::LedgerKind::Sqlite) })+
        }
        #[cfg(feature = "postgres")]
        mod postgres {
            $($(#[$when])* #[test] fn $name() { super::$name(super::LedgerKind::Postgres) })+
        }
    };
}

on_each_ledger!(
    a_running_engine_reads_a_renamed_file_to_its_end,
    a_start_says_what_a_file_renamed_while_stopped_still_holds,
    a_running_engine_says_what_was_renamed_before_it_started,
    a_new_file_with_the_inode_of_a_deleted_one_is_archived_from_its_start,
    a_file_of_an_older_ledger_is_told_by_its_page,
    a_range_that_was_lost_with_its_file_stays_named,
    a_new_spool_with_the_inode_of_the_old_one_is_archived_from_its_start,
    a_lost_range_is_not_read_from_the_new_file,
    #[cfg(feature = "failpoints")]
    killed_before_the_rest_has_a_row_the_next_start_names_the_file,
    #[cfg(feature = "failpoints")]
    killed_once_the_rest_has_a_row_the_next_start_archives_it,
);
