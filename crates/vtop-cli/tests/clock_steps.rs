//! What a restart reads after the host's clock was stepped back while the
//! engine ran (an NTP step, a real-time clock reset, a restored VM) (#714).
//!
//! The ledger row a source resumes from is the one CREATED last, by
//! `created_at`. A row stamped with the bare wall clock after a step back
//! sorts below the rows written before it, so an older row looks newest and
//! the restart takes its end. After a `copytruncate` (the same inode, new
//! content) that is the old content's end: once the file has grown past it,
//! what lies between was never read.
//!
//! Invariant (safety): after a restart every line of the file is in the
//! archive, whatever the clock did. A line archived twice is allowed only
//! where the file cannot be told from the one before it.
//!
//! Every case runs the engine, its file or spool adapter and its ledger. Only
//! the clock is a stand-in ([`Engine::set_seal_clock`]). The same cases run on
//! PostgreSQL when `VTOP_TEST_POSTGRES` names a role that may create databases
//! on a throwaway server (`--features postgres`); they drop and create the
//! `vtop_clock_*` databases.

use std::collections::{BTreeMap, VecDeque};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use vtop_adapters::base::{DiscoveredSource, ReadResult, SourceAdapter};
use vtop_cli::testkit::file_config;
use vtop_cli::Engine;
use vtop_core::config::{StreamsConfig, SyslogSpoolConfig, VtopConfig};
use vtop_core::errors::VtopError;
use vtop_core::types::{CompressionType, ProgressMarker, SourceType, TelemetryFormat};
use vtop_state::{CommittedKafkaOffset, SqliteStateStore};

const HOUR: i64 = 3600;
/// Every line, newline included.
const LINE: usize = 64;
/// Lines in the first 4 KiB, the most a content fingerprint covers.
const PAGE: usize = 4096 / LINE;
/// The first content: archived through line 1,024 before the clock steps.
const OLD: usize = 1024;
/// The second: archived through line 256, then grown to 1,200.
const NEW: usize = 256;
const GROWN: usize = 1200;

/// The host's clock: the real one, moved by a number of seconds.
#[derive(Clone, Default)]
struct HostClock(Arc<AtomicI64>);

impl HostClock {
    fn step(&self, seconds: i64) {
        self.0.fetch_add(seconds, Ordering::SeqCst);
    }
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::Utc::now() + chrono::Duration::seconds(self.0.load(Ordering::SeqCst))
    }
}

/// The ledger a case runs on.
#[derive(Clone)]
enum Ledger {
    Sqlite(PathBuf),
    #[cfg(feature = "postgres")]
    Postgres(String),
}

impl Ledger {
    /// Run SQL on the ledger as someone who can write it. The text is leaked
    /// because `execute_raw` takes literals; a test process is short.
    async fn sql(&self, sql: String) {
        let sql: &'static str = Box::leak(sql.into_boxed_str());
        match self {
            Ledger::Sqlite(path) => {
                SqliteStateStore::connect(&format!("sqlite://{}", path.display()))
                    .await
                    .unwrap()
                    .execute_raw(sql)
                    .await
                    .unwrap()
            }
            #[cfg(feature = "postgres")]
            Ledger::Postgres(url) => vtop_state::PgStateStore::connect(url)
                .await
                .unwrap()
                .execute_raw(sql)
                .await
                .unwrap(),
        }
    }

    /// Run SQL that changes committed rows, which the engine's own role may
    /// not: PostgreSQL refuses it by a trigger.
    async fn rewrite(&self, sql: String) {
        match self {
            Ledger::Sqlite(_) => self.sql(sql).await,
            #[cfg(feature = "postgres")]
            Ledger::Postgres(_) => {
                self.sql(format!(
                    "ALTER TABLE batches DISABLE TRIGGER USER; {sql}; \
                     ALTER TABLE batches ENABLE TRIGGER USER"
                ))
                .await
            }
        }
    }

    /// The rows by id, in the order they were written.
    async fn written(&self) -> Vec<String> {
        let rows: Vec<(String,)> = match self {
            Ledger::Sqlite(path) => {
                let url = format!("sqlite://{}", path.display());
                sqlx::query_as("SELECT batch_id FROM batches ORDER BY rowid")
                    .fetch_all(&sqlx::SqlitePool::connect(&url).await.unwrap())
                    .await
                    .unwrap()
            }
            #[cfg(feature = "postgres")]
            Ledger::Postgres(url) => {
                sqlx::query_as("SELECT batch_id FROM batches ORDER BY age(xmin) DESC")
                    .fetch_all(&sqlx::PgPool::connect(url).await.unwrap())
                    .await
                    .unwrap()
            }
        };
        rows.into_iter().map(|(id,)| id).collect()
    }

    /// The row written last, stamped as releases to v0.12.6 did on a clock set
    /// back: below every other.
    async fn as_v0_12_6_stamped_it(&self) {
        let last = self.written().await.pop().unwrap();
        self.rewrite(format!(
            "UPDATE batches SET created_at = '2020-01-01T00:00:00.000000000+00:00' \
             WHERE batch_id = '{last}'"
        ))
        .await;
    }

    /// Run an UPDATE of committed rows without changing what tells the order
    /// they were written in: on PostgreSQL that is the transaction that wrote
    /// each last, so each row gets one of its own, oldest first.
    async fn each_row_in_turn(&self, update: &str) {
        for id in self.written().await {
            self.rewrite(format!("{update} WHERE batch_id = '{id}'"))
                .await;
        }
    }

    /// Set the inode number in the markers of one row.
    async fn set_inode(&self, batch_id: &str, inode: u64) {
        let set = |column: &str| match self {
            Ledger::Sqlite(_) => format!("{column} = json_set({column}, '$.inode', {inode})"),
            #[cfg(feature = "postgres")]
            Ledger::Postgres(_) => {
                format!("{column} = jsonb_set({column}::jsonb, '{{inode}}', '{inode}')::text")
            }
        };
        self.rewrite(format!(
            "UPDATE batches SET {}, {} WHERE batch_id = '{batch_id}'",
            set("progress_start_json"),
            set("progress_end_json")
        ))
        .await;
    }

    /// What the troubleshooting page's query says of this ledger.
    async fn clock_query(&self) -> Vec<(String, String, i64, i64)> {
        let query = |first_line| -> &'static str {
            Box::leak(on_the_page("sql", first_line).into_boxed_str())
        };
        match self {
            Ledger::Sqlite(path) => {
                let url = format!("sqlite://{}", path.display());
                sqlx::query_as(query("-- SQLite"))
                    .fetch_all(&sqlx::SqlitePool::connect(&url).await.unwrap())
                    .await
                    .unwrap()
            }
            #[cfg(feature = "postgres")]
            Ledger::Postgres(url) => sqlx::query_as(query("-- PostgreSQL"))
                .fetch_all(&sqlx::PgPool::connect(url).await.unwrap())
                .await
                .unwrap(),
        }
    }

    /// Make every row one an old release wrote, without `fields`.
    async fn forget(&self, fields: &[&str]) {
        for column in ["progress_start_json", "progress_end_json"] {
            let value = match self {
                Ledger::Sqlite(_) => {
                    let paths: Vec<String> = fields.iter().map(|f| format!("'$.{f}'")).collect();
                    format!("json_remove({column}, {})", paths.join(", "))
                }
                #[cfg(feature = "postgres")]
                Ledger::Postgres(_) => {
                    let minus: String = fields.iter().map(|f| format!(" - '{f}'")).collect();
                    format!("({column}::jsonb{minus})::text")
                }
            };
            self.each_row_in_turn(&format!("UPDATE batches SET {column} = {value}"))
                .await;
        }
    }
}

/// The block of the troubleshooting page that starts with `first_line`.
fn on_the_page(language: &str, first_line: &str) -> String {
    let page = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/operate/troubleshooting.md"),
    )
    .unwrap();
    let fence = format!("```{language}\n");
    let from = page
        .find(&format!("{fence}{first_line}\n"))
        .unwrap_or_else(|| panic!("the page has no block that starts with {first_line}"));
    let block = &page[from + fence.len()..];
    block[..block.find("```").unwrap()].to_owned()
}

/// What the ledger's markers know of a file's content, by release.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Rows {
    /// As this release writes them.
    Current,
    /// As v0.6.0 and earlier wrote them: the inode and the length only.
    NoFingerprints,
}

/// Which pages of the second content repeat the first content's.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Same {
    /// The first 4 KiB.
    first_page: bool,
    /// The 4 KiB that end where the first content ended.
    page_at_old_end: bool,
}

const NOTHING_SAME: Same = Same {
    first_page: false,
    page_at_old_end: false,
};

/// Line `i` of the first (`new` false) or second content, newline included.
fn line(new: bool, i: usize, same: Same) -> String {
    let text = if i < PAGE && same.first_page {
        format!("page shared at the start, line {i:06}")
    } else if (OLD - PAGE..OLD).contains(&i) && same.page_at_old_end {
        format!("page shared at the old end, line {i:06}")
    } else {
        format!(
            "{} content, line {i:06}",
            if new { "second" } else { "first" }
        )
    };
    format!("{text:<width$}\n", width = LINE - 1)
}

fn lines(new: bool, range: std::ops::Range<usize>, same: Same) -> String {
    range.map(|i| line(new, i, same)).collect()
}

/// What became of the second content's own lines after the restart.
#[derive(Debug, PartialEq)]
enum Outcome {
    /// Each archived exactly once.
    Once,
    /// None missing; this many archived more than once.
    Twice(usize),
    /// This many never archived, the first and last of them by number.
    Skipped {
        count: usize,
        first: usize,
        last: usize,
    },
}

struct Lab {
    dir: tempfile::TempDir,
    ledger: Ledger,
    clock: HostClock,
    input: PathBuf,
    kind: SourceType,
    compression: (CompressionType, i32),
    /// A file source beside the spools.
    beside: Option<PathBuf>,
}

impl Lab {
    async fn new(ledger: LedgerKind, kind: SourceType, name: &str) -> Option<Self> {
        let dir = tempfile::tempdir().unwrap();
        let ledger = match ledger {
            LedgerKind::Sqlite => Ledger::Sqlite(dir.path().join("state.db")),
            LedgerKind::Postgres => postgres_ledger(name).await?,
        };
        let input = dir.path().join("app.log");
        Some(Self {
            dir,
            ledger,
            clock: HostClock::default(),
            input,
            kind,
            compression: (CompressionType::None, 0),
            beside: None,
        })
    }

    fn config(&self, delete: Option<u64>) -> VtopConfig {
        // The pattern also matches the file an operator recovers lines into.
        let paths = vec![format!("{}*", self.input.display())];
        let mut cfg = file_config(
            self.dir.path().join("work").to_str().unwrap(),
            "sqlite::memory:",
            paths.clone(),
            "localfs",
        );
        match &self.ledger {
            Ledger::Sqlite(path) => {
                cfg.engine.state_store = format!("sqlite://{}", path.display()).into();
            }
            #[cfg(feature = "postgres")]
            Ledger::Postgres(url) => {
                // The engine takes a PostgreSQL URL only from a secret
                // reference, and the environment is shared by every test.
                let file = self.dir.path().join("state-store-url");
                std::fs::write(&file, url).unwrap();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600))
                        .unwrap();
                }
                cfg.engine.state_store = vtop_core::config::StateStoreConfig::File(
                    vtop_core::config::StateStoreFileRef {
                        file: file.to_string_lossy().into_owned(),
                    },
                );
            }
        }
        cfg.upload.local_path = Some(self.store().to_string_lossy().into_owned());
        (cfg.compression.kind, cfg.compression.level) = self.compression;
        if self.kind == SourceType::SyslogSpool {
            let file = cfg.sources.file.take().zip(self.beside.as_ref());
            cfg.sources.file = file.map(|(mut file, path)| {
                file.paths = vec![path.display().to_string()];
                file
            });
            cfg.sources.syslog_spool = Some(SyslogSpoolConfig {
                enabled: true,
                paths,
            });
        } else if let (Some(quiet), Some(file)) = (delete, cfg.sources.file.as_mut()) {
            file.delete_after_commit = true;
            file.delete_quiet_seconds = quiet;
            // Off Linux there is no open-file check to pass.
            file.delete_without_open_check = !cfg!(target_os = "linux");
        }
        cfg
    }

    fn store(&self) -> PathBuf {
        self.dir.path().join("store")
    }

    /// Start an engine on this ledger and recover, as `run` does.
    async fn start(&self, delete: Option<u64>) -> Engine {
        let mut engine = Engine::new(self.config(delete), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let clock = self.clock.clone();
        engine.set_seal_clock(move || clock.now());
        engine.recover().await.unwrap();
        engine
    }

    async fn pass(&self, engine: &mut Engine) {
        for outcome in engine.process_once(self.kind.clone()).await.unwrap() {
            assert!(
                outcome.committed || outcome.record_count == 0,
                "{outcome:?}"
            );
        }
    }

    /// Replace the content in place, as `copytruncate` does.
    fn truncate_and_write(&self, content: &str) {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&self.input)
            .unwrap();
        f.write_all(content.as_bytes()).unwrap();
    }

    fn append(&self, content: &str) {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&self.input)
            .unwrap();
        f.write_all(content.as_bytes()).unwrap();
    }

    /// How often each line is in the archive's objects.
    fn archived(&self) -> BTreeMap<String, usize> {
        fn walk(dir: &Path, out: &mut BTreeMap<String, usize>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(&path, out);
                } else if !path.to_string_lossy().ends_with(".json") {
                    let mut object = std::fs::read(&path).unwrap();
                    if object.starts_with(&[0x1f, 0x8b]) {
                        let gzip = std::process::Command::new("gzip")
                            .arg("-dc")
                            .stdin(std::fs::File::open(&path).unwrap())
                            .output()
                            .unwrap();
                        assert!(gzip.status.success(), "{gzip:?}");
                        object = gzip.stdout;
                    }
                    for l in String::from_utf8(object).unwrap().lines() {
                        *out.entry(format!("{l}\n")).or_default() += 1;
                    }
                }
            }
        }
        let mut out = BTreeMap::new();
        walk(&self.store(), &mut out);
        out
    }

    /// The `created_at` of every manifest in the archive.
    fn manifests(&self, dir: &Path, out: &mut Vec<chrono::DateTime<chrono::Utc>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                self.manifests(&path, out);
            } else if path.to_string_lossy().ends_with(".manifest.json") {
                let manifest: serde_json::Value =
                    serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                out.push(manifest["created_at"].as_str().unwrap().parse().unwrap());
            }
        }
    }

    /// The second content's own lines (not the shared pages, which the first
    /// content has as well), all [`GROWN`] of them.
    fn outcome(&self, same: Same) -> Outcome {
        let archived = self.archived();
        let own: Vec<(usize, usize)> = (0..GROWN)
            .map(|i| (i, line(true, i, same)))
            .filter(|(_, l)| l.starts_with("second"))
            .map(|(i, l)| (i, archived.get(&l).copied().unwrap_or(0)))
            .collect();
        let missing: Vec<usize> = own
            .iter()
            .filter(|(_, n)| *n == 0)
            .map(|(i, _)| *i)
            .collect();
        if let (Some(first), Some(last)) = (missing.first(), missing.last()) {
            return Outcome::Skipped {
                count: missing.len(),
                first: *first,
                last: *last,
            };
        }
        match own.iter().filter(|(_, n)| *n > 1).count() {
            0 => Outcome::Once,
            n => Outcome::Twice(n),
        }
    }

    /// The common course: the first content is archived whole, the file is
    /// truncated in place, the clock steps, the start of the second content is
    /// archived, the engine stops, and the file grows past the old end.
    async fn copytruncate_and_step(&self, same: Same, step: i64, delete: Option<u64>) {
        std::fs::write(&self.input, lines(false, 0..OLD, same)).unwrap();
        let mut engine = self.start(delete).await;
        self.pass(&mut engine).await;
        self.truncate_and_write(&lines(true, 0..NEW, same));
        self.clock.step(step);
        self.pass(&mut engine).await;
        drop(engine);
        self.append(&lines(true, NEW..GROWN, same));
    }

    async fn rows(&self) -> Vec<vtop_state::BatchRecord> {
        self.start(None).await.store.list_batches().await.unwrap()
    }

    /// The fingerprints gone from every row, as v0.6.0 and earlier wrote them.
    async fn without_fingerprints(&self) {
        self.ledger
            .forget(&[
                "content_fingerprint",
                "tail_fingerprint",
                "prefix_digest",
                "ctime",
            ])
            .await;
    }

    /// The restart of an earlier release, which resumes at the old content's
    /// end: this one does so with the row written last out of the way.
    async fn restart_as_an_earlier_release(&self) {
        self.ledger.as_v0_12_6_stamped_it().await;
        let last = self.ledger.written().await.pop().unwrap();
        let hidden =
            |state: &str| format!("UPDATE batches SET state = '{state}' WHERE batch_id = '{last}'");
        self.ledger.rewrite(hidden("superseded")).await;
        self.clock.step(HOUR);
        self.restart_and_read(None).await;
        // Back, and the row of the restart written after it.
        self.ledger.rewrite(hidden("source_committed")).await;
        self.ledger
            .rewrite(
                "UPDATE batches SET tenant = tenant \
                 WHERE created_at = (SELECT MAX(created_at) FROM batches)"
                    .to_owned(),
            )
            .await;
    }

    /// Run the troubleshooting page's commands for a stretch, as they stand.
    /// Whether they made a copy for the engine to archive.
    fn copy_as_the_page_says(&self, from: i64, to: i64) -> bool {
        let out = std::process::Command::new("sh")
            .arg("-c")
            .arg(on_the_page("bash", "rm -f recovered.part"))
            .current_dir(self.dir.path())
            .env("FROM_BYTE", from.to_string())
            .env("TO_BYTE", to.to_string())
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        assert!(!self.dir.path().join("recovered.part").exists(), "{out:?}");
        let copied = self.dir.path().join("app.log.recovered").exists();
        let said = String::from_utf8_lossy(&out.stdout).contains("nothing copied");
        assert_ne!(copied, said, "{out:?}");
        copied
    }

    async fn restart_and_read(&self, delete: Option<u64>) {
        let mut engine = self.start(delete).await;
        self.pass(&mut engine).await;
        self.pass(&mut engine).await;
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum LedgerKind {
    Sqlite,
    Postgres,
}

#[cfg(feature = "postgres")]
async fn postgres_ledger(name: &str) -> Option<Ledger> {
    let Ok(admin) = std::env::var("VTOP_TEST_POSTGRES") else {
        eprintln!("VTOP_TEST_POSTGRES not set; skipping {name} on PostgreSQL");
        return None;
    };
    // One at a time: CREATE DATABASE copies template1, which must be idle.
    static CREATE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _one = CREATE.lock().await;
    vtop_state::migrate_state_store(&admin).await.unwrap();
    let on = Ledger::Postgres(admin.clone());
    on.sql(format!("DROP DATABASE IF EXISTS vtop_clock_{name}"))
        .await;
    on.sql(format!("CREATE DATABASE vtop_clock_{name}")).await;
    let (base, _) = admin.rsplit_once('/').unwrap();
    let url = format!("{base}/vtop_clock_{name}");
    vtop_state::migrate_state_store(&url).await.unwrap();
    Some(Ledger::Postgres(url))
}

#[cfg(not(feature = "postgres"))]
async fn postgres_ledger(name: &str) -> Option<Ledger> {
    eprintln!("built without the postgres feature; skipping {name} on PostgreSQL");
    None
}

/// Each case on both ledgers, as tests of their own.
macro_rules! on_each_ledger {
    ($($name:ident),+ $(,)?) => {
        mod sqlite {
            $(#[tokio::test] async fn $name() { super::$name(super::LedgerKind::Sqlite).await })+
        }
        mod postgres {
            $(#[tokio::test] async fn $name() { super::$name(super::LedgerKind::Postgres).await })+
        }
    };
}

on_each_ledger!(
    control_no_step_loses_and_repeats_nothing,
    appended_file,
    file_with_nothing_the_same,
    file_with_the_same_first_page,
    file_with_the_same_page_at_the_old_end,
    file_with_both_pages_the_same,
    file_rows_without_fingerprints,
    spool_with_nothing_the_same,
    spool_with_the_same_first_page,
    spool_rows_without_fingerprints,
    a_file_with_unarchived_lines_is_not_deleted,
    pruning_keeps_the_row_written_last,
    kafka_log_truncated_by_an_unclean_election,
    kafka_rows_without_a_topic_id,
    clock_set_back_while_the_engine_was_stopped,
    clock_set_forward_and_then_right,
    a_step_shorter_than_the_time_between_two_rows,
    clock_right_again_and_nothing_archived_since,
    clock_right_again_and_the_file_archived_since,
    the_clock_behind_the_ledger_is_said_once,
    rows_an_earlier_release_misordered,
    rows_an_earlier_release_misordered_and_pruned,
    kafka_rows_an_earlier_release_misordered,
    an_inode_number_used_again,
    what_an_earlier_restart_skipped_is_found,
    a_stretch_that_ends_inside_a_line,
    rows_put_back_in_another_order,
    the_newest_row_is_read,
    a_spool_written_again_while_the_engine_was_stopped,
    a_failed_range_of_a_spool_written_again_is_not_called_archived,
    a_verified_range_of_a_spool_written_again_does_not_move_it,
    the_only_range_of_a_spool_written_again_does_not_move_it,
    a_failed_range_of_a_spool_cut_short_is_not_called_archived,
    a_spool_cut_short_that_grows_before_it_is_read_is_read_whole,
    a_failed_range_of_a_spool_not_read_at_the_start_is_not_called_archived,
    a_spool_read_several_times_into_one_batch_is_read_on,
    an_unfinished_spool_range_is_not_passed_when_the_settings_change,
    an_unfinished_spool_range_is_not_passed_when_the_spool_is_missing,
    an_unfinished_spool_range_is_not_passed_when_its_content_comes_back,
    a_spool_range_whose_object_is_gone_is_not_passed,
    a_spool_range_that_could_not_be_read_is_not_passed,
    a_spool_range_that_was_passed_holds_nothing,
    an_older_range_above_a_spool_range_does_not_pass_it,
    an_older_range_above_a_spool_range_does_not_pass_it_when_the_spool_is_missing,
    an_older_range_above_a_spool_range_does_not_pass_it_when_the_spool_is_replaced,
    an_older_range_above_a_spool_range_does_not_pass_it_when_another_spool_comes,
    an_older_range_of_a_spool_does_not_pass_a_later_one_when_the_clock_was_ahead,
    an_older_range_of_a_spool_does_not_pass_a_later_one_when_the_clock_was_ahead_to_v0_12_6,
    an_older_range_of_a_spool_does_not_pass_one_of_the_same_time,
    the_checks_of_changed_spools_are_said,
    a_stop_between_two_checks_of_spools_changes_nothing,
    a_stop_while_recovery_records_its_decisions_on_spools_waits_for_all,
    recovery_without_a_spool_to_check_is_not_stopped,
    a_stop_in_a_pass_leaves_the_spools_it_has_not_checked,
    a_stop_at_any_time_in_the_checks_of_spools_loses_nothing,
    a_spool_that_only_changed_is_read_on,
    a_spool_whose_range_compresses_to_another_object_is_archived_again_once,
    a_spool_archived_without_checksums_is_judged_as_before,
    a_spool_written_again_at_the_same_length_and_time_is_not_told_apart,
    a_spool_written_again_at_the_same_length_below_a_row_ahead_of_the_clock_is_read,
);

/// Run the common course and say what became of the second content.
async fn copytruncated(
    ledger: LedgerKind,
    name: &str,
    kind: SourceType,
    rows: Rows,
    same: Same,
    step: i64,
) -> Option<Outcome> {
    let lab = Lab::new(ledger, kind, name).await?;
    lab.copytruncate_and_step(same, step, None).await;
    if rows == Rows::NoFingerprints {
        lab.without_fingerprints().await;
    }
    lab.restart_and_read(None).await;
    let outcome = lab.outcome(same);
    eprintln!("OUTCOME {ledger:?} {name} step={step}: {outcome:?}");
    Some(outcome)
}

macro_rules! copytruncate_case {
    ($name:ident, $kind:expr, $rows:expr, $first:expr, $end:expr) => {
        async fn $name(ledger: LedgerKind) {
            let same = Same {
                first_page: $first,
                page_at_old_end: $end,
            };
            let name = stringify!($name);
            if let Some(outcome) = copytruncated(ledger, name, $kind, $rows, same, -HOUR).await {
                assert_eq!(outcome, Outcome::Once);
            }
        }
    };
}

copytruncate_case!(
    file_with_nothing_the_same,
    SourceType::File,
    Rows::Current,
    false,
    false
);
copytruncate_case!(
    file_with_the_same_first_page,
    SourceType::File,
    Rows::Current,
    true,
    false
);
copytruncate_case!(
    file_with_the_same_page_at_the_old_end,
    SourceType::File,
    Rows::Current,
    false,
    true
);
copytruncate_case!(
    file_with_both_pages_the_same,
    SourceType::File,
    Rows::Current,
    true,
    true
);
copytruncate_case!(
    file_rows_without_fingerprints,
    SourceType::File,
    Rows::NoFingerprints,
    false,
    false
);
copytruncate_case!(
    spool_with_nothing_the_same,
    SourceType::SyslogSpool,
    Rows::Current,
    false,
    false
);
copytruncate_case!(
    spool_with_the_same_first_page,
    SourceType::SyslogSpool,
    Rows::Current,
    true,
    false
);
copytruncate_case!(
    spool_rows_without_fingerprints,
    SourceType::SyslogSpool,
    Rows::NoFingerprints,
    false,
    false
);

/// The same courses with a clock that does not step: the step is the cause.
async fn control_no_step_loses_and_repeats_nothing(ledger: LedgerKind) {
    let both = Same {
        first_page: true,
        page_at_old_end: true,
    };
    for (name, kind, rows, same) in [
        ("control_file", SourceType::File, Rows::Current, both),
        (
            "control_file_old",
            SourceType::File,
            Rows::NoFingerprints,
            NOTHING_SAME,
        ),
        (
            "control_spool",
            SourceType::SyslogSpool,
            Rows::Current,
            both,
        ),
    ] {
        if let Some(outcome) = copytruncated(ledger, name, kind, rows, same, 0).await {
            assert_eq!(outcome, Outcome::Once, "{name}");
        }
    }
}

/// An ordinary file, only ever appended to: the step costs a second copy of
/// what was archived after it.
async fn appended_file(ledger: LedgerKind) {
    let Some(lab) = Lab::new(ledger, SourceType::File, "appended_file").await else {
        return;
    };
    std::fs::write(&lab.input, lines(true, 0..NEW, NOTHING_SAME)).unwrap();
    let mut engine = lab.start(None).await;
    lab.pass(&mut engine).await;
    lab.clock.step(-HOUR);
    lab.append(&lines(true, NEW..OLD, NOTHING_SAME));
    lab.pass(&mut engine).await;
    drop(engine);
    lab.append(&lines(true, OLD..GROWN, NOTHING_SAME));
    lab.restart_and_read(None).await;
    let outcome = lab.outcome(NOTHING_SAME);
    eprintln!("OUTCOME {ledger:?} appended_file: {outcome:?}");
    assert_eq!(outcome, Outcome::Once);
}

/// `delete_after_commit` removes a file only once all of it is archived. A
/// restart at the old content's end archives the rest of the file and then
/// deletes it, with the lines between in no object.
async fn a_file_with_unarchived_lines_is_not_deleted(ledger: LedgerKind) {
    let name = "delete_after_commit";
    let Some(lab) = Lab::new(ledger, SourceType::File, name).await else {
        return;
    };
    // The quiet period of the first engine never ends, so nothing is deleted
    // before the restart.
    lab.copytruncate_and_step(NOTHING_SAME, -HOUR, Some(86_400))
        .await;
    lab.without_fingerprints().await;
    lab.restart_and_read(Some(0)).await;
    let (outcome, deleted) = (lab.outcome(NOTHING_SAME), !lab.input.exists());
    eprintln!("OUTCOME {ledger:?} {name}: {outcome:?}, source file deleted: {deleted}");
    assert!(
        deleted,
        "the file is archived whole and its quiet period is over"
    );
    assert_eq!(outcome, Outcome::Once, "the source file was deleted");
}

/// History pruning keeps the row the restart resumes from. Ranked by a clock
/// that stepped, it deletes the row written last instead, and with it the
/// only record of where the second content was read to.
async fn pruning_keeps_the_row_written_last(ledger: LedgerKind) {
    let name = "prune";
    let Some(lab) = Lab::new(ledger, SourceType::File, name).await else {
        return;
    };
    let same = Same {
        first_page: true,
        page_at_old_end: true,
    };
    lab.copytruncate_and_step(same, -HOUR, None).await;
    let engine = lab.start(None).await;
    let last = (NEW * LINE) as u64;
    let ends = |rows: Vec<vtop_state::BatchRecord>| -> Vec<u64> {
        rows.iter()
            .map(|r| match &r.progress_end {
                ProgressMarker::File { end_byte, .. } => *end_byte,
                other => panic!("{other:?}"),
            })
            .collect()
    };
    let before = ends(engine.store.list_batches().await.unwrap());
    let later = (chrono::Utc::now() + chrono::Duration::hours(2)).to_rfc3339();
    engine
        .store
        .prune_committed_history(&later, 100)
        .await
        .unwrap();
    let after = ends(engine.store.list_batches().await.unwrap());
    drop(engine);
    eprintln!("OUTCOME {ledger:?} {name}: rows by end byte {before:?}, after the prune {after:?}");
    assert!(
        after.contains(&last),
        "the prune deleted the row written last, which ends at {last}: {before:?} -> {after:?}"
    );
    // The clock is right again, and it does not help.
    lab.clock.step(HOUR);
    lab.restart_and_read(None).await;
    let outcome = lab.outcome(same);
    eprintln!("OUTCOME {ledger:?} {name}, restarted with the right clock: {outcome:?}");
    assert_eq!(outcome, Outcome::Once);
}

/// A Kafka source without a broker: it hands out the ranges it is given.
/// What the cases ask is where the ledger the engine wrote says to resume,
/// which the real adapter takes as it is (`KafkaSource::seed_committed_from_ledger`).
struct Ranges(VecDeque<ReadResult>);

fn kafka_range(topic_id: Option<&str>, start: i64, end: i64) -> ReadResult {
    let marker = |start_offset, end_offset| ProgressMarker::Kafka {
        topic: "events".into(),
        partition: 0,
        start_offset,
        end_offset,
        consumer_group: "vtop".into(),
        topic_id: topic_id.map(str::to_owned),
    };
    ReadResult {
        records: (start..=end).map(|i| format!("{i}").into_bytes()).collect(),
        progress_start: marker(start, start),
        progress_end: marker(start, end),
        first_timestamp: None,
        last_timestamp: None,
        verbatim: false,
    }
}

#[async_trait::async_trait]
impl SourceAdapter for Ranges {
    async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
        Ok(vec![DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "events".into(),
            format: TelemetryFormat::Raw,
        }])
    }
    async fn read_batch_candidates(
        &mut self,
        _: &DiscoveredSource,
        _: usize,
        _: usize,
        _: Duration,
    ) -> Result<Vec<ReadResult>, VtopError> {
        Ok(self.0.pop_front().into_iter().collect())
    }
    async fn commit_progress(&mut self, _: &ProgressMarker) -> Result<(), VtopError> {
        Ok(())
    }
    async fn replay_from_marker(&mut self, _: &ProgressMarker) -> Result<(), VtopError> {
        Ok(())
    }
    fn source_type(&self) -> SourceType {
        SourceType::Kafka
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

/// Archive `first`, step the clock back, archive `second`, prune, restart:
/// what the ledger says of where the partition resumes, before and after the
/// prune.
async fn kafka_resume(
    ledger: LedgerKind,
    name: &str,
    first: ReadResult,
    second: ReadResult,
) -> Option<[Vec<CommittedKafkaOffset>; 2]> {
    let lab = Lab::new(ledger, SourceType::Kafka, name).await?;
    std::fs::write(&lab.input, "").unwrap();
    let mut engine = lab.start(None).await;
    engine
        .adapters
        .insert(SourceType::Kafka, Box::new(Ranges([first, second].into())));
    lab.pass(&mut engine).await;
    lab.clock.step(-HOUR);
    lab.pass(&mut engine).await;
    let before = engine.store.committed_kafka_offsets().await.unwrap();
    let later = (chrono::Utc::now() + chrono::Duration::hours(2)).to_rfc3339();
    engine
        .store
        .prune_committed_history(&later, 100)
        .await
        .unwrap();
    let after = engine.store.committed_kafka_offsets().await.unwrap();
    eprintln!("OUTCOME {ledger:?} {name}: resumes from {before:?}, after a prune {after:?}");
    Some([before, after])
}

/// An unclean leader election cut the log back from 100 to 50 and its new
/// records 50 to 80 were archived: the topic keeps its id, and the partition
/// resumes after 80. From 100, 81 to 99 of the new log would be skipped.
async fn kafka_log_truncated_by_an_unclean_election(ledger: LedgerKind) {
    let (first, second) = (
        kafka_range(Some("id-1"), 0, 100),
        kafka_range(Some("id-1"), 50, 80),
    );
    if let Some(answers) = kafka_resume(ledger, "kafka_unclean", first, second).await {
        for (when, answer) in ["before the prune", "after it"].iter().zip(answers) {
            assert_eq!(answer.len(), 1, "{when}: {answer:?}");
            assert_eq!(answer[0].end_offset, 80, "{when}: {answer:?}");
        }
    }
}

/// A topic deleted and created again, its rows without the topic id (v0.7.0
/// and earlier, or a broker that has none): the new log resumes after 30.
async fn kafka_rows_without_a_topic_id(ledger: LedgerKind) {
    let (first, second) = (kafka_range(None, 0, 100), kafka_range(None, 0, 30));
    if let Some(answers) = kafka_resume(ledger, "kafka_no_id", first, second).await {
        for (when, answer) in ["before the prune", "after it"].iter().zip(answers) {
            assert_eq!(answer.len(), 1, "{when}: {answer:?}");
            assert_eq!(answer[0].end_offset, 30, "{when}: {answer:?}");
            assert_eq!(answer[0].newest_end, Some(30), "{when}: {answer:?}");
        }
    }
}

const BOTH_SAME: Same = Same {
    first_page: true,
    page_at_old_end: true,
};

/// The step falls between two runs of the engine: only the rows' order counts,
/// not what the engine was doing.
async fn clock_set_back_while_the_engine_was_stopped(ledger: LedgerKind) {
    let name = "while_stopped";
    let Some(lab) = Lab::new(ledger, SourceType::File, name).await else {
        return;
    };
    std::fs::write(&lab.input, lines(false, 0..OLD, BOTH_SAME)).unwrap();
    let mut engine = lab.start(None).await;
    lab.pass(&mut engine).await;
    drop(engine);
    lab.clock.step(-HOUR);
    lab.truncate_and_write(&lines(true, 0..NEW, BOTH_SAME));
    let mut engine = lab.start(None).await;
    lab.pass(&mut engine).await;
    drop(engine);
    lab.append(&lines(true, NEW..GROWN, BOTH_SAME));
    lab.restart_and_read(None).await;
    let outcome = lab.outcome(BOTH_SAME);
    eprintln!("OUTCOME {ledger:?} {name}: {outcome:?}");
    assert_eq!(outcome, Outcome::Once);
}

/// The likely course: the clock runs an hour ahead, and is then set right. The
/// rows of that hour are stamped in the future.
async fn clock_set_forward_and_then_right(ledger: LedgerKind) {
    let name = "forward_and_right";
    let Some(lab) = Lab::new(ledger, SourceType::File, name).await else {
        return;
    };
    lab.clock.step(HOUR);
    lab.copytruncate_and_step(BOTH_SAME, -HOUR, None).await;
    lab.restart_and_read(None).await;
    let outcome = lab.outcome(BOTH_SAME);
    eprintln!("OUTCOME {ledger:?} {name}: {outcome:?}");
    assert_eq!(outcome, Outcome::Once);
}

/// A step of an hour, two hours after the last row: the next row is still the
/// later one. Holds with or without the stamps held up.
async fn a_step_shorter_than_the_time_between_two_rows(ledger: LedgerKind) {
    let name = "short_step";
    if let Some(outcome) = copytruncated(
        ledger,
        name,
        SourceType::File,
        Rows::Current,
        BOTH_SAME,
        2 * HOUR - HOUR,
    )
    .await
    {
        assert_eq!(outcome, Outcome::Once);
    }
}

/// The clock is set right, or has caught up, before the restart: that alone
/// changes no row.
async fn clock_right_again_and_nothing_archived_since(ledger: LedgerKind) {
    right_again(ledger, "right_again", false).await;
}

/// It takes a row created after all the others.
async fn clock_right_again_and_the_file_archived_since(ledger: LedgerKind) {
    right_again(ledger, "right_again_archived", true).await;
}

async fn right_again(ledger: LedgerKind, name: &str, archived_since: bool) {
    let Some(lab) = Lab::new(ledger, SourceType::File, name).await else {
        return;
    };
    let last = if archived_since { NEW + 1 } else { NEW };
    std::fs::write(&lab.input, lines(false, 0..OLD, BOTH_SAME)).unwrap();
    let mut engine = lab.start(None).await;
    lab.pass(&mut engine).await;
    lab.truncate_and_write(&lines(true, 0..NEW, BOTH_SAME));
    lab.clock.step(-HOUR);
    lab.pass(&mut engine).await;
    lab.clock.step(HOUR);
    lab.append(&lines(true, NEW..last, BOTH_SAME));
    lab.pass(&mut engine).await;
    drop(engine);
    lab.append(&lines(true, last..GROWN, BOTH_SAME));
    lab.restart_and_read(None).await;
    let outcome = lab.outcome(BOTH_SAME);
    eprintln!("OUTCOME {ledger:?} {name}: {outcome:?}");
    assert_eq!(outcome, Outcome::Once);
}

/// The operator's log, as JSON lines.
#[derive(Clone, Default)]
struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);

impl Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Logs {
    type Writer = Logs;
    fn make_writer(&'a self) -> Logs {
        self.clone()
    }
}

impl Logs {
    /// Capture this thread's events until the guard drops.
    fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        let logs = Logs::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_max_level(tracing::Level::INFO)
            .with_writer(logs.clone())
            .finish();
        // Kept for the life of the process, so a callsite another test reaches
        // first, with no subscriber, is not cached as never wanted (#791).
        static ALWAYS_A_SECOND: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
        ALWAYS_A_SECOND
            .get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
        (logs, tracing::subscriber::set_default(subscriber))
    }

    /// The fields of every event named `event` since the last call.
    fn take(&self, event: &str) -> Vec<serde_json::Value> {
        let bytes = std::mem::take(&mut *self.0.lock().unwrap());
        String::from_utf8(bytes)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap()["fields"].take())
            .filter(|fields| fields["event"] == event)
            .collect()
    }

    /// How many lines hold `words`.
    fn count(&self, words: &str) -> usize {
        let bytes = self.0.lock().unwrap();
        let log = String::from_utf8_lossy(&bytes);
        log.lines().filter(|line| line.contains(words)).count()
    }
}

/// One WARN for a step, however many batches are archived behind it, one at a
/// start behind the ledger, and a word when the clock has passed it.
async fn the_clock_behind_the_ledger_is_said_once(ledger: LedgerKind) {
    let Some(lab) = Lab::new(ledger, SourceType::File, "said_once").await else {
        return;
    };
    let (logs, _guard) = Logs::capture();
    std::fs::write(&lab.input, lines(true, 0..1, NOTHING_SAME)).unwrap();
    let mut engine = lab.start(None).await;
    lab.pass(&mut engine).await;
    assert_eq!(logs.take("clock_behind_ledger").len(), 0);

    lab.clock.step(-HOUR);
    for i in 1..6 {
        lab.append(&lines(true, i..i + 1, NOTHING_SAME));
        lab.pass(&mut engine).await;
    }
    let said = logs.take("clock_behind_ledger");
    assert_eq!(said.len(), 1, "{said:?}");
    let behind = said[0]["behind_secs"].as_i64().unwrap();
    assert!((HOUR - 60..=HOUR).contains(&behind), "{said:?}");
    let text = |said: &[serde_json::Value]| {
        let message = said[0]["message"].as_str().unwrap();
        // PostgreSQL keeps no order that shows the rows an earlier release
        // misordered, and the start that says this resumes from them next.
        let sent_to_the_query = message
            .contains("If a release before v0.12.7 wrote to this ledger")
            && message.contains("stop the engine and run the query on the troubleshooting page");
        assert_eq!(
            sent_to_the_query,
            matches!(ledger, LedgerKind::Postgres),
            "{message}"
        );
        assert!(
            message.contains("resumes where it should from rows that v0.12.7 or later wrote"),
            "{message}"
        );
    };
    text(&said);
    drop(engine);

    // A start behind the ledger says it before it archives anything.
    let mut engine = lab.start(None).await;
    let said = logs.take("clock_behind_ledger");
    assert_eq!(said.len(), 1, "{said:?}");
    text(&said);
    lab.clock.step(HOUR);
    lab.append(&lines(true, 6..7, NOTHING_SAME));
    lab.pass(&mut engine).await;
    assert_eq!(logs.take("clock_past_ledger").len(), 1);

    // The manifests keep the clock's time: five of an hour ago.
    let an_hour_ago = chrono::Utc::now() - chrono::Duration::minutes(30);
    let mut manifests = Vec::new();
    lab.manifests(&lab.store(), &mut manifests);
    let behind = manifests.iter().filter(|at| **at < an_hour_ago).count();
    assert_eq!((manifests.len(), behind), (7, 5), "{manifests:?}");

    // The rows sort in the order they were archived.
    let mut rows = engine.store.list_batches().await.unwrap();
    rows.sort_by(|a, b| a.created_at.cmp(&b.created_at));
    let starts: Vec<u64> = rows
        .iter()
        .map(|r| match &r.progress_start {
            ProgressMarker::File { start_byte, .. } => *start_byte / LINE as u64,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(starts, (0..7).collect::<Vec<u64>>());
}

/// A ledger an engine of v0.7.0 to v0.12.6 wrote across a step back, opened by
/// this one: every case of the common course that loses lines there.
async fn rows_an_earlier_release_misordered(ledger: LedgerKind) {
    for (name, kind, rows, same, delete) in [
        (
            "old_both",
            SourceType::File,
            Rows::Current,
            BOTH_SAME,
            false,
        ),
        (
            "old_no_prints",
            SourceType::File,
            Rows::NoFingerprints,
            NOTHING_SAME,
            false,
        ),
        (
            "old_delete",
            SourceType::File,
            Rows::NoFingerprints,
            NOTHING_SAME,
            true,
        ),
        (
            "old_spool",
            SourceType::SyslogSpool,
            Rows::Current,
            BOTH_SAME,
            false,
        ),
        (
            "old_spool_no_prints",
            SourceType::SyslogSpool,
            Rows::NoFingerprints,
            NOTHING_SAME,
            false,
        ),
    ] {
        let Some(lab) = Lab::new(ledger, kind, name).await else {
            return;
        };
        lab.copytruncate_and_step(same, -HOUR, delete.then_some(86_400))
            .await;
        if rows == Rows::NoFingerprints {
            lab.without_fingerprints().await;
        }
        lab.ledger.as_v0_12_6_stamped_it().await;
        let source = lab.input.to_string_lossy().into_owned();
        let (from, to) = ((NEW * LINE) as i64, (OLD * LINE) as i64);
        assert_eq!(
            lab.ledger.clock_query().await,
            [("next restart".to_owned(), source, from, to)],
            "{name}"
        );
        match ledger {
            // A rebuilt file keeps the order the rows were written in.
            LedgerKind::Sqlite => lab.ledger.sql("VACUUM".to_owned()).await,
            // No second order: what the page tells the operator to do first.
            LedgerKind::Postgres => assert!(lab.copy_as_the_page_says(from, to), "{name}"),
        }
        let (logs, guard) = Logs::capture();
        lab.restart_and_read(delete.then_some(0)).await;
        drop(guard);
        let said = logs.take("ledger_order_disagrees").len();
        let outcome = lab.outcome(same);
        eprintln!("OUTCOME {ledger:?} {name}: {outcome:?}, {said} WARN");
        assert!(
            !matches!(outcome, Outcome::Skipped { .. }),
            "{name}: {outcome:?}"
        );
        assert_eq!(!lab.input.exists(), delete, "{name}");
        if let LedgerKind::Sqlite = ledger {
            assert_eq!(said, 1, "{name}");
            // The commit after the restart is the newest in both orders.
            let archived = lab.archived();
            let (logs, guard) = Logs::capture();
            lab.restart_and_read(None).await;
            drop(guard);
            assert_eq!(logs.take("ledger_order_disagrees").len(), 0, "{name}");
            assert_eq!(lab.archived(), archived, "{name}: read a third time");
        }
    }
}

/// The same ledger, pruned before the restart: neither newest row is deleted,
/// so the start still sees both. On PostgreSQL there is one order, and the
/// prune keeps its newest row.
async fn rows_an_earlier_release_misordered_and_pruned(ledger: LedgerKind) {
    let name = "old_pruned";
    let Some(lab) = Lab::new(ledger, SourceType::File, name).await else {
        return;
    };
    lab.copytruncate_and_step(BOTH_SAME, -HOUR, None).await;
    lab.ledger.as_v0_12_6_stamped_it().await;
    let engine = lab.start(None).await;
    let later = (chrono::Utc::now() + chrono::Duration::hours(2)).to_rfc3339();
    let deleted = engine
        .store
        .prune_committed_history(&later, 100)
        .await
        .unwrap();
    drop(engine);
    lab.restart_and_read(None).await;
    let outcome = lab.outcome(BOTH_SAME);
    eprintln!("OUTCOME {ledger:?} {name}: {deleted} rows pruned, {outcome:?}");
    if let LedgerKind::Sqlite = ledger {
        assert_eq!(deleted, 0);
        assert!(!matches!(outcome, Outcome::Skipped { .. }), "{outcome:?}");
    }
}

/// Kafka ledgers of an earlier release: SQLite resumes at the lower of the two
/// ends, before and after a prune, also where the overlap that shows the
/// truncation is gone.
async fn kafka_rows_an_earlier_release_misordered(ledger: LedgerKind) {
    let known = Some("id-1");
    for (name, ranges, low) in [
        (
            "old_kafka_unclean",
            vec![kafka_range(known, 0, 100), kafka_range(known, 50, 80)],
            80,
        ),
        (
            "old_kafka_no_id",
            vec![kafka_range(None, 0, 100), kafka_range(None, 0, 30)],
            30,
        ),
        (
            "old_kafka_no_overlap",
            vec![kafka_range(known, 51, 100), kafka_range(known, 10, 30)],
            30,
        ),
    ] {
        let Some(lab) = Lab::new(ledger, SourceType::Kafka, name).await else {
            return;
        };
        std::fs::write(&lab.input, "").unwrap();
        let mut engine = lab.start(None).await;
        engine
            .adapters
            .insert(SourceType::Kafka, Box::new(Ranges(ranges.into())));
        lab.pass(&mut engine).await;
        lab.clock.step(-HOUR);
        lab.pass(&mut engine).await;
        lab.ledger.as_v0_12_6_stamped_it().await;
        assert_eq!(lab.ledger.clock_query().await.len(), 1, "{name}");
        let before = engine.store.committed_kafka_offsets().await.unwrap();
        let later = (chrono::Utc::now() + chrono::Duration::hours(2)).to_rfc3339();
        engine
            .store
            .prune_committed_history(&later, 100)
            .await
            .unwrap();
        let after = engine.store.committed_kafka_offsets().await.unwrap();
        eprintln!("OUTCOME {ledger:?} {name}: resumes from {before:?}, after a prune {after:?}");
        if let LedgerKind::Sqlite = ledger {
            for answer in [before, after] {
                assert_eq!(answer.len(), 1, "{name}: {answer:?}");
                assert_eq!(answer[0].end_offset, low, "{name}: {answer:?}");
                assert_eq!(answer[0].newest_end, Some(low), "{name}: {answer:?}");
                assert_eq!(answer[0].passed_over, Some(100), "{name}: {answer:?}");
            }
            // The next batch, and the starts after it, up to where the new log
            // has passed the old one's end.
            drop(engine);
            let topic_id = if name == "old_kafka_no_id" {
                None
            } else {
                known
            };
            for (from, to) in [(low + 1, low + 10), (low + 11, 120)] {
                let mut engine = lab.start(None).await;
                let next = Ranges([kafka_range(topic_id, from, to)].into());
                engine.adapters.insert(SourceType::Kafka, Box::new(next));
                lab.pass(&mut engine).await;
                for when in ["before a prune", "after it"] {
                    let answer = engine.store.committed_kafka_offsets().await.unwrap();
                    assert_eq!(answer.len(), 1, "{name}, {when}: {answer:?}");
                    let said = (answer[0].end_offset, answer[0].newest_end);
                    assert_eq!(said, (to, Some(to)), "{name}, {when}: {answer:?}");
                    assert_eq!(answer[0].passed_over, None, "{name}, {when}");
                    engine
                        .store
                        .prune_committed_history(&later, 100)
                        .await
                        .unwrap();
                }
            }
        }
    }
}

/// Rotated by renaming under an earlier release: file A is archived, the clock
/// steps back, file B is archived further than A ended, and the file now at the
/// path has A's inode number and first page, and nothing of it is archived. Its
/// lines before A's end must be read: neither end is a place to resume it at.
async fn an_inode_number_used_again(ledger: LedgerKind) {
    let same = Same {
        first_page: true,
        page_at_old_end: false,
    };
    for (name, kind) in [
        ("inode_file", SourceType::File),
        ("inode_spool", SourceType::SyslogSpool),
    ] {
        let Some(lab) = Lab::new(ledger, kind.clone(), name).await else {
            return;
        };
        let replace = |content: String| {
            let new = lab.dir.path().join("new");
            std::fs::write(&new, content).unwrap();
            std::fs::rename(&new, &lab.input).unwrap();
        };
        replace(lines(false, 0..OLD, same));
        let mut engine = lab.start(None).await;
        lab.pass(&mut engine).await;
        lab.clock.step(-HOUR);
        replace(lines(false, 0..GROWN, same));
        lab.pass(&mut engine).await;
        drop(engine);
        replace(lines(true, 0..GROWN, same));

        // The number is used again: a file system does that when it likes, so
        // the ledger is given the numbers.
        let inode = std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(&lab.input).unwrap());
        let ids = lab.ledger.written().await;
        assert_eq!(ids.len(), 2, "{name}");
        lab.ledger.set_inode(&ids[0], inode).await;
        lab.ledger.set_inode(&ids[1], inode + 1).await;
        if kind == SourceType::File {
            // As v0.7.0 wrote them. The page below a row's end, which later
            // releases record, catches this file.
            lab.ledger
                .forget(&["tail_fingerprint", "prefix_digest", "ctime"])
                .await;
        }
        lab.ledger.as_v0_12_6_stamped_it().await;
        let source = lab.input.to_string_lossy().into_owned();
        let to = OLD * LINE;
        assert_eq!(
            lab.ledger.clock_query().await,
            [(
                format!("next restart if its inode is {inode}"),
                source.clone(),
                0,
                to as i64
            )],
            "{name}"
        );

        let (logs, guard) = Logs::capture();
        lab.restart_and_read(None).await;
        drop(guard);
        let said = logs.take("ledger_order_disagrees").len();
        let outcome = lab.outcome(same);
        eprintln!("OUTCOME {ledger:?} {name}: {outcome:?}, {said} WARN");
        if let LedgerKind::Sqlite = ledger {
            assert_eq!((outcome, said), (Outcome::Once, 1), "{name}");
            continue;
        }
        // PostgreSQL has no second order. A spool is checked against the
        // object of the row's range all the same. For a file the query finds
        // it after the fact as well, and the file made of the stretch is
        // archived.
        if kind == SourceType::SyslogSpool {
            assert_eq!((outcome, said), (Outcome::Once, 0), "{name}");
            continue;
        }
        assert!(matches!(outcome, Outcome::Skipped { .. }), "{outcome:?}");
        assert_eq!(
            lab.ledger.clock_query().await,
            [("skipped".to_owned(), source, 0, to as i64)],
            "{name}"
        );
        assert!(lab.copy_as_the_page_says(0, to as i64), "{name}");
        lab.restart_and_read(None).await;
        assert_eq!(lab.outcome(same), Outcome::Once, "{name}");
    }
}

/// A restart of an earlier release has already skipped lines: no start can
/// tell, since the row it wrote is the newest in every order. The query on the
/// troubleshooting page finds the stretch, and the file made of it is archived.
async fn what_an_earlier_restart_skipped_is_found(ledger: LedgerKind) {
    let name = "already_skipped";
    let Some(lab) = Lab::new(ledger, SourceType::File, name).await else {
        return;
    };
    lab.copytruncate_and_step(BOTH_SAME, -HOUR, None).await;
    let (from, to) = ((NEW * LINE) as i64, (OLD * LINE) as i64);
    lab.restart_as_an_earlier_release().await;
    let outcome = lab.outcome(BOTH_SAME);
    eprintln!("OUTCOME {ledger:?} {name}: {outcome:?}");
    assert!(matches!(outcome, Outcome::Skipped { .. }), "{outcome:?}");

    // The coverage audit puts the rows in the order they were created too.
    let audit = vtop_cli::coverage::audit(lab.rows().await);
    let findings = audit.iter().filter(|unit| unit.has_findings()).count();
    let found = lab.ledger.clock_query().await;
    eprintln!(
        "OUTCOME {ledger:?} {name}: the query says {found:?}, the audit {findings} finding(s)"
    );
    assert_eq!(
        findings, 0,
        "the audit finds it: say so on the troubleshooting page"
    );
    let source = lab.input.to_string_lossy().into_owned();
    assert_eq!(found, [("skipped".to_owned(), source, from, to)]);
    assert!(lab.copy_as_the_page_says(from, to));
    lab.restart_and_read(None).await;
    assert_eq!(lab.outcome(BOTH_SAME), Outcome::Once);
}

/// Lines of uneven length, so the old content ends inside a line of the new
/// one. The page's commands copy nothing until the file holds that whole line,
/// and then all of it: a copy that stops at `to_byte` ends in half a line,
/// which the engine does not archive.
async fn a_stretch_that_ends_inside_a_line(ledger: LedgerKind) {
    let name = "inside_a_line";
    let Some(lab) = Lab::new(ledger, SourceType::File, name).await else {
        return;
    };
    let text = |content: &str, lines: std::ops::Range<usize>| -> String {
        lines
            .map(|i| {
                format!(
                    "{content} content, line {i:06} {}\n",
                    "x".repeat(i * 7 % 41)
                )
            })
            .collect()
    };
    let old = text("first", 0..OLD);
    let start = text("second", 0..NEW);
    let whole = text("second", 0..GROWN);
    let (from, to) = (start.len(), old.len());
    let cut = whole[..to].rfind('\n').unwrap() + 1;
    let cut_line = whole[cut..].split_inclusive('\n').next().unwrap();
    assert!(from < cut && cut < to && to < cut + cut_line.len() - 1);

    std::fs::write(&lab.input, &old).unwrap();
    let mut engine = lab.start(None).await;
    lab.pass(&mut engine).await;
    lab.truncate_and_write(&start);
    lab.clock.step(-HOUR);
    lab.pass(&mut engine).await;
    drop(engine);
    lab.without_fingerprints().await;

    // The file has not reached `to_byte`, and then not the end of its line.
    lab.append(&whole[from..to - 1]);
    assert!(!lab.copy_as_the_page_says(from as i64, to as i64));
    lab.append(&whole[to - 1..to]);
    assert!(!lab.copy_as_the_page_says(from as i64, to as i64));
    lab.append(&whole[to..]);

    lab.restart_as_an_earlier_release().await;
    let archived = lab.archived();
    assert_eq!(archived.get(cut_line), None, "{cut_line}");
    let rest = &cut_line[to - cut..];
    assert_eq!(archived.get(rest), Some(&1), "archived on its own: {rest}");
    let source = lab.input.to_string_lossy().into_owned();
    assert_eq!(
        lab.ledger.clock_query().await,
        [("skipped".to_owned(), source, from as i64, to as i64)]
    );

    assert!(lab.copy_as_the_page_says(from as i64, to as i64));
    lab.restart_and_read(None).await;
    let archived = lab.archived();
    let wrong: Vec<(&str, usize)> = whole
        .split_inclusive('\n')
        .map(|line| (line, archived.get(line).copied().unwrap_or(0)))
        .filter(|(_, times)| *times != 1)
        .collect();
    eprintln!("OUTCOME {ledger:?} {name}: lines not archived once: {wrong:?}");
    assert!(wrong.is_empty(), "{wrong:?}");
}

async fn the_newest_row_is_read(ledger: LedgerKind) {
    if let Some(lab) = Lab::new(ledger, SourceType::File, "newest_row").await {
        let engine = lab.start(None).await;
        vtop_state::test_battery::newest_created_at_is_the_latest_of_all_rows(
            engine.store.as_ref(),
        )
        .await;
    }
}

/// The order of writing is no more trusted than the other one: a SQLite ledger
/// rebuilt by hand, whose rows went back in another order, resumes at the lower
/// end too. No step here.
async fn rows_put_back_in_another_order(ledger: LedgerKind) {
    let name = "put_back";
    if let LedgerKind::Postgres = ledger {
        return;
    }
    let lab = Lab::new(ledger, SourceType::File, name).await.unwrap();
    lab.copytruncate_and_step(BOTH_SAME, 0, None).await;
    lab.ledger
        .rewrite("UPDATE batches SET rowid = 1000 - rowid".to_owned())
        .await;
    lab.restart_and_read(None).await;
    let outcome = lab.outcome(BOTH_SAME);
    eprintln!("OUTCOME {ledger:?} {name}: {outcome:?}");
    assert_eq!(outcome, Outcome::Once);
}

/// Another content in a spool, at the same inode number and with the same
/// first 4 KiB: what `copytruncate`, or an inode number used again, leaves at
/// a path while the engine is stopped. No clock steps in these.
const HEADER: Same = Same {
    first_page: true,
    page_at_old_end: false,
};

impl Lab {
    /// A lab whose spool is archived whole, and whose engine is stopped.
    async fn archived_spool(ledger: LedgerKind, name: &str) -> Option<Self> {
        let lab = Lab::new(ledger, SourceType::SyslogSpool, name).await?;
        std::fs::write(&lab.input, lines(false, 0..OLD, HEADER)).unwrap();
        lab.restart_and_read(None).await;
        Some(lab)
    }

    /// The same, with a second range archived by a row that is then put in
    /// `state`.
    async fn with_a_last_range(ledger: LedgerKind, name: &str, state: &str) -> Option<Self> {
        let lab = Lab::archived_spool(ledger, name).await?;
        lab.append(&lines(false, OLD..OLD + 100, HEADER));
        lab.restart_and_read(None).await;
        lab.set_last(&format!("state = '{state}'")).await;
        Some(lab)
    }

    /// Change columns of the row written last.
    async fn set_last(&self, columns: &str) {
        let last = self.ledger.written().await.pop().unwrap();
        self.ledger
            .rewrite(format!(
                "UPDATE batches SET {columns} WHERE batch_id = '{last}'"
            ))
            .await;
    }

    /// How many of these lines are not archived, and how many more than once.
    fn missing_and_twice(&self, new: bool, range: std::ops::Range<usize>) -> (usize, usize) {
        let archived = self.archived();
        let copies = |i| archived.get(&line(new, i, HEADER)).copied().unwrap_or(0);
        let own = range.map(copies).skip(PAGE);
        own.fold((0, 0), |(missing, twice), n| {
            (missing + usize::from(n == 0), twice + usize::from(n > 1))
        })
    }

    async fn row(&self, batch_id: &str) -> vtop_state::BatchRecord {
        let rows = self.rows().await;
        rows.into_iter()
            .find(|row| row.batch_id == batch_id)
            .unwrap()
    }
}

async fn a_spool_written_again_while_the_engine_was_stopped(ledger: LedgerKind) {
    let Some(lab) = Lab::archived_spool(ledger, "written_again").await else {
        return;
    };
    lab.truncate_and_write(&lines(true, 0..GROWN, HEADER));
    // The second start finds what the first one archived.
    for _ in 0..2 {
        lab.restart_and_read(None).await;
        assert_eq!(lab.outcome(HEADER), Outcome::Once);
    }
}

/// The range that failed is gone with the content it was in. The spool's later
/// commits end above it, and do not archive it.
async fn a_failed_range_of_a_spool_written_again_is_not_called_archived(ledger: LedgerKind) {
    let lab = Lab::with_a_last_range(ledger, "failed_range", "replay_required").await;
    let Some(lab) = lab else {
        return;
    };
    let failed = lab.ledger.written().await.pop().unwrap();
    lab.truncate_and_write(&lines(true, 0..GROWN, HEADER));
    for _ in 0..3 {
        let engine = lab.start(None).await;
        drop(engine);
        lab.restart_and_read(None).await;
        assert_eq!(lab.outcome(HEADER), Outcome::Once);
        let row = lab.row(&failed).await;
        assert_eq!(
            row.state,
            vtop_core::state_machine::BatchState::ReplayRequired
        );
        // Later starts know the row by this text, and ledgers hold it: it must
        // not change between releases.
        assert_eq!(
            row.error_message.as_deref(),
            Some("the spool is not known to hold this range any more")
        );
    }
}

/// The engine stopped between verifying the range and committing it.
async fn a_verified_range_of_a_spool_written_again_does_not_move_it(ledger: LedgerKind) {
    let lab = Lab::with_a_last_range(ledger, "verified_range", "verified").await;
    let Some(lab) = lab else {
        return;
    };
    let verified = lab.ledger.written().await.pop().unwrap();
    lab.truncate_and_write(&lines(true, 0..GROWN, HEADER));
    for _ in 0..2 {
        lab.restart_and_read(None).await;
        assert_eq!(lab.outcome(HEADER), Outcome::Once);
        assert_eq!(
            lab.row(&verified).await.state,
            vtop_core::state_machine::BatchState::SourceCommitted,
            "its object is in the archive"
        );
    }
}

/// The same with no committed row for the spool: nothing but the range itself
/// can say whose it is.
async fn the_only_range_of_a_spool_written_again_does_not_move_it(ledger: LedgerKind) {
    let Some(lab) = Lab::archived_spool(ledger, "only_range").await else {
        return;
    };
    lab.set_last("state = 'verified'").await;
    lab.truncate_and_write(&lines(true, 0..GROWN, HEADER));
    for _ in 0..2 {
        lab.restart_and_read(None).await;
        assert_eq!(lab.outcome(HEADER), Outcome::Once);
    }
}

/// The new content is shorter than the old at one start, and longer at the
/// next: the length does not tell any more, and nothing else does.
async fn a_failed_range_of_a_spool_cut_short_is_not_called_archived(ledger: LedgerKind) {
    let lab = Lab::with_a_last_range(ledger, "failed_and_cut", "replay_required").await;
    let Some(lab) = lab else {
        return;
    };
    let failed = lab.ledger.written().await.pop().unwrap();
    lab.truncate_and_write(&lines(true, 0..NEW, HEADER));
    lab.restart_and_read(None).await;
    lab.append(&lines(true, NEW..GROWN, HEADER));
    for start in 0..3 {
        lab.restart_and_read(None).await;
        assert_eq!(lab.outcome(HEADER), Outcome::Once, "start {start}");
        assert_eq!(
            lab.row(&failed).await.state,
            vtop_core::state_machine::BatchState::ReplayRequired,
            "start {start}"
        );
    }
}

/// The spool is shorter when recovery looks at it, and has grown past the old
/// position when it is read. The checks of other spools can lie in between.
async fn a_spool_cut_short_that_grows_before_it_is_read_is_read_whole(ledger: LedgerKind) {
    for (name, state) in [
        ("cut_committed", "source_committed"),
        ("cut_verified", "verified"),
        ("cut_failed", "replay_required"),
    ] {
        let Some(lab) = Lab::with_a_last_range(ledger, name, state).await else {
            return;
        };
        lab.truncate_and_write(&lines(true, 0..NEW, HEADER));
        let mut engine = lab.start(None).await;
        lab.append(&lines(true, NEW..GROWN, HEADER));
        lab.pass(&mut engine).await;
        lab.pass(&mut engine).await;
        drop(engine);
        for _ in 0..2 {
            assert_eq!(lab.outcome(HEADER), Outcome::Once, "{name}");
            lab.restart_and_read(None).await;
        }
    }
}

/// The start could not ask the spool, and another one is read there later in
/// the same run. The next start finds that one archived above the failed range.
async fn a_failed_range_of_a_spool_not_read_at_the_start_is_not_called_archived(
    ledger: LedgerKind,
) {
    use std::os::unix::fs::PermissionsExt;
    for gone in [true, false] {
        let name = if gone {
            "gone_at_start"
        } else {
            "unread_at_start"
        };
        let lab = Lab::with_a_last_range(ledger, name, "replay_required").await;
        let Some(lab) = lab else {
            return;
        };
        let failed = lab.ledger.written().await.pop().unwrap();
        lab.truncate_and_write(&lines(true, 0..GROWN, HEADER));
        let aside = lab.dir.path().join("aside");
        let mode = |bits| {
            let mode = std::fs::Permissions::from_mode(bits);
            std::fs::set_permissions(&lab.input, mode).unwrap();
        };
        if gone {
            std::fs::rename(&lab.input, &aside).unwrap();
        } else {
            mode(0);
            if std::fs::File::open(&lab.input).is_ok() {
                return; // Run as root: nothing is unreadable.
            }
        }
        let mut engine = lab.start(None).await;
        if gone {
            std::fs::rename(&aside, &lab.input).unwrap();
        } else {
            mode(0o600);
        }
        lab.pass(&mut engine).await;
        lab.pass(&mut engine).await;
        drop(engine);
        for _ in 0..2 {
            assert_eq!(lab.outcome(HEADER), Outcome::Once, "{name}");
            assert_eq!(
                lab.row(&failed).await.state,
                vtop_core::state_machine::BatchState::ReplayRequired,
                "{name}"
            );
            lab.restart_and_read(None).await;
        }
    }
}

/// The end marker of such a batch has the start of the last read only.
async fn a_spool_read_several_times_into_one_batch_is_read_on(ledger: LedgerKind) {
    let Some(lab) = Lab::new(ledger, SourceType::SyslogSpool, "several_reads").await else {
        return;
    };
    std::fs::write(&lab.input, lines(false, 0..OLD, HEADER)).unwrap();
    let mut written = OLD;
    lab.run_until(|_| {
        lab.append(&lines(false, written..written + 1, HEADER));
        written += 1;
        written == OLD + 40
    })
    .await;
    let start = |marker: &ProgressMarker| match marker {
        ProgressMarker::SyslogSpool { start_byte, .. } => *start_byte,
        other => panic!("{other:?}"),
    };
    let row = lab.row(&lab.ledger.written().await.pop().unwrap()).await;
    assert!(
        start(&row.progress_start) < start(&row.progress_end),
        "one read: {row:?}"
    );
    lab.append(&lines(false, written..GROWN, HEADER));
    let (logs, _guard) = Logs::capture();
    for _ in 0..2 {
        lab.restart_and_read(None).await;
        assert_eq!(lab.missing_and_twice(false, 0..GROWN), (0, 0));
    }
    assert_eq!(logs.count("changed since it was last archived"), 0);
}

/// Committed, unfinished, verified: the commit of the third range would put
/// the position past the second, which is in no object. This start could not
/// tell the spool for the archived one; a later one can.
async fn unfinished_is_not_passed(ledger: LedgerKind, why: &str) {
    let name = format!("not_passed_{why}");
    let Some(mut lab) = Lab::new(ledger, SourceType::SyslogSpool, &name).await else {
        return;
    };
    if why == "settings" {
        lab.compression = (CompressionType::Gzip, 1);
    }
    lab.leave_two_unfinished().await;
    if why == "object_gone" {
        let id = &lab.ledger.written().await[1];
        let set = format!("UPDATE batches SET state = 'verified' WHERE batch_id = '{id}'");
        lab.ledger.rewrite(set).await;
    }
    let aside = lab.dir.path().join("aside");
    match why {
        // The spool itself is as it was, so the third range is not checked.
        "settings" => lab.compression.1 = 9,
        "missing" | "object_gone" => std::fs::rename(&lab.input, &aside).unwrap(),
        _ => lab.truncate_and_write(&lines(true, 0..GROWN, HEADER)),
    }
    drop(lab.start(None).await);
    let left = |rows: &[(String, String, Option<String>)]| {
        let marked = "the spool is not known to hold this range any more";
        rows.iter()
            .filter(|row| row.2.as_deref() == Some(marked))
            .count()
    };
    assert_eq!(left(&lab.decided().await), 1, "{why}");
    // The marked range and the verified one, both above the first.
    assert_eq!(lab.audited().await, [0, 0, 2], "{why}");
    match why {
        "settings" => {}
        "missing" | "object_gone" => std::fs::rename(&aside, &lab.input).unwrap(),
        _ => lab.truncate_and_write(&lines(false, 0..OLD + 100, HEADER)),
    }
    let mut archived = None;
    for start in 0..3 {
        lab.restart_and_read(None).await;
        let (missing, _) = lab.missing_and_twice(false, 0..OLD + 100);
        assert_eq!(missing, 0, "{why}, start {start}");
        // Again once, and not at every start.
        let now = lab.archived();
        assert!(
            archived.is_none_or(|before| before == now),
            "{why}, start {start}"
        );
        archived = Some(now);
    }
    let rows = lab.decided().await;
    assert_eq!(rows.len() - lab.committed().await, 1, "{why}: {rows:?}");
    // The marked row stays, and the audit says that it is archived.
    assert_eq!(left(&rows), 1, "{why}");
    assert_eq!(lab.audited().await, [0; 3], "{why}");
}

async fn an_unfinished_spool_range_is_not_passed_when_the_settings_change(ledger: LedgerKind) {
    unfinished_is_not_passed(ledger, "settings").await;
}

async fn an_unfinished_spool_range_is_not_passed_when_the_spool_is_missing(ledger: LedgerKind) {
    unfinished_is_not_passed(ledger, "missing").await;
}

/// The range was verified, and its object is in the store no more.
async fn a_spool_range_whose_object_is_gone_is_not_passed(ledger: LedgerKind) {
    unfinished_is_not_passed(ledger, "object_gone").await;
}

/// Two verified ranges. The spool could not be read when the lower one was
/// checked, so nobody looked at its object, which is gone. The upper one was
/// checked a moment later, and could be committed.
async fn a_spool_range_that_could_not_be_read_is_not_passed(ledger: LedgerKind) {
    use std::os::unix::fs::PermissionsExt;
    let Some(lab) = Lab::new(ledger, SourceType::SyslogSpool, "unread_once").await else {
        return;
    };
    lab.leave_two_unfinished().await;
    let lower = &lab.ledger.written().await[1];
    let set = format!("UPDATE batches SET state = 'verified' WHERE batch_id = '{lower}'");
    lab.ledger.rewrite(set).await;
    let spool = lab.input.clone();
    let mode = move |bits| {
        let mode = std::fs::Permissions::from_mode(bits);
        std::fs::set_permissions(&spool, mode).unwrap();
    };
    mode(0);
    if std::fs::File::open(&lab.input).is_ok() {
        return; // Run as root: nothing is unreadable.
    }
    // Recovery asks for a stop before each check, so also between the two.
    let mut unread = true;
    let logs = lab
        .run_until(move |logs| {
            if unread && logs.count("could not check a spool") > 0 {
                unread = false;
                mode(0o600);
            }
            logs.count("recovery checked the spools") > 0
        })
        .await;
    assert_eq!(logs.count("of a spool that could not be read"), 1);
    assert_eq!(lab.committed().await, 1, "the upper range is not committed");
    for start in 0..3 {
        lab.restart_and_read(None).await;
        let (missing, _) = lab.missing_and_twice(false, 0..OLD + 100);
        assert_eq!(missing, 0, "start {start}");
    }
    assert_eq!(lab.audited().await, [0; 3]);
}

async fn an_unfinished_spool_range_is_not_passed_when_its_content_comes_back(ledger: LedgerKind) {
    unfinished_is_not_passed(ledger, "written_again").await;
}

/// What is at the path when recovery decides on the ranges.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Now {
    /// The spool of the ranges.
    Same,
    Missing,
    /// Another spool that starts alike.
    Replaced,
    /// At one start nothing, and at the next another spool.
    MissingThenAnother,
}

/// How the older row is stamped.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Older {
    AsWritten,
    /// The clock was ahead for it, and right for the rows after it.
    ClockAhead,
    /// The same, with an engine to v0.12.6.
    ClockAheadToV0_12_6,
    /// Every row at one time.
    AtTheSameTime,
}

/// The spool was written again and nothing of the new content is committed:
/// the position the ledger has is the old content's, and is above all of it.
async fn older_does_not_pass(ledger: LedgerKind, now: Now, older: Older) {
    let name = &format!("older_{now:?}_{older:?}").to_lowercase();
    let Some(lab) = Lab::new(ledger, SourceType::SyslogSpool, name).await else {
        return;
    };
    if older == Older::ClockAhead {
        lab.clock.step(HOUR);
    }
    std::fs::write(&lab.input, lines(false, 0..GROWN, HEADER)).unwrap();
    lab.restart_and_read(None).await;
    if older == Older::ClockAhead {
        lab.clock.step(-HOUR);
    }
    lab.truncate_and_write(&lines(true, 0..100, HEADER));
    for to in [200, 250, 0] {
        lab.restart_and_read(None).await;
        if to > 0 {
            let from = if to == 200 { 100 } else { 200 };
            lab.append(&lines(true, from..to, HEADER));
        }
    }
    let rows = lab.ledger.written().await;
    assert_eq!(rows.len(), 4);
    for id in &rows[1..3] {
        let row = lab.row(id).await;
        for uri in [row.object_uri, row.manifest_uri] {
            lab.remove_from_store(&uri.unwrap());
        }
    }
    for (id, state) in [
        (&rows[1], "replay_required"),
        (&rows[2], "replay_required"),
        (&rows[3], "verified"),
    ] {
        let set = format!("UPDATE batches SET state = '{state}' WHERE batch_id = '{id}'");
        lab.ledger.rewrite(set).await;
    }
    let ahead = match older {
        Older::AsWritten | Older::ClockAhead => None,
        Older::ClockAheadToV0_12_6 => Some(format!("WHERE batch_id = '{}'", rows[0])),
        Older::AtTheSameTime => Some(String::new()),
    };
    if let Some(ahead) = ahead {
        let stamp = lab.clock.now() + chrono::Duration::seconds(HOUR);
        let stamp = stamp.format("%Y-%m-%dT%H:%M:%S%.9f+00:00");
        let set = format!("UPDATE batches SET created_at = '{stamp}' {ahead}");
        lab.ledger.rewrite(set).await;
    }
    // Past the old content's end, so its length does not tell.
    lab.append(&lines(true, 250..GROWN + 50, HEADER));
    let aside = lab.dir.path().join("aside");
    match now {
        Now::Same => {}
        Now::Replaced => {
            std::fs::copy(&lab.input, &aside).unwrap();
            let third = lines(true, 0..GROWN + 100, HEADER).replace("second", "third ");
            lab.truncate_and_write(&third);
        }
        Now::Missing | Now::MissingThenAnother => std::fs::rename(&lab.input, &aside).unwrap(),
    }
    drop(lab.start(None).await);
    // Of the new content none, but where the start goes on from the older row
    // all the same: PostgreSQL has no other order.
    let by_time_only = matches!(ledger, LedgerKind::Postgres)
        && (now, older) == (Now::Replaced, Older::ClockAheadToV0_12_6);
    let expected = 1 + usize::from(by_time_only);
    assert_eq!(lab.committed().await, expected, "{name}");
    if now == Now::MissingThenAnother {
        std::fs::write(&lab.input, "another spool\n").unwrap();
        drop(lab.start(None).await);
    }
    match now {
        Now::Same => {}
        // Back in place, with its inode.
        Now::Replaced => lab.truncate_and_write(&std::fs::read_to_string(&aside).unwrap()),
        Now::Missing | Now::MissingThenAnother => std::fs::rename(&aside, &lab.input).unwrap(),
    }
    let mut archived = None;
    for start in 0..3 {
        lab.restart_and_read(None).await;
        let outcome = lab.outcome(HEADER);
        assert!(
            !matches!(outcome, Outcome::Skipped { .. }),
            "{name}, start {start}: {outcome:?}"
        );
        let now = lab.archived();
        assert!(
            archived.is_none_or(|before| before == now),
            "{name}, start {start}"
        );
        archived = Some(now);
    }
    assert_eq!(
        lab.decided().await.len() - lab.committed().await,
        2,
        "{name}"
    );
    // The audit walks the rows in the order they were created, and PostgreSQL
    // has none for rows of the same time.
    if (ledger, older) != (LedgerKind::Postgres, Older::AtTheSameTime) {
        assert_eq!(lab.audited().await, [0; 3], "{name}");
    }
}

/// The marked row stays, and must not hold back what is archived later on.
async fn a_spool_range_that_was_passed_holds_nothing(ledger: LedgerKind) {
    let Some(lab) = Lab::new(ledger, SourceType::SyslogSpool, "passed").await else {
        return;
    };
    lab.leave_two_unfinished().await;
    let aside = lab.dir.path().join("aside");
    std::fs::rename(&lab.input, &aside).unwrap();
    drop(lab.start(None).await);
    std::fs::rename(&aside, &lab.input).unwrap();
    lab.restart_and_read(None).await;
    lab.append(&lines(false, OLD + 100..GROWN, HEADER));
    lab.restart_and_read(None).await;
    let left = lab.decided().await.len() - lab.committed().await;
    lab.set_last("state = 'verified'").await;
    drop(lab.start(None).await);
    assert_eq!(lab.decided().await.len() - lab.committed().await, left);
}

async fn an_older_range_above_a_spool_range_does_not_pass_it(ledger: LedgerKind) {
    older_does_not_pass(ledger, Now::Same, Older::AsWritten).await;
}

async fn an_older_range_above_a_spool_range_does_not_pass_it_when_the_spool_is_missing(
    ledger: LedgerKind,
) {
    older_does_not_pass(ledger, Now::Missing, Older::AsWritten).await;
}

async fn an_older_range_above_a_spool_range_does_not_pass_it_when_the_spool_is_replaced(
    ledger: LedgerKind,
) {
    older_does_not_pass(ledger, Now::Replaced, Older::AsWritten).await;
}

async fn an_older_range_above_a_spool_range_does_not_pass_it_when_another_spool_comes(
    ledger: LedgerKind,
) {
    older_does_not_pass(ledger, Now::MissingThenAnother, Older::AsWritten).await;
}

const WHATEVER_IS_THERE: [Now; 4] = [
    Now::Same,
    Now::Missing,
    Now::Replaced,
    Now::MissingThenAnother,
];

async fn an_older_range_of_a_spool_does_not_pass_a_later_one_when_the_clock_was_ahead(
    ledger: LedgerKind,
) {
    for now in WHATEVER_IS_THERE {
        older_does_not_pass(ledger, now, Older::ClockAhead).await;
    }
}

/// Such an engine left the older row above the later ones by `created_at`.
async fn an_older_range_of_a_spool_does_not_pass_a_later_one_when_the_clock_was_ahead_to_v0_12_6(
    ledger: LedgerKind,
) {
    for now in WHATEVER_IS_THERE {
        older_does_not_pass(ledger, now, Older::ClockAheadToV0_12_6).await;
    }
}

async fn an_older_range_of_a_spool_does_not_pass_one_of_the_same_time(ledger: LedgerKind) {
    for now in WHATEVER_IS_THERE {
        older_does_not_pass(ledger, now, Older::AtTheSameTime).await;
    }
}

/// A spool that grew, or only got a new ctime, holds what was archived of it.
/// So does one whose last range is committed by the start itself.
async fn a_spool_that_only_changed_is_read_on(ledger: LedgerKind) {
    for (name, state) in [
        ("only_changed", "source_committed"),
        ("only_changed_verified", "verified"),
        ("only_changed_failed", "replay_required"),
    ] {
        let Some(lab) = Lab::with_a_last_range(ledger, name, state).await else {
            return;
        };
        let mode = std::fs::metadata(&lab.input).unwrap().permissions();
        std::fs::set_permissions(&lab.input, mode).unwrap();
        lab.restart_and_read(None).await;
        lab.append(&lines(false, OLD + 100..GROWN, HEADER));
        lab.restart_and_read(None).await;
        let (missing, twice) = lab.missing_and_twice(false, 0..GROWN);
        // The range that is said to have failed may be archived again.
        let may = if state == "replay_required" { 100 } else { 0 };
        assert!(missing == 0 && twice <= may, "{name}: {missing}, {twice}");
    }
}

/// The checks can take long, so the log says when they begin and end. A start
/// with nothing to check says nothing.
async fn the_checks_of_changed_spools_are_said(ledger: LedgerKind) {
    const BEGIN: &str = "checking the spools that changed";
    const END: &str = "checked the spools that changed";
    const RECOVERY: &str = "recovery checks the spools";
    const RECOVERED: &str = "recovery checked the spools";
    for (name, state) in [
        ("said", "source_committed"),
        ("said_verified", "verified"),
        ("said_failed", "replay_required"),
    ] {
        let Some(lab) = Lab::with_a_last_range(ledger, name, state).await else {
            return;
        };
        let committed = state == "source_committed";
        if committed {
            let (logs, _guard) = Logs::capture();
            lab.restart_and_read(None).await;
            assert_eq!(
                [BEGIN, END, RECOVERY, RECOVERED].map(|w| logs.count(w)),
                [0; 4]
            );
        }
        lab.append(&lines(false, OLD + 100..GROWN, HEADER));
        let (logs, _guard) = Logs::capture();
        lab.restart_and_read(None).await;
        let said = [BEGIN, END, RECOVERY, RECOVERED].map(|words| logs.count(words));
        if committed {
            assert_eq!(said, [1, 1, 0, 0], "{name}");
        } else {
            assert_eq!(said[2..], [1, 1], "{name}");
            assert_eq!(said[0], said[1], "{name}");
        }
    }
}

/// A stop that is asked for once `when` says so.
struct StopWhen<F>(F, bool);

#[async_trait::async_trait]
impl<F: FnMut() -> bool + Send> vtop_cli::engine::ShutdownRequests for StopWhen<F> {
    async fn next_request(&mut self) -> &'static str {
        loop {
            if let Some(stop) = self.pending_request() {
                return stop;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
    fn pending_request(&mut self) -> Option<&'static str> {
        (!self.1 && (self.0)()).then(|| {
            self.1 = true;
            "test"
        })
    }
}

const STOPPED_IN_THE_CHECKS: &str = "while recovery checked the spools";
const HANDED_BACK: &str = "recovered: REPLAY_REQUIRED";

impl Lab {
    /// A stopped engine's source with a committed range, one that failed and
    /// one that was verified and not committed, and more lines after them.
    /// `again`: other content that starts alike is in its place.
    async fn with_two_unfinished(
        ledger: LedgerKind,
        kind: SourceType,
        name: &str,
        again: bool,
    ) -> Option<Self> {
        let lab = Lab::new(ledger, kind, name).await?;
        lab.leave_two_unfinished().await;
        if again {
            lab.truncate_and_write(&lines(true, 0..GROWN, HEADER));
        } else {
            lab.append(&lines(false, OLD + 100..GROWN, HEADER));
        }
        Some(lab)
    }

    /// The same, and nothing after the three ranges.
    async fn leave_two_unfinished(&self) {
        let lab = self;
        std::fs::write(&lab.input, lines(false, 0..OLD, HEADER)).unwrap();
        lab.restart_and_read(None).await;
        for from in [OLD, OLD + 50] {
            lab.append(&lines(false, from..from + 50, HEADER));
            lab.restart_and_read(None).await;
        }
        let rows = lab.ledger.written().await;
        assert_eq!(rows.len(), 3);
        // The failed one never got to the archive.
        let failed = lab.row(&rows[1]).await;
        for uri in [failed.object_uri, failed.manifest_uri] {
            lab.remove_from_store(&uri.unwrap());
        }
        for (id, state) in [(&rows[1], "replay_required"), (&rows[2], "verified")] {
            let set = format!("UPDATE batches SET state = '{state}' WHERE batch_id = '{id}'");
            lab.ledger.rewrite(set).await;
        }
    }

    fn remove_from_store(&self, uri: &str) {
        fn walk(dir: &Path, name: &str) -> usize {
            let entries = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
            entries
                .map(|path| {
                    if path.is_dir() {
                        return walk(&path, name);
                    }
                    let found = path.file_name().unwrap() == name;
                    if found {
                        std::fs::remove_file(&path).unwrap();
                    }
                    usize::from(found)
                })
                .sum()
        }
        let name = uri.rsplit('/').next().unwrap();
        assert_eq!(walk(&self.store(), name), 1, "{uri}");
    }

    /// Every row's state and reason, as the ledger has them.
    async fn decided(&self) -> Vec<(String, String, Option<String>)> {
        let engine = Engine::new(self.config(None), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let mut rows: Vec<_> = engine
            .store
            .list_batches()
            .await
            .unwrap()
            .into_iter()
            .map(|row| (row.batch_id, row.state.to_string(), row.error_message))
            .collect();
        rows.sort();
        rows
    }

    /// What `vtopctl audit-coverage` finds missing or still to come.
    async fn audited(&self) -> [usize; 3] {
        // No recovery, which `start` runs.
        let engine = Engine::new(self.config(None), StreamsConfig { streams: vec![] });
        let rows = engine.await.unwrap().store.list_batches().await.unwrap();
        let units = vtop_cli::coverage::audit(rows);
        units
            .iter()
            .fold([0; 3], |[failed, unexplained, pending], u| {
                [
                    failed + u.failed_holes.len(),
                    unexplained + u.unexplained_holes.len(),
                    pending + u.pending.len(),
                ]
            })
    }

    async fn committed(&self) -> usize {
        let state = vtop_core::state_machine::BatchState::SourceCommitted.to_string();
        let rows = self.decided().await;
        rows.iter().filter(|row| row.1 == state).count()
    }

    /// `run` until `when` asks for a stop; what it logged.
    async fn run_until(&self, mut when: impl FnMut(&Logs) -> bool + Send) -> Logs {
        let (logs, _guard) = Logs::capture();
        let seen = logs.clone();
        self.run(StopWhen(move || when(&seen), false)).await;
        logs
    }

    async fn run(&self, stop: impl vtop_cli::engine::ShutdownRequests) {
        let mut engine = Engine::new(self.config(None), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let clock = self.clock.clone();
        engine.set_seal_clock(move || clock.now());
        let limit = std::time::Duration::from_secs(60);
        let ended = tokio::time::timeout(limit, engine.run_until(stop)).await;
        ended.expect("the stop must end the run").unwrap();
    }

    /// The next start archives everything that is still there.
    async fn nothing_is_lost(&self, again: bool, name: &str) {
        for _ in 0..2 {
            self.restart_and_read(None).await;
        }
        if again {
            assert_eq!(self.outcome(HEADER), Outcome::Once, "{name}");
        } else {
            let (missing, twice) = self.missing_and_twice(false, 0..GROWN);
            // The verified range may be read again with the one below it.
            assert!(missing == 0 && twice <= 50, "{name}: {missing}, {twice}");
        }
    }
}

/// Recovery had begun its checks and written nothing.
async fn a_stop_between_two_checks_of_spools_changes_nothing(ledger: LedgerKind) {
    for (name, again) in [("stop_in_checks", false), ("stop_in_checks_again", true)] {
        let lab = Lab::with_two_unfinished(ledger, SourceType::SyslogSpool, name, again).await;
        let Some(lab) = lab else {
            return;
        };
        let (before, archived) = (lab.decided().await, lab.archived());
        let mut asked = 0;
        // Asked before each of the two checks.
        let logs = lab
            .run_until(move |_| {
                asked += 1;
                asked == 2
            })
            .await;
        assert_eq!(logs.count(STOPPED_IN_THE_CHECKS), 1, "{name}");
        assert_eq!(lab.decided().await, before, "{name}");
        assert_eq!(lab.archived(), archived, "{name}");
        lab.nothing_is_lost(again, name).await;
    }
}

/// The checks are over and the first decision is in the ledger when the stop
/// comes: recovery finishes, and then the engine stops as at any other time.
async fn a_stop_while_recovery_records_its_decisions_on_spools_waits_for_all(ledger: LedgerKind) {
    for (name, again) in [("stop_in_writes", false), ("stop_in_writes_again", true)] {
        let lab = Lab::with_two_unfinished(ledger, SourceType::SyslogSpool, name, again).await;
        let Some(lab) = lab else {
            return;
        };
        let first = if again {
            "will not be re-read"
        } else {
            HANDED_BACK
        };
        let logs = lab.run_until(move |logs| logs.count(first) > 0).await;
        assert_eq!(logs.count(STOPPED_IN_THE_CHECKS), 0, "{name}");
        assert_eq!(logs.count("shutdown flush complete"), 1, "{name}");
        if again {
            // The verified range is decided after the failed one, and waits
            // for something above it to be archived.
            assert_eq!((lab.decided().await.len(), lab.committed().await), (3, 1));
        }
        lab.nothing_is_lost(again, name).await;
        if again {
            let left = lab.decided().await.len() - lab.committed().await;
            assert_eq!(left, 1, "{name}: only the range that failed");
        }
    }
}

/// A file is not checked, so its recovery is not asked to stop.
async fn recovery_without_a_spool_to_check_is_not_stopped(ledger: LedgerKind) {
    let name = "stop_with_a_file";
    let lab = Lab::with_two_unfinished(ledger, SourceType::File, name, false).await;
    let Some(lab) = lab else {
        return;
    };
    let logs = lab.run_until(|_| true).await;
    assert_eq!(logs.count(STOPPED_IN_THE_CHECKS), 0);
    assert_eq!(logs.count(HANDED_BACK), 1);
    lab.nothing_is_lost(false, name).await;
}

const CHECKING: &str = "checking the spools that changed";

/// Stops that come together, `.1` of them, once a pass has said that it checks
/// spools. The engine asks for them before it goes on with the pass, so they
/// come before the first check of a long spool has ended.
struct StopInPass(Logs, usize);

#[async_trait::async_trait]
impl vtop_cli::engine::ShutdownRequests for StopInPass {
    async fn next_request(&mut self) -> &'static str {
        while self.1 > 0 {
            if let Some(stop) = self.pending_request() {
                return stop;
            }
            tokio::task::yield_now().await;
        }
        std::future::pending().await
    }
    fn pending_request(&mut self) -> Option<&'static str> {
        let asked = self.1 > 0 && self.0.count(CHECKING) > 0;
        self.1 -= usize::from(asked);
        asked.then_some("test")
    }
}

/// Three spools, archived to line `n` and changed while the engine was
/// stopped: the second was written again, and the others grew. Compressed, so
/// that the check of a long one takes a while.
struct Changed {
    lab: Lab,
    n: usize,
}

impl Changed {
    async fn new(ledger: LedgerKind, name: &str, n: usize) -> Option<Self> {
        let mut lab = Lab::new(ledger, SourceType::SyslogSpool, name).await?;
        lab.compression = (CompressionType::Gzip, 9);
        let changed = Self { lab, n };
        for k in 0..3 {
            std::fs::write(changed.path(k), Self::content(k, "old", 0..n)).unwrap();
        }
        changed.lab.restart_and_read(None).await;
        for k in 0..3 {
            let now = if k == 1 { "new" } else { "old" };
            std::fs::write(changed.path(k), Self::content(k, now, 0..n + 100)).unwrap();
        }
        Some(changed)
    }

    fn path(&self, k: usize) -> PathBuf {
        self.lab.dir.path().join(format!("app.log.{k}"))
    }

    fn content(k: usize, now: &str, range: std::ops::Range<usize>) -> String {
        let line = |i| match i < PAGE {
            true => format!("spool {k} header {i}"),
            false => format!("spool {k} {now} {i}"),
        };
        range.map(|i| format!("{:<63}\n", line(i))).collect()
    }

    /// What is archived of the spools.
    fn archived(&self) -> BTreeMap<String, usize> {
        let mut archived = self.lab.archived();
        archived.retain(|line, _| line.starts_with("spool"));
        archived
    }

    /// The next start archives every line that is not, and no other again.
    async fn all_is_archived_once(&self, name: &str) {
        self.lab.restart_and_read(None).await;
        let archived = self.archived();
        for (k, now, to) in [
            (0, "old", self.n + 100),
            (1, "old", self.n),
            (1, "new", self.n + 100),
            (2, "old", self.n + 100),
        ] {
            for line in Self::content(k, now, PAGE..to).split_inclusive('\n') {
                assert_eq!(archived.get(line), Some(&1), "{name}: {line}");
            }
        }
    }
}

/// The stop comes while the first of the spools is checked, or waits for its
/// turn: none is decided, and none is read.
async fn a_stop_in_a_pass_leaves_the_spools_it_has_not_checked(ledger: LedgerKind) {
    // SIGINT and SIGTERM in one pass are one stop.
    for (name, signals) in [("stop_in_pass", 1), ("two_stops_in_pass", 2)] {
        let Some(mut changed) = Changed::new(ledger, name, 8000).await else {
            return;
        };
        let beside = changed.lab.dir.path().join("beside.txt");
        std::fs::write(&beside, "beside 1\nbeside 2\n").unwrap();
        changed.lab.beside = Some(beside);
        let lab = &changed.lab;
        let (before, archived) = (lab.decided().await, changed.archived());
        let (logs, guard) = Logs::capture();
        lab.run(StopInPass(logs.clone(), signals)).await;
        drop(guard);
        assert_eq!(
            [
                CHECKING,
                "stopping before every spool that changed is checked",
                "checked the spools that changed",
                "skipping this cycle",
                "changed since it was last archived",
                "shutdown flush complete",
            ]
            .map(|words| logs.count(words)),
            [1, 1, 0, 0, 0, 1],
            "{name}"
        );
        assert_eq!(changed.archived(), archived, "{name}");
        let after = lab.decided().await;
        assert!(before.iter().all(|row| after.contains(row)), "{name}");
        changed.all_is_archived_once(name).await;
        let mut engine = lab.start(None).await;
        engine.process_once(SourceType::File).await.unwrap();
        for line in ["beside 1\n", "beside 2\n"] {
            assert_eq!(lab.archived().get(line), Some(&1), "{name}");
        }
    }
}

/// Wherever the stop falls: before, in or after the check of a spool.
async fn a_stop_at_any_time_in_the_checks_of_spools_loses_nothing(ledger: LedgerKind) {
    for polls in [1, 3, 8, 20, 60] {
        let name = format!("stop_after_{polls}");
        let Some(changed) = Changed::new(ledger, &name, 8000).await else {
            return;
        };
        let mut seen = 0;
        changed
            .lab
            .run_until(move |logs| {
                seen += usize::from(logs.count(CHECKING) > 0);
                seen == polls
            })
            .await;
        changed.all_is_archived_once(&name).await;
    }
}

/// Another codec, level or compressor version than when the range was
/// archived: that the bytes are the same cannot be shown any more.
async fn a_spool_whose_range_compresses_to_another_object_is_archived_again_once(
    ledger: LedgerKind,
) {
    let Some(lab) = Lab::archived_spool(ledger, "another_object").await else {
        return;
    };
    let other = "0".repeat(64);
    lab.set_last(&format!("object_sha256 = '{other}'")).await;
    // Not changed: nothing to check.
    lab.restart_and_read(None).await;
    assert_eq!(lab.missing_and_twice(false, 0..OLD), (0, 0));
    for end in [OLD + 50, OLD + 100] {
        lab.append(&lines(false, end - 50..end, HEADER));
        lab.restart_and_read(None).await;
        assert_eq!(lab.missing_and_twice(false, 0..end), (0, OLD - PAGE));
    }
}

/// Known limit: without a digest there is nothing to check the range by. It is
/// not taken for replaced, or every growing spool would be archived again at
/// every start.
async fn a_spool_archived_without_checksums_is_judged_as_before(ledger: LedgerKind) {
    let Some(lab) = Lab::archived_spool(ledger, "no_checksum").await else {
        return;
    };
    lab.set_last("object_sha256 = ''").await;
    lab.append(&lines(false, OLD..OLD + 50, HEADER));
    lab.restart_and_read(None).await;
    assert_eq!(lab.missing_and_twice(false, 0..OLD + 50), (0, 0));
    lab.set_last("object_sha256 = ''").await;
    lab.truncate_and_write(&lines(true, 0..GROWN, HEADER));
    lab.restart_and_read(None).await;
    let skipped = Outcome::Skipped {
        count: OLD + 50 - PAGE,
        first: PAGE,
        last: OLD + 49,
    };
    assert_eq!(lab.outcome(HEADER), skipped);
}

/// The clock was ahead when the spool was archived, and is set back: every
/// change time is before the row's until the clock has passed it.
async fn a_spool_written_again_at_the_same_length_below_a_row_ahead_of_the_clock_is_read(
    ledger: LedgerKind,
) {
    let Some(lab) = Lab::new(ledger, SourceType::SyslogSpool, "row_ahead").await else {
        return;
    };
    lab.clock.step(HOUR);
    std::fs::write(&lab.input, lines(false, 0..OLD, HEADER)).unwrap();
    lab.restart_and_read(None).await;
    lab.clock.step(-HOUR);
    lab.truncate_and_write(&lines(true, 0..OLD, HEADER));
    // The price: a check at each start, which finds the spool as it was.
    for start in 0..3 {
        let (logs, _guard) = Logs::capture();
        lab.restart_and_read(None).await;
        assert_eq!(logs.count(CHECKING), 1, "start {start}");
        assert_eq!(lab.missing_and_twice(true, 0..OLD), (0, 0), "start {start}");
    }
}

/// Known limit: new content of exactly the length the archived one had, and
/// written before the row was created: in the time a batch waits after its
/// read, or while the clock is behind the ledger's, when no start comes before
/// the clock has passed the row.
async fn a_spool_written_again_at_the_same_length_and_time_is_not_told_apart(ledger: LedgerKind) {
    for (name, as_if_before) in [("same_length", false), ("same_length_and_time", true)] {
        let Some(lab) = Lab::archived_spool(ledger, name).await else {
            return;
        };
        lab.truncate_and_write(&lines(true, 0..OLD, HEADER));
        if as_if_before {
            let now = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.9f+00:00");
            lab.set_last(&format!("created_at = '{now}'")).await;
        }
        lab.restart_and_read(None).await;
        let missing = if as_if_before { OLD - PAGE } else { 0 };
        assert_eq!(lab.missing_and_twice(true, 0..OLD), (missing, 0), "{name}");
    }
}
